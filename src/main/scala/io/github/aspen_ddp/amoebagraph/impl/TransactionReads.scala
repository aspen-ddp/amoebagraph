package io.github.aspen_ddp.amoebagraph.impl

import com.google.protobuf.ByteString
import io.github.aspen_ddp.amoebagraph.{Direction, GraphId}
import io.github.aspen_ddp.amoebagraph.error.ReadConflict
import io.github.aspen_ddp.amoebagraph.impl.commit.{IndexRef, ReadSet}
import io.github.aspen_ddp.amoebagraph.impl.records.{EdgeCopy, EdgeSet, PropertySet, StoredValue, VertexRecord}
import io.github.aspen_ddp.aspen.client.{AspenClient, InvalidObject}
import io.github.aspen_ddp.aspen.client.tkvl.ListNode
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, KeyValueObjectPointer, ObjectId}

import scala.concurrent.{ExecutionContext, Future}

/** The reads of one graph transaction. Each index key and object goes to Aspen on first use and is remembered, so the
  * transaction sees one state of each however often it reads it, and the revision it saw is recorded in `readSet`.
  * Index entries, vertices and overflow nodes are remembered one by one; a property tree's values are remembered per
  * key read, and whole per tree. Large values never change, and are read each time.
  *
  * A remembered entry or object can lead to an object deleted since (a vertex removed after its index entry was read,
  * say). The transaction's view then cannot be completed, and its commit would fail anyway: the read fails
  * `ReadConflict`.
  */
class TransactionReads(client: AspenClient, reads: ObjectReads):

  private given ExecutionContext = client.clientContext

  /** What the reads saw */
  val readSet: ReadSet = ReadSet()

  private val entries = Memo[(IndexKind, GraphId), Option[ReadIndexEntry]]()
  private val vertices = Memo[ObjectId, ReadVertex]()
  private val nodes = Memo[ObjectId, ReadNode]()
  private val treeKeys = Memo[(ObjectId, String), Option[StoredValue]]()
  private val wholeTrees = Memo[ObjectId, Map[String, StoredValue]]()

  def indexEntry(kind: IndexKind, id: GraphId): Future[Option[ReadIndexEntry]] =
    entries((kind, id)):
      reads.indexEntry(kind, id).map: entry =>
        readSet.recordKey(IndexRef.Index(kind), ObjectReads.idKey(id), entry.map(_.revision))
        entry

  def vertex(id: GraphId): Future[Option[ReadVertex]] =
    indexEntry(IndexKind.Vertex, id).flatMap:
      _.flatMap(_.entry.live) match
        case None => Future.successful(None)
        case Some(ptr) => vertexAt(ptr).map(Some(_))

  def vertexAt(ptr: DataObjectPointer): Future[ReadVertex] =
    vertices(ptr.id):
      conflictOnRemoval(reads.readVertex(ptr)).map: rv =>
        readSet.recordObject(ptr, rv.state.revision)
        rv

  /** The edge, found through the edge index in its outgoing vertex, as `ObjectReads.edge` finds it */
  def edge(id: GraphId): Future[Option[ReadEdge]] =
    indexEntry(IndexKind.Edge, id).flatMap:
      _.flatMap(_.entry.live) match
        case None => Future.successful(None)
        case Some(ptr) =>
          vertexAt(ptr).flatMap: rv =>
            val out = rv.record.edges match
              case EdgeSet.Embedded(out, _) => Future.successful(out)
              case EdgeSet.Overflow(outHead, _) => listCopies(outHead, _.exists(_.edgeId == id))
            out.map(_.find(_.edgeId == id).map(ReadEdge(rv, _)))

  /** The vertex's outgoing and incoming edge copies, as `ObjectReads.edgeCopies` reads them */
  def edgeCopies(record: VertexRecord, direction: Direction = Direction.Both)
      : Future[(Vector[EdgeCopy], Vector[EdgeCopy])] = record.edges match
    case EdgeSet.Embedded(out, in) => Future.successful((out, in))
    case EdgeSet.Overflow(outHead, inHead) =>
      def list(head: Option[DataObjectPointer], wanted: Boolean) =
        if wanted then listCopies(head, _ => false) else Future.successful(Vector())
      list(outHead, direction != Direction.In).zip(list(inHead, direction != Direction.Out))

  /** The copies of the list starting at `head`, read node after node until `enough` holds for them, or to its end */
  private def listCopies(head: Option[DataObjectPointer], enough: Vector[EdgeCopy] => Boolean)
      : Future[Vector[EdgeCopy]] =
    def from(next: Option[DataObjectPointer], copies: Vector[EdgeCopy]): Future[Vector[EdgeCopy]] = next match
      case None => Future.successful(copies)
      case Some(ptr) =>
        nodeAt(ptr).flatMap: rn =>
          val now = copies ++ rn.node.edges
          if enough(now) then Future.successful(now) else from(rn.node.next, now)
    from(head, Vector())

  private def nodeAt(ptr: DataObjectPointer): Future[ReadNode] =
    nodes(ptr.id):
      conflictOnRemoval(reads.readNode(ptr)).map: rn =>
        readSet.recordObject(ptr, rn.state.revision)
        rn

  /** The bytes of one property, None if the set does not hold it */
  def propertyValue(props: PropertySet, key: String): Future[Option[ByteString]] =
    val stored = props match
      case PropertySet.Embedded(entries) => Future.successful(entries.get(key))
      case PropertySet.Tree(host) =>
        treeKeys((host.id, key)):
          conflictOnRemoval:
            reads.propertyTree(host).flatMap(_.getContainingNode(PropertyTree.key(key))).flatMap:
              case None => emptyTree(host).map(_ => None)
              case Some(node) =>
                recordNode(node)
                Future.successful(node.get(PropertyTree.key(key)).map(PropertyTree.storedValue))
    stored.flatMap:
      case None => Future.successful(None)
      case Some(v) => value(v).map(Some(_))

  /** The bytes of every property of the set */
  def propertyValues(props: PropertySet): Future[Map[String, ByteString]] =
    val stored = props match
      case PropertySet.Embedded(entries) => Future.successful(entries)
      case PropertySet.Tree(host) =>
        wholeTrees(host.id):
          conflictOnRemoval:
            reads.treeLeaves(host).map: (hostRevision, leaves) =>
              if leaves.isEmpty then readSet.recordObject(host, hostRevision)
              leaves.foreach(recordNode)
              leaves.flatMap(_.entries).map((k, v) => PropertyTree.property(k) -> PropertyTree.storedValue(v)).toMap
    stored.flatMap(s => Future.sequence(s.toList.map((k, v) => value(v).map(k -> _)))).map(_.toMap)

  private def value(v: StoredValue): Future[ByteString] = conflictOnRemoval(reads.value(v))

  private def recordNode(node: ListNode): Unit = readSet.recordObject(node.pointer, node.revision)

  /** A tree with no node: its host, which changes when a node is added, stands for it */
  private def emptyTree(host: KeyValueObjectPointer): Future[Unit] =
    client.readMetadata(host).map(m => readSet.recordObject(host, m.revision))

  private def conflictOnRemoval[A](read: Future[A]): Future[A] =
    read.recoverWith:
      case e: InvalidObject if e.provesDeletion => Future.failed(ReadConflict())

  /** Futures of reads by key: each key's read is made once, and made again only if it failed */
  private final class Memo[K, V]:
    private var held = Map.empty[K, Future[V]]

    def apply(key: K)(read: => Future[V]): Future[V] =
      val (future, fresh) = synchronized:
        held.get(key) match
          case Some(f) => (f, false)
          case None =>
            val f = Future.delegate(read)
            held += key -> f
            (f, true)
      if fresh then
        future.failed.foreach(_ => synchronized { if held.get(key).contains(future) then held -= key })
      future
