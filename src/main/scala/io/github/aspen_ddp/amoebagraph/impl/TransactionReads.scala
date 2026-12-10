package io.github.aspen_ddp.amoebagraph.impl

import com.google.protobuf.ByteString
import io.github.aspen_ddp.amoebagraph.{Direction, GraphId}
import io.github.aspen_ddp.amoebagraph.error.ReadConflict
import io.github.aspen_ddp.amoebagraph.impl.commit.{IndexRef, ReadSet}
import io.github.aspen_ddp.amoebagraph.impl.records.{EdgeCopy, EdgeSet, PropertySet, StoredValue, VertexRecord}
import io.github.aspen_ddp.aspen.client.{AspenClient, InvalidObject}
import io.github.aspen_ddp.aspen.client.tkvl.{ListNode, Root}
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, ObjectId}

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
class TransactionReads(client: AspenClient, reads: ObjectReads,
                       afterTreeRootRead: () => Future[Unit] = () => Future.unit):
  // `afterTreeRootRead` runs once a key lookup's read of a tree's host found the tree empty; tests use it

  private given ExecutionContext = client.clientContext

  /** What the reads saw */
  val readSet: ReadSet = ReadSet()

  private val entries = Memo[(IndexKind, GraphId), Option[ReadIndexEntry]]()
  private val vertices = Memo[ObjectId, ReadVertex]()
  private val nodes = Memo[ObjectId, ReadNode]()
  private val treeKeys = Memo[(ObjectId, String), Option[StoredValue]]()
  private val wholeTrees = Memo[ObjectId, Map[String, StoredValue]]()
  private val register = Memo[Unit, RemovalRegister]()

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

  /** The removal register, read on the first edge read and recorded, so that a removal starting or finishing before
    * the commit fails it `ReadConflict`. Only edge reads read it: a transaction that reads none does not conflict
    * with removals
    */
  def removals(): Future[RemovalRegister] =
    register(()):
      reads.removals().map: r =>
        readSet.recordObject(r.pointer, r.revision)
        r

  /** The edge, found through the edge index in its outgoing vertex, as `ObjectReads.edge` finds it: None too if the
    * register names either end of it
    */
  def edge(id: GraphId): Future[Option[ReadEdge]] =
    indexEntry(IndexKind.Edge, id).flatMap:
      _.flatMap(_.entry.live) match
        case None => Future.successful(None)
        case Some(ptr) =>
          removals().flatMap: r =>
            if r.names(ptr) then
              Future.successful(None)
            else
              // A dangling copy is passed over for another of the same id (the id used again since)
              def holds(c: EdgeCopy) = c.edgeId == id && !r.dangling(c)
              vertexAt(ptr).flatMap: rv =>
                val out = rv.record.edges match
                  case EdgeSet.Embedded(out, _) => Future.successful(out)
                  case EdgeSet.Overflow(outHead, _) => listCopies(outHead, _.exists(holds))
                out.map(_.find(holds).map(ReadEdge(rv, _)))

  /** The vertex's outgoing and incoming edge copies, as `ObjectReads.edgeCopies` reads them, less those whose other
    * end the register names
    */
  def edgeCopies(record: VertexRecord, direction: Direction = Direction.Both)
      : Future[(Vector[EdgeCopy], Vector[EdgeCopy])] =
    val copies = record.edges match
      case EdgeSet.Embedded(out, in) => Future.successful((out, in))
      case EdgeSet.Overflow(outHead, inHead) =>
        def list(head: Option[DataObjectPointer], wanted: Boolean) =
          if wanted then listCopies(head, _ => false) else Future.successful(Vector())
        list(outHead, direction != Direction.In).zip(list(inHead, direction != Direction.Out))
    removals().zip(copies).map:
      case (r, (out, in)) => (out.filterNot(r.dangling), in.filterNot(r.dangling))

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
            // One read of the host decides whether the tree is empty, and gives the revision recorded if it is
            client.read(host).flatMap: kvos =>
              val rootKey = kvos.contents(Indexes.RootKey)
              if Root(client, rootKey.value.bytes).orootObject.isEmpty then
                readSet.recordEmptyTree(host, rootKey.revision)
                afterTreeRootRead().map(_ => None)
              else
                // The node found holds the key's range, and its revision covers the key. A tree found empty now has
                // changed since the host was read
                reads.propertyTree(host).flatMap(_.getContainingNode(PropertyTree.key(key))).map: found =>
                  val node = found.getOrElse(throw ReadConflict())
                  recordNode(node)
                  node.get(PropertyTree.key(key)).map(PropertyTree.storedValue)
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
            reads.treeLeaves(host).map: (rootRevision, leaves) =>
              if leaves.isEmpty then readSet.recordEmptyTree(host, rootRevision)
              leaves.foreach(recordNode)
              leaves.flatMap(_.entries).map((k, v) => PropertyTree.property(k) -> PropertyTree.storedValue(v)).toMap
    stored.flatMap(s => Future.sequence(s.toList.map((k, v) => value(v).map(k -> _)))).map(_.toMap)

  private def value(v: StoredValue): Future[ByteString] = conflictOnRemoval(reads.value(v))

  private def recordNode(node: ListNode): Unit = readSet.recordObject(node.pointer, node.revision)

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
