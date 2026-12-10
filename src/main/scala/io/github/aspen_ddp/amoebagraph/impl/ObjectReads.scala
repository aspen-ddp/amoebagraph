package io.github.aspen_ddp.amoebagraph.impl

import com.google.protobuf.ByteString
import io.github.aspen_ddp.amoebagraph.{Direction, Edge, EdgeEnd, GraphId}
import io.github.aspen_ddp.amoebagraph.impl.records.{EdgeCopy, EdgeSet, IndexEntry, LabelEntry, OverflowNode, PropertySet, RecordCodec, StoredValue, VertexRecord}
import io.github.aspen_ddp.aspen.client.{AspenClient, DataObjectState, InvalidObject}
import io.github.aspen_ddp.aspen.client.tkvl.{DataObjectNodeEncoding, DataObjectTKVL, ListNode, Root}
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, Key, KeyValueObjectPointer, ObjectPointer, ObjectRefcount, ObjectRevision, Value}

import java.nio.charset.StandardCharsets
import java.util.UUID
import scala.concurrent.{ExecutionContext, Future}
import scala.util.control.NoStackTrace

/** A vertex as read: its pointer, its object's state and its decoded record */
final case class ReadVertex(pointer: DataObjectPointer, state: DataObjectState, record: VertexRecord)

/** An overflow list node as read */
final case class ReadNode(pointer: DataObjectPointer, state: DataObjectState, node: OverflowNode)

/** An entry of the vertex or edge index as read, with the revision of its key */
final case class ReadIndexEntry(entry: IndexEntry, revision: ObjectRevision)

/** A label's tree host, and the revision of the label's key in the label index as read: a commit writing into the tree
  * requires the key at that revision, which changes only when the empty tree is deleted (`LabelDeletion`)
  */
final case class LabelHost(host: KeyValueObjectPointer, revision: ObjectRevision)

/** An object as read for its deletion */
final case class ReadObject(pointer: ObjectPointer, revision: ObjectRevision, refcount: ObjectRefcount)

/** A property tree as read for its deletion: its host, the revision of the host's root key (`Indexes.RootKey`), every
  * node of every tier, and the stored values it holds. All from one read of the host
  */
final case class ReadTree(host: ReadObject, rootRevision: ObjectRevision, nodes: Vector[ReadObject],
                          values: Map[String, StoredValue])

/** An edge as read: its outgoing vertex, as read, and that vertex's copy of the edge */
final case class ReadEdge(outVertex: ReadVertex, copy: EdgeCopy):
  def edge: Edge = Edge(copy.edgeId, copy.label, outVertex.record.id, copy.otherId)

/** Every read of a database's objects, outside a transaction and inside one, commits included. Each read goes to Aspen
  * afresh.
  *
  * @param afterNodeRead run after each overflow list node is read, before the next; tests use it to change the list
  */
class ObjectReads(client: AspenClient, indexes: Indexes, removalRegister: KeyValueObjectPointer,
                  afterNodeRead: ReadNode => Future[Unit] = _ => Future.unit):

  private given ExecutionContext = client.clientContext

  /** The removal register, as it is now */
  def removals(): Future[RemovalRegister] = RemovalRegister.read(client, removalRegister)

  /** The entry the vertex index (`IndexKind.Vertex`) or the edge index (`IndexKind.Edge`) holds for `id`, a tombstone
    * included
    */
  def indexEntry(kind: IndexKind, id: GraphId): Future[Option[ReadIndexEntry]] =
    indexes.tree(kind).flatMap(_.get(ObjectReads.idKey(id)))
      .map(_.map(vs => ReadIndexEntry(RecordCodec.decodeIndexEntry(vs.value.bytes), vs.revision)))

  /** The pointer the vertex index holds for `id`. None for a removed vertex too */
  def vertexPointer(id: GraphId): Future[Option[DataObjectPointer]] =
    indexEntry(IndexKind.Vertex, id).map(_.flatMap(_.entry.live))

  /** The vertex, None if there is none. A vertex removed between the index read and the object read is read as the
    * index then has it
    */
  def vertex(id: GraphId): Future[Option[ReadVertex]] =
    ObjectReads.rereadOnRemoval:
      vertexPointer(id).flatMap:
        case None => Future.successful(None)
        case Some(ptr) => readVertex(ptr).map(Some(_))

  def readVertex(ptr: DataObjectPointer): Future[ReadVertex] =
    client.read(ptr).map(state => ReadVertex(ptr, state, RecordCodec.decodeVertex(state.data.getByteArray)))

  def propertyTree(host: KeyValueObjectPointer): Future[DataObjectTKVL] = PropertyTree.open(client, host)

  /** The stored values of those of `keys` the property set holds */
  def storedValues(props: PropertySet, keys: Set[String]): Future[Map[String, StoredValue]] = props match
    case PropertySet.Embedded(entries) => Future.successful(entries.filter((k, _) => keys.contains(k)))
    case PropertySet.Tree(host) =>
      propertyTree(host).flatMap: tree =>
        val found = keys.toList.map: k =>
          tree.get(PropertyTree.key(k)).map(_.map(v => k -> PropertyTree.storedValue(v)))
        Future.sequence(found).map(_.flatten.toMap)

  /** Every stored value of the property set */
  def allStoredValues(props: PropertySet): Future[Map[String, StoredValue]] = props match
    case PropertySet.Embedded(entries) => Future.successful(entries)
    case PropertySet.Tree(host) =>
      propertyTree(host).flatMap: tree =>
        tree.foldLeft(Map.empty[String, StoredValue]): (acc, node) =>
          acc ++ node.map((k, v) => PropertyTree.property(k) -> PropertyTree.storedValue(v))

  /** The bytes of a value, read from its own object when it is large */
  def value(v: StoredValue): Future[ByteString] = v match
    case StoredValue.Inline(bytes) => Future.successful(bytes)
    case StoredValue.Large(ptr, _) => client.read(ptr).map(state => ByteString.copyFrom(state.data.getByteArray))

  def values(entries: Map[String, StoredValue]): Future[Map[String, ByteString]] =
    Future.sequence(entries.toList.map((k, v) => value(v).map(k -> _))).map(_.toMap)

  /** The bytes of one property, None if the set does not hold it */
  def propertyValue(props: PropertySet, key: String): Future[Option[ByteString]] =
    storedValues(props, Set(key)).flatMap: found =>
      found.get(key) match
        case None => Future.successful(None)
        case Some(v) => value(v).map(Some(_))

  /** The bytes of every property of the set */
  def propertyValues(props: PropertySet): Future[Map[String, ByteString]] =
    allStoredValues(props).flatMap(values)

  /** The current refcount of an object, as an update of it must require */
  def refcount(ptr: DataObjectPointer): Future[ObjectRefcount] =
    client.readMetadata(ptr).map(_.refcount)

  /** The host of the label's tree, from the vertex label index (`IndexKind.VertexLabel`) or the edge label index
    * (`IndexKind.EdgeLabel`)
    */
  def labelHost(kind: IndexKind, label: String): Future[Option[KeyValueObjectPointer]] =
    labelHostRead(kind, label).map(_.map(_.host))

  /** The host of the label's tree, as `labelHost`, with the revision of the label's key as read */
  def labelHostRead(kind: IndexKind, label: String): Future[Option[LabelHost]] =
    indexes.tree(kind).flatMap(_.get(ObjectReads.labelKey(label)))
      .map(_.map(vs => LabelHost(KeyValueObjectPointer(vs.value.bytes), vs.revision)))

  /** The pointer of the edge's outgoing vertex, which the edge index holds for `id`. None for a removed edge too */
  def edgeOutPointer(id: GraphId): Future[Option[DataObjectPointer]] =
    indexEntry(IndexKind.Edge, id).map(_.flatMap(_.entry.live))

  /** The edge, found through the edge index in its outgoing vertex. None if either holds no such edge, or if an end of
    * it is being removed (`edgeAt`). An edge removed while it is read is read as the index then has it
    */
  def edge(id: GraphId): Future[Option[ReadEdge]] =
    removals().flatMap: register =>
      ObjectReads.rereadOnRemoval:
        edgeOutPointer(id).flatMap:
          case None => Future.successful(None)
          case Some(ptr) => edgeAt(ptr, id, register)

  /** The property tree hosted at `host`, read whole for its deletion: the host, and every node of every tier, each
    * tier walked from its leftmost node along its links, so that a node a split has not yet entered in the tier above
    * is found too
    */
  def readTree(host: KeyValueObjectPointer): Future[ReadTree] =
    def readObject(n: ListNode) = ReadObject(n.pointer, n.revision, n.refcount)
    for
      kvos <- client.read(host)
      root = Root(client, kvos.contents(Indexes.RootKey).value.bytes)
      nodes <- root.orootObject match
        case None => Future.successful(Vector())
        case Some(p) => readTreeNode(p, root).flatMap(readTiers(_, root.tier, root))
    yield
      val values = nodes.collect { case (0, n) => n }.flatMap(_.entries)
        .map((k, v) => PropertyTree.property(k) -> PropertyTree.storedValue(v))
      ReadTree(ReadObject(host, kvos.revision, kvos.refcount), kvos.contents(Indexes.RootKey).revision,
        nodes.map(n => readObject(n._2)), values.toMap)

  private def readTreeNode(p: ObjectPointer, root: Root): Future[ListNode] =
    DataObjectNodeEncoding.read(client, p, Key.AbsoluteMinimum, root.ordering, "AmoebaGraph property tree removal")

  /** Every node of `tier` and the tiers below it, each with its tier, starting from the tier's leftmost node */
  private def readTiers(leftmost: ListNode, tier: Int, root: Root): Future[Vector[(Int, ListNode)]] =
    along(leftmost, root).flatMap: nodes =>
      val here = nodes.map(tier -> _)
      if tier == 0 then Future.successful(here)
      else down(leftmost, tier, root).flatMap(readTiers(_, tier - 1, root)).map(here ++ _)

  /** The nodes of a tier from `node` on, along their links */
  private def along(node: ListNode, root: Root): Future[Vector[ListNode]] = node.link match
    case None => Future.successful(Vector(node))
    case Some(link) => readTreeNode(link.pointer, root).flatMap(along(_, root)).map(node +: _)

  /** The leftmost node of the tier below `leftmost`'s, the leftmost node of `tier` */
  private def down(leftmost: ListNode, tier: Int, root: Root): Future[ListNode] =
    leftmost.get(Key.AbsoluteMinimum) match
      case None => Future.failed(IllegalStateException(s"tier $tier of a property tree has no leftmost entry"))
      case Some(d) => readTreeNode(ObjectPointer(d.bytes), root)

  /** The tier-0 nodes of the property tree hosted at `host`, leftmost first, walked along their links, and the
    * revision of the host's root key as read (every root change, the first node's creation included, rewrites it)
    */
  def treeLeaves(host: KeyValueObjectPointer): Future[(ObjectRevision, Vector[ListNode])] =
    def leftmostLeaf(node: ListNode, tier: Int, root: Root): Future[ListNode] =
      if tier == 0 then Future.successful(node)
      else down(node, tier, root).flatMap(leftmostLeaf(_, tier - 1, root))
    for
      kvos <- client.read(host)
      root = Root(client, kvos.contents(Indexes.RootKey).value.bytes)
      leaves <- root.orootObject match
        case None => Future.successful(Vector())
        case Some(p) => readTreeNode(p, root).flatMap(leftmostLeaf(_, root.tier, root)).flatMap(along(_, root))
    yield
      (kvos.contents(Indexes.RootKey).revision, leaves)

  /** The edge's copy holding `token`, found in the outgoing vertex at `outPointer`, unfiltered: whether or not an end
    * of it is being removed, and passing over another copy of the id (a dangling edge's, whose id the token's
    * transaction used again). What recognising a transaction's own edge reads. Otherwise as `edgeAt`
    */
  def edgeAtUnfiltered(outPointer: DataObjectPointer, id: GraphId, token: UUID): Future[Option[ReadEdge]] =
    findEdge(outPointer, id, _.token != token)

  /** The edge, found in the outgoing vertex at `outPointer`. None if that vertex holds no such edge, or if `register`
    * names either end of it: the outgoing vertex, or the copy's other end. A dangling copy is passed over for another
    * of the same id (the id used again since). An overflow list is read only as far as the node holding the edge, and
    * again from the vertex when a node of it was deleted (`fromVertex`). Fails `InvalidObject` if the vertex is deleted
    */
  def edgeAt(outPointer: DataObjectPointer, id: GraphId, register: RemovalRegister): Future[Option[ReadEdge]] =
    if register.names(outPointer) then Future.successful(None)
    else findEdge(outPointer, id, register.dangling)

  /** The first copy of the id in the outgoing vertex but those `passOver` holds for */
  private def findEdge(outPointer: DataObjectPointer, id: GraphId,
                       passOver: EdgeCopy => Boolean): Future[Option[ReadEdge]] =
    def holds(c: EdgeCopy) = c.edgeId == id && !passOver(c)
    readVertex(outPointer).flatMap: vertex =>
      fromVertex(vertex): rv =>
        val out = rv.record.edges match
          case EdgeSet.Embedded(out, _) => Future.successful(out)
          case EdgeSet.Overflow(outHead, _) =>
            listNodes(outHead, _.last.node.edges.exists(holds)).map(_.flatMap(_.node.edges))
        out.map(_.find(holds).map(ReadEdge(rv, _)))

  /** Runs `fn` on the vertex's outgoing copies, a batch at a time: the embedded copies in one batch, or each overflow
    * node's copies in list order, each node read only after `fn` on the previous batch completes. Stops after a batch
    * once `enough()` holds. A node deleted under the read: the vertex is read again and its list walked from the head,
    * passing over the copies (by edge id and token) already handed to `fn`. A pass that hands new copies before its
    * node is found deleted is progress: only `MaxRereads` passes in a row without progress fail, with
    * `IllegalStateException`, so a long walk of a list that changes under it goes on while it advances. `fn` receives the vertex as last read, and every copy, dangling ones included. A failure of `fn`
    * ends the walk with that failure as is, never taken for a deleted node. Fails `InvalidObject` if the vertex itself
    * is deleted
    */
  def walkOutgoing(vertex: ReadVertex, enough: () => Boolean = () => false)
                  (fn: (ReadVertex, Vector[EdgeCopy]) => Future[Unit]): Future[Unit] =
    // Read and written by one step at a time, each after the previous one's future completes
    var handed = Set.empty[(GraphId, UUID)]
    var progressed = false
    def hand(rv: ReadVertex, copies: Vector[EdgeCopy]): Future[Unit] =
      val fresh = copies.filterNot(c => handed((c.edgeId, c.token)))
      handed ++= fresh.map(c => (c.edgeId, c.token))
      if fresh.nonEmpty then progressed = true
      Future.delegate(fn(rv, fresh)).recoverWith { case e => Future.failed(ObjectReads.HandFailed(e)) }
    def from(rv: ReadVertex, next: Option[DataObjectPointer]): Future[Unit] = next match
      case None => Future.unit
      case Some(ptr) =>
        for
          rn <- readNode(ptr)
          _ <- afterNodeRead(rn)
          _ <- hand(rv, rn.node.edges)
          _ <- if enough() then Future.unit else from(rv, rn.node.next)
        yield ()
    def pass(rv: ReadVertex): Future[Unit] = rv.record.edges match
      case EdgeSet.Embedded(out, _) => hand(rv, out)
      case EdgeSet.Overflow(outHead, _) => from(rv, outHead)
    // `stalled`: the passes in a row, up to this one, found a node deleted without handing a new copy
    def attempt(rv: ReadVertex, stalled: Int): Future[Unit] =
      progressed = false
      Future.delegate(pass(rv)).recoverWith:
        case e: InvalidObject if e.provesDeletion =>
          val now = if progressed then 1 else stalled + 1
          if now < ObjectReads.MaxRereads then
            readVertex(rv.pointer).flatMap(attempt(_, now))
          else
            Future.failed(IllegalStateException(
              s"the edge lists of a vertex changed under each of ${ObjectReads.MaxRereads} reads", e))
    attempt(vertex, 0)
      .recoverWith:
        case e: ObjectReads.HandFailed => Future.failed(e.cause)

  /** Runs `read` on the vertex as read and, when an overflow node it reads was deleted, again on the vertex read
    * afresh, at most `ObjectReads.MaxRereads` times in all. A node is deleted when a removal empties it, its
    * predecessor (or the vertex) then linking past it: the vertex read afresh leads to the list as it is now. Fails
    * `InvalidObject` if the vertex itself is deleted, and `IllegalStateException` if its lists changed under every read
    */
  private def fromVertex[A](vertex: ReadVertex)(read: ReadVertex => Future[A]): Future[A] =
    def attempt(rv: ReadVertex, n: Int): Future[A] =
      Future.delegate(read(rv)).recoverWith:
        case e: InvalidObject if e.provesDeletion =>
          if n < ObjectReads.MaxRereads then
            readVertex(rv.pointer).flatMap(attempt(_, n + 1))
          else
            Future.failed(IllegalStateException(
              s"the edge lists of a vertex changed under each of ${ObjectReads.MaxRereads} reads", e))
    attempt(vertex, 1)

  def readNode(ptr: DataObjectPointer): Future[ReadNode] =
    client.read(ptr).map(state => ReadNode(ptr, state, RecordCodec.decodeOverflowNode(state.data.getByteArray)))

  /** The nodes of the overflow list starting at `head`, head first, read one after another until `enough` holds for
    * the nodes read so far, or to the end of the list
    */
  def listNodes(head: Option[DataObjectPointer], enough: Vector[ReadNode] => Boolean = _ => false)
      : Future[Vector[ReadNode]] =
    def from(next: Option[DataObjectPointer], read: Vector[ReadNode]): Future[Vector[ReadNode]] = next match
      case None => Future.successful(read)
      case Some(ptr) =>
        readNode(ptr).flatMap(rn => afterNodeRead(rn).map(_ => rn)).flatMap: rn =>
          val now = read :+ rn
          if enough(now) then Future.successful(now) else from(rn.node.next, now)
    from(head, Vector())

  /** The vertex's outgoing and incoming edge copies: embedded ones in the order they were added, overflowed ones in
    * list order, head first. Only the lists `direction` asks for are read; the other direction is then empty
    */
  def edgeCopies(record: VertexRecord, direction: Direction = Direction.Both)
      : Future[(Vector[EdgeCopy], Vector[EdgeCopy])] = record.edges match
    case EdgeSet.Embedded(out, in) => Future.successful((out, in))
    case EdgeSet.Overflow(outHead, inHead) =>
      def list(head: Option[DataObjectPointer], wanted: Boolean) =
        if wanted then listNodes(head).map(_.flatMap(_.node.edges)) else Future.successful(Vector())
      list(outHead, direction != Direction.In).zip(list(inHead, direction != Direction.Out))

  /** The vertex's edges, filtered by direction and labels (empty `labels` keeps every label), less those whose other
    * end is being removed (`RemovalRegister.dangling`). Its lists are read again from the vertex when a node of them
    * was deleted (`fromVertex`). Fails `InvalidObject` if the vertex is deleted
    */
  def edges(vertex: ReadVertex, direction: Direction, labels: Set[String]): Future[Vector[Edge]] =
    removals().flatMap: register =>
      fromVertex(vertex): rv =>
        edgeCopies(rv.record, direction).map: (out, in) =>
          def ends(copies: Vector[EdgeCopy]) = copies.filterNot(register.dangling).map(ObjectReads.end)
          Edge.adjacent(rv.record.id, ends(out), ends(in), direction, labels)

object ObjectReads:
  /** How many times a read that ran into a deleted object starts over from the index */
  val MaxRereads = 3

  /** A failure of `walkOutgoing`'s function, apart from the walk's own reads */
  private final class HandFailed(val cause: Throwable) extends Exception(cause) with NoStackTrace

  /** Runs `read`, again from the start when it fails because an object it read through the index was deleted: the
    * vertex or edge was removed meanwhile, and the index now says so
    */
  def rereadOnRemoval[A](read: => Future[A])(using ExecutionContext): Future[A] =
    def attempt(n: Int): Future[A] =
      Future.delegate(read).recoverWith:
        case _: InvalidObject if n < MaxRereads => attempt(n + 1)
    attempt(1)

  /** The key of an id in the vertex and edge indexes and in label trees */
  def idKey(id: GraphId): Key = Key(id.bytes.toByteArray)

  /** The id whose key, in the vertex and edge indexes and in label trees, is `key` */
  def keyId(key: Key): GraphId = GraphId(ByteString.copyFrom(key.bytes))

  /** A label tree's entry: the vertex's pointer, for an edge its outgoing vertex's, and the creating token */
  def labelEntry(value: Value): LabelEntry = RecordCodec.decodeLabelEntry(value.bytes)

  /** A copy's end of its edge */
  def end(c: EdgeCopy): EdgeEnd = EdgeEnd(c.edgeId, c.label, c.otherId)

  /** The key of a label in the label indexes */
  def labelKey(label: String): Key = Key(label.getBytes(StandardCharsets.UTF_8))
