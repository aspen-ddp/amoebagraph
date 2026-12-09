package io.github.aspen_ddp.amoebagraph.impl

import com.google.protobuf.ByteString
import io.github.aspen_ddp.amoebagraph.{Direction, Edge, EdgeEnd, GraphId}
import io.github.aspen_ddp.amoebagraph.impl.records.{EdgeCopy, EdgeSet, OverflowNode, PropertySet, RecordCodec, StoredValue, VertexRecord}
import io.github.aspen_ddp.aspen.client.{AspenClient, DataObjectState}
import io.github.aspen_ddp.aspen.client.tkvl.DataObjectTKVL
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, Key, KeyValueObjectPointer, ObjectRefcount}

import java.nio.charset.StandardCharsets
import scala.concurrent.{ExecutionContext, Future}

/** A vertex as read: its pointer, its object's state and its decoded record */
final case class ReadVertex(pointer: DataObjectPointer, state: DataObjectState, record: VertexRecord)

/** An overflow list node as read */
final case class ReadNode(pointer: DataObjectPointer, state: DataObjectState, node: OverflowNode)

/** An edge as read: its outgoing vertex, as read, and that vertex's copy of the edge */
final case class ReadEdge(outVertex: ReadVertex, copy: EdgeCopy):
  def edge: Edge = Edge(copy.edgeId, copy.label, outVertex.record.id, copy.otherId)

/** Every read of a database's objects, outside a transaction and inside one, commits included. Each read goes to Aspen
  * afresh.
  */
class ObjectReads(client: AspenClient, indexes: Indexes):

  private given ExecutionContext = client.clientContext

  /** The pointer the vertex index holds for `id` */
  def vertexPointer(id: GraphId): Future[Option[DataObjectPointer]] =
    indexes.tree(IndexKind.Vertex).flatMap(_.get(ObjectReads.idKey(id)))
      .map(_.map(vs => DataObjectPointer(vs.value.bytes)))

  def vertex(id: GraphId): Future[Option[ReadVertex]] =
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
    indexes.tree(kind).flatMap(_.get(ObjectReads.labelKey(label)))
      .map(_.map(vs => KeyValueObjectPointer(vs.value.bytes)))

  /** The pointer of the edge's outgoing vertex, which the edge index holds for `id` */
  def edgeOutPointer(id: GraphId): Future[Option[DataObjectPointer]] =
    indexes.tree(IndexKind.Edge).flatMap(_.get(ObjectReads.idKey(id)))
      .map(_.map(vs => DataObjectPointer(vs.value.bytes)))

  /** The edge, found through the edge index in its outgoing vertex. None if either holds no such edge */
  def edge(id: GraphId): Future[Option[ReadEdge]] =
    edgeOutPointer(id).flatMap:
      case None => Future.successful(None)
      case Some(ptr) => edgeAt(ptr, id)

  /** The edge, found in the outgoing vertex at `outPointer`. None if that vertex holds no such edge. An overflow list
    * is read only as far as the node holding the edge
    */
  def edgeAt(outPointer: DataObjectPointer, id: GraphId): Future[Option[ReadEdge]] =
    def holds(c: EdgeCopy) = c.edgeId == id
    for
      rv <- readVertex(outPointer)
      out <- rv.record.edges match
        case EdgeSet.Embedded(out, _) => Future.successful(out)
        case EdgeSet.Overflow(outHead, _) =>
          listNodes(outHead, _.last.node.edges.exists(holds)).map(_.flatMap(_.node.edges))
    yield
      out.find(holds).map(ReadEdge(rv, _))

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
        readNode(ptr).flatMap: rn =>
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

  /** The vertex's edges, filtered by direction and labels (empty `labels` keeps every label) */
  def edges(record: VertexRecord, direction: Direction, labels: Set[String]): Future[Vector[Edge]] =
    edgeCopies(record, direction).map: (out, in) =>
      Edge.adjacent(record.id, out.map(ObjectReads.end), in.map(ObjectReads.end), direction, labels)

object ObjectReads:
  /** The key of an id in the vertex and edge indexes and in label trees */
  def idKey(id: GraphId): Key = Key(id.bytes.toByteArray)

  /** A copy's end of its edge */
  def end(c: EdgeCopy): EdgeEnd = EdgeEnd(c.edgeId, c.label, c.otherId)

  /** The key of a label in the label indexes */
  def labelKey(label: String): Key = Key(label.getBytes(StandardCharsets.UTF_8))
