package io.github.aspen_ddp.amoebagraph.impl

import com.google.protobuf.ByteString
import io.github.aspen_ddp.amoebagraph.GraphId
import io.github.aspen_ddp.amoebagraph.impl.records.{PropertySet, RecordCodec, StoredValue, VertexRecord}
import io.github.aspen_ddp.aspen.client.{AspenClient, DataObjectState}
import io.github.aspen_ddp.aspen.client.tkvl.DataObjectTKVL
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, Key, KeyValueObjectPointer, ObjectRefcount}

import java.nio.charset.StandardCharsets
import scala.concurrent.{ExecutionContext, Future}

/** A vertex as read: its pointer, its object's state and its decoded record */
final case class ReadVertex(pointer: DataObjectPointer, state: DataObjectState, record: VertexRecord)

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

  /** The host of the label's tree, from the vertex label index */
  def vertexLabelHost(label: String): Future[Option[KeyValueObjectPointer]] =
    indexes.tree(IndexKind.VertexLabel).flatMap(_.get(ObjectReads.labelKey(label)))
      .map(_.map(vs => KeyValueObjectPointer(vs.value.bytes)))

object ObjectReads:
  /** The key of an id in the vertex and edge indexes and in label trees */
  def idKey(id: GraphId): Key = Key(id.bytes.toByteArray)

  /** The key of a label in the label indexes */
  def labelKey(label: String): Key = Key(label.getBytes(StandardCharsets.UTF_8))
