package io.github.aspen_ddp.amoebagraph.impl.index

import io.github.aspen_ddp.amoebagraph.{IndexState, IndexedElement}
import io.github.aspen_ddp.amoebagraph.impl.Limits
import io.github.aspen_ddp.amoebagraph.impl.records.RecordCodec
import io.github.aspen_ddp.aspen.client.KeyValueObjectState.ValueState
import io.github.aspen_ddp.aspen.client.{AspenClient, KeyValueObjectState, ConflictingRequirements, Transaction}
import io.github.aspen_ddp.aspen.common.objects.{Delete, Insert, Key, KeyValueObjectPointer, ObjectRevision, Value}
import io.github.aspen_ddp.aspen.common.transaction.{KeyValueUpdate, SharedKeyGuard}

import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets
import java.util.UUID
import scala.concurrent.{ExecutionContext, Future}

/** One property index of a label, as the catalog stores it
  *
  * @param host the KeyValue object hosting the index tree and its build progress
  */
final case class IndexDefinition(propertyKey: String, unique: Boolean, uuid: UUID, host: KeyValueObjectPointer,
                                 state: IndexState)

/** A label's definitions as read, with the catalog key's revision (None: the key was absent), and the catalog's
  * generation key as read in the same object read: its revision, and its counter, which a write advances
  */
final case class LabelIndexes(element: IndexedElement, label: String, definitions: Vector[IndexDefinition],
                              revision: Option[ObjectRevision], generation: ObjectRevision, generationCounter: Long):
  /** Definitions commits maintain: Building or Ready */
  def maintained: Vector[IndexDefinition] =
    definitions.filter(_.state match
      case IndexState.Failed(_) => false
      case _ => true)

  def find(propertyKey: String): Option[IndexDefinition] = definitions.find(_.propertyKey == propertyKey)

/** The index catalog: one KeyValue object, named by the database root, with a key per label whose value holds the
  * label's index definitions (`labelKey`), in a namespace per kind of element: vertex labels and edge labels of one
  * name are unrelated. A label's definitions change as one
  * key, so a transaction that guards the key at its revision sees them as they were read.
  *
  * The catalog also holds a `generation` key, an 8-byte counter created with the catalog. Every write of a label's
  * definitions rewrites it at the revision as read. That requirement pins the transaction, which the label key's own
  * requirement cannot when the key is absent (`DoesNotExist` is no pin), and it serializes writers of different
  * labels: two writes from the same generation cannot both commit. Guards of label keys (`guard`) leave it alone.
  */
object IndexCatalog:
  /** The most indexes a label may have */
  val MaxIndexesPerLabel: Int = 64

  /** The key of the catalog's generation counter. Label keys start with 0x01 or 0x02, so no label can share it */
  val GenerationKey: Key = Key(Array[Byte](0x00))

  private def prefix(element: IndexedElement): Byte = element match
    case IndexedElement.Vertex => 0x01
    case IndexedElement.Edge => 0x02

  /** A label's key: 0x01 for a vertex label, 0x02 for an edge label, then the label's UTF-8 bytes */
  def labelKey(element: IndexedElement, label: String): Key =
    Key(prefix(element) +: label.getBytes(StandardCharsets.UTF_8))

  /** The generation counter's value */
  def generationValue(counter: Long): Value = Value(ByteBuffer.allocate(8).putLong(counter).array())

  def read(client: AspenClient, catalog: KeyValueObjectPointer, element: IndexedElement,
           label: String): Future[LabelIndexes] =
    given ExecutionContext = client.clientContext
    client.read(catalog).map(kvos =>
      labelIndexes(element, label, kvos.contents.get(labelKey(element, label)), generation(kvos)))

  /** As `read`, for each of `labels`, in one read of the catalog; no read when `labels` is empty */
  def readLabels(client: AspenClient, catalog: KeyValueObjectPointer, labels: Vector[(IndexedElement, String)])
      : Future[Map[(IndexedElement, String), LabelIndexes]] =
    given ExecutionContext = client.clientContext
    if labels.isEmpty then
      Future.successful(Map())
    else
      client.read(catalog).map: kvos =>
        val gen = generation(kvos)
        labels.distinct.map: (element, label) =>
          (element, label) -> labelIndexes(element, label, kvos.contents.get(labelKey(element, label)), gen)
        .toMap

  /** As `read`, with the bytes the catalog's other keys take (`pairSize`), the generation key included */
  def readWithOthers(client: AspenClient, catalog: KeyValueObjectPointer, element: IndexedElement,
                     label: String): Future[(LabelIndexes, Int)] =
    given ExecutionContext = client.clientContext
    val key = labelKey(element, label)
    client.read(catalog).map: kvos =>
      val others = kvos.contents.iterator.filter(_._1 != key).map((k, vs) => pairSize(k, vs.value.bytes)).sum
      (labelIndexes(element, label, kvos.contents.get(key), generation(kvos)), others)

  /** The bytes one key of the catalog takes in the object: the key, its value, and what Aspen keeps with each pair
    * (`Limits.PairOverhead`)
    */
  def pairSize(key: Key, value: Array[Byte]): Int = key.bytes.length + value.length + Limits.PairOverhead

  /** The bytes the label's key takes holding `definitions` */
  def labelSize(element: IndexedElement, label: String, definitions: Vector[IndexDefinition]): Int =
    pairSize(labelKey(element, label), RecordCodec.encodeDefinitions(definitions))

  /** Every label of both namespaces, vertex labels first, each sorted by label */
  def readAll(client: AspenClient, catalog: KeyValueObjectPointer): Future[Vector[LabelIndexes]] =
    given ExecutionContext = client.clientContext
    client.read(catalog).map: kvos =>
      val gen = generation(kvos)
      IndexedElement.values.toVector.flatMap: element =>
        kvos.contents.toVector.filter(_._1.bytes.headOption.contains(prefix(element)))
          .map: (key, vs) =>
            labelIndexes(element, String(key.bytes, 1, key.bytes.length - 1, StandardCharsets.UTF_8), Some(vs), gen)
          .sortBy(_.label)

  private def generation(kvos: KeyValueObjectState): ValueState =
    kvos.contents.getOrElse(GenerationKey,
      throw IllegalStateException("the index catalog has no generation; create the database again"))

  private def labelIndexes(element: IndexedElement, label: String, stored: Option[ValueState], gen: ValueState): LabelIndexes =
    val counter = ByteBuffer.wrap(gen.value.bytes).getLong
    stored match
      case Some(vs) =>
        LabelIndexes(element, label, RecordCodec.decodeDefinitions(vs.value.bytes), Some(vs.revision), gen.revision,
          counter)
      case None => LabelIndexes(element, label, Vector(), None, gen.revision, counter)

  /** Guards the label's key at its revision as read, or absent: a standalone `SharedKeyGuard`, `within` None as the
    * catalog is no tree node. Any number of transactions may guard one label, and a change to its definitions
    * collides with them all. Aborts the transaction if another guard of the catalog by it contradicts this one, as
    * Aspen's `KVObjectRootManager.prepareGuardEmpty` does
    */
  def guard(catalog: KeyValueObjectPointer, read: LabelIndexes)(using tx: Transaction): Unit =
    val key = labelKey(read.element, read.label)
    val item = read.revision match
      case Some(revision) => SharedKeyGuard.Item.Present(key, revision)
      case None => SharedKeyGuard.Item.Absent(key)
    try tx.guardKeys(catalog, None, List(item))
    catch case err: ConflictingRequirements => tx.abortAndThrow(err)

  /** Writes the label's definitions at the key's revision as read (`DoesNotExist` if absent), so a concurrent change
    * to them fails this transaction; an empty vector deletes the key. Also rewrites the generation key, at its
    * revision as read, in the same update: that is the transaction's pin, and a write of another label from the same
    * generation fails
    */
  def stageWrite(catalog: KeyValueObjectPointer, read: LabelIndexes, definitions: Vector[IndexDefinition])
                (using tx: Transaction): Unit =
    val key = labelKey(read.element, read.label)
    val requirement = read.revision match
      case Some(revision) => KeyValueUpdate.KeyRevision(key, revision)
      case None => KeyValueUpdate.DoesNotExist(key)
    val operation =
      if definitions.isEmpty then Delete(key)
      else Insert(key, RecordCodec.encodeDefinitions(definitions))
    tx.update(catalog, None, None,
      requirement :: KeyValueUpdate.KeyRevision(GenerationKey, read.generation) :: Nil,
      operation :: Insert(GenerationKey, generationValue(read.generationCounter + 1).bytes) :: Nil)
