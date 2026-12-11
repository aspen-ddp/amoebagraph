package io.github.aspen_ddp.amoebagraph.impl.index

import io.github.aspen_ddp.amoebagraph.IndexState
import io.github.aspen_ddp.amoebagraph.impl.records.RecordCodec
import io.github.aspen_ddp.aspen.client.KeyValueObjectState.ValueState
import io.github.aspen_ddp.aspen.client.{AspenClient, ConflictingRequirements, Transaction}
import io.github.aspen_ddp.aspen.common.objects.{Delete, Insert, Key, KeyValueObjectPointer, ObjectRevision, Value}
import io.github.aspen_ddp.aspen.common.transaction.{KeyValueUpdate, SharedKeyGuard}

import java.nio.charset.StandardCharsets
import java.util.UUID
import scala.concurrent.{ExecutionContext, Future}

/** One property index of a label, as the catalog stores it
  *
  * @param host the KeyValue object hosting the index tree and its build progress
  */
final case class IndexDefinition(propertyKey: String, unique: Boolean, uuid: UUID, host: KeyValueObjectPointer,
                                 state: IndexState)

/** A label's definitions as read, with the catalog key's revision (None: the key was absent) */
final case class LabelIndexes(label: String, definitions: Vector[IndexDefinition], revision: Option[ObjectRevision]):
  /** Definitions commits maintain: Building or Ready */
  def maintained: Vector[IndexDefinition] =
    definitions.filter(_.state match
      case IndexState.Failed(_) => false
      case _ => true)

  def find(propertyKey: String): Option[IndexDefinition] = definitions.find(_.propertyKey == propertyKey)

/** The index catalog: one KeyValue object, named by the database root, with a key per label whose value holds the
  * label's index definitions. A label's definitions change as one key, so a transaction that guards the key at its
  * revision sees them as they were read.
  */
object IndexCatalog:
  /** The most indexes a label may have */
  val MaxIndexesPerLabel: Int = 64

  def labelKey(label: String): Key = Key(label.getBytes(StandardCharsets.UTF_8))

  def read(client: AspenClient, catalog: KeyValueObjectPointer, label: String): Future[LabelIndexes] =
    given ExecutionContext = client.clientContext
    client.read(catalog).map(kvos => labelIndexes(label, kvos.contents.get(labelKey(label))))

  def readAll(client: AspenClient, catalog: KeyValueObjectPointer): Future[Vector[LabelIndexes]] =
    given ExecutionContext = client.clientContext
    client.read(catalog).map: kvos =>
      kvos.contents.toVector.map((key, vs) => labelIndexes(String(key.bytes, StandardCharsets.UTF_8), Some(vs)))
        .sortBy(_.label)

  private def labelIndexes(label: String, stored: Option[ValueState]): LabelIndexes =
    stored match
      case Some(vs) => LabelIndexes(label, RecordCodec.decodeDefinitions(vs.value.bytes), Some(vs.revision))
      case None => LabelIndexes(label, Vector(), None)

  /** Guards the label's key at its revision as read, or absent: a standalone `SharedKeyGuard`, `within` None as the
    * catalog is no tree node. Any number of transactions may guard one label, and a change to its definitions
    * collides with them all. Aborts the transaction if another guard of the catalog by it contradicts this one, as
    * Aspen's `KVObjectRootManager.prepareGuardEmpty` does
    */
  def guard(catalog: KeyValueObjectPointer, read: LabelIndexes)(using tx: Transaction): Unit =
    val key = labelKey(read.label)
    val item = read.revision match
      case Some(revision) => SharedKeyGuard.Item.Present(key, revision)
      case None => SharedKeyGuard.Item.Absent(key)
    try tx.guardKeys(catalog, None, List(item))
    catch case err: ConflictingRequirements => tx.abortAndThrow(err)

  /** Writes the label's definitions at the key's revision as read (`DoesNotExist` if absent), so a concurrent change
    * to them fails this transaction; an empty vector deletes the key. Pins the transaction
    */
  def stageWrite(catalog: KeyValueObjectPointer, read: LabelIndexes, definitions: Vector[IndexDefinition])
                (using tx: Transaction): Unit =
    val key = labelKey(read.label)
    val requirement = read.revision match
      case Some(revision) => KeyValueUpdate.KeyRevision(key, revision)
      case None =>
        // DoesNotExist is no pin. A replay of the first write of a label fails once the key exists, and is harmless
        // while it was not deleted since, a window the transaction horizon bounds
        tx.replaySafe(s"index catalog key of label '${read.label}' was absent: a replay fails once it exists")
        KeyValueUpdate.DoesNotExist(key)
    val operation =
      if definitions.isEmpty then Delete(key)
      else Insert(key, RecordCodec.encodeDefinitions(definitions))
    tx.update(catalog, None, None, requirement :: Nil, operation :: Nil)
