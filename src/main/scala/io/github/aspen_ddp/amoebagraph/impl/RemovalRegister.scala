package io.github.aspen_ddp.amoebagraph.impl

import io.github.aspen_ddp.amoebagraph.impl.records.EdgeCopy
import io.github.aspen_ddp.aspen.client.{AspenClient, Transaction}
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, Delete, Insert, Key, KeyValueObjectPointer, ObjectId, ObjectRevision, Value}
import io.github.aspen_ddp.aspen.common.util.{byte2uuid, uuid2byte}

import io.github.aspen_ddp.aspen.common.transaction.KeyValueUpdate

import java.util.UUID
import scala.concurrent.{ExecutionContext, Future}

/** A vertex whose durable removal is running: its pointer, and the removing graph transaction's token */
final case class RemovalEntry(vertex: DataObjectPointer, token: UUID)

/** The register as read: the KeyValue object's pointer and revision, and its entries by vertex object id.
  * `keyRevisions` holds the revision of each entry's key as read, which removing the entry must require (Aspen refuses
  * a blind delete)
  */
final case class RemovalRegister(pointer: KeyValueObjectPointer, revision: ObjectRevision,
                                 entries: Map[ObjectId, RemovalEntry],
                                 keyRevisions: Map[ObjectId, ObjectRevision] = Map()):

  def names(vertex: DataObjectPointer): Boolean = entries.contains(vertex.id)

  /** The copy's other end is being removed */
  def dangling(copy: EdgeCopy): Boolean = names(copy.other)

  /** Encoded bytes of the entries: what the capacity check compares */
  def contentSize: Int = entries.values.map(e => RemovalRegister.entrySize(e.vertex)).sum

object RemovalRegister:
  /** Bytes of an encoded token */
  private val TokenSize = 16

  def key(vertex: DataObjectPointer): Key = Key(vertex.toArray)

  def entrySize(vertex: DataObjectPointer): Int = vertex.toArray.length + TokenSize + Limits.PairOverhead

  def read(client: AspenClient, pointer: KeyValueObjectPointer)(using ExecutionContext): Future[RemovalRegister] =
    client.read(pointer).map: kvos =>
      val entries = kvos.contents.map: (k, vs) =>
        val vertex = DataObjectPointer(k.bytes)
        vertex.id -> RemovalEntry(vertex, byte2uuid(vs.value.bytes))
      val revisions = kvos.contents.map((k, vs) => DataObjectPointer(k.bytes).id -> vs.revision)
      RemovalRegister(pointer, kvos.revision, entries, revisions)

  /** Adds entries in one update, requiring the object at `r.revision` (a pin) */
  def stageAdd(r: RemovalRegister, entries: RemovalEntry*)(using tx: Transaction): Unit =
    tx.update(r.pointer, Some(r.revision), None, Nil,
      entries.toList.map(e => Insert(key(e.vertex), uuid2byte(e.token))))

  /** Removes an entry, requiring the object at `r.revision` */
  def stageRemove(r: RemovalRegister, vertex: DataObjectPointer)(using tx: Transaction): Unit =
    val revision = r.keyRevisions.getOrElse(vertex.id,
      throw IllegalArgumentException(s"the removal register as read has no entry for ${vertex.id}"))
    tx.update(r.pointer, Some(r.revision), None, KeyValueUpdate.KeyRevision(key(vertex), revision) :: Nil,
      Delete(key(vertex)) :: Nil)
