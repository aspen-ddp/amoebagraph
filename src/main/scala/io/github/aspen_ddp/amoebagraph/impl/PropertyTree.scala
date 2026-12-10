package io.github.aspen_ddp.amoebagraph.impl

import io.github.aspen_ddp.amoebagraph.impl.records.{RecordCodec, StoredValue}
import io.github.aspen_ddp.aspen.client.{AspenClient, ObjectAllocator, Transaction}
import io.github.aspen_ddp.aspen.client.tkvl.{DataObjectTKVL, TreeKind}
import io.github.aspen_ddp.aspen.common.objects.{Key, KeyValueObjectPointer, LexicalKeyOrdering, Value}

import java.nio.charset.StandardCharsets
import scala.concurrent.Future

/** A property set moved out of its owner: a DataObject TKVL, lexically ordered on the property key, whose root is
  * under `Indexes.RootKey` of a small KeyValue host object. Each value is an encoded StoredValue.
  */
object PropertyTree:

  def key(property: String): Key = Key(property.getBytes(StandardCharsets.UTF_8))

  def property(key: Key): String = String(key.bytes, StandardCharsets.UTF_8)

  def value(v: StoredValue): Value = Value(RecordCodec.encodeValue(v))

  def storedValue(v: Value): StoredValue = RecordCodec.decodeValue(v.bytes)

  def open(client: AspenClient, host: KeyValueObjectPointer): Future[DataObjectTKVL] =
    DataObjectTKVL.open(client, new PropertyTreeRootManager(client, host))

  /** Allocates the host of a new tree holding `entries`, the host and its nodes from `allocator`, so the host is
    * written once in the transaction. The caller stores the host's pointer in the same transaction.
    *
    * Entries too many for one node of `nodeSize` are divided among a list of nodes (`Indexes.newTreeHost`).
    */
  def newHost(client: AspenClient, allocator: ObjectAllocator, nodeSize: Int, entries: Map[String, StoredValue])
             (using Transaction): Future[KeyValueObjectPointer] =
    Indexes.newTreeHost(client, allocator, nodeSize, TreeKind.DataObjects, LexicalKeyOrdering,
      entries.map((k, v) => key(k) -> value(v)), host => new PropertyTreeRootManager(client, host))
