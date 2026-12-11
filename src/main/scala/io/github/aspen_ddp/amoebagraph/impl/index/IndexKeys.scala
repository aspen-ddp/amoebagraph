package io.github.aspen_ddp.amoebagraph.impl.index

import com.google.protobuf.ByteString
import io.github.aspen_ddp.amoebagraph.{Bound, GraphId}
import io.github.aspen_ddp.amoebagraph.error.IndexedValueTooLarge
import io.github.aspen_ddp.amoebagraph.impl.ObjectReads
import io.github.aspen_ddp.amoebagraph.impl.records.StoredValue
import io.github.aspen_ddp.aspen.common.objects.Key

import java.io.ByteArrayOutputStream

/** The keys of property index trees, and the rule of which values an index holds.
  *
  * A non-unique index has one entry per vertex and value, keyed `escape(value) ++ 00 00 ++ id`. `escape` turns each
  * 0x00 byte into 0x00 0xFF, so the terminator 0x00 0x00 never occurs inside an escaped value and sorts below every
  * continuation of it: under unsigned byte order the keys are ordered by value, then by id, and no value's entries are
  * a prefix range of another's. A unique index has one entry per value, keyed by the raw value.
  */
object IndexKeys:
  private def escape(value: ByteString): Array[Byte] =
    val out = ByteArrayOutputStream(value.size + 2)
    value.toByteArray.foreach: b =>
      out.write(b)
      if b == 0 then out.write(0xFF)
    out.toByteArray

  private val Terminator: Array[Byte] = Array(0, 0)
  private val AfterTerminator: Array[Byte] = Array(0, 1)
  private val Zero: Array[Byte] = Array(0)

  private def join(parts: Array[Byte]*): Key = Key(parts.flatten.toArray)

  /** The value an index holds for a stored value. A large value, or one over `limit` (`indexedValueLimit`), is never
    * in an index, so it counts as no value: a commit deletes no entry for it, and a lookup does not find it
    */
  def indexable(stored: StoredValue, limit: Int): Option[ByteString] = stored match
    case StoredValue.Inline(bytes) if bytes.size <= limit => Some(bytes)
    case _ => None

  /** Refuses a new value of `key` that an index of `label` (Building or Ready) would enter, over `limit`
    * (`indexedValueLimit`): a commit fails `IndexedValueTooLarge` on it, and no retry commits it
    */
  def checkIndexed(label: String, key: String, value: ByteString, limit: Int): Unit =
    if value.size > limit then throw IndexedValueTooLarge(label, key, value.size, limit)

  /** The key of a non-unique index entry */
  def entryKey(value: ByteString, id: GraphId): Key =
    join(escape(value), Terminator, ObjectReads.idKey(id).bytes)

  /** The key of a unique index entry */
  def uniqueKey(value: ByteString): Key = Key(value.toByteArray)

  /** The id of the vertex a non-unique index key is of: the bytes after the first unescaped terminator */
  def idOf(entryKey: Key): GraphId =
    val b = entryKey.bytes
    var i = 0
    // An escaped 0x00 is followed by 0xFF, the terminator by 0x00
    while !(b(i) == 0 && b(i + 1) == 0) do
      i += (if b(i) == 0 then 2 else 1)
    ObjectReads.keyId(Key(java.util.Arrays.copyOfRange(b, i + 2, b.length)))

  /** The first key at or after which a lookup starting at `from` starts */
  def lowerKey(from: Bound, unique: Boolean): Key =
    if unique then
      if from.inclusive then uniqueKey(from.value) else join(from.value.toByteArray, Zero)
    else
      join(escape(from.value), if from.inclusive then Terminator else AfterTerminator)

  /** The key strictly before which a lookup up to `to` stops */
  def upperKey(to: Bound, unique: Boolean): Key =
    if unique then
      if to.inclusive then join(to.value.toByteArray, Zero) else uniqueKey(to.value)
    else
      join(escape(to.value), if to.inclusive then AfterTerminator else Terminator)

  /** The key range, from at or after the first to strictly before the second, of an exact lookup of `value` */
  def exact(value: ByteString, unique: Boolean): (Key, Key) =
    (lowerKey(Bound(value, true), unique), upperKey(Bound(value, true), unique))
