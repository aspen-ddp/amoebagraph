package io.github.aspen_ddp.amoebagraph.impl.index

import com.google.protobuf.ByteString
import io.github.aspen_ddp.amoebagraph.{Bound, GraphId}
import io.github.aspen_ddp.aspen.common.objects.Key
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

class IndexKeysSuite extends AnyFunSuite with Matchers:
  private def bs(s: String): ByteString = ByteString.copyFromUtf8(s)
  private def gid(s: String): GraphId = GraphId(bs(s))
  private def cmp(a: Key, b: Key): Int = java.util.Arrays.compareUnsigned(a.bytes, b.bytes)
  private def lt(a: Key, b: Key): Boolean = cmp(a, b) < 0

  // In value order
  private val values = List("", "a", "a\u0000", "a\u0000\u0000", "a\u0001", "ab", "b").map(bs)
  private val ids = List("x", "y").map(gid)

  /** Whether `key` is in the range from at or after `lo` to strictly before `hi` */
  private def within(range: (Key, Key), key: Key): Boolean = !lt(key, range._1) && lt(key, range._2)

  test("non-unique keys sort by value, then by id"):
    val keys = for v <- values; id <- ids yield entry(v, id)
    keys.sortWith(lt) shouldBe keys

  private def entry(v: ByteString, id: GraphId): Key = IndexKeys.entryKey(v, id)

  test("idOf recovers the id of every key"):
    for v <- values; id <- ids do IndexKeys.idOf(entry(v, id)) shouldBe id

  test("idOf recovers an id holding zero bytes"):
    val id = GraphId(ByteString.copyFrom(Array[Byte](0, 0, 1, 0)))
    IndexKeys.idOf(entry(bs("a\u0000b"), id)) shouldBe id

  test("an exact lookup holds the value's entries only"):
    val range = IndexKeys.exact(bs("a"), unique = false)
    for id <- ids do within(range, entry(bs("a"), id)) shouldBe true
    for v <- values.filterNot(_ == bs("a")); id <- ids do within(range, entry(v, id)) shouldBe false

  test("non-unique bounds: an exclusive lower bound skips the value's entries only"):
    val lower = IndexKeys.lowerKey(Bound(bs("a"), false), unique = false)
    for id <- ids do lt(entry(bs("a"), id), lower) shouldBe true
    for id <- ids do lt(entry(bs("a\u0000"), id), lower) shouldBe false
    val inclusive = IndexKeys.lowerKey(Bound(bs("a"), true), unique = false)
    for id <- ids do lt(entry(bs("a"), id), inclusive) shouldBe false
    lt(entry(bs(""), ids.head), inclusive) shouldBe true

  test("non-unique bounds: an inclusive upper bound holds the value's entries, not the next value's"):
    val upper = IndexKeys.upperKey(Bound(bs("b"), true), unique = false)
    for id <- ids do lt(entry(bs("b"), id), upper) shouldBe true
    for id <- ids do lt(entry(bs("b\u0000"), id), upper) shouldBe false
    val exclusive = IndexKeys.upperKey(Bound(bs("b"), false), unique = false)
    for id <- ids do lt(entry(bs("b"), id), exclusive) shouldBe false
    for id <- ids do lt(entry(bs("a"), id), exclusive) shouldBe true

  test("unique bounds over the raw values"):
    def k(s: String) = IndexKeys.uniqueKey(bs(s))
    val exLower = IndexKeys.lowerKey(Bound(bs("a"), false), unique = true)
    lt(k("a"), exLower) shouldBe true
    lt(k("a\u0000"), exLower) shouldBe false
    val inLower = IndexKeys.lowerKey(Bound(bs("a"), true), unique = true)
    lt(k("a"), inLower) shouldBe false
    lt(k(""), inLower) shouldBe true
    val inUpper = IndexKeys.upperKey(Bound(bs("b"), true), unique = true)
    lt(k("b"), inUpper) shouldBe true
    lt(k("b\u0000"), inUpper) shouldBe false
    val exUpper = IndexKeys.upperKey(Bound(bs("b"), false), unique = true)
    lt(k("b"), exUpper) shouldBe false
    lt(k("ab"), exUpper) shouldBe true

  test("unique exact lookup holds the one key"):
    val range = IndexKeys.exact(bs("a"), unique = true)
    within(range, IndexKeys.uniqueKey(bs("a"))) shouldBe true
    for v <- values.filterNot(_ == bs("a")) do within(range, IndexKeys.uniqueKey(v)) shouldBe false
