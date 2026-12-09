package io.github.aspen_ddp.amoebagraph.impl.plan

import com.google.protobuf.ByteString
import io.github.aspen_ddp.amoebagraph.DatabaseConfig
import io.github.aspen_ddp.amoebagraph.error.{PropertyKeyTooLarge, PropertyValueTooLarge}
import io.github.aspen_ddp.amoebagraph.impl.Limits
import io.github.aspen_ddp.amoebagraph.impl.records.{RecordCodec, StoredValue}
import io.github.aspen_ddp.aspen.client.PoolObjectAllocatorId
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, ObjectId}
import io.github.aspen_ddp.aspen.common.pool.PoolId
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.util.UUID
import scala.util.Random

class PropertyPlannerSuite extends AnyFunSuite with Matchers:

  private val defaultLimits =
    val cfg = DatabaseConfig(PoolObjectAllocatorId(PoolId(UUID.randomUUID())), PoolObjectAllocatorId(PoolId(UUID.randomUUID())))
    Limits.from(cfg, None, None).toOption.get

  private def plan(current: Map[String, StoredValue], inTree: Boolean, changes: Map[String, Option[ByteString]],
                   embeddedLimit: Int) =
    PropertyPlanner.plan(current, inTree, changes, embeddedLimit, defaultLimits)

  private def ptr() = DataObjectPointer(ObjectId(UUID.randomUUID()), PoolId(UUID.randomUUID()), Array[Byte](0, 0, 0, 7))
  private def large(p: DataObjectPointer) = StoredValue.Large(p, 1024 * 1024)

  private val k = "k"
  private def bytes(n: Int) = ByteString.copyFrom(Array.fill(n)(1.toByte))

  test("value at the embedded value limit stays inline, one byte over goes large"):
    plan(Map(), false, Map(k -> Some(bytes(64 * 1024))), 128 * 1024).toOption.get.entries(k) shouldBe a [ValueDecision.Inline]
    plan(Map(), false, Map(k -> Some(bytes(64 * 1024 + 1))), 128 * 1024).toOption.get.entries(k) shouldBe a [ValueDecision.NewLarge]

  test("value over the absolute limit is refused"):
    plan(Map(), false, Map(k -> Some(bytes(10 * 1024 * 1024 + 1))), 128 * 1024).left.toOption.get shouldBe a [PropertyValueTooLarge]
    plan(Map(), false, Map(k -> Some(bytes(10 * 1024 * 1024))), 128 * 1024).isRight shouldBe true

  test("key at 16 KiB accepted, one byte over refused"):
    plan(Map(), false, Map("a" * (16 * 1024) -> Some(bytes(1))), 128 * 1024).isRight shouldBe true
    plan(Map(), false, Map("a" * (16 * 1024 + 1) -> Some(bytes(1))), 128 * 1024).left.toOption.get shouldBe a [PropertyKeyTooLarge]

  test("key limit counts UTF-8 bytes"):
    // 8193 two-byte characters = 16386 bytes
    plan(Map(), false, Map("é" * 8193 -> Some(bytes(1))), 128 * 1024).left.toOption.get shouldBe a [PropertyKeyTooLarge]

  test("embedded set over the embedded limit moves to a tree"):
    val p = plan(Map(), false, (1 to 3).map(i => s"k$i" -> Some(bytes(60 * 1024))).toMap, 128 * 1024).toOption.get
    p.toTree shouldBe true

  test("embedded set within the embedded limit stays embedded"):
    val p = plan(Map(), false, (1 to 2).map(i => s"k$i" -> Some(bytes(60 * 1024))).toMap, 128 * 1024).toOption.get
    p.toTree shouldBe false

  test("edge limit 32 KiB: one 40 KiB value stays inline but the set moves to a tree"):
    val p = plan(Map(), false, Map(k -> Some(bytes(40 * 1024))), 32 * 1024).toOption.get
    (p.toTree, p.entries(k).isInstanceOf[ValueDecision.Inline]) shouldBe (true, true)

  test("once in a tree, stays in a tree even when small"):
    plan(Map(), true, Map(k -> Some(bytes(1))), 128 * 1024).toOption.get.toTree shouldBe true

  test("overwriting or removing a large value frees its object"):
    val p1 = ptr()
    plan(Map(k -> large(p1)), false, Map(k -> None), 128 * 1024).toOption.get.freedLarge shouldBe List(p1)
    plan(Map(k -> large(p1)), false, Map(k -> Some(bytes(1))), 128 * 1024).toOption.get.freedLarge shouldBe List(p1)

  test("unchanged entries are kept and removed keys are absent"):
    val v = StoredValue.Inline(bytes(3))
    val p = plan(Map("a" -> v, "b" -> v), false, Map("b" -> None, "c" -> Some(bytes(2))), 128 * 1024).toOption.get
    p.entries.keySet shouldBe Set("a", "c")
    p.entries("a") shouldBe ValueDecision.Keep(v)
    p.freedLarge shouldBe Nil

  test("removing a present key is listed in removed, removing an absent key is not"):
    val v = StoredValue.Inline(bytes(3))
    val p = plan(Map("a" -> v), true, Map("a" -> None, "b" -> None, "c" -> Some(bytes(1))), 128 * 1024).toOption.get
    p.removed shouldBe Set("a")

  test("randomized: embedded result always encodes within the embedded limit"):
    val rnd = Random(42)
    for _ <- 1 to 2000 do
      val limit = Seq(32 * 1024, 128 * 1024)(rnd.nextInt(2))
      val current = (0 until rnd.nextInt(4)).map { i =>
        s"c$i" -> (if rnd.nextBoolean() then StoredValue.Inline(bytes(rnd.nextInt(20000))) else large(ptr()))
      }.toMap
      val changes = (0 until rnd.nextInt(5)).map { i =>
        val key = if rnd.nextBoolean() then s"c$i" else s"n$i"
        key -> (if rnd.nextInt(4) == 0 then None else Some(bytes(rnd.nextInt(90000))))
      }.toMap
      val p = plan(current, false, changes, limit).toOption.get
      if !p.toTree then
        val stored = p.entries.map:
          case (key, ValueDecision.Keep(v)) => key -> v
          case (key, ValueDecision.Inline(b)) => key -> StoredValue.Inline(b)
          case (key, ValueDecision.NewLarge(b)) =>
            val id = ObjectId(UUID.randomUUID())
            val pool = PoolId(UUID.randomUUID())
            val base = DataObjectPointer(id, pool, Array.emptyByteArray).toArray.length
            key -> StoredValue.Large(
              DataObjectPointer(id, pool, Array.fill[Byte](RecordCodec.NewPointerReserve - base)(0x7f)), b.size)
        RecordCodec.encodedSize(stored) should be <= limit
