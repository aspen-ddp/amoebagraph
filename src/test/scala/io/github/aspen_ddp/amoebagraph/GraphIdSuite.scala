package io.github.aspen_ddp.amoebagraph

import com.google.protobuf.ByteString
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.util.UUID

import TypedId.*

class GraphIdSuite extends AnyFunSuite with Matchers:
  test("every type round-trips"):
    val all = List(IntId(-7), LongId(Long.MaxValue), FloatId(1.5f), DoubleId(-2.25), StringId("é"), UuidId(UUID.randomUUID()))
    all.foreach(t => TypedId.decode(t.toGraphId) shouldBe Some(t))

  test("equal values give equal bytes and distinct types give distinct bytes"):
    IntId(1).toGraphId shouldBe IntId(1).toGraphId
    IntId(1).toGraphId should not be LongId(1).toGraphId

  test("negative zero and NaN normalise"):
    DoubleId(-0.0).toGraphId shouldBe DoubleId(0.0).toGraphId
    FloatId(-0.0f).toGraphId shouldBe FloatId(0.0f).toGraphId
    DoubleId(java.lang.Double.longBitsToDouble(0x7ff8000000000001L)).toGraphId shouldBe DoubleId(Double.NaN).toGraphId

  test("bytes that are not a TypedId decode to None"):
    TypedId.decode(GraphId(ByteString.copyFrom(Array[Byte](-1, -1, -1)))) shouldBe None

  test("empty bytes (unset oneof) decode to None"):
    TypedId.decode(GraphId(ByteString.EMPTY)) shouldBe None

  test("ordering is unsigned byte-wise"):
    val low = GraphId(ByteString.copyFrom(Array[Byte](1, 2)))
    val high = GraphId(ByteString.copyFrom(Array[Byte](-1)))
    summon[Ordering[GraphId]].compare(low, high) should be < 0
    summon[Ordering[GraphId]].compare(high, low) should be > 0
    summon[Ordering[GraphId]].compare(low, low) shouldBe 0
    low.size shouldBe 2
