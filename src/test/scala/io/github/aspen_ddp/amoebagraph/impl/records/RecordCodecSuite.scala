package io.github.aspen_ddp.amoebagraph.impl.records

import com.google.protobuf.ByteString
import io.github.aspen_ddp.amoebagraph.{GraphId, IndexedElement}
import io.github.aspen_ddp.amoebagraph.impl.index.{HeldEntry, IndexKeys}
import io.github.aspen_ddp.amoebagraph.impl.Limits
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, KeyValueObjectPointer, ObjectId}
import io.github.aspen_ddp.aspen.common.pool.PoolId
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.nio.ByteBuffer
import java.util.UUID

class RecordCodecSuite extends AnyFunSuite with Matchers:

  private def sp(x: Int): Array[Byte] = ByteBuffer.allocate(4).putInt(x).array()
  private def dptr(): DataObjectPointer = DataObjectPointer(ObjectId(UUID.randomUUID()), PoolId(UUID.randomUUID()), sp(7))
  private def kvptr(): KeyValueObjectPointer =
    KeyValueObjectPointer(ObjectId(UUID.randomUUID()), PoolId(UUID.randomUUID()), sp(9))
  private def gid(s: String): GraphId = GraphId(ByteString.copyFromUtf8(s))

  private val inline = StoredValue.Inline(ByteString.copyFromUtf8("hello"))
  private def large = StoredValue.Large(dptr(), 123456)
  private def embedded = PropertySet.Embedded(Map("b" -> inline, "a" -> large, "c" -> StoredValue.Inline(ByteString.EMPTY)))

  private def edgeCopy(other: DataObjectPointer, props: PropertySet) =
    EdgeCopy(gid("e1"), "knows", other, gid("v2"), props, UUID.randomUUID())

  private def vertexForms: Seq[VertexRecord] =
    val self = dptr()
    val loop = edgeCopy(self, embedded)
    val props = Seq(embedded, PropertySet.Tree(kvptr()))
    val edges = Seq(
      EdgeSet.Embedded(Vector(loop, edgeCopy(dptr(), PropertySet.Tree(kvptr()))), Vector(loop)),
      EdgeSet.Overflow(Some(dptr()), None))
    for p <- props; e <- edges yield VertexRecord(gid("v1"), "person", p, e, UUID.randomUUID())

  test("vertex round-trips in all four forms with encodedSize matching"):
    vertexForms.size shouldBe 4
    for v <- vertexForms do
      val bytes = RecordCodec.encode(v)
      RecordCodec.decodeVertex(bytes) shouldBe v
      RecordCodec.encodedSize(v) shouldBe bytes.length

  test("index and label entries round-trip with their tokens"):
    val p = dptr()
    val t = UUID.randomUUID()
    RecordCodec.decodeIndexEntry(RecordCodec.encode(IndexEntry.Live(p, t))) shouldBe IndexEntry.Live(p, t)
    RecordCodec.decodeIndexEntry(RecordCodec.encode(IndexEntry.Removed(t))) shouldBe IndexEntry.Removed(t)
    RecordCodec.decodeLabelEntry(RecordCodec.encode(LabelEntry(p, t))) shouldBe LabelEntry(p, t)
    RecordCodec.encode(IndexEntry.Live(p, t)).length should be <= Limits.IndexValueAllowance
    RecordCodec.encode(LabelEntry(p, t)).length should be <= Limits.IndexValueAllowance

  test("EdgeIndexEntry round-trips"):
    val e = EdgeIndexEntry(gid("e1"), gid("out"), dptr(), gid("in"), dptr(), UUID.randomUUID())
    RecordCodec.decodeEdgeIndexEntry(RecordCodec.encode(e)) shouldBe e

  test("HeldEntry.of gives the id, token and pointers of a vertex or an edge entry"):
    val p = dptr()
    val q = dptr()
    val t = UUID.randomUUID()
    val id = gid("v1")
    val labelKey = IndexKeys.entryKey(ByteString.copyFromUtf8("value"), id)
    HeldEntry.of(IndexedElement.Vertex, false, labelKey, RecordCodec.encode(LabelEntry(p, t))) shouldBe
      HeldEntry(id, t, Vector(p))
    HeldEntry.of(IndexedElement.Vertex, true, IndexKeys.uniqueKey(ByteString.copyFromUtf8("value")),
      RecordCodec.encode(UniqueEntry(id, p, t))) shouldBe HeldEntry(id, t, Vector(p))
    val edge = EdgeIndexEntry(gid("e1"), gid("out"), p, gid("in"), q, t)
    for unique <- Seq(false, true) do
      HeldEntry.of(IndexedElement.Edge, unique, IndexKeys.uniqueKey(ByteString.copyFromUtf8("value")),
        RecordCodec.encode(edge)) shouldBe HeldEntry(gid("e1"), t, Vector(p, q))

  test("overflow edges with no heads round-trip"):
    val v = VertexRecord(gid("v"), "", PropertySet.Embedded(Map.empty), EdgeSet.Overflow(None, None), UUID.randomUUID())
    RecordCodec.decodeVertex(RecordCodec.encode(v)) shouldBe v

  test("overflow node round-trips with and without next"):
    val edges = Vector(edgeCopy(dptr(), embedded), edgeCopy(dptr(), PropertySet.Tree(kvptr())))
    for n <- Seq(OverflowNode(edges, None), OverflowNode(edges, Some(dptr())), OverflowNode(Vector.empty, None)) do
      val bytes = RecordCodec.encode(n)
      RecordCodec.decodeOverflowNode(bytes) shouldBe n
      RecordCodec.encodedSize(n) shouldBe bytes.length

  test("values and entries round-trip"):
    for v <- Seq(inline, large, StoredValue.Inline(ByteString.EMPTY)) do
      val bytes = RecordCodec.encodeValue(v)
      RecordCodec.decodeValue(bytes) shouldBe v
      RecordCodec.encodedSize(v) shouldBe bytes.length
    val entries = Map("x" -> inline, "y" -> large)
    val bytes = RecordCodec.encode(entries)
    RecordCodec.decodeEntries(bytes) shouldBe entries
    RecordCodec.encodedSize(entries) shouldBe bytes.length

  test("equal records give equal bytes regardless of map order"):
    val m1 = Map("a" -> inline, "b" -> inline, "c" -> inline, "d" -> inline)
    val m2 = m1.toSeq.reverse.foldLeft(Map.empty[String, StoredValue])(_ + _)
    RecordCodec.encode(m1) shouldBe RecordCodec.encode(m2)

  test("NewPointerReserve covers encoded data and key-value pointers"):
    // This Aspen has no Replication/StorePointer in a pointer: the store pointer is one opaque byte array, which the
    // file-system store makes a 4 byte big-endian segment index (as Aspen's own tests build pointers). Also try a
    // store pointer 16 times that size to show the reserve has headroom.
    for size <- Seq(4, 64) do
      val sp = Array.fill[Byte](size)(0x7f)
      val d = DataObjectPointer(ObjectId(UUID.randomUUID()), PoolId(UUID.randomUUID()), sp)
      val k = KeyValueObjectPointer(ObjectId(UUID.randomUUID()), PoolId(UUID.randomUUID()), sp)
      RecordCodec.NewPointerReserve should be >= d.toArray.length
      RecordCodec.NewPointerReserve should be >= k.toArray.length

  test("UniqueEntry round-trips"):
    val e = UniqueEntry(gid("v1"), dptr(), UUID.randomUUID())
    RecordCodec.decodeUniqueEntry(RecordCodec.encode(e)) shouldBe e

  test("BuildProgress round-trips, an empty last key distinct from none, no label host included"):
    val none = BuildProgress(false, None, None, 0)
    RecordCodec.decodeBuildProgress(RecordCodec.encode(none)) shouldBe none
    val emptyKey = BuildProgress(true, None, Some(ByteString.EMPTY), 5)
    RecordCodec.decodeBuildProgress(RecordCodec.encode(emptyKey)) shouldBe emptyKey
    val full = BuildProgress(true, Some(kvptr()), Some(ByteString.copyFromUtf8("k")), Long.MaxValue)
    RecordCodec.decodeBuildProgress(RecordCodec.encode(full)) shouldBe full
