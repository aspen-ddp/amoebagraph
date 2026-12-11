package io.github.aspen_ddp.amoebagraph.impl.commit

import com.google.protobuf.ByteString
import io.github.aspen_ddp.amoebagraph.{Edge, GraphId}
import io.github.aspen_ddp.amoebagraph.impl.{ReadIndexEntry, ReadVertex}
import io.github.aspen_ddp.amoebagraph.impl.records.{EdgeCopy, EdgeSet, IndexEntry, PropertySet, VertexRecord}
import io.github.aspen_ddp.aspen.client.DataObjectState
import io.github.aspen_ddp.aspen.common.{DataBuffer, HLCTimestamp}
import io.github.aspen_ddp.aspen.common.ida.Replication
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, ObjectId, ObjectRefcount, ObjectRevision}
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.common.transaction.TransactionId
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.util.UUID

/** The objects the inline removal of a vertex touches, as the planner counts them (`AttemptPlanner.removalSize`) */
class RemovalSizeSuite extends AnyFunSuite with Matchers:

  private val pool = PoolId(UUID.randomUUID())
  private def pointer() = DataObjectPointer(ObjectId(UUID.randomUUID()), pool, Array[Byte]())
  private def id(s: String) = GraphId(ByteString.copyFromUtf8(s))
  private def revision() = ObjectRevision(TransactionId(UUID.randomUUID()))
  private val token = UUID.randomUUID()
  private val none = OwnedObjects(None, Vector())

  private def copy(edge: String, other: String) =
    EdgeCopy(id(edge), "e", pointer(), id(other), PropertySet.Embedded(Map()), token)

  /** Vertex v with an edge out to n, an edge in from m, and a self-loop */
  private val v = id("v")
  private val out = Vector(copy("vn", "n"), copy("loop", "v"))
  private val in = Vector(copy("mv", "m"), copy("loop", "v"))
  private val removal =
    val p = pointer()
    val state = new DataObjectState(p, revision(), ObjectRefcount(0, 1), HLCTimestamp(0), HLCTimestamp(0),
      Replication(3, 2), 0, DataBuffer(Array[Byte]()))
    val record = VertexRecord(v, "v", PropertySet.Embedded(Map()), EdgeSet.Embedded(out, in), token)
    VertexRemoval(ReadVertex(p, state, record), ReadIndexEntry(IndexEntry.Live(p, token), revision()), Vector(), out,
      in, none)

  private def edgeRemoval(name: String, outId: GraphId, inId: GraphId) =
    id(name) -> EdgeRemoval(Edge(id(name), "e", outId, inId), ReadIndexEntry(IndexEntry.Removed(token), revision()),
      none, copy(name, "x"))

  private val edges = Map(edgeRemoval("vn", v, id("n")), edgeRemoval("mv", id("m"), v), edgeRemoval("loop", v, v))

  test("without index entries: the vertex, its two index entries, and per edge two index entries and the neighbour"):
    // 1 + 2, then vn and mv 3 each, the self-loop 2
    AttemptPlanner.removalSize(removal, edges, _ => 0) shouldBe 11

  test("each edge index entry of a removed edge counts as one more object"):
    val entries = Map(id("vn") -> 2, id("loop") -> 1)
    AttemptPlanner.removalSize(removal, edges, e => entries.getOrElse(e, 0)) shouldBe 14
