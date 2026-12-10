package io.github.aspen_ddp.amoebagraph.impl.plan

import com.google.protobuf.ByteString
import io.github.aspen_ddp.amoebagraph.GraphId
import io.github.aspen_ddp.amoebagraph.impl.records.*
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, ObjectId}
import io.github.aspen_ddp.aspen.common.pool.PoolId
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.util.UUID
import scala.util.Random

class EdgeListPlannerSuite extends AnyFunSuite with Matchers:

  private def gid(s: String): GraphId = GraphId(ByteString.copyFromUtf8(s))
  private def ptr() = DataObjectPointer(ObjectId(UUID.randomUUID()), PoolId(UUID.randomUUID()), Array[Byte](0, 0, 0, 7))

  private def edge(id: String): EdgeCopy =
    EdgeCopy(gid(id), "knows", ptr(), gid("v2"), PropertySet.Embedded(Map()), UUID.randomUUID())

  private def vertex(out: Vector[EdgeCopy], in: Vector[EdgeCopy]) =
    VertexRecord(gid("v1"), "person", PropertySet.Embedded(Map()), EdgeSet.Embedded(out, in), UUID.randomUUID())

  /** Removes the copies of the ids */
  private def byIds(ids: Set[GraphId]): EdgeCopy => Boolean = c => ids.contains(c.edgeId)

  private val noChanges = EdgeChanges(Vector(), Vector(), _ => false, _ => false)
  private val base = vertex(Vector(), Vector())

  private def nodeSize(edges: Vector[EdgeCopy], hasNext: Boolean): Int =
    RecordCodec.encodedSize(OverflowNode(edges, if hasNext then Some(ReservedPointer.value) else None))

  private def checkNodes(nodes: Vector[Vector[EdgeCopy]], limit: Int, linksOn: Boolean = false): Unit =
    nodes.zipWithIndex.foreach: (n, i) =>
      nodeSize(n, i < nodes.size - 1 || linksOn) should be <= limit

  private def ids(es: Vector[EdgeCopy]) = es.map(_.edgeId)

  private val oneEdgeSize = nodeSize(Vector(edge("e000")), false)

  test("adds that keep the vertex within the limit stay embedded; the edge that exceeds it moves everything"):
    val limit = RecordCodec.encodedSize(base) + 10 * oneEdgeSize
    val first = (1 to 3).map(i => edge(f"o$i%03d")).toVector
    EdgeListPlanner.planEmbedded(base, Vector(), Vector(), noChanges.copy(addOut = first), limit) shouldBe
      EmbeddedPlan.StayEmbedded(first, Vector())

    val many = (1 to 20).map(i => edge(f"o$i%03d")).toVector
    val old = many.take(5)
    val in = Vector(edge("i1"))
    EdgeListPlanner.planEmbedded(base, old, in, noChanges.copy(addOut = many.drop(5)), limit) match
      case EmbeddedPlan.MoveToOverflow(out, inNodes) =>
        out.flatten.toSet shouldBe many.toSet
        out.size should be > 1
        inNodes shouldBe Vector(in)
        checkNodes(out, limit)
      case other => fail(s"expected MoveToOverflow, got $other")

  test("a self-loop lands in both directions"):
    val loop = edge("loop")
    EdgeListPlanner.planEmbedded(base, Vector(), Vector(), noChanges.copy(addOut = Vector(loop), addIn = Vector(loop)),
      100000) shouldBe EmbeddedPlan.StayEmbedded(Vector(loop), Vector(loop))
    EdgeListPlanner.planEmbedded(base, Vector(), Vector(), noChanges.copy(addOut = Vector(loop), addIn = Vector(loop)),
      RecordCodec.encodedSize(base) + 1) shouldBe EmbeddedPlan.MoveToOverflow(Vector(Vector(loop)), Vector(Vector(loop)))

  test("removals are applied before the size decision"):
    val es = (1 to 10).map(i => edge(f"o$i%03d")).toVector
    val limit = RecordCodec.encodedSize(base) + 5 * oneEdgeSize
    val removeOut = byIds(es.drop(2).map(_.edgeId).toSet)
    EdgeListPlanner.planEmbedded(base, es, Vector(), noChanges.copy(removeOut = removeOut), limit) shouldBe
      EmbeddedPlan.StayEmbedded(es.take(2), Vector())

  test("a removal chooses copies, not ids: of two copies with one id, one may stay"):
    val other = ptr()
    val old = edge("e1").copy(other = other)
    val renewed = edge("e1")
    val limit = RecordCodec.encodedSize(base) + 5 * oneEdgeSize
    EdgeListPlanner.planEmbedded(base, Vector(old, renewed), Vector(), noChanges.copy(removeOut = _ eq renewed),
      limit) shouldBe EmbeddedPlan.StayEmbedded(Vector(old), Vector())

  test("MoveToOverflow applies removals as well as adds"):
    val es = (1 to 30).map(i => edge(f"o$i%03d")).toVector
    val limit = RecordCodec.encodedSize(base) + 5 * oneEdgeSize
    EdgeListPlanner.planEmbedded(base, es, Vector(), noChanges.copy(removeOut = byIds(Set(gid("o001")))), limit) match
      case EmbeddedPlan.MoveToOverflow(out, _) => out.flatten shouldBe es.drop(1)
      case other => fail(s"expected MoveToOverflow, got $other")

  test("planHeadInsert with no head pushes new heads holding all adds"):
    val adds = (1 to 3).map(i => edge(f"o$i%03d")).toVector
    EdgeListPlanner.planHeadInsert(None, adds, 100000) shouldBe ListPlan.PushHeads(Vector(), Vector(adds))
    EdgeListPlanner.planHeadInsert(None, Vector(), 100000) shouldBe ListPlan.Unchanged

  test("planHeadInsert rewrites the head when there is room"):
    val head = OverflowNode(Vector(edge("a")), Some(ptr()))
    val adds = Vector(edge("b"))
    EdgeListPlanner.planHeadInsert(Some(head), adds, 100000) shouldBe ListPlan.RewriteHead(head.edges ++ adds)

  test("planHeadInsert spreads adds over several new heads when the head is full"):
    val head = OverflowNode(Vector(edge("a")), None)
    val limit = 5 * oneEdgeSize
    val adds = (1 to 20).map(i => edge(f"o$i%03d")).toVector
    EdgeListPlanner.planHeadInsert(Some(head), adds, limit) match
      case ListPlan.PushHeads(old, heads) =>
        old shouldBe head.edges
        heads.flatten shouldBe adds
        heads.size should be > 1
        checkNodes(heads, limit, linksOn = true)
      case other => fail(s"expected PushHeads, got $other")

  test("planListChange removals unlink an emptied middle node through its predecessor, and keep an emptied head"):
    val nodes = Vector(
      OverflowNode(Vector(edge("h1")), Some(ptr())),
      OverflowNode(Vector(edge("m1")), Some(ptr())),
      OverflowNode(Vector(edge("m2")), Some(ptr())),
      OverflowNode(Vector(edge("t1"), edge("t2")), None))
    def remove(ids: String*) =
      EdgeListPlanner.planListChange(nodes, _ => None, byIds(ids.map(gid).toSet), Vector(), 100000)
    remove("m1") shouldBe ListChange(Map(0 -> NodeRewrite(nodes(0).edges, Vector())), Vector(), Set(1))
    // Consecutive emptied nodes are skipped by one rewrite of the node before them, which loses its own copy too
    remove("h1", "m1", "m2") shouldBe ListChange(Map(0 -> NodeRewrite(Vector(), Vector())), Vector(), Set(1, 2))
    remove("t1") shouldBe ListChange(Map(3 -> NodeRewrite(Vector(nodes(3).edges(1)), Vector())), Vector())
    remove("zzz") shouldBe ListChange(Map(), Vector())
    // Every edge removed from a list read to its end: the whole list goes, head included
    remove("h1", "m1", "m2", "t1", "t2") shouldBe ListChange(Map(), Vector(), Set(1, 2, 3), emptied = true)
    // Not read to its end: the emptied head stays
    EdgeListPlanner.planListChange(nodes.take(2), _ => None, byIds(Set(gid("h1"), gid("m1"))), Vector(),
      100000) shouldBe
      ListChange(Map(0 -> NodeRewrite(Vector(), Vector())), Vector(), Set(1))
    // An add goes into the emptied head
    val add = edge("new")
    EdgeListPlanner.planListChange(nodes, _ => None, byIds(Set(gid("h1"), gid("m1"), gid("m2"), gid("t1"), gid("t2"))),
      Vector(add), 100000) shouldBe ListChange(Map(0 -> NodeRewrite(Vector(add), Vector())), Vector(), Set(1, 2, 3))

  test("without unlinking, an emptied non-head node is rewritten empty"):
    val nodes = Vector(
      OverflowNode(Vector(edge("a")), Some(ptr())),
      OverflowNode(Vector(edge("b")), Some(ptr())),
      OverflowNode(Vector(edge("c")), None))
    val change =
      EdgeListPlanner.planListChange(nodes, _ => None, byIds(Set(gid("b"))), Vector(), 100000, unlink = false)
    change.unlinked shouldBe empty
    change.rewrites shouldBe Map(1 -> NodeRewrite(Vector(), Vector()))

  test("an already empty non-head node is unlinked by a later change"):
    val nodes = Vector(
      OverflowNode(Vector(edge("a")), Some(ptr())),
      OverflowNode(Vector(), Some(ptr())),
      OverflowNode(Vector(edge("c")), None))
    val change = EdgeListPlanner.planListChange(nodes, _ => None, _ => false, Vector(edge("d")), 100000)
    change.unlinked shouldBe Set(1)
    change.rewrites.keySet should contain(0)

  test("randomized adds and removes keep the list equal to the model with every node within the limit"):
    val rnd = Random(42)
    val limit = 6 * oneEdgeSize
    for _ <- 1 to 2000 do
      var nextId = 0
      def fresh() =
        nextId += 1
        edge(f"n$nextId%04d")
      var nodes: Vector[OverflowNode] = Vector()
      for _ <- 1 to rnd.nextInt(8) do
        val all = nodes.flatMap(_.edges).map(_.edgeId)
        val remove = all.filter(_ => rnd.nextInt(3) == 0).toSet
        val adds = Vector.fill(rnd.nextInt(5))(fresh())
        // Applied as the commit applies it, the list read whole
        val change = EdgeListPlanner.planListChange(nodes, _ => None, byIds(remove), adds, limit)
        if change.emptied then
          nodes = Vector()
        else
          val kept = nodes.indices.filterNot(change.unlinked.contains).flatMap: i =>
            change.rewrites.get(i).fold(Vector(nodes(i)))(r => (r.edges +: r.inserted).map(OverflowNode(_, Some(ptr()))))
          nodes = change.newHeads.map(OverflowNode(_, Some(ptr()))) ++ kept
        nodes.flatMap(_.edges).map(_.edgeId).toSet shouldBe (all.toSet -- remove) ++ adds.map(_.edgeId)
        nodes.foreach(n => RecordCodec.encodedSize(n) should be <= limit)
        nodes.drop(1).foreach(_.edges should not be empty)

  private def grown(c: EdgeCopy, size: Int): EdgeCopy =
    val value = StoredValue.Inline(ByteString.copyFrom(new Array[Byte](size)))
    c.copy(properties = PropertySet.Embedded(Map("p" -> value)))

  test("planListChange rewrites only the nodes holding rewritten copies, and merges adds into a rewritten head"):
    val nodes = Vector(
      OverflowNode(Vector(edge("h1"), edge("h2")), Some(ptr())),
      OverflowNode(Vector(edge("m1")), Some(ptr())),
      OverflowNode(Vector(edge("t1")), None))
    val changed = Set(gid("h2"), gid("t1"))
    def rewrite(c: EdgeCopy) = if changed.contains(c.edgeId) then grown(c, 8) else c
    def rewritten(c: EdgeCopy) = Option.when(changed.contains(c.edgeId))(rewrite(c))
    val add = edge("new")
    EdgeListPlanner.planListChange(nodes, rewritten, _ => false, Vector(add), 100000) shouldBe ListChange(
      Map(0 -> NodeRewrite(nodes(0).edges.map(rewrite) :+ add, Vector()),
        2 -> NodeRewrite(nodes(2).edges.map(rewrite), Vector())),
      Vector())
    EdgeListPlanner.planListChange(nodes, _ => None, _ => false, Vector(), 100000) shouldBe ListChange(Map(), Vector())
    // A copy rewritten to the state it had still rewrites its node
    EdgeListPlanner.planListChange(nodes, c => Option.when(c.edgeId == gid("m1"))(c), _ => false, Vector(),
      100000) shouldBe
      ListChange(Map(1 -> NodeRewrite(nodes(1).edges, Vector())), Vector())

  test("planListChange pushes new heads when the head is full, and splits a node its rewrite overfills"):
    val limit = 6 * oneEdgeSize
    val full = (1 to 5).map(i => edge(f"f$i%03d")).toVector
    val nodes = Vector(OverflowNode(full, Some(ptr())), OverflowNode(Vector(edge("t1")), None))
    val adds = (1 to 3).map(i => edge(f"a$i%03d")).toVector
    val pushed = EdgeListPlanner.planListChange(nodes, _ => None, _ => false, adds, limit)
    pushed.rewrites shouldBe Map()
    pushed.newHeads.flatten shouldBe adds
    // Growing one copy of the full head overfills it: it keeps what fits and the rest goes into a node after it
    def rewrite(c: EdgeCopy) = if c.edgeId == gid("f002") then grown(c, 2 * oneEdgeSize) else c
    val split = EdgeListPlanner.planListChange(nodes, c => Option.when(c.edgeId == gid("f002"))(rewrite(c)), _ => false,
      Vector(), limit)
    split.newHeads shouldBe Vector()
    split.rewrites.keySet shouldBe Set(0)
    val r = split.rewrites(0)
    r.inserted should not be empty
    (r.edges +: r.inserted).flatten shouldBe full.map(rewrite)
    checkNodes(r.edges +: r.inserted, limit, linksOn = true)
