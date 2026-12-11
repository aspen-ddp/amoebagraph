package io.github.aspen_ddp.amoebagraph

import io.github.aspen_ddp.amoebagraph.impl.Limits
import com.google.protobuf.ByteString
import io.github.aspen_ddp.amoebagraph.impl.IndexKind
import io.github.aspen_ddp.aspen.client.InvalidObject

import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.{ExecutionContext, Future}
import scala.util.chaining.*

/** Walks of the vertex and edge indexes and of label trees, from a database and inside a transaction.
  *
  * Index tree nodes are 1 KiB, so that a few hundred entries span many nodes of each tree.
  */
class WalkSuite extends GraphTestSuite:

  private def smallIndexNodes(c: DatabaseConfig): DatabaseConfig = c.copy(indexTreeNodeSize = Limits.requiredIndexNodeFloor(8, 64), propertyKeyLimit = 64, indexedValueLimit = 8)

  private def id(s: String): GraphId = GraphId(ByteString.copyFromUtf8(s))

  private def v(i: Int): GraphId = id(f"v$i%03d")

  private def vertexLabel(i: Int): String = Seq("a", "b", "c")(i % 3)

  private val vertices: Vector[Vertex] = (0 until 300).map(i => Vertex(v(i), vertexLabel(i))).toVector

  private val edges: Vector[Edge] = (0 until 200).map: i =>
    Edge(id(f"e$i%03d"), if i % 2 == 0 then "x" else "y", v(i), v((i * 7 + 3) % 300))
  .toVector

  private def commit(db: GraphDatabase)(ops: GraphTransaction => Unit)(using ExecutionContext): Future[Unit] =
    val tx = db.newTransaction()
    ops(tx)
    tx.commit().flatMap(_ => waitForTransactionsToComplete())

  /** A database holding `vertices` and `edges`, committed fifty to a transaction */
  private def populated()(using ExecutionContext): Future[GraphDatabase] =
    def inBatches[A](as: Vector[A])(add: (GraphTransaction, A) => Unit)(db: GraphDatabase): Future[Unit] =
      as.grouped(50).foldLeft(Future.unit): (acc, batch) =>
        acc.flatMap(_ => commit(db)(tx => batch.foreach(add(tx, _))))
    for
      db <- newDatabase(config = smallIndexNodes)
      _ <- inBatches(vertices)((tx, x) => tx.addVertex(x.id, x.label))(db)
      _ <- inBatches(edges)((tx, e) => tx.addEdge(e.id, e.label, e.outId, e.inId))(db)
    yield
      db

  /** What a walk hands its function, in order */
  private def collect[A](walk: (A => Future[Unit]) => Future[Unit])(using ExecutionContext): Future[Vector[A]] =
    var found = Vector.empty[A]
    walk(a => Future.successful { found :+= a }).map(_ => found)

  /** Every walk's result: all vertices, all edges, the vertices of each of `vertexLabels`, the edges of each of
    * `edgeLabels`
    */
  private def walkAll(r: GraphReads, vertexLabels: Seq[String], edgeLabels: Seq[String])
                     (using ExecutionContext): Future[(Vector[Vertex], Vector[Edge], Map[String, Vector[Vertex]],
                                                       Map[String, Vector[Edge]])] =
    for
      vs <- collect[Vertex](r.foreachVertex)
      es <- collect[Edge](r.foreachEdge)
      byVertexLabel <- Future.sequence(vertexLabels.map(l => collect[Vertex](r.foreachVertexWithLabel(l)).map(l -> _)))
      byEdgeLabel <- Future.sequence(edgeLabels.map(l => collect[Edge](r.foreachEdgeWithLabel(l)).map(l -> _)))
    yield
      (vs, es, byVertexLabel.toMap, byEdgeLabel.toMap)

  private def tier0Nodes(db: GraphDatabase, kind: IndexKind)(using ExecutionContext): Future[Int] =
    val count = AtomicInteger()
    db.indexes.tree(kind).flatMap(_.foreachNode((tier, _) => Future.successful(if tier == 0 then count.incrementAndGet())))
      .map(_ => count.get)

  atest("walks yield every vertex and edge, and those of each label, across many index nodes; vertices in id order"):
    given ExecutionContext = executionContext
    for
      db <- populated()
      vertexNodes <- tier0Nodes(db, IndexKind.Vertex)
      edgeNodes <- tier0Nodes(db, IndexKind.Edge)
      (vs, es, byVertexLabel, byEdgeLabel) <- walkAll(db, Seq("a", "b", "c"), Seq("x", "y"))
    yield
      vertexNodes should be > 3
      edgeNodes should be > 3
      vs should be(vertices)
      es.toSet should be(edges.toSet)
      es.size should be(edges.size)
      byVertexLabel should be(vertices.groupBy(_.label))
      byEdgeLabel.view.mapValues(_.toSet).toMap should be(edges.groupBy(_.label).view.mapValues(_.toSet).toMap)
      byEdgeLabel.view.mapValues(_.size).toMap should be(edges.groupBy(_.label).view.mapValues(_.size).toMap)

  atest("walks skip removed vertices and edges, and a label with no elements yields nothing"):
    given ExecutionContext = executionContext
    for
      db <- populated()
      _ <- commit(db): tx =>
        tx.removeVertex(v(0))
        tx.removeEdge(id("e001"))
        tx.addVertex(id("lonely"), "gone")
        tx.addEdge(id("lonely-edge"), "gone-too", v(5), v(6))
      _ <- commit(db): tx =>
        tx.removeVertex(id("lonely"))
        tx.removeEdge(id("lonely-edge"))
      (vs, es, byVertexLabel, byEdgeLabel) <- walkAll(db, Seq("a", "gone", "never"), Seq("x", "y", "gone-too", "never"))
    yield
      val keptVertices = vertices.filterNot(_.id == v(0))
      val keptEdges = edges.filterNot(e => e.id == id("e001") || e.outId == v(0) || e.inId == v(0))
      vs should be(keptVertices)
      es.toSet should be(keptEdges.toSet)
      es.size should be(keptEdges.size)
      byVertexLabel("a") should be(keptVertices.filter(_.label == "a"))
      byVertexLabel("gone") should be(empty)
      byVertexLabel("never") should be(empty)
      byEdgeLabel("x").toSet should be(keptEdges.filter(_.label == "x").toSet)
      byEdgeLabel("x").size should be(keptEdges.count(_.label == "x"))
      byEdgeLabel("y").toSet should be(keptEdges.filter(_.label == "y").toSet)
      byEdgeLabel("y").size should be(keptEdges.count(_.label == "y"))
      byEdgeLabel("gone-too") should be(empty)
      byEdgeLabel("never") should be(empty)

  atest("inside a transaction, walks yield its buffered additions and skip its buffered removals"):
    given ExecutionContext = executionContext
    for
      db <- populated()
      tx = db.newTransaction()
      _ = tx.addVertex(id("new"), "a")
      _ = tx.removeVertex(v(2))
      // Removed and added again under another label
      _ = tx.removeVertex(v(4))
      _ = tx.addVertex(v(4), "c")
      _ = tx.addEdge(id("new-edge"), "x", id("new"), v(1))
      _ = tx.removeEdge(id("e010"))
      // Removed and added again under another label, between other vertices
      _ = tx.removeEdge(id("e020"))
      _ = tx.addEdge(id("e020"), "y", v(7), v(8))
      // The buffered removals are expanded, reading what they remove, before the walks
      _ <- tx.getVertex(v(2))
      before = (tx.readSet.objects, tx.readSet.keys, tx.readSet.emptyTrees)
      (vs, es, byVertexLabel, byEdgeLabel) <- walkAll(tx, Seq("a", "b", "c"), Seq("x", "y"))
      fromDb <- collect[Vertex](db.foreachVertex)
    yield
      def incident(e: Edge, x: GraphId) = e.outId == x || e.inId == x
      val keptVertices = vertices.filterNot(x => x.id == v(2) || x.id == v(4))
      val expectedVertices = keptVertices ++ Vector(Vertex(v(4), "c"), Vertex(id("new"), "a"))
      val keptEdges = edges.filterNot: e =>
        incident(e, v(2)) || incident(e, v(4)) || e.id == id("e010") || e.id == id("e020")
      val expectedEdges = keptEdges ++ Vector(Edge(id("e020"), "y", v(7), v(8)), Edge(id("new-edge"), "x", id("new"), v(1)))
      vs.toSet should be(expectedVertices.toSet)
      vs.size should be(expectedVertices.size)
      es.toSet should be(expectedEdges.toSet)
      es.size should be(expectedEdges.size)
      byVertexLabel.view.mapValues(_.toSet).toMap should be(expectedVertices.groupBy(_.label).view.mapValues(_.toSet).toMap)
      byEdgeLabel.view.mapValues(_.toSet).toMap should be(expectedEdges.groupBy(_.label).view.mapValues(_.toSet).toMap)
      // The walks recorded nothing
      (tx.readSet.objects, tx.readSet.keys, tx.readSet.emptyTrees) should be(before)
      // Nothing was committed
      fromDb should be(vertices)

  atest("walks in a transaction of additions alone record no reads"):
    given ExecutionContext = executionContext
    for
      db <- populated()
      tx = db.newTransaction()
      _ = tx.addVertex(id("new"), "a")
      _ = tx.addEdge(id("new-edge"), "x", id("new"), v(1))
      (vs, es, byVertexLabel, byEdgeLabel) <- walkAll(tx, Seq("a"), Seq("x"))
    yield
      vs.size should be(301)
      es.size should be(201)
      byVertexLabel("a") should contain(Vertex(id("new"), "a"))
      byEdgeLabel("x") should contain(Edge(id("new-edge"), "x", id("new"), v(1)))
      tx.readSet.objects should be(empty)
      tx.readSet.keys should be(empty)
      tx.readSet.emptyTrees should be(empty)

  atest("a walk runs its function on one element at a time, and fails with it, calling it no more"):
    given ExecutionContext = executionContext
    final class Boom extends Exception
    def walk(r: GraphReads): Future[(Int, Int, Throwable)] =
      val calls = AtomicInteger()
      val running = AtomicInteger()
      val most = AtomicInteger()
      r.foreachVertex: _ =>
        val n = calls.incrementAndGet()
        most.accumulateAndGet(running.incrementAndGet(), math.max)
        Future.unit.map: _ =>
          running.decrementAndGet()
          if n == 5 then throw Boom()
      .failed.map(err => (calls.get, most.get, err))
    for
      db <- populated()
      (dbCalls, dbMost, dbErr) <- walk(db)
      (txCalls, txMost, txErr) <- walk(db.newTransaction().tap(_.addVertex(id("new"), "a")))
    yield
      dbCalls should be(5)
      dbMost should be(1)
      dbErr shouldBe a[Boom]
      txCalls should be(5)
      txMost should be(1)
      txErr shouldBe a[Boom]

  atest("a walk skips an element removed after it read the element's entry"):
    given ExecutionContext = executionContext
    // v001 shares v000's index node, which the walk has read when it reaches v000
    def vertexWalk(db: GraphDatabase): Future[Vector[Vertex]] =
      var found = Vector.empty[Vertex]
      db.foreachVertex: x =>
        found :+= x
        if x.id == v(0) then commit(db)(_.removeVertex(v(1))) else Future.unit
      .map(_ => found)
    // The edge walk goes by vertex, and v002 and v003, the outgoing vertices of e002 and e003, share v000's index
    // node. Removing e003 rewrites v003 without it; removing v002 deletes the vertex e002 is read through
    def edgeWalk(db: GraphDatabase): Future[Vector[Edge]] =
      var found = Vector.empty[Edge]
      db.foreachEdge: e =>
        found :+= e
        if e.id == id("e000") then
          commit(db): tx =>
            tx.removeEdge(id("e003"))
            tx.removeVertex(v(2))
        else
          Future.unit
      .map(_ => found)
    for
      db <- populated()
      vs <- vertexWalk(db)
      es <- edgeWalk(db)
    yield
      def incident(e: Edge, x: GraphId) = e.outId == x || e.inId == x
      vs should be(vertices.filterNot(_.id == v(1)))
      val expected = edges.filterNot(e => e.id == id("e003") || incident(e, v(1)) || incident(e, v(2)))
      es.toSet should be(expected.toSet)
      es.size should be(expected.size)

  atest("an edge walk fails with its function's own InvalidObject, calling it no more"):
    given ExecutionContext = executionContext
    for
      db <- populated()
      pointer <- db.reads.vertexPointer(v(0)).map(_.get)
      thrown = InvalidObject(pointer, provesDeletion = true)
      calls = AtomicInteger()
      err <- db.foreachEdge(_ => Future.failed { calls.incrementAndGet(); thrown }).failed
      labelCalls = AtomicInteger()
      labelErr <- db.foreachEdgeWithLabel("x")(_ => Future.failed { labelCalls.incrementAndGet(); thrown }).failed
    yield
      err shouldBe theSameInstanceAs(thrown)
      calls.get shouldBe 1
      labelErr shouldBe theSameInstanceAs(thrown)
      labelCalls.get shouldBe 1

  atest("label listings yield each vertex label and each edge label once, in order"):
    given ExecutionContext = executionContext
    for
      db <- populated()
      dbVertex <- collect[String](db.foreachVertexLabel)
      dbEdge <- collect[String](db.foreachEdgeLabel)
      tx = db.newTransaction()
      txVertex <- collect[String](tx.foreachVertexLabel)
      txEdge <- collect[String](tx.foreachEdgeLabel)
    yield
      dbVertex should be(Vector("a", "b", "c"))
      dbEdge should be(Vector("x", "y"))
      txVertex should be(Vector("a", "b", "c"))
      txEdge should be(Vector("x", "y"))

  atest("a transaction's label listing adds the labels of the vertices and edges it creates"):
    given ExecutionContext = executionContext
    for
      db <- populated()
      tx = db.newTransaction()
      _ = tx.addVertex(id("new"), "aa")
      _ = tx.addEdge(id("new-edge"), "z", v(0), v(1))
      txVertex <- collect[String](tx.foreachVertexLabel)
      txEdge <- collect[String](tx.foreachEdgeLabel)
      dbVertex <- collect[String](db.foreachVertexLabel)
      dbEdge <- collect[String](db.foreachEdgeLabel)
      _ <- commit(db)(_.addVertex(id("other"), "d"))
      _ <- tx.commit()
    yield
      txVertex should be(Vector("a", "aa", "b", "c"))
      txEdge should be(Vector("x", "y", "z"))
      dbVertex should be(Vector("a", "b", "c"))
      dbEdge should be(Vector("x", "y"))

  atest("a label listing of a new database is empty"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      vertexLabels <- collect[String](db.foreachVertexLabel)
      edgeLabels <- collect[String](db.foreachEdgeLabel)
    yield
      vertexLabels should be(empty)
      edgeLabels should be(empty)

  private def labelsOf(tx: GraphTransaction)(using ExecutionContext): Future[(Vector[String], Vector[String])] =
    for
      vs <- collect[String](tx.foreachVertexLabel)
      es <- collect[String](tx.foreachEdgeLabel)
    yield (vs, es)

  atest("a label listing is unchanged by a transaction modifying committed elements' properties"):
    given ExecutionContext = executionContext
    for
      db <- populated()
      tx = db.newTransaction()
      _ = tx.setVertexProperty(v(0), "k", ByteString.copyFromUtf8("1"))
      _ = tx.setEdgeProperty(id("e000"), "k", ByteString.copyFromUtf8("1"))
      labels <- labelsOf(tx)
    yield
      labels should be((Vector("a", "b", "c"), Vector("x", "y")))

  atest("a label listing fails where the transaction's operations would fail commit"):
    given ExecutionContext = executionContext
    for
      db <- populated()
      tx = db.newTransaction()
      _ = tx.addVertex(id("dup"), "m")
      _ = tx.addVertex(id("dup"), "n")
      err <- collect[String](tx.foreachVertexLabel).failed
      tx2 = db.newTransaction()
      _ = tx2.addVertex(v(0), "m")
      err2 <- collect[String](tx2.foreachVertexLabel).failed
      walkErr <- collect[Vertex](tx2.foreachVertex).failed
    yield
      err shouldBe a[io.github.aspen_ddp.amoebagraph.error.IdAlreadyInUse]
      err2 shouldBe a[io.github.aspen_ddp.amoebagraph.error.IdAlreadyInUse]
      walkErr shouldBe a[io.github.aspen_ddp.amoebagraph.error.IdAlreadyInUse]

  atest("a transaction's label listing lists a label equal to a committed one once, and merges several own labels"):
    given ExecutionContext = executionContext
    for
      db <- populated()
      tx = db.newTransaction()
      _ = tx.addVertex(id("n1"), "b")
      _ = tx.addVertex(id("n2"), "ba")
      _ = tx.addVertex(id("n3"), "bb")
      _ = tx.addVertex(id("n4"), "bb")
      _ = tx.addVertex(id("gone"), "bz")
      _ = tx.removeVertex(id("gone"))
      (vs, _) <- labelsOf(tx)
    yield
      vs should be(Vector("a", "b", "ba", "bb", "c"))

  atest("a label listing orders labels by UTF-8 bytes, not UTF-16 units"):
    given ExecutionContext = executionContext
    // U+FF5E sorts before U+1F600 in UTF-8 but after it in UTF-16
    val bmp = "\uFF5E"
    val astral = new String(Character.toChars(0x1F600))
    for
      db <- newDatabase()
      _ <- commit(db): tx =>
        tx.addVertex(id("p"), astral)
      tx = db.newTransaction()
      _ = tx.addVertex(id("q"), bmp)
      committedOnly <- collect[String](db.foreachVertexLabel)
      (vs, _) <- labelsOf(tx)
    yield
      committedOnly should be(Vector(astral))
      vs should be(Vector(bmp, astral))
