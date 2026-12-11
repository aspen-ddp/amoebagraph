package io.github.aspen_ddp.amoebagraph

import com.google.protobuf.ByteString
import io.github.aspen_ddp.amoebagraph.error.IndexNotFound
import io.github.aspen_ddp.amoebagraph.impl.Limits
import io.github.aspen_ddp.amoebagraph.impl.commit.{AttemptOutcome, CommitAttempt, Operation}
import io.github.aspen_ddp.amoebagraph.impl.index.{BuildOutcome, IndexBuild, IndexBuildTask, IndexKeys}
import io.github.aspen_ddp.amoebagraph.impl.records.{EdgeSet, PropertySet}
import io.github.aspen_ddp.aspen.client.InvalidObject
import io.github.aspen_ddp.aspen.common.objects.{KeyValueObjectPointer, ObjectPointer}
import io.github.aspen_ddp.aspen.compute.systemtask.SystemTaskRunner

import java.util.UUID
import scala.concurrent.duration.{Duration, MILLISECONDS}
import scala.concurrent.{ExecutionContext, Future}
import scala.util.{Failure, Success}

/** Declaring an index on an edge label builds it over the label's existing edges (`IndexBuild`'s edge step), run by
  * the build task (`IndexBuildTask`) or by steps run directly. Commits do not maintain edge indexes yet: these tests
  * change nothing after a build but inside a step's window.
  *
  * As in `OverflowSuite`, the node allocator's objects are 8 KiB (`testPoolMaxSliceSize`), so a vertex with some
  * tens of edges overflows to lists, and the limits are lowered with it
  */
class EdgeIndexBuildSuite extends SystemTaskSuite:

  override def testPoolMaxSliceSize: Option[Int] = Some(8 * 1024)

  private def smallLimits(c: DatabaseConfig): DatabaseConfig =
    c.copy(vertexEmbeddedPropertiesLimit = 2 * 1024, edgeEmbeddedPropertiesLimit = 1024,
      propertyTreeNodeSize = 4 * 1024, embeddedValueLimit = 512, propertyKeyLimit = 64, indexedValueLimit = 32,
      indexTreeNodeSize = Limits.requiredIndexNodeFloor(32, 64))

  private val Edge = IndexedElement.Edge

  private def id(s: String): GraphId = GraphId(ByteString.copyFromUtf8(s))
  private def bytes(s: String): ByteString = ByteString.copyFromUtf8(s)
  private def filled(size: Int, b: Int): ByteString = ByteString.copyFrom(Array.fill[Byte](size)(b.toByte))

  /** Commits `ops` in transactions of at most `per` each */
  private def commitAll(db: GraphDatabase, ops: Vector[GraphTransaction => Unit], per: Int = 5)
                       (using ExecutionContext): Future[Unit] =
    ops.grouped(per).foldLeft(Future.unit): (done, group) =>
      done.flatMap: _ =>
        val tx = db.newTransaction()
        group.foreach(_(tx))
        tx.commit()
    .flatMap(_ => waitForTransactionsToComplete())

  /** Runs build steps of the edge index directly until one is `Finished`, running again a step that raced, at most
    * ten times in a row
    */
  private def buildToEnd(db: GraphDatabase, label: String, key: String, batch: Int = 100)
                        (using ExecutionContext): Future[Unit] =
    definition(db, label, key, Edge).flatMap: d =>
      def loop(races: Int): Future[Unit] =
        IndexBuild.step(db, Edge, label, key, d.uuid, batch).transformWith:
          case Success(BuildOutcome.Finished) => Future.unit
          case Success(BuildOutcome.Continue) => loop(0)
          case Failure(e) if IndexBuildTask.isRace(e) && races < 10 => loop(races + 1)
          case Failure(e) => Future.failed(e)
      loop(0)

  private def edgeIndex(label: String, key: String, state: IndexState, unique: Boolean = false) =
    PropertyIndex(Edge, label, key, unique, state, None)

  /** Thirty edges of label `e`, each with `k` = `v<i>`: e00 to e04 embedded in small vertices; e05 to e24 out of hub
    * h, whose lists overflow; e25 to e29 with their properties in a property tree
    */
  private def graph(db: GraphDatabase)(using ExecutionContext): Future[Unit] =
    def name(i: Int) = f"e$i%02d"
    val vertices: Vector[GraphTransaction => Unit] = Vector(tx =>
      (0 until 5).foreach: i =>
        tx.addVertex(id(s"a$i"), "v")
        tx.addVertex(id(s"b$i"), "v")
      Seq("h", "o", "t", "u").foreach(v => tx.addVertex(id(v), "v")))
    val embedded = (0 until 5).toVector.map[GraphTransaction => Unit]: i =>
      _.addEdge(id(name(i)), "e", id(s"a$i"), id(s"b$i"), Map("k" -> bytes(s"v$i")))
    val hub = (5 until 25).toVector.map[GraphTransaction => Unit]: i =>
      _.addEdge(id(name(i)), "e", id("h"), id("o"), Map("k" -> bytes(s"v$i"), "pad" -> filled(450, i)))
    val inTree = (25 until 30).toVector.map[GraphTransaction => Unit]: i =>
      _.addEdge(id(name(i)), "e", id("t"), id("u"),
        Map("k" -> bytes(s"v$i")) ++ (0 until 4).map(n => s"bio$n" -> filled(400, n)))
    commitAll(db, vertices ++ embedded ++ hub ++ inTree)

  private def awaitDeleted(host: KeyValueObjectPointer, runner: SystemTaskRunner)
                          (using ExecutionContext): Future[Unit] =
    val deadline = System.nanoTime() + Duration(120, "s").toNanos
    def deleted(p: ObjectPointer) =
      client.read(KeyValueObjectPointer(p.toArray)).map(_ => false)
        .recover { case e: InvalidObject => e.provesDeletion }
    def loop(): Future[Unit] =
      deliverTasks(runner)
      deleted(host).flatMap:
        case true => Future.unit
        case false if System.nanoTime() > deadline => Future.failed(AssertionError(s"the host ${host.id} is there"))
        case false => sleep(Duration(50, MILLISECONDS)).flatMap(_ => loop())
    loop()

  // ---- Tests ----

  atest("declaring an edge index on existing edges builds it Ready and exact"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase(config = smallLimits)
      _ <- graph(db)
      hub <- db.reads.vertex(id("h"))
      inTree <- db.reads.edge(id("e25"))
      _ <- db.declareIndex("e", "k", element = Edge)
      _ <- withTaskRunner(awaitState(db, "e", "k", IndexState.Ready, _, Edge))
      found <- edgeIndexEntries(db, "e", "k")
      _ <- assertExactEdges(db, "e", "k")
      listed <- db.listIndexes()
    yield
      hub.get.record.edges shouldBe a[EdgeSet.Overflow]
      inTree.get.copy.properties shouldBe a[PropertySet.Tree]
      found.size shouldBe 30
      found.keySet shouldBe (0 until 30).map(i => IndexKeys.entryKey(bytes(s"v$i"), id(f"e$i%02d"))).toSet
      listed shouldBe Vector(edgeIndex("e", "k", IndexState.Ready))

  atest("a self-loop is indexed once"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase(config = smallLimits)
      _ <- commitAll(db, Vector(tx =>
        tx.addVertex(id("s"), "v")
        tx.addEdge(id("l"), "loop", id("s"), id("s"), Map("k" -> bytes("x")))))
      _ <- db.declareIndex("loop", "k", element = Edge)
      _ <- buildToEnd(db, "loop", "k")
      found <- edgeIndexEntries(db, "loop", "k")
      _ <- assertExactEdges(db, "loop", "k")
    yield
      found.size shouldBe 1
      val entry = found.values.head
      entry.id shouldBe id("l")
      entry.outId shouldBe id("s")
      entry.inId shouldBe id("s")
      entry.out shouldBe entry.in

  atest("an edge index on an unused label is Ready at once"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase(config = smallLimits)
      _ <- db.declareIndex("ghost", "k", element = Edge)
      before <- db.listIndexes()
      d <- definition(db, "ghost", "k", Edge)
      outcome <- IndexBuild.step(db, Edge, "ghost", "k", d.uuid, 100)
      after <- db.listIndexes()
    yield
      before shouldBe Vector(PropertyIndex(Edge, "ghost", "k", false, IndexState.Building, Some(0)))
      outcome shouldBe BuildOutcome.Finished
      after shouldBe Vector(edgeIndex("ghost", "k", IndexState.Ready))

  atest("a vertex label and an edge label of one name are indexed separately"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase(config = smallLimits)
      _ <- commitAll(db, Vector(tx =>
        tx.addVertex(id("x1"), "x", Map("k" -> bytes("vk")))
        tx.addVertex(id("x2"), "x", Map("k" -> bytes("vk2")))
        tx.addEdge(id("ex"), "x", id("x1"), id("x2"), Map("k" -> bytes("ek")))))
      _ <- db.declareIndex("x", "k", element = Edge)
      _ <- withTaskRunner(awaitState(db, "x", "k", IndexState.Ready, _, Edge))
      listed <- db.listIndexes()
      found <- edgeIndexEntries(db, "x", "k")
      _ <- assertExactEdges(db, "x", "k")
    yield
      listed shouldBe Vector(edgeIndex("x", "k", IndexState.Ready))
      found.keySet shouldBe Set(IndexKeys.entryKey(bytes("ek"), id("ex")))

  atest("a unique edge index over two edges with one value fails"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase(config = smallLimits)
      _ <- commitAll(db, Vector(tx =>
        Seq("a", "b", "c").foreach(v => tx.addVertex(id(v), "v"))
        tx.addEdge(id("e1"), "e", id("a"), id("b"), Map("k" -> bytes("same")))
        tx.addEdge(id("e2"), "e", id("b"), id("c"), Map("k" -> bytes("same")))))
      _ <- db.declareIndex("e", "k", unique = true, element = Edge)
      failed <- withTaskRunner(awaitState(db, "e", "k", _, Edge)(_.isInstanceOf[IndexState.Failed]))
    yield
      failed.state.asInstanceOf[IndexState.Failed].reason should include("duplicate")

  atest("an edge value over indexedValueLimit fails the build"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase(config = smallLimits)
      _ <- commitAll(db, Vector(tx =>
        Seq("a", "b").foreach(v => tx.addVertex(id(v), "v"))
        tx.addEdge(id("e1"), "e", id("a"), id("b"), Map("k" -> bytes("small")))
        tx.addEdge(id("e2"), "e", id("b"), id("a"), Map("k" -> filled(40, 1)))))
      _ <- db.declareIndex("e", "k", element = Edge)
      failed <- withTaskRunner(awaitState(db, "e", "k", _, Edge)(_.isInstanceOf[IndexState.Failed]))
    yield
      failed.state.asInstanceOf[IndexState.Failed].reason should include("40")

  atest("a dangling edge is skipped and its unique value does not fail the build"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase(config = smallLimits)
      _ <- commitAll(db, Vector(tx =>
        Seq("a", "b", "c", "d", "n").foreach(v => tx.addVertex(id(v), "v"))
        // e1 and e3 dangle once n is being removed; e2, live, holds e1's value
        tx.addEdge(id("e1"), "e", id("a"), id("n"), Map("k" -> bytes("same")))
        tx.addEdge(id("e2"), "e", id("b"), id("c"), Map("k" -> bytes("same")))
        tx.addEdge(id("e3"), "e", id("n"), id("d"), Map("k" -> bytes("other")))))
      _ <- db.declareIndex("e", "k", unique = true, element = Edge)
      d <- definition(db, "e", "k", Edge)
      // The start, then e1 alone: e1's entry holds the value
      _ <- IndexBuild.step(db, Edge, "e", "k", d.uuid, 1)
      _ <- IndexBuild.step(db, Edge, "e", "k", d.uuid, 1)
      before <- edgeIndexEntries(db, "e", "k")
      // n's removal goes durable; its cleanup is never run here
      outcome <- new CommitAttempt(db, Vector(Operation.RemoveVertex(id("n"))), UUID.randomUUID(), false,
        maxObjectsPerRemoval = 0).run()
      _ <- waitForTransactionsToComplete()
      register <- db.reads.removals()
      // e2 claims the value e1, now dangling, holds; e3 is skipped
      _ <- buildToEnd(db, "e", "k", 1)
      found <- edgeIndexEntries(db, "e", "k")
      _ <- assertExactEdges(db, "e", "k")
    yield
      before.values.map(_.id).toSet shouldBe Set(id("e1"))
      outcome shouldBe AttemptOutcome.Committed
      register.entries.size shouldBe 1
      found.keySet shouldBe Set(IndexKeys.uniqueKey(bytes("same")))
      found.values.map(_.id).toSet shouldBe Set(id("e2"))

  atest("dropping an edge index deletes its tree and leaves a vertex index of the same label and key"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase(config = smallLimits)
      _ <- commitAll(db, Vector(tx =>
        tx.addVertex(id("x1"), "x", Map("k" -> bytes("vk")))
        tx.addVertex(id("x2"), "x", Map("k" -> bytes("vk2")))
        tx.addEdge(id("ex"), "x", id("x1"), id("x2"), Map("k" -> bytes("ek")))))
      _ <- db.declareIndex("x", "k")
      _ <- db.declareIndex("x", "k", element = Edge)
      edgeDef <- definition(db, "x", "k", Edge)
      listed <- withTaskRunner: runner =>
        for
          _ <- awaitState(db, "x", "k", IndexState.Ready, runner)
          _ <- awaitState(db, "x", "k", IndexState.Ready, runner, Edge)
          _ <- db.dropIndex("x", "k", Edge)
          _ <- awaitDeleted(edgeDef.host, runner)
          listed <- db.listIndexes()
        yield
          listed
      again <- db.dropIndex("x", "k", Edge).failed
      _ <- assertExact(db, "x", "k")
      vertexEntries <- indexEntries(db, "x", "k")
    yield
      listed shouldBe Vector(PropertyIndex(IndexedElement.Vertex, "x", "k", false, IndexState.Ready, None))
      again shouldBe an[IndexNotFound]
      vertexEntries.values.map(_.id).toSet shouldBe Set(id("x1"), id("x2"))

  for (placement, edge) <- Vector("embedded" -> "e00", "in an overflow list" -> "e10", "in a property tree" -> "e27")
  do
    atest(s"an edge index build step racing a commit that changes an edge $placement collides and the index stays " +
      "exact"):
      given ExecutionContext = executionContext
      for
        db <- newDatabase(config = smallLimits)
        _ <- graph(db)
        _ <- db.declareIndex("e", "k", element = Edge)
        d <- definition(db, "e", "k", Edge)
        _ <- IndexBuild.step(db, Edge, "e", "k", d.uuid, 100)
        // The step reads the edge's value, then the edge's value changes before the step commits
        raced <- IndexBuild.runStep(db, Edge, "e", "k", d.uuid, 100, () => Future.unit, () =>
          commitAll(db, Vector(_.setEdgeProperty(id(edge), "k", bytes("changed"))))).failed
        progress <- db.listIndexes()
        _ <- buildToEnd(db, "e", "k")
        found <- edgeIndexEntries(db, "e", "k")
        _ <- assertExactEdges(db, "e", "k")
      yield
        IndexBuildTask.isRace(raced) shouldBe true
        // The aborted step entered nothing and did not advance
        progress.head.indexed shouldBe Some(0)
        found.keySet should contain(IndexKeys.entryKey(bytes("changed"), id(edge)))
        found.size shouldBe 30
