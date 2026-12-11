package io.github.aspen_ddp.amoebagraph

import com.google.protobuf.ByteString
import io.github.aspen_ddp.amoebagraph.error.EdgeNotFound
import io.github.aspen_ddp.amoebagraph.impl.Limits
import io.github.aspen_ddp.amoebagraph.impl.commit.{AttemptOutcome, CommitAttempt, Operation}
import io.github.aspen_ddp.amoebagraph.impl.index.{BuildOutcome, IndexBuild, IndexBuildTask}
import io.github.aspen_ddp.amoebagraph.impl.removal.{CleanupBatch, VertexCleanupTask}
import io.github.aspen_ddp.aspen.common.objects.DataObjectPointer

import java.util.UUID
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.{ExecutionContext, Future}
import scala.util.{Failure, Success}

/** A durable vertex removal's cleanup (`CleanupBatch`) deletes its edges' property index entries, as it deletes their
  * other entries: only an entry naming the edge (its id and creating token), each key it reads and does not delete
  * bound as read, the label's edge catalog key guarded.
  *
  * As in `EdgeIndexBuildSuite`, the node allocator's objects are 8 KiB, so a vertex with some tens of edges overflows
  * to lists, and the limits are lowered with it
  */
class EdgeIndexCleanupSuite extends SystemTaskSuite:

  import RemovalTestSupport.cleanUp

  private given GraphTestSuite = this

  override def testPoolMaxSliceSize: Option[Int] = Some(8 * 1024)

  private def smallLimits(c: DatabaseConfig): DatabaseConfig =
    c.copy(vertexEmbeddedPropertiesLimit = 2 * 1024, edgeEmbeddedPropertiesLimit = 1024,
      propertyTreeNodeSize = 4 * 1024, embeddedValueLimit = 512, propertyKeyLimit = 64, indexedValueLimit = 32,
      indexTreeNodeSize = Limits.requiredIndexNodeFloor(32, 64))

  private val Edge = IndexedElement.Edge

  private def id(s: String): GraphId = GraphId(ByteString.copyFromUtf8(s))
  private def bytes(s: String): ByteString = ByteString.copyFromUtf8(s)
  private def filled(size: Int, b: Int): ByteString = ByteString.copyFrom(Array.fill[Byte](size)(b.toByte))

  /** Properties that spill to a property tree under the small limits */
  private def treeProps(b: Int): Map[String, ByteString] = (1 to 5).map(i => s"t$i" -> filled(300, b + i)).toMap

  private def commit(db: GraphDatabase)(ops: GraphTransaction => Unit)(using ExecutionContext): Future[Unit] =
    val tx = db.newTransaction()
    ops(tx)
    tx.commit().flatMap(_ => waitForTransactionsToComplete())

  /** Commits `ops` in transactions of at most `per` each */
  private def commitAll(db: GraphDatabase, ops: Vector[GraphTransaction => Unit], per: Int = 10)
                       (using ExecutionContext): Future[Unit] =
    ops.grouped(per).foldLeft(Future.unit)((done, group) => done.flatMap(_ => commit(db)(tx => group.foreach(_(tx)))))

  private def vertices(tx: GraphTransaction, names: String*): Unit = names.foreach(n => tx.addVertex(id(n), "v"))

  private def pointer(db: GraphDatabase, v: String)(using ExecutionContext): Future[DataObjectPointer] =
    db.reads.vertexPointer(id(v)).map(_.getOrElse(fail(s"no vertex $v")))

  /** Removes the vertex durably, its cleanup not run: its pointer and the removal's token */
  private def removeDurably(db: GraphDatabase, v: String)(using ExecutionContext): Future[(DataObjectPointer, UUID)] =
    val token = UUID.randomUUID()
    for
      ptr <- pointer(db, v)
      outcome <- new CommitAttempt(db, Vector(Operation.RemoveVertex(id(v))), token, false,
        maxObjectsPerRemoval = 0).run()
      _ <- waitForTransactionsToComplete()
    yield
      outcome shouldBe AttemptOutcome.Committed
      (ptr, token)

  /** A database with Ready edge indexes on label `e`: `k` non-unique and `u` unique */
  private def indexed()(using ExecutionContext): Future[GraphDatabase] =
    for
      db <- newDatabase(config = smallLimits)
      _ <- db.declareIndex("e", "k", element = Edge)
      _ <- db.declareIndex("e", "u", unique = true, element = Edge)
      _ <- withTaskRunner: runner =>
        awaitState(db, "e", "k", IndexState.Ready, runner, Edge)
          .flatMap(_ => awaitState(db, "e", "u", IndexState.Ready, runner, Edge))
    yield
      db

  /** The ids of the edges holding an entry of the edge index on (`e`, `key`) */
  private def entryIds(db: GraphDatabase, key: String)(using ExecutionContext): Future[Set[GraphId]] =
    edgeIndexEntries(db, "e", key).map(_.values.map(_.id).toSet)

  /** The ids of the edges an exact lookup of `value` in the index on (`e`, `key`) yields */
  private def lookup(db: GraphDatabase, key: String, value: String)(using ExecutionContext): Future[Set[GraphId]] =
    val found = java.util.concurrent.ConcurrentLinkedQueue[GraphId]()
    db.foreachEdgeWithValue("e", key, bytes(value))(e => Future.successful(found.add(e.id)))
      .map(_ => found.toArray(Array.empty[GraphId]).toSet)

  // ---- Tests ----

  atest("a durable removal's cleanup deletes its edges' index entries"):
    given ExecutionContext = executionContext
    val names = (0 until 50).map(i => f"e$i%02d")
    val removed = names.map(id).toSet
    // Half out of v, half into it; every fifth with its properties in a tree; k shared by ten edges each
    def props(i: Int) =
      val indexed = Map("k" -> bytes(s"x${i % 5}"), "u" -> bytes(s"u$i"))
      if i % 5 == 0 then indexed ++ treeProps(i) else indexed
    val edges = names.indices.toVector.map[GraphTransaction => Unit]: i =>
      tx =>
        vertices(tx, s"n$i")
        if i % 2 == 0 then tx.addEdge(id(names(i)), "e", id("v"), id(s"n$i"), props(i))
        else tx.addEdge(id(names(i)), "e", id(s"n$i"), id("v"), props(i))
    for
      db <- indexed()
      _ <- commit(db): tx =>
        vertices(tx, "v", "c1", "c2")
        tx.addEdge(id("c"), "e", id("c1"), id("c2"), Map("k" -> bytes("x0"), "u" -> bytes("uc")))
      _ <- commitAll(db, edges)
      kBefore <- entryIds(db, "k")
      uBefore <- entryIds(db, "u")
      (v, token) <- removeDurably(db, "v")
      // Several batches
      steps <- cleanUp(db, v, token, budget = Some(16 * 1024))
      register <- db.reads.removals()
      kAfter <- entryIds(db, "k")
      uAfter <- entryIds(db, "u")
      _ <- assertExactEdges(db, "e", "k")
      _ <- assertExactEdges(db, "e", "u")
      looked <- lookup(db, "k", "x0")
    yield
      // Each step is one batch
      steps should be > 1
      kBefore shouldBe removed + id("c")
      uBefore shouldBe removed + id("c")
      register.entries shouldBe empty
      kAfter shouldBe Set(id("c"))
      uAfter shouldBe Set(id("c"))
      looked shouldBe Set(id("c"))

  for unique <- Vector(false, true) do
    val kind = if unique then "unique" else "non-unique"
    atest(s"an edge id reused while the old edge's entry lingers keeps the new edge's entry ($kind)"):
      given ExecutionContext = executionContext
      val key = if unique then "u" else "k"
      for
        db <- indexed()
        _ <- commit(db): tx =>
          vertices(tx, "a", "v", "b")
          tx.addEdge(id("e1"), "e", id("a"), id("v"), Map(key -> bytes("x")))
        (v, token) <- removeDurably(db, "v")
        // The new e1 holds the same value: the same key in both indexes
        _ <- commit(db)(_.addEdge(id("e1"), "e", id("a"), id("b"), Map(key -> bytes("x"))))
        lingering <- edgeIndexEntries(db, "e", key)
        _ <- cleanUp(db, v, token)
        left <- edgeIndexEntries(db, "e", key)
        newE1 <- db.reads.edge(id("e1")).map(_.getOrElse(fail("no new e1")))
        _ <- assertExactEdges(db, "e", key)
        looked <- lookup(db, key, "x")
      yield
        lingering.values.toVector.map(_.token) shouldBe Vector(newE1.copy.token)
        left.values.toVector.map(e => (e.id, e.in, e.token)) shouldBe
          Vector((id("e1"), newE1.copy.other, newE1.copy.token))
        looked shouldBe Set(id("e1"))

  atest("an edge id reused under another value: the old edge's entry goes, the new edge's stays"):
    given ExecutionContext = executionContext
    for
      db <- indexed()
      _ <- commit(db): tx =>
        vertices(tx, "a", "v", "b")
        tx.addEdge(id("e1"), "e", id("a"), id("v"), Map("k" -> bytes("x")))
      (v, token) <- removeDurably(db, "v")
      _ <- commit(db)(_.addEdge(id("e1"), "e", id("a"), id("b"), Map("k" -> bytes("y"))))
      lingering <- edgeIndexEntries(db, "e", "k")
      _ <- cleanUp(db, v, token)
      _ <- assertExactEdges(db, "e", "k")
      x <- lookup(db, "k", "x")
      y <- lookup(db, "k", "y")
    yield
      lingering.size shouldBe 2
      x shouldBe Set()
      y shouldBe Set(id("e1"))

  atest("a cleanup batch racing a definition change runs again"):
    given ExecutionContext = executionContext
    for
      db <- indexed()
      _ <- commit(db): tx =>
        vertices(tx, "a", "v", "b")
        tx.addEdge(id("e1"), "e", id("a"), id("v"), Map("k" -> bytes("x"), "k2" -> bytes("z")))
        tx.addEdge(id("e2"), "e", id("v"), id("b"), Map("k" -> bytes("y"), "k2" -> bytes("z")))
      (v, token) <- removeDurably(db, "v")
      register <- db.reads.removals()
      rv <- db.reads.readVertex(v)
      batch = new CleanupBatch(db, register, rv, token, db.limits.config.maxTransactionBytes.toLong)
      prepared <- batch.prepare()
      _ <- db.declareIndex("e", "k2", element = Edge)
      raced <- batch.commit(prepared).failed
      _ <- waitForTransactionsToComplete()
      lingering <- entryIds(db, "k")
      _ <- cleanUp(db, v, token)
      _ <- withTaskRunner(awaitState(db, "e", "k2", IndexState.Ready, _, Edge))
      k <- entryIds(db, "k")
      k2 <- entryIds(db, "k2")
      _ <- assertExactEdges(db, "e", "k")
      _ <- assertExactEdges(db, "e", "k2")
    yield
      // v's out copy, e2: its first place
      prepared.plan.works.map(_.copy.edgeId) shouldBe Vector(id("e2"))
      VertexCleanupTask.isRace(raced) shouldBe true
      lingering shouldBe Set(id("e1"), id("e2"))
      k shouldBe Set()
      k2 shouldBe Set()

  atest("a cleanup batch racing a commit claiming its edge's unique value runs again, and keeps the claim"):
    given ExecutionContext = executionContext
    for
      db <- indexed()
      _ <- commit(db): tx =>
        vertices(tx, "a", "v", "b", "c")
        tx.addEdge(id("A"), "e", id("a"), id("v"), Map("u" -> bytes("x")))
      (v, token) <- removeDurably(db, "v")
      register <- db.reads.removals()
      rv <- db.reads.readVertex(v)
      batch = new CleanupBatch(db, register, rv, token, db.limits.config.maxTransactionBytes.toLong)
      prepared <- batch.prepare()
      // B claims x: it overwrites A's dangling entry at its revision as read
      _ <- commit(db)(_.addEdge(id("B"), "e", id("b"), id("c"), Map("u" -> bytes("x"))))
      claimed <- edgeIndexEntries(db, "e", "u")
      raced <- batch.commit(prepared).failed
      _ <- waitForTransactionsToComplete()
      _ <- cleanUp(db, v, token)
      after <- db.reads.removals()
      b <- db.reads.edge(id("B")).map(_.getOrElse(fail("no edge B")))
      left <- edgeIndexEntries(db, "e", "u")
      looked <- lookup(db, "u", "x")
      _ <- assertExactEdges(db, "e", "u")
    yield
      prepared.plan.works.map(_.copy.edgeId) shouldBe Vector(id("A"))
      claimed.values.toVector.map(_.id) shouldBe Vector(id("B"))
      VertexCleanupTask.isRace(raced) shouldBe true
      after.entries shouldBe empty
      left.values.toVector.map(e => (e.id, e.token)) shouldBe Vector((id("B"), b.copy.token))
      looked shouldBe Set(id("B"))

  atest("a commit changing an edge's indexed value collides with its end's durable cleanup"):
    given ExecutionContext = executionContext
    val attempts = AtomicInteger()
    for
      db <- indexed()
      _ <- commit(db): tx =>
        vertices(tx, "a", "v")
        tx.addEdge(id("e1"), "e", id("a"), id("v"), Map("k" -> bytes("x")))
      err <- commitRacing(db, db.newTransaction(), Vector(Operation.SetEdgeProperty(id("e1"), "k", bytes("y"))),
        attempts, atCommit = true)(
        removeDurably(db, "v").flatMap((v, token) => cleanUp(db, v, token)).map(_ => ())).failed
      _ <- waitForTransactionsToComplete()
      left <- entryIds(db, "k")
      _ <- assertExactEdges(db, "e", "k")
    yield
      err shouldBe an[EdgeNotFound]
      attempts.get shouldBe 2
      left shouldBe Set()

  // ---- A build step racing a cleanup batch ----

  /** The orders of a build step and a cleanup batch of the in vertex of the edge it enters */
  private enum Order:
    /** The batch commits after the step's reads, before its commit */
    case BatchInsideStep
    /** The step commits after the batch's reads, before its commit */
    case StepInsideBatch
    /** The step commits before the batch reads */
    case StepBeforeBatch

  /** Edges e1 a -> v (`k` = x) and c b -> d (`k` = c); an index on (`e`, `k`), declared after them, Building, its first
    * step run. Then a build step reads the register before v's durable removal, and enters e1, in `order` with v's
    * cleanup. Yields the step's outcome, the batch's commit's outcome where the test runs it, and the database
    */
  private def stepRacingBatch(order: Order, unique: Boolean)(using ExecutionContext)
      : Future[(GraphDatabase, scala.util.Try[BuildOutcome], Option[scala.util.Try[Unit]])] =
    def settle[A](f: Future[A]): Future[scala.util.Try[A]] =
      f.transformWith(t => waitForTransactionsToComplete().map(_ => t))
    var removal: Option[(DataObjectPointer, UUID)] = None
    var batchOutcome: Option[scala.util.Try[Unit]] = None
    // The batch's commit, run once the step has committed
    var pending: Option[() => Future[Unit]] = None
    for
      db <- newDatabase(config = smallLimits)
      _ <- commit(db): tx =>
        vertices(tx, "a", "v", "b", "d")
        tx.addEdge(id("e1"), "e", id("a"), id("v"), Map("k" -> bytes("x")))
        tx.addEdge(id("c"), "e", id("b"), id("d"), Map("k" -> bytes("c")))
      _ <- db.declareIndex("e", "k", unique = unique, element = Edge)
      d <- definition(db, "e", "k", Edge)
      _ <- IndexBuild.step(db, Edge, "e", "k", d.uuid, 100)
      step <- settle(IndexBuild.runStep(db, Edge, "e", "k", d.uuid, 100, () => Future.unit, () =>
        removeDurably(db, "v").flatMap: (v, token) =>
          removal = Some(v -> token)
          order match
            case Order.BatchInsideStep => cleanUp(db, v, token).map(_ => ())
            case Order.StepBeforeBatch => Future.unit
            case Order.StepInsideBatch =>
              for
                register <- db.reads.removals()
                rv <- db.reads.readVertex(v)
                b = new CleanupBatch(db, register, rv, token, db.limits.config.maxTransactionBytes.toLong)
                prepared <- b.prepare()
              yield
                pending = Some(() => settle(b.commit(prepared).map(_ => ())).map(t => batchOutcome = Some(t)))
      ))
      _ <- pending.fold(Future.unit)(_())
      (v, token) = removal.getOrElse(fail("the step did not commit"))
      _ <- cleanUp(db, v, token)
      _ <- buildToEnd(db)
    yield
      (db, step, batchOutcome)

  /** Runs build steps of the index on (`e`, `k`) directly until one is `Finished`, running again a step that raced */
  private def buildToEnd(db: GraphDatabase)(using ExecutionContext): Future[Unit] =
    definition(db, "e", "k", Edge).flatMap: d =>
      def loop(races: Int): Future[Unit] =
        IndexBuild.step(db, Edge, "e", "k", d.uuid, 100).transformWith:
          case Success(BuildOutcome.Finished) => Future.unit
          case Success(BuildOutcome.Continue) => loop(0)
          case Failure(e) if IndexBuildTask.isRace(e) && races < 10 => loop(races + 1)
          case Failure(e) => Future.failed(e)
      loop(0)

  for
    order <- Order.values.toVector
    unique <- Vector(false, true)
  do
    val kind = if unique then "unique" else "non-unique"
    atest(s"a build step racing a cleanup batch leaves no entry of a removed edge: $order ($kind)"):
      given ExecutionContext = executionContext
      stepRacingBatch(order, unique).flatMap: (db, step, batch) =>
        for
          register <- db.reads.removals()
          found <- entryIds(db, "k")
          x <- lookup(db, "k", "x")
          c <- lookup(db, "k", "c")
          _ <- assertExactEdges(db, "e", "k")
        yield
          order match
            case Order.BatchInsideStep =>
              step.failed.toOption.exists(IndexBuildTask.isRace) shouldBe true
            case Order.StepInsideBatch =>
              step shouldBe Success(BuildOutcome.Continue)
              batch.flatMap(_.failed.toOption).exists(VertexCleanupTask.isRace) shouldBe true
            case Order.StepBeforeBatch =>
              step shouldBe Success(BuildOutcome.Continue)
          register.entries shouldBe empty
          found shouldBe Set(id("c"))
          x shouldBe Set()
          c shouldBe Set(id("c"))
