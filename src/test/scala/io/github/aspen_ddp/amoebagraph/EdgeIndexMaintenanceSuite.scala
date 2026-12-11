package io.github.aspen_ddp.amoebagraph

import com.google.protobuf.ByteString
import io.github.aspen_ddp.amoebagraph.error.{EdgeNotFound, IndexedValueTooLarge, UniqueValueInUse}
import io.github.aspen_ddp.amoebagraph.impl.Limits
import io.github.aspen_ddp.amoebagraph.impl.commit.{AttemptOutcome, AttemptPlanner, CommitAttempt, Operation}
import io.github.aspen_ddp.amoebagraph.impl.index.{BuildOutcome, IndexBuild, IndexBuildTask, IndexKeys}
import io.github.aspen_ddp.amoebagraph.impl.records.{EdgeIndexEntry, PropertySet}

import java.util.UUID
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.{AtomicInteger, AtomicReference}
import scala.concurrent.duration.{Duration, FiniteDuration, MILLISECONDS}
import scala.concurrent.{ExecutionContext, Future}
import scala.util.{Failure, Success}

/** Commits maintain the property indexes of their edges' labels in the same transaction: each test
  * declares an index on the edge label `e`, key `k`, lets it build, commits, and checks the index against a scan of
  * the label's edges (`assertExactEdges`)
  */
class EdgeIndexMaintenanceSuite extends SystemTaskSuite:

  /** Small enough that an edge with a few KiB of properties keeps them in a property tree */
  private def smallLimits(c: DatabaseConfig): DatabaseConfig =
    c.copy(vertexEmbeddedPropertiesLimit = 2 * 1024, edgeEmbeddedPropertiesLimit = 1024,
      propertyTreeNodeSize = 4 * 1024, embeddedValueLimit = 512, propertyKeyLimit = 64, indexedValueLimit = 32,
      indexTreeNodeSize = Limits.requiredIndexNodeFloor(32, 64))

  private val Edge = IndexedElement.Edge

  private def id(s: String): GraphId = GraphId(ByteString.copyFromUtf8(s))
  private def bytes(s: String): ByteString = ByteString.copyFromUtf8(s)
  private def filled(size: Int, b: Int): ByteString = ByteString.copyFrom(Array.fill[Byte](size)(b.toByte))

  private def commit(db: GraphDatabase)(ops: GraphTransaction => Unit)(using ExecutionContext): Future[Unit] =
    val tx = db.newTransaction()
    ops(tx)
    tx.commit().flatMap(_ => waitForTransactionsToComplete())

  /** A database with a Ready index on the edge label `e`, key `k`, declared over no edges */
  private def indexed(config: DatabaseConfig => DatabaseConfig = smallLimits)
                     (using ExecutionContext): Future[GraphDatabase] =
    for
      db <- newDatabase(config = config)
      _ <- db.declareIndex("e", "k", element = Edge)
      _ <- withTaskRunner(awaitState(db, "e", "k", IndexState.Ready, _, Edge))
    yield
      db

  /** A database with a Ready unique index on the edge label `e`, key `k`, declared over no edges */
  private def uniqueIndexed()(using ExecutionContext): Future[GraphDatabase] =
    for
      db <- newDatabase(config = smallLimits)
      _ <- db.declareIndex("e", "k", unique = true, element = Edge)
      _ <- withTaskRunner(awaitState(db, "e", "k", IndexState.Ready, _, Edge))
    yield
      db

  /** The edge name of every entry of the unique index on (`e`, `k`), by value */
  private def uniqueEntries(db: GraphDatabase)(using ExecutionContext): Future[Map[String, String]] =
    edgeIndexEntries(db, "e", "k").map(_.map((k, entry) =>
      ByteString.copyFrom(k.bytes).toStringUtf8 -> entry.id.bytes.toStringUtf8))

  /** The ids of the edges an exact lookup of `value` in the index on (`e`, `k`) yields */
  private def lookup(db: GraphDatabase, value: String)(using ExecutionContext): Future[Set[GraphId]] =
    val found = java.util.concurrent.ConcurrentLinkedQueue[GraphId]()
    db.foreachEdgeWithValue("e", "k", bytes(value))(e => Future.successful(found.add(e.id)))
      .map(_ => found.toArray(Array.empty[GraphId]).toSet)

  /** Removes the vertex durably; its cleanup task is not run */
  private def removeDurably(db: GraphDatabase, name: String)(using ExecutionContext): Future[AttemptOutcome] =
    new CommitAttempt(db, Vector(Operation.RemoveVertex(id(name))), UUID.randomUUID(), false,
      maxObjectsPerRemoval = 0).run().flatMap(o => waitForTransactionsToComplete().map(_ => o))

  /** Runs the system tasks until the removal register is empty */
  private def cleanUp(db: GraphDatabase)(using ExecutionContext): Future[Unit] =
    withTaskRunner: runner =>
      val deadline = System.nanoTime() + Duration(60, "s").toNanos
      def loop(): Future[Unit] =
        deliverTasks(runner)
        db.reads.removals().flatMap: register =>
          if register.entries.isEmpty then Future.unit
          else if System.nanoTime() > deadline then
            Future.failed(AssertionError(s"still removing: ${register.entries}"))
          else sleep(Duration(50, MILLISECONDS)).flatMap(_ => loop())
      loop()

  /** The (value, edge name) of every entry of the index on (`e`, `k`) */
  private def entries(db: GraphDatabase)(using ExecutionContext): Future[Set[(String, String)]] =
    edgeIndexEntries(db, "e", "k").map: found =>
      found.toSet.map: (k, entry) =>
        val suffix = IndexKeys.entryKey(ByteString.EMPTY, entry.id).bytes.length
        // The key is the escaped value, the terminator and the id: the values here hold no 0x00
        (ByteString.copyFrom(k.bytes, 0, k.bytes.length - suffix).toStringUtf8, entry.id.bytes.toStringUtf8)

  /** The entry the edge should have: its id, both ends' ids and pointers, and its creating token */
  private def entryOf(db: GraphDatabase, edge: String)(using ExecutionContext): Future[EdgeIndexEntry] =
    db.reads.edge(id(edge)).map: o =>
      val re = o.getOrElse(fail(s"no edge $edge"))
      EdgeIndexEntry(re.copy.edgeId, re.outVertex.record.id, re.outVertex.pointer, re.copy.otherId, re.copy.other,
        re.copy.token)

  private def vertices(tx: GraphTransaction, names: String*): Unit = names.foreach(n => tx.addVertex(id(n), "v"))

  /** Runs build steps of the edge index directly until one is `Finished`, running again a step that raced */
  private def buildToEnd(db: GraphDatabase)(using ExecutionContext): Future[Unit] =
    definition(db, "e", "k", Edge).flatMap: d =>
      def loop(races: Int): Future[Unit] =
        IndexBuild.step(db, Edge, "e", "k", d.uuid, 100).transformWith:
          case Success(BuildOutcome.Finished) => Future.unit
          case Success(BuildOutcome.Continue) => loop(0)
          case Failure(e) if IndexBuildTask.isRace(e) && races < 10 => loop(races + 1)
          case Failure(e) => Future.failed(e)
      loop(0)

  // ---- Tests ----

  atest("adding an edge with an indexed value enters it"):
    given ExecutionContext = executionContext
    for
      db <- indexed()
      _ <- commit(db): tx =>
        vertices(tx, "a", "b")
        tx.addEdge(id("x"), "e", id("a"), id("b"), Map("k" -> bytes("v1")))
        tx.addEdge(id("y"), "e", id("a"), id("b"), Map("other" -> bytes("v1")))
        tx.addEdge(id("z"), "f", id("a"), id("b"), Map("k" -> bytes("v1")))
      found <- entries(db)
      raw <- edgeIndexEntries(db, "e", "k")
      x <- entryOf(db, "x")
      _ <- assertExactEdges(db, "e", "k")
    yield
      found shouldBe Set(("v1", "x"))
      raw.values.toSet shouldBe Set(x)

  atest("setting it moves the entry"):
    given ExecutionContext = executionContext
    for
      db <- indexed()
      _ <- commit(db): tx =>
        vertices(tx, "a", "b")
        tx.addEdge(id("x"), "e", id("a"), id("b"), Map("k" -> bytes("v1")))
      _ <- commit(db)(_.setEdgeProperty(id("x"), "k", bytes("v2")))
      found <- entries(db)
      raw <- edgeIndexEntries(db, "e", "k")
      x <- entryOf(db, "x")
      // Setting the value it has changes nothing
      _ <- commit(db)(_.setEdgeProperty(id("x"), "k", bytes("v2")))
      same <- entries(db)
      _ <- assertExactEdges(db, "e", "k")
    yield
      found shouldBe Set(("v2", "x"))
      // The entry holds the edge's creating token, not the setter's
      raw.values.toSet shouldBe Set(x)
      same shouldBe Set(("v2", "x"))

  atest("removing the property removes it"):
    given ExecutionContext = executionContext
    for
      db <- indexed()
      _ <- commit(db): tx =>
        vertices(tx, "a", "b")
        tx.addEdge(id("x"), "e", id("a"), id("b"), Map("k" -> bytes("v1")))
        tx.addEdge(id("y"), "e", id("b"), id("a"), Map("k" -> bytes("v2")))
      _ <- commit(db)(_.removeEdgeProperty(id("x"), "k"))
      found <- entries(db)
      _ <- assertExactEdges(db, "e", "k")
    yield
      found shouldBe Set(("v2", "y"))

  atest("removing the edge removes it"):
    given ExecutionContext = executionContext
    for
      db <- indexed()
      _ <- commit(db): tx =>
        vertices(tx, "a", "b")
        tx.addEdge(id("x"), "e", id("a"), id("b"), Map("k" -> bytes("v1")))
        tx.addEdge(id("y"), "e", id("b"), id("a"), Map("k" -> bytes("v2")))
      _ <- commit(db)(_.removeEdge(id("x")))
      found <- entries(db)
      _ <- assertExactEdges(db, "e", "k")
    yield
      found shouldBe Set(("v2", "y"))

  atest("a self-loop's entry goes with its removal"):
    given ExecutionContext = executionContext
    for
      db <- indexed()
      _ <- commit(db): tx =>
        vertices(tx, "s", "t")
        tx.addEdge(id("l"), "e", id("s"), id("s"), Map("k" -> bytes("v1")))
        tx.addEdge(id("m"), "e", id("t"), id("t"), Map("k" -> bytes("v2")))
      added <- entries(db)
      raw <- edgeIndexEntries(db, "e", "k")
      _ <- commit(db)(_.removeEdge(id("l")))
      edgeRemoved <- entries(db)
      _ <- commit(db)(_.removeVertex(id("t")))
      vertexRemoved <- entries(db)
      _ <- assertExactEdges(db, "e", "k")
    yield
      added shouldBe Set(("v1", "l"), ("v2", "m"))
      val loop = raw.values.find(_.id == id("l")).get
      (loop.outId, loop.inId) shouldBe (id("s"), id("s"))
      loop.out shouldBe loop.in
      edgeRemoved shouldBe Set(("v2", "m"))
      vertexRemoved shouldBe Set()

  atest("an edge in a property tree: set, remove and remove-edge keep the index exact"):
    given ExecutionContext = executionContext
    for
      db <- indexed()
      _ <- commit(db): tx =>
        vertices(tx, "a", "b")
        tx.addEdge(id("x"), "e", id("a"), id("b"), (0 until 4).map(n => s"bio$n" -> filled(400, n)).toMap)
        tx.addEdge(id("y"), "e", id("b"), id("a"), Map("k" -> bytes("y1")))
      inTree <- db.reads.edge(id("x"))
      _ <- commit(db)(_.setEdgeProperty(id("x"), "k", bytes("v1")))
      set <- entries(db)
      raw <- edgeIndexEntries(db, "e", "k")
      x <- entryOf(db, "x")
      _ <- assertExactEdges(db, "e", "k")
      _ <- commit(db)(_.setEdgeProperty(id("x"), "k", bytes("v2")))
      changed <- entries(db)
      _ <- assertExactEdges(db, "e", "k")
      _ <- commit(db)(_.removeEdgeProperty(id("x"), "k"))
      removedKey <- entries(db)
      _ <- commit(db)(_.setEdgeProperty(id("x"), "k", bytes("v3")))
      again <- entries(db)
      _ <- commit(db)(_.removeEdge(id("x")))
      removedEdge <- entries(db)
      _ <- assertExactEdges(db, "e", "k")
    yield
      inTree.get.copy.properties shouldBe a[PropertySet.Tree]
      set shouldBe Set(("v1", "x"), ("y1", "y"))
      raw.values.find(_.id == id("x")) shouldBe Some(x)
      changed shouldBe Set(("v2", "x"), ("y1", "y"))
      removedKey shouldBe Set(("y1", "y"))
      again shouldBe Set(("v3", "x"), ("y1", "y"))
      removedEdge shouldBe Set(("y1", "y"))

  atest("removing a vertex inline removes its edges' entries"):
    given ExecutionContext = executionContext
    for
      db <- indexed()
      _ <- commit(db): tx =>
        vertices(tx, "a", "b", "c")
        tx.addEdge(id("ab"), "e", id("a"), id("b"), Map("k" -> bytes("out")))
        tx.addEdge(id("ca"), "e", id("c"), id("a"), Map("k" -> bytes("in")))
        tx.addEdge(id("bc"), "e", id("b"), id("c"), Map("k" -> bytes("other")))
        tx.addEdge(id("t"), "e", id("c"), id("a"), (0 until 4).map(n => s"bio$n" -> filled(400, n)).toMap +
          ("k" -> bytes("tree")))
      before <- entries(db)
      _ <- commit(db)(_.removeVertex(id("a")))
      register <- db.reads.removals()
      after <- entries(db)
      _ <- assertExactEdges(db, "e", "k")
    yield
      before shouldBe Set(("out", "ab"), ("in", "ca"), ("other", "bc"), ("tree", "t"))
      register.entries shouldBe empty
      after shouldBe Set(("other", "bc"))

  atest("removing and re-adding an edge under one id, label and value in one transaction leaves one entry"):
    given ExecutionContext = executionContext
    for
      db <- indexed()
      _ <- commit(db): tx =>
        vertices(tx, "a", "b")
        tx.addEdge(id("x"), "e", id("a"), id("b"), Map("k" -> bytes("v1")))
      _ <- commit(db): tx =>
        tx.removeEdge(id("x"))
        tx.addEdge(id("x"), "e", id("a"), id("b"), Map("k" -> bytes("v1")))
      found <- entries(db)
      raw <- edgeIndexEntries(db, "e", "k")
      x <- entryOf(db, "x")
      _ <- assertExactEdges(db, "e", "k")
    yield
      found shouldBe Set(("v1", "x"))
      // The entry is the new edge's: the new creating token
      raw.values.toSet shouldBe Set(x)

  atest("a value over indexedValueLimit fails IndexedValueTooLarge"):
    given ExecutionContext = executionContext
    for
      db <- indexed()
      _ <- commit(db): tx =>
        vertices(tx, "a", "b")
        tx.addEdge(id("x"), "e", id("a"), id("b"), Map("k" -> bytes("v1")))
      addErr <- commit(db)(_.addEdge(id("y"), "e", id("a"), id("b"), Map("k" -> filled(33, 1)))).failed
      setErr <- commit(db): tx =>
        tx.setEdgeProperty(id("x"), "k", filled(40, 1))
        tx.setEdgeProperty(id("x"), "other", bytes("o"))
      .failed
      y <- db.getEdge(id("y"))
      xk <- db.edgeProperty(id("x"), "k")
      xOther <- db.edgeProperty(id("x"), "other")
      found <- entries(db)
      _ <- assertExactEdges(db, "e", "k")
    yield
      addErr shouldBe an[IndexedValueTooLarge]
      val e = addErr.asInstanceOf[IndexedValueTooLarge]
      (e.label, e.key, e.size, e.limit) shouldBe ("e", "k", 33, 32)
      setErr shouldBe an[IndexedValueTooLarge]
      setErr.asInstanceOf[IndexedValueTooLarge].size shouldBe 40
      y shouldBe None
      xk shouldBe Some(bytes("v1"))
      xOther shouldBe None
      found shouldBe Set(("v1", "x"))

  atest("a commit racing a definition change collides once and maintains the new index"):
    given ExecutionContext = executionContext
    val attempts = AtomicInteger()
    for
      db <- newDatabase(config = smallLimits)
      _ <- commit(db)(vertices(_, "a", "b"))
      _ <- commitRacing(db, db.newTransaction(),
        Vector(Operation.AddEdge(id("x"), "e", id("a"), id("b"), Map("k" -> bytes("v1")))), attempts)(
        db.declareIndex("e", "k", element = Edge).map(_ => ()))
      _ <- waitForTransactionsToComplete()
      // The retry entered x's value while the index was Building
      building <- entries(db)
      _ <- withTaskRunner(awaitState(db, "e", "k", IndexState.Ready, _, Edge))
      found <- entries(db)
      _ <- assertExactEdges(db, "e", "k")
    yield
      attempts.get shouldBe 2
      building shouldBe Set(("v1", "x"))
      found shouldBe Set(("v1", "x"))

  atest("a property change racing an edge removal collides"):
    given ExecutionContext = executionContext
    val attempts = AtomicInteger()
    for
      db <- indexed()
      _ <- commit(db): tx =>
        vertices(tx, "a", "b")
        tx.addEdge(id("x"), "e", id("a"), id("b"), Map("k" -> bytes("v1")))
      err <- commitRacing(db, db.newTransaction(), Vector(Operation.SetEdgeProperty(id("x"), "k", bytes("v2"))),
        attempts)(commit(db)(_.removeEdge(id("x")))).failed
      _ <- waitForTransactionsToComplete()
      found <- entries(db)
      _ <- assertExactEdges(db, "e", "k")
    yield
      err shouldBe an[EdgeNotFound]
      attempts.get shouldBe 2
      found shouldBe Set()

  atest("an edge commit guards its label's edge catalog key"):
    given ExecutionContext = executionContext
    val attempts = AtomicInteger()
    for
      db <- newDatabase(config = smallLimits)
      _ <- commit(db): tx =>
        vertices(tx, "a", "b")
        tx.addEdge(id("x"), "e", id("a"), id("b"), Map("k" -> bytes("v1")))
      plan <- new AttemptPlanner(db, Vector(Operation.SetEdgeProperty(id("x"), "k", bytes("v2"))), UUID.randomUUID(),
        CommitAttempt.MaxObjectsPerRemoval, Set()).plan()
      // A vertex-only commit reads no edge catalog key; one touching neither reads none
      vertexOnly <- new AttemptPlanner(db, Vector(Operation.SetVertexProperty(id("a"), "k", bytes("1"))),
        UUID.randomUUID(), CommitAttempt.MaxObjectsPerRemoval, Set()).plan()
      _ <- commitRacing(db, db.newTransaction(), Vector(Operation.SetEdgeProperty(id("x"), "k", bytes("v2"))),
        attempts)(db.declareIndex("e", "k", element = Edge).map(_ => ()))
      _ <- waitForTransactionsToComplete()
      _ <- withTaskRunner(awaitState(db, "e", "k", IndexState.Ready, _, Edge))
      found <- entries(db)
      _ <- assertExactEdges(db, "e", "k")
    yield
      plan.catalog.keySet shouldBe Set((Edge, "e"))
      val read = plan.catalog((Edge, "e"))
      read.revision shouldBe None
      read.definitions shouldBe empty
      vertexOnly.catalog.keySet shouldBe Set((IndexedElement.Vertex, "v"))
      attempts.get shouldBe 2
      found shouldBe Set(("v2", "x"))

  // ---- Build steps racing commits: a step commits inside a commit's window, after its reads ----

  /** Ten edges e0 to e9 of label `e`, from a<i> to b<i>, each with `k` = `v<i>`; the index declared and its first
    * step run (it takes the label's tree and enters nothing). Then `op`, a change of e3, is committed while a build
    * step that reads e3 as it was, and enters e3's old value, commits after the commit's plan read that value's key
    * absent: before the commit stages, or (`atCommit`) once it is staged, just before it commits. The step writes
    * nothing the commit writes, so it commits; the commit's binding of the old value's key as read fails it once,
    * and its retry deletes the step's entry. The build then runs to its end
    */
  private def stepInsideCommit(op: Operation, atCommit: Boolean)
                              (using ExecutionContext): Future[(GraphDatabase, Int, BuildOutcome)] =
    val attempts = AtomicInteger()
    val stepped = AtomicReference[Option[BuildOutcome]](None)
    for
      db <- newDatabase(config = smallLimits)
      _ <- commit(db): tx =>
        (0 until 10).foreach: i =>
          vertices(tx, s"a$i", s"b$i")
          tx.addEdge(id(s"e$i"), "e", id(s"a$i"), id(s"b$i"), Map("k" -> bytes(s"v$i")))
      _ <- db.declareIndex("e", "k", element = Edge)
      d <- definition(db, "e", "k", Edge)
      _ <- IndexBuild.step(db, Edge, "e", "k", d.uuid, 100)
      _ <- commitRacing(db, db.newTransaction(), Vector(op), attempts, atCommit = atCommit)(
        IndexBuild.step(db, Edge, "e", "k", d.uuid, 100).map(o => stepped.set(Some(o))))
      _ <- waitForTransactionsToComplete()
      _ <- buildToEnd(db)
      _ <- assertExactEdges(db, "e", "k")
    yield
      (db, attempts.get, stepped.get.getOrElse(fail("the step did not run")))

  for
    (name, op) <- Vector("a set" -> Operation.SetEdgeProperty(id("e3"), "k", bytes("changed")),
      "a removal" -> Operation.RemoveEdge(id("e3")))
    atCommit <- Vector(false, true)
  do
    val when = if atCommit then "just before it commits" else "between its plan and its staging"
    atest(s"a build step committing $when of $name of an edge makes the commit collide, and its retry leaves the " +
      "index exact"):
      given ExecutionContext = executionContext
      stepInsideCommit(op, atCommit).flatMap: (db, attempts, step) =>
        entries(db).map: found =>
          step shouldBe BuildOutcome.Continue
          attempts shouldBe 2
          found.filter(_._2 == "e3") shouldBe (if name == "a set" then Set(("changed", "e3")) else Set())
          found.size shouldBe (if name == "a set" then 10 else 9)

  atest("edge index entries count toward the inline removal limit"):
    given ExecutionContext = executionContext
    // A vertex with six edges to six neighbours, embedded properties: 1 + 2 + 6 * 3 = 21 objects, and one more per
    // edge holding an indexed value
    val limit = 24
    def remove(db: GraphDatabase, name: String) =
      val attempt = new CommitAttempt(db, Vector(Operation.RemoveVertex(id(name))), UUID.randomUUID(), false,
        maxObjectsPerRemoval = limit)
      attempt.run().flatMap(outcome => waitForTransactionsToComplete().map(_ => (outcome, attempt.removedDurably)))
    for
      db <- indexed()
      _ <- commit(db): tx =>
        vertices(tx, "v", "w")
        (0 until 6).foreach: i =>
          vertices(tx, s"n$i", s"m$i")
          tx.addEdge(id(s"v$i"), "e", id("v"), id(s"n$i"), Map("k" -> bytes(s"x$i")))
          tx.addEdge(id(s"w$i"), "e", id("w"), id(s"m$i"), Map("other" -> bytes(s"x$i")))
      (wOutcome, wDurable) <- remove(db, "w")
      _ <- assertExactEdges(db, "e", "k")
      (vOutcome, vDurable) <- remove(db, "v")
      register <- db.reads.removals()
      // The durable removal's edges are left to its cleanup task, which no runner runs here: they dangle, hidden
      left <- entries(db)
      looked <- db.foreachEdgeWithValue("e", "k", bytes("x0"))(_ => fail("a dangling edge was looked up"))
      // The cleanup task deletes them
      _ <- cleanUp(db)
      cleaned <- entries(db)
      _ <- assertExactEdges(db, "e", "k")
    yield
      (wOutcome, wDurable) shouldBe (AttemptOutcome.Committed, false)
      (vOutcome, vDurable) shouldBe (AttemptOutcome.Committed, true)
      register.entries should not be empty
      left.size shouldBe 6
      cleaned shouldBe empty

  // ---- Unique edge indexes ----

  atest("a second edge claiming a unique value fails UniqueValueInUse"):
    given ExecutionContext = executionContext
    for
      db <- uniqueIndexed()
      _ <- commit(db): tx =>
        vertices(tx, "a", "b")
        tx.addEdge(id("x"), "e", id("a"), id("b"), Map("k" -> bytes("v1")))
        tx.addEdge(id("y"), "e", id("b"), id("a"), Map("k" -> bytes("v2")))
      addErr <- commit(db)(_.addEdge(id("z"), "e", id("a"), id("b"), Map("k" -> bytes("v1")))).failed
      setErr <- commit(db): tx =>
        tx.setEdgeProperty(id("y"), "k", bytes("v1"))
        tx.setEdgeProperty(id("y"), "other", bytes("o"))
      .failed
      bothErr <- commit(db): tx =>
        tx.addEdge(id("p"), "e", id("a"), id("b"), Map("k" -> bytes("v3")))
        tx.addEdge(id("q"), "e", id("a"), id("b"), Map("k" -> bytes("v3")))
      .failed
      z <- db.getEdge(id("z"))
      p <- db.getEdge(id("p"))
      yk <- db.edgeProperty(id("y"), "k")
      yOther <- db.edgeProperty(id("y"), "other")
      found <- uniqueEntries(db)
      raw <- edgeIndexEntries(db, "e", "k")
      x <- entryOf(db, "x")
      _ <- assertExactEdges(db, "e", "k")
    yield
      addErr shouldBe an[UniqueValueInUse]
      val e = addErr.asInstanceOf[UniqueValueInUse]
      (e.label, e.key) shouldBe ("e", "k")
      setErr shouldBe an[UniqueValueInUse]
      bothErr shouldBe an[UniqueValueInUse]
      (z, p) shouldBe (None, None)
      (yk, yOther) shouldBe (Some(bytes("v2")), None)
      found shouldBe Map("v1" -> "x", "v2" -> "y")
      raw(IndexKeys.uniqueKey(bytes("v1"))) shouldBe x

  atest("a unique value moved between two edges in one transaction commits"):
    given ExecutionContext = executionContext
    for
      db <- uniqueIndexed()
      _ <- commit(db): tx =>
        vertices(tx, "a", "b")
        tx.addEdge(id("x"), "e", id("a"), id("b"), Map("k" -> bytes("v1")))
        tx.addEdge(id("y"), "e", id("b"), id("a"), Map("other" -> bytes("o")))
      _ <- commit(db): tx =>
        tx.setEdgeProperty(id("x"), "k", bytes("v2"))
        tx.setEdgeProperty(id("y"), "k", bytes("v1"))
      moved <- uniqueEntries(db)
      // The swap
      _ <- commit(db): tx =>
        tx.setEdgeProperty(id("x"), "k", bytes("v1"))
        tx.setEdgeProperty(id("y"), "k", bytes("v2"))
      swapped <- uniqueEntries(db)
      // A removed edge's value taken by a new one
      _ <- commit(db): tx =>
        tx.removeEdge(id("x"))
        tx.addEdge(id("z"), "e", id("b"), id("b"), Map("k" -> bytes("v1")))
      taken <- uniqueEntries(db)
      // An edge removed and added again with its value
      _ <- commit(db): tx =>
        tx.removeEdge(id("z"))
        tx.addEdge(id("z"), "e", id("a"), id("b"), Map("k" -> bytes("v1")))
      again <- edgeIndexEntries(db, "e", "k")
      z <- entryOf(db, "z")
      _ <- assertExactEdges(db, "e", "k")
    yield
      moved shouldBe Map("v1" -> "y", "v2" -> "x")
      swapped shouldBe Map("v1" -> "x", "v2" -> "y")
      taken shouldBe Map("v1" -> "z", "v2" -> "y")
      again(IndexKeys.uniqueKey(bytes("v1"))) shouldBe z
      again.size shouldBe 2

  atest("two concurrent commits claiming one unique edge value: one commits, the other fails UniqueValueInUse"):
    given ExecutionContext = executionContext
    for
      db <- uniqueIndexed()
      _ <- commit(db)(vertices(_, "a", "b"))
      // The claims collide, so one commit waits for the hold's deadline: a short one, within the transaction horizon
      (outcomes, _) <- commitTogetherSettled(db, Vector(
        db.newTransaction() -> Vector(Operation.AddEdge(id("c"), "e", id("a"), id("b"), Map("k" -> bytes("z")))),
        db.newTransaction() -> Vector(Operation.AddEdge(id("d"), "e", id("b"), id("a"), Map("k" -> bytes("z"))))),
        releaseAfter = FiniteDuration(5, TimeUnit.SECONDS))
      _ <- waitForTransactionsToComplete()
      found <- uniqueEntries(db)
      c <- db.getEdge(id("c"))
      d <- db.getEdge(id("d"))
      _ <- assertExactEdges(db, "e", "k")
    yield
      outcomes.count(_.isSuccess) shouldBe 1
      outcomes.flatMap(_.failed.toOption).map(_.getClass) shouldBe Vector(classOf[UniqueValueInUse])
      val winner = if outcomes(0).isSuccess then "c" else "d"
      found shouldBe Map("z" -> winner)
      Vector(c, d).flatten.map(_.id) shouldBe Vector(id(winner))

  atest("a unique value held by a dangling edge is claimed"):
    given ExecutionContext = executionContext
    for
      db <- uniqueIndexed()
      _ <- commit(db): tx =>
        vertices(tx, "a", "b", "c", "n")
        tx.addEdge(id("ea"), "e", id("a"), id("n"), Map("k" -> bytes("x")))
      held <- uniqueEntries(db)
      // n's removal goes durable, its task not run: ea dangles, its entry stays
      outcome <- removeDurably(db, "n")
      dangling <- uniqueEntries(db)
      _ <- commit(db)(_.addEdge(id("eb"), "e", id("b"), id("c"), Map("k" -> bytes("x"))))
      claimed <- edgeIndexEntries(db, "e", "k")
      eb <- entryOf(db, "eb")
      found <- lookup(db, "x")
      _ <- cleanUp(db)
      cleaned <- edgeIndexEntries(db, "e", "k")
      _ <- assertExactEdges(db, "e", "k")
    yield
      held shouldBe Map("x" -> "ea")
      outcome shouldBe AttemptOutcome.Committed
      dangling shouldBe Map("x" -> "ea")
      claimed shouldBe Map(IndexKeys.uniqueKey(bytes("x")) -> eb)
      found shouldBe Set(id("eb"))
      cleaned shouldBe Map(IndexKeys.uniqueKey(bytes("x")) -> eb)

  atest("a unique value taken after a commit's plan by an edge dangling since is claimed by its retry"):
    given ExecutionContext = executionContext
    val attempts = AtomicInteger()
    for
      db <- uniqueIndexed()
      // The label in use already, so the race does not create its tree
      _ <- commit(db): tx =>
        vertices(tx, "a", "b", "c", "n")
        tx.addEdge(id("u"), "e", id("c"), id("b"))
      // The plan reads x absent; then ea takes x, and n's removal leaves ea dangling before the commit stages
      _ <- commitRacing(db, db.newTransaction(),
        Vector(Operation.AddEdge(id("eb"), "e", id("b"), id("c"), Map("k" -> bytes("x")))), attempts)(
        for
          _ <- commit(db)(_.addEdge(id("ea"), "e", id("a"), id("n"), Map("k" -> bytes("x"))))
          _ <- removeDurably(db, "n")
        yield ())
      _ <- waitForTransactionsToComplete()
      found <- uniqueEntries(db)
      _ <- assertExactEdges(db, "e", "k")
    yield
      attempts.get shouldBe 2
      found shouldBe Map("x" -> "eb")

  atest("a unique value held by a vertex is not taken by an edge of the same label name"):
    given ExecutionContext = executionContext
    for
      db <- uniqueIndexed()
      _ <- db.declareIndex("e", "k", unique = true)
      _ <- withTaskRunner(awaitState(db, "e", "k", IndexState.Ready, _))
      _ <- commit(db): tx =>
        tx.addVertex(id("p"), "e", Map("k" -> bytes("x")))
        tx.addVertex(id("q"), "v")
        tx.addEdge(id("ex"), "e", id("p"), id("q"), Map("k" -> bytes("x")))
      edgeErr <- commit(db)(_.addEdge(id("ey"), "e", id("q"), id("p"), Map("k" -> bytes("x")))).failed
      vertexErr <- commit(db)(_.addVertex(id("r"), "e", Map("k" -> bytes("x")))).failed
      vertexIndex <- definition(db, "e", "k")
      vertexEntries <- treeEntries(vertexIndex.host)
      found <- uniqueEntries(db)
      _ <- assertExactEdges(db, "e", "k")
    yield
      edgeErr shouldBe an[UniqueValueInUse]
      vertexErr shouldBe an[UniqueValueInUse]
      vertexEntries.keySet shouldBe Set(IndexKeys.uniqueKey(bytes("x")))
      found shouldBe Map("x" -> "ex")

  atest("a unique edge build completes while commits change and claim its values"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase(config = smallLimits)
      _ <- commit(db): tx =>
        (0 until 10).foreach: i =>
          vertices(tx, s"a$i", s"b$i")
          tx.addEdge(id(s"e$i"), "e", id(s"a$i"), id(s"b$i"), Map("k" -> bytes(s"v$i")))
      _ <- db.declareIndex("e", "k", unique = true, element = Edge)
      d <- definition(db, "e", "k", Edge)
      // The start, then e0 to e4
      _ <- IndexBuild.step(db, Edge, "e", "k", d.uuid, 5)
      _ <- IndexBuild.step(db, Edge, "e", "k", d.uuid, 5)
      partial <- uniqueEntries(db)
      // e3, indexed, gives up v3, and e8, not yet indexed, takes it: the build then finds e8's own entry there
      _ <- commit(db)(_.setEdgeProperty(id("e3"), "k", bytes("changed")))
      _ <- commit(db)(_.setEdgeProperty(id("e8"), "k", bytes("v3")))
      _ <- buildToEnd(db)
      found <- uniqueEntries(db)
      _ <- assertExactEdges(db, "e", "k")
    yield
      partial shouldBe (0 until 5).map(i => s"v$i" -> s"e$i").toMap
      found shouldBe (0 until 10).filterNot(Set(3, 8)).map(i => s"v$i" -> s"e$i").toMap +
        ("changed" -> "e3") + ("v3" -> "e8")
