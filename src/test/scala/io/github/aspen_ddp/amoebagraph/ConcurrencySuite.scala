package io.github.aspen_ddp.amoebagraph

import com.google.protobuf.ByteString
import io.github.aspen_ddp.amoebagraph.error.{CommitOutcomeUnknown, EdgeNotFound, IdAlreadyInUse, ReadConflict}
import io.github.aspen_ddp.amoebagraph.impl.{IndexKind, Indexes, PropertyTree, TransactionReads}
import io.github.aspen_ddp.amoebagraph.impl.commit.{AttemptOutcome, CommitAttempt, CommitLoop, Operation}
import io.github.aspen_ddp.amoebagraph.impl.records.{IndexEntry, PropertySet, RecordCodec}
import io.github.aspen_ddp.amoebagraph.impl.tombstones.LabelDeletion
import io.github.aspen_ddp.aspen.client.Transaction
import io.github.aspen_ddp.aspen.client.KeyValueObjectState.ValueState
import io.github.aspen_ddp.aspen.common.DataBuffer
import io.github.aspen_ddp.aspen.common.objects.{Key, KeyValueObjectPointer, ObjectPointer, ObjectRevision}

import java.util.UUID
import java.util.concurrent.{ThreadLocalRandom, TimeUnit}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicReference}
import scala.concurrent.duration.Duration
import scala.concurrent.{ExecutionContext, Future, Promise}

class ConcurrencySuite extends GraphTestSuite:

  private def id(s: String): GraphId = GraphId(ByteString.copyFromUtf8(s))
  private def str(s: String): ByteString = ByteString.copyFromUtf8(s)
  private def key(g: GraphId): Key = Key(g.bytes.toByteArray)

  /** Commits `ops` in a new transaction and waits for it to settle */
  private def commit(db: GraphDatabase)(ops: GraphTransaction => Unit)(using ExecutionContext): Future[Unit] =
    val tx = db.newTransaction()
    ops(tx)
    tx.commit().flatMap(_ => waitForTransactionsToComplete())

  /** Every edge `foreachEdge` yields, in order */
  private def edges(r: GraphReads, v: GraphId, d: Direction)(using ExecutionContext): Future[Vector[Edge]] =
    var found = Vector.empty[Edge]
    r.foreachEdge(v, d)(e => Future.successful { found :+= e }).map(_ => found)

  private def revision(db: GraphDatabase, v: GraphId)(using ExecutionContext): Future[ObjectRevision] =
    db.reads.vertex(v).map(_.get.state.revision)

  /** Runs `f` the first time only, then nothing */
  private def once(f: => Future[Unit]): () => Future[Unit] =
    val done = AtomicBoolean(false)
    () => if done.compareAndSet(false, true) then f else Future.unit

  /** Commits `ops` with the commit loop, each attempt validating `tx`'s read set and the first one committing `race`
    * between its plan and its staging. Counts the attempts in `attempts`
    */
  private def commitRacing(db: GraphDatabase, tx: GraphTransaction, ops: Vector[Operation], attempts: AtomicInteger)
                          (race: GraphTransaction => Unit)(using ExecutionContext): Future[Unit] =
    val afterPlan = once(commit(db)(race))
    CommitLoop.run(10, _ => Duration.Zero, may =>
      attempts.incrementAndGet()
      new CommitAttempt(db, ops, tx.token, may.isDefined, afterPlan, readSet = tx.readSet).run())

  /** Commits each transaction's operations with the commit loop, all at once. Every first attempt waits, staged and
    * validated, until all of them are, so they commit together, and their Accepts are held (`AcceptHold`) until every
    * first attempt has settled. Later attempts neither wait nor find anything held.
    *
    * Yields each commit's attempt count, and whether every first attempt settled while the Accepts were held: false
    * when a commit had to wait for another to finish
    */
  private def commitTogether(db: GraphDatabase, commits: Vector[(GraphTransaction, Vector[Operation])])
                            (using ExecutionContext): Future[(Vector[Int], Boolean)] =
    val hold = AcceptHold()
    val staged = AtomicInteger()
    val allStaged = Promise[Unit]()
    val settled = AtomicInteger()
    val together = AtomicBoolean(false)
    def arrive(): Unit =
      if staged.incrementAndGet() == commits.size then
        hold.start()
        allStaged.success(())
    val loops = commits.map: (tx, ops) =>
      val attempts = AtomicInteger()
      CommitLoop.run(10, _ => Duration.Zero, may =>
        val first = attempts.incrementAndGet() == 1
        val reached = AtomicBoolean(false)
        val barrier = () =>
          if first then
            reached.set(true)
            arrive()
            allStaged.future
          else Future.unit
        val attempt = new CommitAttempt(db, ops, tx.token, may.isDefined, readSet = tx.readSet,
          beforeCommit = barrier).run()
        if first then
          attempt.onComplete: _ =>
            // A first attempt that failed before the barrier still counts, so the others do not wait for it forever
            if !reached.get then arrive()
            if settled.incrementAndGet() == commits.size then together.set(hold.release())
        attempt)
      .map(_ => attempts.get)
    Future.sequence(loops).map(_ -> together.get)

  atest("concurrent commits adding vertices to one existing label all commit at their first attempt"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      _ <- commit(db)(_.addVertex(id("v0"), "person"))
      commits = (1 to 6).toVector.map: n =>
        db.newTransaction() -> Vector(Operation.AddVertex(id(s"v$n"), "person", Map()))
      (attempts, together) <- commitTogether(db, commits)
      _ <- waitForTransactionsToComplete()
      walked <- labelled(db, "person")
    yield
      together should be(true)
      attempts should be(Vector.fill(6)(1))
      walked.size should be(7)

  atest("two transactions that read one vertex, then each write another, both commit at their first attempt"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      _ <- commit(db): tx =>
        Seq("a", "b", "c").foreach(v => tx.addVertex(id(v), "person"))
      tx1 = db.newTransaction()
      tx2 = db.newTransaction()
      seen1 <- tx1.getVertex(id("a"))
      seen2 <- tx2.getVertex(id("a"))
      (attempts, together) <- commitTogether(db, Vector(
        tx1 -> Vector(Operation.SetVertexProperty(id("b"), "p", str("1"))),
        tx2 -> Vector(Operation.SetVertexProperty(id("c"), "p", str("2")))))
      _ <- waitForTransactionsToComplete()
      b <- db.vertexProperty(id("b"), "p")
      c <- db.vertexProperty(id("c"), "p")
    yield
      seen1.isDefined should be(true)
      seen2.isDefined should be(true)
      together should be(true)
      attempts should be(Vector(1, 1))
      b should be(Some(str("1")))
      c should be(Some(str("2")))

  atest("two readers of one empty property tree, each writing another vertex, both commit at their first attempt"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      _ <- commit(db): tx =>
        Seq("a", "b", "c").foreach(v => tx.addVertex(id(v), "person"))
      _ <- withEmptyTree(db, id("a"))
      tx1 = db.newTransaction()
      tx2 = db.newTransaction()
      seen1 <- tx1.vertexProperty(id("a"), "k")
      seen2 <- tx2.vertexProperty(id("a"), "k")
      (attempts, together) <- commitTogether(db, Vector(
        tx1 -> Vector(Operation.SetVertexProperty(id("b"), "p", str("1"))),
        tx2 -> Vector(Operation.SetVertexProperty(id("c"), "p", str("2")))))
      _ <- waitForTransactionsToComplete()
      b <- db.vertexProperty(id("b"), "p")
      c <- db.vertexProperty(id("c"), "p")
    yield
      seen1 should be(None)
      seen2 should be(None)
      tx1.readSet.emptyTrees.size should be(1)
      together should be(true)
      attempts should be(Vector(1, 1))
      b should be(Some(str("1")))
      c should be(Some(str("2")))

  atest("two transactions adding an edge to one hub at once both commit"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      _ <- commit(db): tx =>
        Seq("hub", "a", "b").foreach(v => tx.addVertex(id(v), "person"))
      tx1 = db.newTransaction()
      tx2 = db.newTransaction()
      _ = tx1.addEdge(id("e1"), "knows", id("a"), id("hub"))
      _ = tx2.addEdge(id("e2"), "knows", id("b"), id("hub"))
      _ <- tx1.commit().zip(tx2.commit())
      _ <- waitForTransactionsToComplete()
      into <- edges(db, id("hub"), Direction.In)
    yield
      into.map(_.id).toSet should be(Set(id("e1"), id("e2")))

  atest("a property read, then changed by another commit, fails ReadConflict and writes nothing"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      _ <- commit(db): tx =>
        tx.addVertex(id("a"), "person", Map("p" -> str("1")))
        tx.addVertex(id("b"), "person", Map("q" -> str("1")))
      tx1 = db.newTransaction()
      seen <- tx1.vertexProperty(id("a"), "p")
      _ <- commit(db)(_.setVertexProperty(id("a"), "p", str("2")))
      _ = tx1.setVertexProperty(id("b"), "q", str("from tx1"))
      err <- tx1.commit().failed
      _ <- waitForTransactionsToComplete()
      q <- db.vertexProperty(id("b"), "q")
    yield
      seen should be(Some(str("1")))
      err shouldBe a[ReadConflict]
      q should be(Some(str("1")))

  atest("a vertex read as absent, then added by another commit, fails ReadConflict"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      tx1 = db.newTransaction()
      absent <- tx1.getVertex(id("x"))
      _ <- commit(db)(_.addVertex(id("x"), "person"))
      _ = tx1.addVertex(id("y"), "person")
      err <- tx1.commit().failed
      _ <- waitForTransactionsToComplete()
      y <- db.getVertex(id("y"))
    yield
      absent should be(None)
      err shouldBe a[ReadConflict]
      y should be(None)

  atest("withRetries reruns the closure after a ReadConflict, then commits"):
    given ExecutionContext = executionContext
    val runs = AtomicInteger()
    for
      db <- newDatabase()
      _ <- commit(db): tx =>
        tx.addVertex(id("a"), "person", Map("p" -> str("1")))
        tx.addVertex(id("b"), "person")
      result <- db.withRetries(): tx =>
        val run = runs.incrementAndGet()
        for
          p <- tx.vertexProperty(id("a"), "p")
          // The first run's read goes stale before it commits
          _ <- if run == 1 then commit(db)(_.setVertexProperty(id("a"), "p", str("2"))) else Future.unit
          _ = tx.setVertexProperty(id("b"), "copy", p.get)
        yield
          p.get
      _ <- waitForTransactionsToComplete()
      copied <- db.vertexProperty(id("b"), "copy")
    yield
      runs.get should be(2)
      result should be(str("2"))
      copied should be(Some(str("2")))

  atest("two transactions first using one label at once both commit, with one label host"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      tx1 = db.newTransaction()
      tx2 = db.newTransaction()
      _ = tx1.addVertex(id("a"), "fresh")
      _ = tx2.addVertex(id("b"), "fresh")
      _ <- tx1.commit().zip(tx2.commit())
      _ <- waitForTransactionsToComplete()
      labels <- db.indexes.tree(IndexKind.VertexLabel).flatMap(_.foldLeft(Vector.empty[Key])(_ ++ _.keys))
      host <- db.indexes.tree(IndexKind.VertexLabel).flatMap(_.get(Key("fresh")))
      tree <- db.indexes.labelTree(KeyValueObjectPointer(host.get.value.bytes))
      ids <- tree.foldLeft(Set.empty[Key])(_ ++ _.keys)
    yield
      labels should be(Vector(Key("fresh")))
      ids should be(Set(key(id("a")), key(id("b"))))

  atest("a retry after an unknown outcome recognises its own vertex and edge, and only its own"):
    given ExecutionContext = executionContext
    val token = UUID.randomUUID()
    val ops = Vector(Operation.AddVertex(id("v"), "person", Map()),
      Operation.AddEdge(id("e"), "knows", id("v"), id("a"), Map()))
    for
      db <- newDatabase()
      _ <- commit(db)(_.addVertex(id("a"), "person"))
      first <- new CommitAttempt(db, ops, token, false).run()
      _ <- waitForTransactionsToComplete()
      vBefore <- revision(db, id("v"))
      aBefore <- revision(db, id("a"))
      again <- new CommitAttempt(db, ops, token, true).run()
      _ <- waitForTransactionsToComplete()
      vAfter <- revision(db, id("v"))
      aAfter <- revision(db, id("a"))
      other <- new CommitAttempt(db, ops, UUID.randomUUID(), true).run().failed
    yield
      first should be(AttemptOutcome.Committed)
      again should be(AttemptOutcome.Committed)
      vAfter should be(vBefore)
      aAfter should be(aBefore)
      // Not its own, but the earlier attempt's vertex may have been removed and the id taken again since
      other shouldBe a[CommitOutcomeUnknown]

  atest("a retry after an unknown outcome takes a removal as applied when its target is gone"):
    given ExecutionContext = executionContext
    val token = UUID.randomUUID()
    val remove = Vector(Operation.RemoveEdge(id("e")))
    for
      db <- newDatabase()
      _ <- commit(db): tx =>
        tx.addVertex(id("a"), "person")
        tx.addVertex(id("b"), "person")
        tx.addEdge(id("e"), "knows", id("a"), id("b"))
      first <- new CommitAttempt(db, remove, token, false).run()
      _ <- waitForTransactionsToComplete()
      entry <- db.reads.indexEntry(IndexKind.Edge, id("e"))
      own <- new CommitAttempt(db, remove, token, true).run()
      // Another transaction's tombstone, or none: applied only when the attempt may have committed
      looser <- new CommitAttempt(db, remove, UUID.randomUUID(), true).run()
      strict <- new CommitAttempt(db, remove, UUID.randomUUID(), false).run().failed
      missing <- new CommitAttempt(db, Vector(Operation.RemoveEdge(id("never"))), token, true).run()
    yield
      first should be(AttemptOutcome.Committed)
      entry.map(_.entry) should be(Some(IndexEntry.Removed(token)))
      own should be(AttemptOutcome.Committed)
      looser should be(AttemptOutcome.Committed)
      strict shouldBe a[EdgeNotFound]
      missing should be(AttemptOutcome.Committed)

  atest("a retry after an unknown outcome of property changes alone replays them"):
    given ExecutionContext = executionContext
    val ops = Vector(Operation.SetVertexProperty(id("a"), "p", str("2")))
    for
      db <- newDatabase()
      _ <- commit(db)(_.addVertex(id("a"), "person", Map("p" -> str("1"))))
      outcome <- new CommitAttempt(db, ops, UUID.randomUUID(), true).run()
      _ <- waitForTransactionsToComplete()
      p <- db.vertexProperty(id("a"), "p")
    yield
      outcome should be(AttemptOutcome.Committed)
      p should be(Some(str("2")))

  atest("reads in a transaction are remembered: a later commit by another does not change them"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      _ <- commit(db): tx =>
        tx.addVertex(id("a"), "person", Map("p" -> str("1")))
        tx.addVertex(id("b"), "person")
        tx.addEdge(id("e"), "knows", id("a"), id("b"), Map("x" -> str("1")))
      tx = db.newTransaction()
      p1 <- tx.vertexProperty(id("a"), "p")
      x1 <- tx.edgeProperty(id("e"), "x")
      out1 <- edges(tx, id("a"), Direction.Out)
      _ <- commit(db): other =>
        other.setVertexProperty(id("a"), "p", str("2"))
        other.setEdgeProperty(id("e"), "x", str("2"))
        other.addEdge(id("f"), "knows", id("a"), id("b"))
      p2 <- tx.vertexProperty(id("a"), "p")
      x2 <- tx.edgeProperty(id("e"), "x")
      out2 <- edges(tx, id("a"), Direction.Out)
      outside <- db.vertexProperty(id("a"), "p")
    yield
      p1 should be(Some(str("1")))
      p2 should be(p1)
      x2 should be(x1)
      out2 should be(out1)
      outside should be(Some(str("2")))

  atest("a buffered removal of a missing edge fails the commit, not the transaction's other reads"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      _ <- commit(db)(_.addVertex(id("a"), "person"))
      tx = db.newTransaction()
      _ = tx.removeEdge(id("missing"))
      found <- tx.getVertex(id("a"))
      missing <- tx.getEdge(id("missing"))
      err <- tx.commit().failed
    yield
      found should be(Some(Vertex(id("a"), "person")))
      missing should be(None)
      err shouldBe a[EdgeNotFound]

  atest("an index key read as absent and taken between plan and staging fails ReadConflict"):
    given ExecutionContext = executionContext
    val attempts = AtomicInteger()
    for
      db <- newDatabase()
      tx = db.newTransaction()
      _ <- tx.getVertex(id("x"))
      err <- commitRacing(db, tx, Vector(Operation.AddVertex(id("y"), "person", Map())), attempts):
        _.addVertex(id("x"), "person")
      .failed
    yield
      err shouldBe a[ReadConflict]

  atest("a vertex read and written, changed between plan and staging, fails ReadConflict"):
    given ExecutionContext = executionContext
    val attempts = AtomicInteger()
    for
      db <- newDatabase()
      _ <- commit(db)(_.addVertex(id("a"), "person", Map("p" -> str("1"))))
      tx = db.newTransaction()
      _ <- tx.vertexProperty(id("a"), "p")
      err <- commitRacing(db, tx, Vector(Operation.SetVertexProperty(id("a"), "q", str("1"))), attempts):
        _.setVertexProperty(id("a"), "p", str("2"))
      .failed
      q <- db.vertexProperty(id("a"), "q")
    yield
      err shouldBe a[ReadConflict]
      q should be(None)

  atest("a blindly written hub changed between plan and staging is a collision, replayed to commit"):
    given ExecutionContext = executionContext
    val attempts = AtomicInteger()
    for
      db <- newDatabase()
      _ <- commit(db): tx =>
        Seq("hub", "a", "b").foreach(v => tx.addVertex(id(v), "person"))
      tx = db.newTransaction()
      // The caller reads `a`, but only blindly writes the hub
      _ <- tx.getVertex(id("a"))
      _ <- commitRacing(db, tx, Vector(Operation.AddEdge(id("e1"), "knows", id("a"), id("hub"), Map())), attempts):
        _.addEdge(id("e2"), "knows", id("b"), id("hub"))
      _ <- waitForTransactionsToComplete()
      into <- edges(db, id("hub"), Direction.In)
    yield
      attempts.get should be(2)
      into.map(_.id).toSet should be(Set(id("e1"), id("e2")))

  atest("concurrent first commits into the empty indexes of new databases all commit"):
    given ExecutionContext = executionContext
    // A commit that reads an index empty and plans its initial node, while another commit creates that node in the
    // moment before its staging reads the root again, finds the node there: a collision, which the next attempt
    // inserts past. The moment is short, so each round staggers the commits of a new database over a few milliseconds
    def round(n: Int): Future[Int] =
      for
        db <- newDatabase(s"g$n")
        _ <- Future.sequence((1 to 8).map: i =>
          CommitLoop.delay(Duration(ThreadLocalRandom.current().nextLong(15000), TimeUnit.MICROSECONDS)).flatMap: _ =>
            val tx = db.newTransaction()
            tx.addVertex(id(s"v$i"), "person")
            tx.commit())
        _ <- waitForTransactionsToComplete()
        found <- Future.sequence((1 to 8).map(i => db.getVertex(id(s"v$i"))))
      yield
        found.flatten.size
    (1 to 20).foldLeft(Future.successful(Vector.empty[Int])): (acc, n) =>
      acc.flatMap(sizes => round(n).map(sizes :+ _))
    .map: sizes =>
      sizes should be(Vector.fill(20)(8))

  /** Gives the vertex an empty property tree: a host whose tree has no node yet */
  private def withEmptyTree(db: GraphDatabase, v: GraphId)(using ExecutionContext): Future[KeyValueObjectPointer] =
    given tx: Transaction = db.client.newTransaction()
    for
      rv <- db.reads.vertex(v).map(_.get)
      host <- PropertyTree.newHost(db.client, db.nodeAllocator, db.limits.config.propertyTreeNodeSize, Map())
      record = rv.record.copy(properties = PropertySet.Tree(host))
      _ = tx.overwrite(rv.pointer, rv.state.revision, DataBuffer(RecordCodec.encode(record)))
      _ <- tx.commit()
      _ <- waitForTransactionsToComplete()
    yield
      host

  /** The revision of a property tree host's root key */
  private def rootRevision(db: GraphDatabase, host: KeyValueObjectPointer)(using ExecutionContext): Future[ObjectRevision] =
    db.client.read(host).map(_.contents(Indexes.RootKey).revision)

  atest("a key read absent from an empty tree records the root as the read that found it empty"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      _ <- commit(db)(_.addVertex(id("a"), "person"))
      host <- withEmptyTree(db, id("a"))
      before <- rootRevision(db, host)
      // The tree's first insert lands right after the read found the tree empty
      reads = new TransactionReads(db.client, db.reads, once(commit(db)(_.setVertexProperty(id("a"), "k", str("v")))))
      value <- reads.propertyValue(PropertySet.Tree(host), "k")
      after <- rootRevision(db, host)
    yield
      value should be(None)
      after should not be(before)
      reads.readSet.emptyTrees(host.id)._2 should be(before)

  atest("a key read absent from an empty tree, then inserted by another commit, fails ReadConflict"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      _ <- commit(db): tx =>
        tx.addVertex(id("a"), "person")
        tx.addVertex(id("b"), "person")
      _ <- withEmptyTree(db, id("a"))
      tx1 = db.newTransaction()
      absent <- tx1.vertexProperty(id("a"), "k")
      _ <- commit(db)(_.setVertexProperty(id("a"), "k", str("v")))
      _ = tx1.setVertexProperty(id("b"), "q", str("1"))
      err <- tx1.commit().failed
    yield
      absent should be(None)
      err shouldBe a[ReadConflict]

  atest("after an unknown outcome without proof, a changed read the replay does not write fails CommitOutcomeUnknown"):
    given ExecutionContext = executionContext
    val runs = AtomicInteger()
    for
      db <- newDatabase()
      _ <- commit(db): tx =>
        tx.addVertex(id("a"), "person", Map("p" -> str("1")))
        tx.addVertex(id("b"), "person")
      tx = db.newTransaction()
      _ <- tx.vertexProperty(id("a"), "p")
      // As the earlier attempt's own commit may have changed it
      _ <- commit(db)(_.setVertexProperty(id("a"), "p", str("2")))
      ops = Vector(Operation.SetVertexProperty(id("b"), "q", str("1")))
      err <- new CommitAttempt(db, ops, tx.token, true, readSet = tx.readSet).run().failed
      _ <- waitForTransactionsToComplete()
      q <- db.vertexProperty(id("b"), "q")
      retried <- db.withRetries(): _ =>
        runs.incrementAndGet()
        Future.failed[Unit](CommitOutcomeUnknown())
      .failed
    yield
      err shouldBe a[CommitOutcomeUnknown]
      q should be(None)
      retried shouldBe a[CommitOutcomeUnknown]
      runs.get should be(1)

  atest("after an unknown outcome, a missing vertex or edge or an id in use fails CommitOutcomeUnknown"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      _ <- commit(db)(_.addVertex(id("a"), "person"))
      // Each may be the earlier attempt's own commit: it removed the edge or vertex, or created the id
      attempt = (ops: Vector[Operation]) => new CommitAttempt(db, ops, UUID.randomUUID(), true).run().failed
      noEdge <- attempt(Vector(Operation.SetEdgeProperty(id("e"), "k", str("v"))))
      noVertex <- attempt(Vector(Operation.SetVertexProperty(id("x"), "k", str("v"))))
      inUse <- attempt(Vector(Operation.AddVertex(id("a"), "person", Map())))
      fresh <- new CommitAttempt(db, Vector(Operation.SetEdgeProperty(id("e"), "k", str("v"))), UUID.randomUUID(),
        false).run().failed
    yield
      noEdge shouldBe a[CommitOutcomeUnknown]
      noVertex shouldBe a[CommitOutcomeUnknown]
      inUse shouldBe a[CommitOutcomeUnknown]
      fresh shouldBe a[EdgeNotFound]

  atest("a transaction that only reads fails ReadConflict at commit when what it read changed"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      _ <- commit(db)(_.addVertex(id("a"), "person", Map("p" -> str("1"))))
      unchanged = db.newTransaction()
      _ <- unchanged.vertexProperty(id("a"), "p")
      _ <- unchanged.commit()
      changed = db.newTransaction()
      _ <- changed.vertexProperty(id("a"), "p")
      absent = db.newTransaction()
      _ <- absent.getVertex(id("b"))
      _ <- commit(db): tx =>
        tx.setVertexProperty(id("a"), "p", str("2"))
        tx.addVertex(id("b"), "person")
      err <- changed.commit().failed
      absentErr <- absent.commit().failed
    yield
      err shouldBe a[ReadConflict]
      absentErr shouldBe a[ReadConflict]

  atest("a transaction that only reads, retried after an unknown outcome, fails ReadConflict when its read changed"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      _ <- commit(db)(_.addVertex(id("a"), "person", Map("p" -> str("1"))))
      tx = db.newTransaction()
      _ <- tx.vertexProperty(id("a"), "p")
      _ <- commit(db)(_.setVertexProperty(id("a"), "p", str("2")))
      // As the commit loop runs the attempt after one whose outcome was unknown: an attempt of checks alone writes
      // nothing, so the change is not its own
      err <- new CommitAttempt(db, Vector(), tx.token, true, readSet = tx.readSet).run().failed
      unchanged = db.newTransaction()
      _ <- unchanged.vertexProperty(id("a"), "p")
      outcome <- new CommitAttempt(db, Vector(), unchanged.token, true, readSet = unchanged.readSet).run()
    yield
      err shouldBe a[ReadConflict]
      outcome should be(AttemptOutcome.Committed)

  atest("a transaction whose writes change nothing still fails ReadConflict when what it read changed"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      _ <- commit(db)(_.addVertex(id("a"), "person", Map("p" -> str("1"))))
      tx = db.newTransaction()
      _ <- tx.vertexProperty(id("a"), "p")
      // Removing a key the vertex does not hold stages nothing
      _ = tx.removeVertexProperty(id("a"), "absent")
      _ <- commit(db)(_.setVertexProperty(id("a"), "p", str("2")))
      err <- tx.commit().failed
    yield
      err shouldBe a[ReadConflict]

  atest("removing a vertex whose property tree is empty, racing the tree's first insert, orphans nothing"):
    given ExecutionContext = executionContext
    val attempts = AtomicInteger()
    @volatile var leaf: Option[ObjectPointer] = None
    for
      db <- newDatabase()
      _ <- commit(db)(_.addVertex(id("a"), "person"))
      host <- withEmptyTree(db, id("a"))
      // The tree's first insert lands between the removal's plan, which read the tree empty, and its staging
      race = once:
        commit(db)(_.setVertexProperty(id("a"), "k", str("v")))
          .flatMap(_ => db.reads.treeLeaves(host)).map(found => leaf = found._2.headOption.map(_.pointer))
      _ <- CommitLoop.run(10, _ => Duration.Zero, may =>
        attempts.incrementAndGet()
        new CommitAttempt(db, Vector(Operation.RemoveVertex(id("a"))), UUID.randomUUID(), may.isDefined, race).run())
      _ <- waitForTransactionsToComplete()
      vertex <- db.getVertex(id("a"))
      hostNow <- db.client.readMetadataOptional(host)
      leafNow <- db.client.readMetadataOptional(leaf.get)
    yield
      attempts.get should be(2)
      vertex should be(None)
      hostNow should be(None)
      leafNow should be(None)

  atest("a key read absent from an empty tree whose vertex is removed fails ReadConflict when a first insert races"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      _ <- commit(db)(_.addVertex(id("a"), "person"))
      _ <- withEmptyTree(db, id("a"))
      tx = db.newTransaction()
      absent <- tx.vertexProperty(id("a"), "k")
      // The first insert lands after the attempt's validation, just before it commits
      race = once(commit(db)(_.setVertexProperty(id("a"), "k", str("v"))))
      err <- CommitLoop.run(10, _ => Duration.Zero, may =>
        new CommitAttempt(db, Vector(Operation.RemoveVertex(id("a"))), tx.token, may.isDefined, readSet = tx.readSet,
          beforeCommit = race).run()).failed
      _ <- waitForTransactionsToComplete()
      k <- db.vertexProperty(id("a"), "k")
    yield
      absent should be(None)
      err shouldBe a[ReadConflict]
      k should be(Some(str("v")))

  atest("after an unknown outcome, a tree read empty and since filled is tolerated when the replay writes that tree"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      _ <- commit(db)(_.addVertex(id("a"), "person"))
      _ <- withEmptyTree(db, id("a"))
      tx = db.newTransaction()
      _ <- tx.vertexProperty(id("a"), "k")
      ops = Vector(Operation.SetVertexProperty(id("a"), "k", str("v")))
      // As the earlier attempt, whose outcome was unknown, did
      _ <- commit(db)(_.setVertexProperty(id("a"), "k", str("v")))
      outcome <- new CommitAttempt(db, ops, tx.token, true, readSet = tx.readSet).run()
      _ <- waitForTransactionsToComplete()
      k <- db.vertexProperty(id("a"), "k")
    yield
      outcome should be(AttemptOutcome.Committed)
      k should be(Some(str("v")))

  /** The label key's value in the label index of `kind` */
  private def labelState(db: GraphDatabase, kind: IndexKind, label: String)
                        (using ExecutionContext): Future[ValueState] =
    db.indexes.tree(kind).flatMap(_.get(Key(label))).map(_.getOrElse(fail(s"no label key for $label")))

  private def labelHost(state: ValueState): KeyValueObjectPointer = KeyValueObjectPointer(state.value.bytes)

  /** Deletes the label's tree (`LabelDeletion.deleteIfEmpty`), its state read just before, once only. The outcome and
    * the label's state as read are kept in `outcome` and `deleted`
    */
  private def deletion(db: GraphDatabase, kind: IndexKind, label: String,
                       outcome: AtomicReference[Option[LabelDeletion.Outcome]],
                       deleted: AtomicReference[Option[ValueState]])(using ExecutionContext): () => Future[Unit] =
    once:
      for
        state <- labelState(db, kind, label)
        o <- LabelDeletion.deleteIfEmpty(db, kind, Key(label), state)
        _ <- waitForTransactionsToComplete()
      yield
        deleted.set(Some(state))
        outcome.set(Some(o))

  private def labelled(db: GraphDatabase, label: String)(using ExecutionContext): Future[Set[GraphId]] =
    var found = Set.empty[GraphId]
    db.foreachVertexWithLabel(label)(v => Future.successful { found += v.id }).map(_ => found)

  private def edgesLabelled(db: GraphDatabase, label: String)(using ExecutionContext): Future[Set[GraphId]] =
    var found = Set.empty[GraphId]
    db.foreachEdgeWithLabel(label)(e => Future.successful { found += e.id }).map(_ => found)

  atest("a commit racing the deletion of its label's tree retries into a new tree"):
    given ExecutionContext = executionContext
    val attempts = AtomicInteger()
    val outcome = AtomicReference(Option.empty[LabelDeletion.Outcome])
    val deleted = AtomicReference(Option.empty[ValueState])
    for
      db <- newDatabase()
      _ <- commit(db)(_.addVertex(id("a"), "temp"))
      _ <- commit(db)(_.removeVertex(id("a")))
      tx = db.newTransaction()
      race = deletion(db, IndexKind.VertexLabel, "temp", outcome, deleted)
      _ <- CommitLoop.run(10, _ => Duration.Zero, may =>
        attempts.incrementAndGet()
        new CommitAttempt(db, Vector(Operation.AddVertex(id("b"), "temp", Map())), tx.token, may.isDefined, race,
          readSet = tx.readSet).run())
      _ <- waitForTransactionsToComplete()
      walked <- labelled(db, "temp")
      now <- labelState(db, IndexKind.VertexLabel, "temp")
    yield
      outcome.get should be(Some(LabelDeletion.Outcome.Deleted))
      attempts.get should be(2)
      walked should be(Set(id("b")))
      labelHost(now) should not be (labelHost(deleted.get.get))

  atest("a commit racing the deletion of its edge label's tree retries into a new tree"):
    given ExecutionContext = executionContext
    val attempts = AtomicInteger()
    val outcome = AtomicReference(Option.empty[LabelDeletion.Outcome])
    val deleted = AtomicReference(Option.empty[ValueState])
    for
      db <- newDatabase()
      _ <- commit(db): tx =>
        tx.addVertex(id("x"), "person")
        tx.addVertex(id("y"), "person")
        tx.addEdge(id("a"), "temp", id("x"), id("y"))
      _ <- commit(db)(_.removeEdge(id("a")))
      tx = db.newTransaction()
      race = deletion(db, IndexKind.EdgeLabel, "temp", outcome, deleted)
      _ <- CommitLoop.run(10, _ => Duration.Zero, may =>
        attempts.incrementAndGet()
        new CommitAttempt(db, Vector(Operation.AddEdge(id("b"), "temp", id("x"), id("y"), Map())), tx.token,
          may.isDefined, race, readSet = tx.readSet).run())
      _ <- waitForTransactionsToComplete()
      walked <- edgesLabelled(db, "temp")
      now <- labelState(db, IndexKind.EdgeLabel, "temp")
    yield
      outcome.get should be(Some(LabelDeletion.Outcome.Deleted))
      attempts.get should be(2)
      walked should be(Set(id("b")))
      labelHost(now) should not be (labelHost(deleted.get.get))

  atest("a commit whose label tree is deleted after staging retries into a new tree"):
    given ExecutionContext = executionContext
    val outcome = AtomicReference(Option.empty[LabelDeletion.Outcome])
    val deleted = AtomicReference(Option.empty[ValueState])
    for
      db <- newDatabase()
      _ <- commit(db)(_.addVertex(id("a"), "temp"))
      _ <- commit(db)(_.removeVertex(id("a")))
      tx = db.newTransaction()
      race = deletion(db, IndexKind.VertexLabel, "temp", outcome, deleted)
      _ <- CommitLoop.run(10, _ => Duration.Zero, may =>
        new CommitAttempt(db, Vector(Operation.AddVertex(id("b"), "temp", Map())), tx.token, may.isDefined,
          readSet = tx.readSet, beforeCommit = race).run())
      _ <- waitForTransactionsToComplete()
      walked <- labelled(db, "temp")
      now <- labelState(db, IndexKind.VertexLabel, "temp")
    yield
      outcome.get should be(Some(LabelDeletion.Outcome.Deleted))
      walked should be(Set(id("b")))
      labelHost(now) should not be (labelHost(deleted.get.get))

  atest("a commit whose label key is deleted after staging, its tree kept, fails the key guard and retries"):
    given ExecutionContext = executionContext
    val attempts = AtomicInteger()
    for
      db <- newDatabase()
      _ <- commit(db)(_.addVertex(id("a"), "temp"))
      _ <- commit(db)(_.removeVertex(id("a")))
      before <- labelState(db, IndexKind.VertexLabel, "temp")
      // Only the label key goes: the tree's host and nodes stay, so only the key requirement stops the insert
      race = once:
        db.client.transact: tx =>
          given Transaction = tx
          db.indexes.tree(IndexKind.VertexLabel)
            .flatMap(_.prepareUpdates(Nil, Nil, deletesAtRevision = List(Key("temp") -> before.revision)))
        .flatMap(_ => waitForTransactionsToComplete())
      tx = db.newTransaction()
      _ <- CommitLoop.run(10, _ => Duration.Zero, may =>
        attempts.incrementAndGet()
        new CommitAttempt(db, Vector(Operation.AddVertex(id("b"), "temp", Map())), tx.token, may.isDefined,
          readSet = tx.readSet, beforeCommit = race).run())
      _ <- waitForTransactionsToComplete()
      walked <- labelled(db, "temp")
      now <- labelState(db, IndexKind.VertexLabel, "temp")
    yield
      attempts.get should be(2)
      walked should be(Set(id("b")))
      labelHost(now) should not be (labelHost(before))
