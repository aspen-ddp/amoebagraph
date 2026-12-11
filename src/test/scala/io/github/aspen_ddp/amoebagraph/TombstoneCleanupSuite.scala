package io.github.aspen_ddp.amoebagraph

import com.google.protobuf.ByteString
import io.github.aspen_ddp.amoebagraph.error.CommitOutcomeUnknown
import io.github.aspen_ddp.amoebagraph.impl.{IndexKind, Limits}
import io.github.aspen_ddp.amoebagraph.impl.commit.{AttemptOutcome, CommitAttempt, CommitLoop, Operation}
import io.github.aspen_ddp.amoebagraph.impl.records.{IndexEntry, RecordCodec}
import io.github.aspen_ddp.aspen.common.objects.Key

import java.util.UUID
import java.util.concurrent.atomic.AtomicBoolean
import scala.concurrent.{ExecutionContext, Future}
import scala.concurrent.duration.*
import scala.util.{Failure, Success, Try}

/** `GraphDatabase.startTombstoneCleanup`: the tombstones a process's own commits write are queued and deleted once
  * past the queue delay, and the periodic sweep gets the rest. The clock is the wall clock moved forward by an offset
  * the test sets, and the queue is drained on demand (`drainNow`) rather than by its timer.
  */
class TombstoneCleanupSuite extends GraphTestSuite:

  /** Small objects and limits, so a vertex with a few large neighbours is over a small byte budget, as in
    * `DurableRemovalSuite`
    */
  override def testPoolMaxSliceSize: Option[Int] = Some(8 * 1024)

  override def defaultConfig: DatabaseConfig =
    super.defaultConfig.copy(vertexEmbeddedPropertiesLimit = 2 * 1024, edgeEmbeddedPropertiesLimit = 1024,
      propertyTreeNodeSize = 4 * 1024, embeddedValueLimit = 512, propertyKeyLimit = 256,
      indexedValueLimit = 8)

  private val settings = TombstoneCleanupSettings(batchPause = Duration.Zero)

  /** The wall clock, `offset` ahead */
  private class Clock:
    @volatile var offset: FiniteDuration = Duration.Zero
    val now: () => Long = () => System.currentTimeMillis() + offset.toMillis

  private def id(s: String): GraphId = GraphId(ByteString.copyFromUtf8(s))
  private def str(s: String): ByteString = ByteString.copyFromUtf8(s)
  private def filled(size: Int, b: Int): ByteString = ByteString.copyFrom(Array.fill[Byte](size)(b.toByte))

  private def commit(db: GraphDatabase)(ops: GraphTransaction => Unit)(using ExecutionContext): Future[Unit] =
    val tx = db.newTransaction()
    ops(tx)
    tx.commit().flatMap(_ => waitForTransactionsToComplete())

  private def drain(cleanup: TombstoneCleanup)(using ExecutionContext): Future[Int] =
    cleanup.drainNow().flatMap(n => waitForTransactionsToComplete().map(_ => n))

  private def tombstones(db: GraphDatabase, kind: IndexKind)(using ExecutionContext): Future[Vector[(Key, UUID)]] =
    var found = Vector.empty[(Key, UUID)]
    db.indexes.tree(kind).flatMap: t =>
      t.foreach: (_, key, vs) =>
        RecordCodec.decodeIndexEntry(vs.value.bytes) match
          case IndexEntry.Removed(token) => found :+= key -> token
          case _ =>
        Future.unit
    .map(_ => found)

  private def allTombstones(db: GraphDatabase)(using ExecutionContext): Future[Vector[(Key, UUID)]] =
    tombstones(db, IndexKind.Vertex).zipWith(tombstones(db, IndexKind.Edge))(_ ++ _)

  /** Vertices a, b, c and d, an edge x from c to d */
  private def graph()(using ExecutionContext): Future[GraphDatabase] =
    for
      db <- newDatabase()
      _ <- commit(db): tx =>
        Vector("a", "b", "c", "d").foreach(v => tx.addVertex(id(v), "person"))
        tx.addEdge(id("x"), "knows", id("c"), id("d"))
    yield
      db

  /** Removes vertices a and b and edge x */
  private def removeThree(db: GraphDatabase)(using ExecutionContext): Future[Unit] =
    commit(db): tx =>
      tx.removeVertex(id("a"))
      tx.removeVertex(id("b"))
      tx.removeEdge(id("x"))

  atest("removals are deleted after the queue delay without a sweep"):
    given ExecutionContext = executionContext
    val clock = Clock()
    for
      db <- graph()
      cleanup = db.startTombstoneCleanup(settings, clock.now)
      _ <- removeThree(db)
      queued = cleanup.queued
      before <- allTombstones(db)
      early <- drain(cleanup)
      _ = clock.offset = 4.minutes
      deleted <- drain(cleanup)
      after <- allTombstones(db)
      _ = cleanup.stop()
    yield
      queued should be (3)
      before.size should be (3)
      early should be (0)
      deleted should be (3)
      after shouldBe empty
      cleanup.queued should be (0)

  atest("nothing is queued while the service is off"):
    given ExecutionContext = executionContext
    for
      db <- graph()
      _ <- removeThree(db)
      cleanup = db.startTombstoneCleanup(settings)
      queued = cleanup.queued
      _ = cleanup.stop()
    yield
      queued should be (0)

  atest("a durable removal's commit queues nothing"):
    given ExecutionContext = executionContext
    for
      probe <- newDatabase("probe")
      budget = Limits.minTransactionBytes(probe.limits.objectLimit, probe.limits.indexNodeSize)
      db <- newDatabase(config = _.copy(maxTransactionBytes = budget.toInt))
      // Each neighbour holds about 1.5 KiB of properties, and an inline removal rewrites every one of them
      count = (budget / 1500).toInt + 2
      ns = (1 to count).toVector.map(i => id(s"n$i"))
      _ <- commit(db): tx =>
        Vector("v", "w", "u").foreach(v => tx.addVertex(id(v), "person"))
        tx.addEdge(id("x"), "knows", id("w"), id("u"))
      // A neighbour and its edge a commit, each within the small budget
      _ <- ns.zipWithIndex.foldLeft(Future.unit): (done, ni) =>
        val (n, i) = ni
        done.flatMap: _ =>
          commit(db): tx =>
            tx.addVertex(n, "person", (1 to 3).map(k => s"p$k" -> filled(500, i + k)).toMap)
            tx.addEdge(id(s"e-${n.bytes.toStringUtf8}"), "knows", id("v"), n)
      cleanup = db.startTombstoneCleanup(settings)
      // v goes durably; the edge x, removed inline in the same commit, gets the same token and waits with it
      _ <- commit(db): tx =>
        tx.removeVertex(id("v"))
        tx.removeEdge(id("x"))
      register <- db.reads.removals()
      queued = cleanup.queued
      _ = cleanup.stop()
    yield
      register.entries should not be empty
      queued should be (0)

  atest("a commit that only reads or sets properties queues nothing"):
    given ExecutionContext = executionContext
    for
      db <- graph()
      cleanup = db.startTombstoneCleanup(settings)
      reader = db.newTransaction()
      _ <- reader.getVertex(id("a"))
      _ <- reader.commit()
      _ <- commit(db): tx =>
        tx.setVertexProperty(id("a"), "p", str("1"))
        tx.setEdgeProperty(id("x"), "q", str("2"))
      queued = cleanup.queued
      _ = cleanup.stop()
    yield
      queued should be (0)

  atest("a full queue drops, and a sweep deletes what was dropped"):
    given ExecutionContext = executionContext
    val clock = Clock()
    val vs = Vector("p1", "p2", "p3", "p4")
    for
      db <- newDatabase()
      _ <- commit(db)(tx => vs.foreach(v => tx.addVertex(id(v), "person")))
      cleanup = db.startTombstoneCleanup(settings.copy(queueCapacity = 2), clock.now)
      _ <- commit(db)(tx => vs.foreach(v => tx.removeVertex(id(v))))
      queued = cleanup.queued
      dropped = cleanup.dropped
      _ = clock.offset = 2.hours
      report <- cleanup.sweepNow()
      _ <- waitForTransactionsToComplete()
      after <- allTombstones(db)
      _ = cleanup.stop()
    yield
      queued should be (2)
      dropped should be (2)
      report.deleted should be (4)
      after shouldBe empty

  atest("a second start is refused; stop allows a new start"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      first = db.startTombstoneCleanup(settings)
      refused = Try(db.startTombstoneCleanup(settings))
      _ = first.stop()
      second = Try(db.startTombstoneCleanup(settings))
      _ = second.foreach(_.stop())
    yield
      refused.failed.get shouldBe an[IllegalStateException]
      second.isSuccess should be (true)

  atest("after stop nothing more is deleted"):
    given ExecutionContext = executionContext
    val clock = Clock()
    for
      db <- graph()
      cleanup = db.startTombstoneCleanup(settings, clock.now)
      _ <- commit(db)(_.removeVertex(id("a")))
      queued = cleanup.queued
      _ = cleanup.stop()
      _ = clock.offset = 4.minutes
      deleted <- drain(cleanup)
      after <- tombstones(db, IndexKind.Vertex)
    yield
      queued should be (1)
      deleted should be (0)
      after.size should be (1)

  atest("an add whose outcome was unknown does not come back after removal and cleanup"):
    given ExecutionContext = executionContext
    val clock = Clock()
    val first = AtomicBoolean(true)
    @volatile var deleted = -1
    for
      db <- newDatabase()
      cleanup = db.startTombstoneCleanup(settings, clock.now)
      ops = Vector(Operation.AddVertex(id("a"), "person", Map()))
      token = UUID.randomUUID()
      // The first attempt commits but reports Unknown; before the retry, another transaction removes the vertex and
      // the queue deletes its tombstone, the clock past the queue delay
      result <- CommitLoop.run(10, _ => Duration.Zero, may =>
        if first.compareAndSet(true, false) then
          for
            outcome <- new CommitAttempt(db, ops, token, may.isDefined).run()
            _ <- waitForTransactionsToComplete()
            _ <- commit(db)(_.removeVertex(id("a")))
            _ = clock.offset = 4.minutes
            n <- drain(cleanup)
          yield
            outcome should be (AttemptOutcome.Committed)
            deleted = n
            AttemptOutcome.Unknown
        else
          new CommitAttempt(db, ops, token, may.isDefined).run()
      , now = clock.now).transform(t => Success(t))
      _ <- waitForTransactionsToComplete()
      vertex <- db.getVertex(id("a"))
      _ = cleanup.stop()
    yield
      deleted should be (1)
      result match
        case Success(_) | Failure(_: CommitOutcomeUnknown) =>
        case Failure(e) => fail(s"unexpected failure $e")
      vertex should be (None)


  /** Runs the commit loop over `ops` as `GraphTransaction.commit` does, on `clock`, but with `first` as the first
    * attempt: it reports `Unknown` whatever it did, and what it read of the added ids' keys (`addedIndexReads`, None if
    * it staged no attempt) is given to every later attempt. Later attempts run `afterPlan` between plan and staging
    */
  private def unknownFirst(db: GraphDatabase, ops: Vector[Operation], token: UUID, clock: Clock,
                           afterPlan: () => Future[Unit] = () => Future.unit)
                          (first: => Future[Option[CommitAttempt.IndexReads]])
                          (using ExecutionContext): Future[Try[Unit]] =
    val isFirst = AtomicBoolean(true)
    @volatile var firstReads: Option[CommitAttempt.IndexReads] = None
    CommitLoop.run(10, _ => Duration.Zero, deadline =>
      if isFirst.compareAndSet(true, false) then
        first.map: reads =>
          firstReads = reads
          AttemptOutcome.Unknown
      else
        new CommitAttempt(db, ops, token, deadline.isDefined, afterPlan, deadline = deadline,
          firstUnknownReads = firstReads).run()
    , now = clock.now).transform(t => Success(t))

  /** Runs a first attempt of `ops` that commits, then commits `remove` in another transaction */
  private def committedThenRemoved(db: GraphDatabase, ops: Vector[Operation], token: UUID)
                                  (remove: GraphTransaction => Unit)
                                  (using ExecutionContext): Future[Option[CommitAttempt.IndexReads]] =
    val attempt = new CommitAttempt(db, ops, token, false)
    for
      outcome <- attempt.run()
      _ <- waitForTransactionsToComplete()
      _ <- commit(db)(remove)
    yield
      outcome should be (AttemptOutcome.Committed)
      Some(attempt.addedIndexReads)

  atest("a retry does not re-create a vertex another transaction removed after an unknown attempt committed it"):
    given ExecutionContext = executionContext
    val ops = Vector(Operation.AddVertex(id("a"), "person", Map()))
    val token = UUID.randomUUID()
    for
      db <- newDatabase()
      result <- unknownFirst(db, ops, token, Clock()):
        committedThenRemoved(db, ops, token)(_.removeVertex(id("a")))
      _ <- waitForTransactionsToComplete()
      vertex <- db.getVertex(id("a"))
      left <- tombstones(db, IndexKind.Vertex)
    yield
      vertex should be (None)
      result.failed.get shouldBe a[CommitOutcomeUnknown]
      left.size should be (1)

  atest("a retry does not re-create an edge another transaction removed after an unknown attempt committed it"):
    given ExecutionContext = executionContext
    val ops = Vector(Operation.AddEdge(id("e"), "knows", id("a"), id("b"), Map()))
    val token = UUID.randomUUID()
    for
      db <- graph()
      result <- unknownFirst(db, ops, token, Clock()):
        committedThenRemoved(db, ops, token)(_.removeEdge(id("e")))
      _ <- waitForTransactionsToComplete()
      edge <- db.getEdge(id("e"))
      left <- tombstones(db, IndexKind.Edge)
    yield
      edge should be (None)
      result.failed.get shouldBe a[CommitOutcomeUnknown]
      left.size should be (1)

  atest("a retry adds over a tombstone that was there before an unknown attempt which did not commit"):
    given ExecutionContext = executionContext
    val ops = Vector(Operation.AddVertex(id("a"), "robot", Map()))
    val token = UUID.randomUUID()
    for
      db <- graph()
      _ <- commit(db)(_.removeVertex(id("a")))
      // The first attempt stages over the tombstone, then fails before it commits: as Aspen's unknown outcome of a
      // transaction that did not commit
      result <- unknownFirst(db, ops, token, Clock()):
        val attempt = new CommitAttempt(db, ops, token, false,
          beforeCommit = () => Future.failed(Exception("the outcome is unknown")))
        attempt.run().transform(_ => Success(Some(attempt.addedIndexReads)))
      _ <- waitForTransactionsToComplete()
      vertex <- db.getVertex(id("a"))
    yield
      result should be (Success(()))
      vertex should be (Some(Vertex(id("a"), "robot")))

  atest("an attempt whose staging ends past the unknown-outcome deadline does not commit"):
    given ExecutionContext = executionContext
    val clock = Clock()
    val ops = Vector(Operation.AddVertex(id("b"), "person", Map()))
    for
      db <- newDatabase()
      // The retry starts within the deadline; its plan and staging take it past
      result <- unknownFirst(db, ops, UUID.randomUUID(), clock,
        afterPlan = () => Future.successful { clock.offset = 3.minutes })(Future.successful(None))
      _ <- waitForTransactionsToComplete()
      vertex <- db.getVertex(id("b"))
    yield
      vertex should be (None)
      result.failed.get shouldBe a[CommitOutcomeUnknown]
