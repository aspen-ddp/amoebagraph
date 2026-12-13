package io.github.aspen_ddp.amoebagraph

import io.github.aspen_ddp.aspen.{IntegrationTestSuite, TestNetwork}
import io.github.aspen_ddp.aspen.client.{PoolObjectAllocatorId, RegisteredTypeFactory}
import io.github.aspen_ddp.aspen.common.network.{TxAccept, TxMessage}
import io.github.aspen_ddp.amoebagraph.impl.PropertyTree
import io.github.aspen_ddp.amoebagraph.impl.commit.{CommitAttempt, CommitLoop, Operation}
import io.github.aspen_ddp.amoebagraph.impl.records.{PropertySet, RecordCodec}
import io.github.aspen_ddp.aspen.client.Transaction
import io.github.aspen_ddp.aspen.common.DataBuffer
import io.github.aspen_ddp.aspen.common.objects.KeyValueObjectPointer

import java.util.concurrent.{CompletableFuture, TimeUnit}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger}
import scala.concurrent.duration.{Duration, FiniteDuration}
import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.util.{Success, Try}

/** Runs each test against a fresh in-memory Aspen system, in which `newDatabase` creates databases */
class GraphTestSuite extends IntegrationTestSuite:

  /** The client knows what it committed, so its reads see its own commits, as a production client's do. Heartbeat is
    * driven, as a production host's runs, so a transaction that stalls ends (TransactionOutcomeUnknown at the client's
    * give-up, and store expiry) rather than hanging the test
    */
  override def testHostOptions: TestNetwork.HostOptions =
    super.testHostOptions.copy(clientStatusCache = true, driveHeartbeat = Some(FiniteDuration(200, TimeUnit.MILLISECONDS)))

  /** AmoebaGraph's types, as every client of a database must register them */
  override def userTypeFactories: List[RegisteredTypeFactory] = GraphDatabase.typeFactories

  /** The default configuration, with both allocators the bootstrap pool */
  def defaultConfig: DatabaseConfig =
    val pool = PoolObjectAllocatorId(radicle.poolId)
    DatabaseConfig(indexAllocator = pool, nodeAllocator = pool)

  /** Creates a database named `name` with `config` applied to the default configuration */
  def newDatabase(name: String = "g", config: DatabaseConfig => DatabaseConfig = identity): Future[GraphDatabase] =
    given ExecutionContext = executionContext
    for
      db <- GraphDatabase.create(client, name, config(defaultConfig))
      // TestNetwork's client makes a single attempt, so reads issued before the create settles are flaky
      _ <- waitForTransactionsToComplete()
    yield
      db

  /** Holds back every Accept from `start` until `release`: no store learns a transaction's outcome, so each commit
    * vote keeps its locks, while each client still completes its commit from the commit votes alone. An abort is held
    * too: a client learns it only from the leader's resolution, after its Accepts. So a commit whose locks collide with
    * a held one's (it gets abort votes at once) completes only once the Accepts are delivered, `releaseAfter` from
    * `start` regardless. A test whose commits collide needs a short deadline; one asserting its commits did not wait
    * (`release` yields true) a long one, which a slow machine is not to reach first. Either way below the network's
    * acceptCutoff (52 s): Accepts delivered later are ignored, and the held transactions then end only at the client's
    * give-up and store expiry. Created before the commits it holds; the network's other drop rule is kept, and
    * restored on release
    */
  final class AcceptHold(releaseAfter: FiniteDuration = AcceptHold.DefaultReleaseAfter)
                        (using ec: ExecutionContext):
    private val network = net
    require(releaseAfter < network.acceptCutoff,
      s"an AcceptHold released after $releaseAfter, not before the network's acceptCutoff ${network.acceptCutoff}")
    private val previous = network.dropTxMessage
    private val lock = new Object
    private var holding = false
    private var held = List.empty[TxMessage]
    private val released = AtomicBoolean(false)
    network.dropTxMessage = m => lock.synchronized:
      m match
        case a: TxAccept if holding =>
          held = held :+ a
          true
        case _ => previous(m)

    def start(): Unit =
      lock.synchronized { holding = true }
      // On the test's context, as the network's events must be
      CompletableFuture.delayedExecutor(releaseAfter.toMillis, TimeUnit.MILLISECONDS, ec.execute(_))
        .execute(() => release())

    /** Delivers the Accepts held, once. Yields whether they were still held: false if the deadline released them */
    def release(): Boolean =
      if released.compareAndSet(false, true) then
        val toDeliver = lock.synchronized:
          holding = false
          network.dropTxMessage = previous
          held
        toDeliver.foreach(network.deliverTransactionMessage)
        true
      else
        false

  object AcceptHold:
    /** Long, for tests asserting their commits did not wait, yet below the default acceptCutoff (52 s) */
    val DefaultReleaseAfter: FiniteDuration = FiniteDuration(40, TimeUnit.SECONDS)

  /** Gives the vertex an empty property tree: a host whose tree has no node yet */
  protected def withEmptyTree(db: GraphDatabase, v: GraphId)(using ExecutionContext): Future[KeyValueObjectPointer] =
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

  /** Runs `f` the first time only, then nothing */
  protected def once(f: => Future[Unit]): () => Future[Unit] =
    val done = AtomicBoolean(false)
    () => if done.compareAndSet(false, true) then f else Future.unit

  /** Commits `ops` with the commit loop, each attempt validating `tx`'s read set and the first one running `race`
    * between its plan and its staging, or with `atCommit` once it is staged and validated, just before it commits.
    * Counts the attempts in `attempts`. A vertex removal touching more than `maxObjectsPerRemoval` objects is durable
    */
  protected def commitRacing(db: GraphDatabase, tx: GraphTransaction, ops: Vector[Operation], attempts: AtomicInteger,
                             maxObjectsPerRemoval: Int = CommitAttempt.MaxObjectsPerRemoval, atCommit: Boolean = false)
                            (race: => Future[Unit])(using ExecutionContext): Future[Unit] =
    val first = once(race)
    val none = () => Future.unit
    CommitLoop.run(10, _ => Duration.Zero, may =>
      attempts.incrementAndGet()
      new CommitAttempt(db, ops, tx.token, may.isDefined, if atCommit then none else first, readSet = tx.readSet,
        beforeCommit = if atCommit then first else none, maxObjectsPerRemoval = maxObjectsPerRemoval).run())

  /** Commits each transaction's operations with the commit loop, all at once. Every first attempt waits, staged and
    * validated, until all of them are, so they commit together, and their Accepts are held (`AcceptHold`) until every
    * first attempt has settled. Later attempts neither wait nor find anything held.
    *
    * Yields each commit's attempt count, and whether every first attempt settled while the Accepts were held: false
    * when a commit had to wait for another to finish
    */
  protected def commitTogether(db: GraphDatabase, commits: Vector[(GraphTransaction, Vector[Operation])])
                              (using ExecutionContext): Future[(Vector[Int], Boolean)] =
    commitTogetherSettled(db, commits).flatMap: (outcomes, together) =>
      Future.fromTry(Try(outcomes.map(_.get))).map(_ -> together)

  /** As `commitTogether`, yielding each commit's outcome, its attempt count or its failure, once all have settled.
    * `releaseAfter` is the hold's deadline (`AcceptHold`): short when the commits collide, since the loser learns
    * its abort only once the Accepts are delivered
    */
  protected def commitTogetherSettled(db: GraphDatabase, commits: Vector[(GraphTransaction, Vector[Operation])],
                                      releaseAfter: FiniteDuration = AcceptHold.DefaultReleaseAfter)
                                     (using ExecutionContext): Future[(Vector[Try[Int]], Boolean)] =
    val hold = AcceptHold(releaseAfter)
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
      .transform(Success(_))
    Future.sequence(loops).map(_ -> together.get)
