package io.github.aspen_ddp.amoebagraph.impl.tombstones

import io.github.aspen_ddp.amoebagraph.{GraphDatabase, GraphId, SweepReport, TombstoneCleanup, TombstoneCleanupSettings}
import io.github.aspen_ddp.amoebagraph.impl.{IndexKind, ObjectReads}
import io.github.aspen_ddp.amoebagraph.impl.commit.CommitLoop
import io.github.aspen_ddp.aspen.common.objects.{Key, ObjectRevision}
import io.github.aspen_ddp.aspen.common.util.{BackgroundTaskManager, LogRateLimit}
import scribe.Logging

import java.util.UUID
import java.util.concurrent.ThreadLocalRandom
import java.util.concurrent.atomic.AtomicBoolean
import scala.concurrent.{ExecutionContext, Future}
import scala.concurrent.duration.*
import scala.util.{Failure, Success}

/** The tombstone cleanup of one `GraphDatabase` instance: the queue of the tombstones its own commits wrote, drained
  * every `queueDelay / 2`, and the periodic sweep.
  *
  * The queue holds only tombstones of commits this process knows succeeded and that removed no vertex durably, so
  * no removal in progress holds them (no removal register read is needed) and the only rule they wait on is the
  * floor: a drain takes the entries whose commit finished `queueDelay` ago or more, and deletes those whose key still
  * holds the tombstone of the queued token and whose timestamp is at least `settings.floor` old. A batch that fails is
  * dropped, not retried: the sweep gets its keys.
  *
  * Sweeps run one at a time, each scheduled when the last ends, after a delay drawn uniformly from
  * [0.5, 1.5] x `sweepInterval`, so servers started together drift apart.
  *
  * @param now the clock, in millis, by which queue entries and tombstones are aged
  * @param onStop called once, by the first `stop`
  */
private[amoebagraph] class CleanupService(db: GraphDatabase, settings: TombstoneCleanupSettings, now: () => Long,
                                          onStop: () => Unit) extends TombstoneCleanup with Logging:

  import BackgroundTaskManager.ScheduledTask
  import CleanupService.*

  private given ExecutionContext = db.client.clientContext

  private val queue = RecentTombstones(settings.queueCapacity)
  private val overflowLog = LogRateLimit(OverflowLogPeriod.toMillis)
  private val failureLog = LogRateLimit(TombstoneSweep.FailureLogPeriod.toMillis)
  /** Whether a timer drain runs: a tick that comes while one does is skipped, so a long backlog never piles drains up */
  private val draining = AtomicBoolean(false)

  // Guarded by `this`: a timer is never scheduled after `stop`
  private var stopped = false
  private var drainTask: ScheduledTask = BackgroundTaskManager.NoTask
  private var sweepTask: ScheduledTask = BackgroundTaskManager.NoTask

  /** Starts the timers */
  def start(): Unit = synchronized:
    if !stopped then
      drainTask = db.client.backgroundTaskManager.schedulePeriodic(settings.queueDelay / 2)(timerDrain())
      scheduleSweep()

  /** Queues the keys `token`'s commit tombstoned, as of now. Never fails: an overflow is counted and logged */
  def offer(token: UUID, keys: Vector[(IndexKind, GraphId)]): Unit =
    val at = now()
    val entries = keys.map((kind, id) => QueuedTombstone(kind, id, token, at))
    // Under the lock, so nothing is queued after `stop` dropped the queue
    val taken = synchronized(if stopped then keys.size else queue.offer(entries))
    if taken < keys.size then
      overflowLog.admit().foreach: held =>
        logger.warn(s"The tombstone queue of database ${db.uuid} is full (${settings.queueCapacity} entries): " +
          s"${keys.size - taken} dropped, left to the sweep${LogRateLimit.heldText(held)}")

  def stop(): Unit =
    val first = synchronized:
      val was = stopped
      stopped = true
      drainTask.cancel()
      sweepTask.cancel()
      queue.clear()
      !was
    if first then onStop()

  def sweepNow(): Future[SweepReport] =
    for
      tombstones <- TombstoneSweep.run(db, settings.sweepMinAge, settings.batchSize, settings.batchPause, now)
      labels <- LabelSweep.run(db, settings.batchPause)
    yield
      tombstones + labels

  def queued: Int = queue.size

  def dropped: Long = queue.dropped

  private[amoebagraph] def drainNow(): Future[Int] =
    if isStopped then
      Future.successful(0)
    else
      val due = queue.takeDue(now() - settings.queueDelay.toMillis)
      // The same id may be queued more than once (removed, created again, removed again); its key holds the latest
      // token, and a batch may hold a key once
      val latest = due.groupMapReduce(e => (e.kind, e.id))(identity)((_, later) => later)
      val batches = due.map(e => (e.kind, e.id)).distinct.map(latest).groupBy(_.kind).toVector
        .sortBy(_._1.ordinal).flatMap((_, entries) => entries.grouped(settings.batchSize))
      def loop(left: Vector[Vector[QueuedTombstone]], deleted: Int): Future[Int] =
        left match
          case batch +: rest if !isStopped =>
            for
              n <- drainBatch(batch)
              _ <- if rest.nonEmpty then CommitLoop.delay(settings.batchPause) else Future.unit
              total <- loop(rest, deleted + n)
            yield total
          case _ => Future.successful(deleted)
      loop(batches, 0)

  private def isStopped: Boolean = synchronized(stopped)

  private def timerDrain(): Unit =
    if draining.compareAndSet(false, true) then
      Future.delegate(drainNow()).onComplete: result =>
        draining.set(false)
        result match
          case Failure(e) => logger.warn(s"The tombstone queue drain of database ${db.uuid} failed", e)
          case Success(_) =>

  /** Reads the batch's keys, all of one index, and deletes those still deletable at the revisions read. Returns how
    * many it deleted; a batch whose read or delete fails is dropped, a race logged at debug and any other failure at
    * warn, rate-limited
    */
  private def drainBatch(batch: Vector[QueuedTombstone]): Future[Int] =
    val kind = batch.head.kind
    val read = db.indexes.tree(kind).flatMap: tree =>
      Future.sequence(batch.map: e =>
        val key = ObjectReads.idKey(e.id)
        tree.get(key).map(_.flatMap: state =>
          TombstoneDeletion.deletable(state, now(), settings.floor, Set())
            .filter(_ == e.token).map(_ => key -> state.revision)))
    val deleted = read.flatMap: found =>
      val keys: Vector[(Key, ObjectRevision)] = found.flatten
      TombstoneDeletion.deleteBatch(db, kind, keys).map(ok => (keys.size, ok))
    deleted.transform:
      case Success((n, true)) => Success(n)
      case Success((n, false)) =>
        logger.debug(s"A batch of $n queued $kind index tombstones raced; dropped")
        Success(0)
      case Failure(e) =>
        failureLog.admit().foreach: held =>
          logger.warn(s"A batch of ${batch.size} queued $kind index tombstones failed; dropped" +
            LogRateLimit.heldText(held), e)
        Success(0)

  /** Schedules the next sweep, unless stopped; when it ends, whatever its outcome, the one after */
  private def scheduleSweep(): Unit = synchronized:
    if !stopped then
      val delay = (settings.sweepInterval.toMillis * ThreadLocalRandom.current().nextDouble(0.5, 1.5)).toLong.millis
      sweepTask = db.client.backgroundTaskManager.schedule(delay):
        // A failed sweep was logged by the sweep itself
        Future.delegate(sweepNow()).onComplete(_ => scheduleSweep())

object CleanupService:

  /** The least time between two warnings that the queue overflowed */
  val OverflowLogPeriod: FiniteDuration = 1.minute
