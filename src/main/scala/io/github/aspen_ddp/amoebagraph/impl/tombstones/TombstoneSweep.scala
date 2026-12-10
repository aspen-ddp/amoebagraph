package io.github.aspen_ddp.amoebagraph.impl.tombstones

import io.github.aspen_ddp.amoebagraph.{GraphDatabase, SweepReport}
import io.github.aspen_ddp.amoebagraph.impl.IndexKind
import io.github.aspen_ddp.amoebagraph.impl.commit.CommitLoop
import io.github.aspen_ddp.amoebagraph.impl.records.{IndexEntry, RecordCodec}
import io.github.aspen_ddp.aspen.client.KeyValueObjectState.ValueState
import io.github.aspen_ddp.aspen.common.objects.{Key, ObjectRevision}
import io.github.aspen_ddp.aspen.common.util.LogRateLimit
import scribe.Logging

import java.util.UUID
import scala.concurrent.{ExecutionContext, Future}
import scala.concurrent.duration.*
import scala.util.{Failure, Success}

/** One sweep of the vertex and edge indexes, deleting the tombstones past their age that no removal in progress holds.
  *
  * The removal register is read once, at the start: a register entry added during the sweep is harmless, as its
  * tombstones are younger than any age a sweep accepts. Each index is walked entry by entry, one node at a time
  * (`TieredKeyValueList.foreach`), never the whole tree in memory. The deletable keys gather, with the revisions they
  * were read at, into batches of `batchSize`, each deleted in one transaction (`TombstoneDeletion.deleteBatch`),
  * with a pause of `batchPause` after it so the sweep stays out of the way of commits. A batch that fails is dropped,
  * never split or retried, its keys counted as skipped, and the sweep goes on: another sweep or a create most likely
  * got there first, and a later sweep gets whatever is left. Only a failure to read the removal register or an index
  * ends the sweep.
  */
object TombstoneSweep extends Logging:

  /** One batch's deletion: true if it committed, false if it raced (`TombstoneDeletion.deleteBatch`) */
  type DeleteBatch = (GraphDatabase, IndexKind, Vector[(Key, ObjectRevision)]) => Future[Boolean]

  /** The least time between two warnings of failed batches; the ones in between are counted, not logged */
  val FailureLogPeriod: FiniteDuration = 1.minute

  private val failureLog = LogRateLimit(FailureLogPeriod.toMillis)

  /** Sweeps the vertex index, then the edge index. `now` is the clock tombstone ages are measured by, in millis.
    * `deleteBatch` deletes each batch; tests replace it to make batches fail. Fails, logged at warn, when the removal
    * register or an index cannot be read
    */
  def run(db: GraphDatabase, minAge: FiniteDuration, batchSize: Int, batchPause: FiniteDuration,
          now: () => Long, deleteBatch: DeleteBatch = TombstoneDeletion.deleteBatch): Future[SweepReport] =
    given ExecutionContext = db.client.clientContext
    TombstoneDeletion.registeredTokens(db).flatMap: registered =>
      def sweep(kind: IndexKind): Future[SweepReport] =
        new TreeSweep(db, kind, registered, minAge, batchSize, batchPause, now, deleteBatch).run()
      for
        vertices <- sweep(IndexKind.Vertex)
        edges <- sweep(IndexKind.Edge)
      yield
        vertices + edges
    .andThen:
      case Failure(e) => logger.warn(s"The tombstone sweep of database ${db.uuid} failed", e)

  /** The sweep of one index tree. Its state is changed only by the walk's callback and by what it waits on, one key
    * after another, never concurrently
    */
  private class TreeSweep(db: GraphDatabase, kind: IndexKind, registered: Set[UUID], minAge: FiniteDuration,
                          batchSize: Int, batchPause: FiniteDuration, now: () => Long, deleteBatch: DeleteBatch):

    private given ExecutionContext = db.client.clientContext

    private var report = SweepReport.Empty
    private var batch = Vector.empty[(Key, ObjectRevision)]

    /** Walks the index (`ResumableWalk`): a failure to read it, or of a key's callback, fails the sweep */
    def run(): Future[SweepReport] =
      ResumableWalk.run(() => db.indexes.tree(kind))(consider).flatMap(_ => flush()).map(_ => report)

    private def consider(key: Key, state: ValueState): Future[Unit] =
      report = report.copy(examined = report.examined + 1)
      RecordCodec.decodeIndexEntry(state.value.bytes) match
        case IndexEntry.Removed(_) =>
          report = report.copy(tombstones = report.tombstones + 1)
          TombstoneDeletion.deletable(state, now(), minAge, registered) match
            case None =>
              report = report.copy(skipped = report.skipped + 1)
              Future.unit
            case Some(_) =>
              batch :+= key -> state.revision
              if batch.size >= batchSize then
                flush().flatMap(_ => CommitLoop.delay(batchPause))
              else
                Future.unit
        case _ => Future.unit

    /** Deletes the gathered keys, if any, in one transaction. A batch that raced or failed is dropped: its keys are
      * counted as skipped, a race logged at debug and any other failure at warn, rate-limited
      */
    private def flush(): Future[Unit] =
      if batch.isEmpty then
        Future.unit
      else
        val keys = batch
        batch = Vector.empty
        def dropped(): Unit = report = report.copy(skipped = report.skipped + keys.size)
        Future.delegate(deleteBatch(db, kind, keys)).transform: result =>
          result match
            case Success(true) =>
              report = report.copy(deleted = report.deleted + keys.size)
            case Success(false) =>
              logger.debug(s"A batch of ${keys.size} $kind index tombstones raced; dropped")
              dropped()
            case Failure(e) =>
              failureLog.admit().foreach: held =>
                logger.warn(s"A batch of ${keys.size} $kind index tombstones failed; dropped" +
                  LogRateLimit.heldText(held), e)
              dropped()
          Success(())
