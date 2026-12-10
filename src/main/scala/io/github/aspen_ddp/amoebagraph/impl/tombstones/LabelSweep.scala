package io.github.aspen_ddp.amoebagraph.impl.tombstones

import io.github.aspen_ddp.amoebagraph.{GraphDatabase, SweepReport}
import io.github.aspen_ddp.amoebagraph.impl.IndexKind
import io.github.aspen_ddp.amoebagraph.impl.commit.CommitLoop
import io.github.aspen_ddp.aspen.client.KeyValueObjectState.ValueState
import io.github.aspen_ddp.aspen.common.objects.Key
import io.github.aspen_ddp.aspen.common.util.LogRateLimit
import scribe.Logging

import scala.concurrent.{ExecutionContext, Future}
import scala.concurrent.duration.*
import scala.util.{Failure, Success}

/** One pass over the vertex and edge label indexes, deleting each label whose tree is empty, with its host and label
  * index entry (`LabelDeletion.deleteIfEmpty`).
  *
  * Each index is walked key by key (`ResumableWalk`), one label at a time, never concurrently. A deletion that
  * attempted a transaction (`Deleted` or `Raced`) is followed by a pause of `batchPause`, so the pass stays out of the
  * way of commits; a label found holding an entry costs a read or so and no pause. A label raced or too large is left
  * to a later sweep. Only a failure to walk an index ends the pass.
  */
object LabelSweep extends Logging:

  private val failureLog = LogRateLimit(TombstoneSweep.FailureLogPeriod.toMillis)

  /** Sweeps the vertex label index, then the edge label index. Fails, logged at warn, when an index cannot be walked */
  def run(db: GraphDatabase, batchPause: FiniteDuration): Future[SweepReport] =
    given ExecutionContext = db.client.clientContext
    val sweep = for
      vertices <- sweepIndex(db, IndexKind.VertexLabel, batchPause)
      edges <- sweepIndex(db, IndexKind.EdgeLabel, batchPause)
    yield
      vertices + edges
    sweep.andThen:
      case Failure(e) => logger.warn(s"The label sweep of database ${db.uuid} failed", e)

  private def sweepIndex(db: GraphDatabase, kind: IndexKind, batchPause: FiniteDuration)
                        (using ExecutionContext): Future[SweepReport] =
    // Changed only by the walk's callback and what it waits on, one key after another
    var report = SweepReport.Empty

    def consider(key: Key, state: ValueState): Future[Unit] =
      report = report.copy(labels = report.labels + 1)
      Future.delegate(LabelDeletion.deleteIfEmpty(db, kind, key, state)).transformWith:
        case Success(LabelDeletion.Outcome.Deleted) =>
          report = report.copy(labelsDeleted = report.labelsDeleted + 1)
          CommitLoop.delay(batchPause)
        case Success(LabelDeletion.Outcome.Raced) =>
          logger.debug(s"The deletion of an empty $kind tree raced; skipped")
          report = report.copy(labelsSkipped = report.labelsSkipped + 1)
          CommitLoop.delay(batchPause)
        case Success(LabelDeletion.Outcome.TooLarge) =>
          report = report.copy(labelsSkipped = report.labelsSkipped + 1)
          Future.unit
        case Success(LabelDeletion.Outcome.NotEmpty) =>
          Future.unit
        case Failure(e) =>
          failureLog.admit().foreach: held =>
            logger.warn(s"The deletion of an empty $kind tree failed; skipped" + LogRateLimit.heldText(held), e)
          report = report.copy(labelsSkipped = report.labelsSkipped + 1)
          Future.unit

    ResumableWalk.run(() => db.indexes.tree(kind))(consider).map(_ => report)
