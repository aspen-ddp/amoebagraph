package io.github.aspen_ddp.amoebagraph.impl.index

import io.github.aspen_ddp.amoebagraph.{GraphDatabase, IndexedElement}
import io.github.aspen_ddp.amoebagraph.impl.commit.{Collided, CommitLoop}
import io.github.aspen_ddp.aspen.client.{AspenClient, KeyValueObjectState, TransactionAborted, TransactionOutcomeUnknown}
import io.github.aspen_ddp.aspen.client.tkvl.KeyNotAtRevision
import io.github.aspen_ddp.aspen.common.objects.{Key, ObjectRevision}
import io.github.aspen_ddp.aspen.common.util.{LogRateLimit, byte2uuid, uuid2byte}
import io.github.aspen_ddp.aspen.compute.{DurableTask, DurableTaskFactory, DurableTaskPointer, TaskExecutor, TaskStopped}
import scribe.Logging

import java.nio.charset.StandardCharsets.UTF_8
import java.util.UUID
import java.util.concurrent.TimeUnit
import scala.concurrent.duration.{Duration, FiniteDuration}
import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.util.{Failure, Success}

/** The system durable task that builds a declared property index (`IndexBuild`), enrolled by the declaration
  * (`IndexAdmin.declare`) under the index's UUID as its task id. Aspen hosts run it: they load this type from
  * AmoebaGraph's jar. Its state names the database, the label, the property key, the index and whether the label is
  * a vertex or an edge label, and never changes;
  * the build's progress is in the index's host. A type UUID never changes once used.
  */
object IndexBuildTask extends DurableTaskFactory:

  val typeUUID: UUID = UUID.fromString("9a4d2c71-6e8b-4b52-a1f3-0c5e7d9b2f64")

  val DatabaseKey: Key = Key(1)
  val LabelKey: Key = Key(2)
  val PropertyKey: Key = Key(3)
  val IndexKey: Key = Key(4)
  /** The element kind, stored as its `IndexedElement` case's name: renaming a case breaks every task enrolled under
    * the old name
    */
  val ElementKey: Key = Key(5)

  /** The batch of a step after a success */
  val FullBatch: Int = 100

  def initialState(database: UUID, label: String, key: String, index: UUID,
                   element: IndexedElement): Map[Key, Array[Byte]] =
    Map(DatabaseKey -> uuid2byte(database), LabelKey -> label.getBytes(UTF_8), PropertyKey -> key.getBytes(UTF_8),
      IndexKey -> uuid2byte(index), ElementKey -> element.toString.getBytes(UTF_8))

  /** The task id of an index's build: the index's UUID, so an attempt after one of unknown outcome does not enrol it
    * again
    */
  def taskId(index: UUID): UUID = index

  /** A failure that only means the step raced another transaction: expected, and retried quietly. Any other is
    * unexpected, and logged
    */
  def isRace(e: Throwable): Boolean = e match
    case _: TransactionAborted | _: TransactionOutcomeUnknown | _: Collided | _: KeyNotAtRevision => true
    case _ => false

  /** The batch of the step after one of `batch` that ended with `failure`: the full batch after a success; half of
    * it, but at least one vertex, after a race (a vertex of the batch changed, and a smaller batch is likelier to
    * commit); unchanged after any other failure
    */
  def nextBatch(batch: Int, failure: Option[Throwable]): Int = failure match
    case None => FullBatch
    case Some(e) if isRace(e) => math.max(1, batch / 2)
    case Some(_) => batch

  /** The least time between two log lines of one task's unexpected failures */
  val UnexpectedFailureLogPeriod: FiniteDuration = Duration(1, TimeUnit.MINUTES)

  def createTask(client: AspenClient,
                 pointer: DurableTaskPointer,
                 revision: ObjectRevision,
                 state: Map[Key, KeyValueObjectState.ValueState],
                 taskExecutor: TaskExecutor): DurableTask =
    new IndexBuildTask(client, pointer, byte2uuid(state(DatabaseKey).value.bytes),
      String(state(LabelKey).value.bytes, UTF_8), String(state(PropertyKey).value.bytes, UTF_8),
      byte2uuid(state(IndexKey).value.bytes), IndexedElement.valueOf(String(state(ElementKey).value.bytes, UTF_8)))

/** Runs `IndexBuild.step` until one is `Finished`, loading the database `database` through its own client first. A
  * failed load or step is tried again after a random wait of up to a second (`CommitLoop.defaultBackoff`), with no
  * limit on attempts; a step that raced is tried again with half the batch, down to one vertex (`nextBatch`). A race
  * is logged at debug; any other failure at warn, at most once a minute, as `VertexCleanupTask` does. Completes
  * `completed` with None when done; fails it with `TaskStopped` when stopped.
  */
class IndexBuildTask(client: AspenClient, val taskPointer: DurableTaskPointer, database: UUID, label: String,
                     key: String, index: UUID, element: IndexedElement) extends DurableTask with Logging:

  private given ExecutionContext = client.clientContext

  private val promise = Promise[Option[AnyRef]]()

  def completed: Future[Option[AnyRef]] = promise.future

  override protected def onStop(): Unit =
    promise.tryFailure(TaskStopped())

  private val unexpectedLog = LogRateLimit(IndexBuildTask.UnexpectedFailureLogPeriod.toMillis)

  private def describe =
    s"the build task ${taskPointer.kvPointer.id} of index $index on property '$key' of " +
      s"${element.toString.toLowerCase} label '$label'"

  private def report(what: String, e: Throwable): Unit =
    if IndexBuildTask.isRace(e) then
      logger.debug(s"$what of $describe raced; retrying: $e")
    else
      unexpectedLog.admit().foreach: held =>
        logger.warn(s"$what of $describe failed; retrying${LogRateLimit.heldText(held)}", e)

  /** Waits after the failure, unless stopped */
  private def afterFailure(what: String, e: Throwable, failures: Int): Future[Unit] =
    if isStopped then
      Future.failed(TaskStopped())
    else
      report(what, e)
      CommitLoop.delay(CommitLoop.defaultBackoff(failures))

  private def load(failures: Int): Future[GraphDatabase] =
    if isStopped then Future.failed(TaskStopped())
    else Future.delegate(GraphDatabase.loadByUuid(client, database)).recoverWith:
      case e => afterFailure(s"Loading database $database", e, failures).flatMap(_ => load(failures + 1))

  private def build(db: GraphDatabase, batch: Int, failures: Int): Future[Unit] =
    if isStopped then
      Future.failed(TaskStopped())
    else
      Future.delegate(IndexBuild.step(db, element, label, key, index, batch)).transformWith:
        case Success(BuildOutcome.Finished) => Future.unit
        case Success(BuildOutcome.Continue) => build(db, IndexBuildTask.nextBatch(batch, None), 0)
        case Failure(e) =>
          afterFailure("A step", e, failures).flatMap: _ =>
            build(db, IndexBuildTask.nextBatch(batch, Some(e)), failures + 1)

  load(0).flatMap(build(_, IndexBuildTask.FullBatch, 0)).onComplete:
    case Success(_) => promise.trySuccess(None)
    case Failure(e) => promise.tryFailure(e)
