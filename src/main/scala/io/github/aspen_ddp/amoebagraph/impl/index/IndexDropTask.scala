package io.github.aspen_ddp.amoebagraph.impl.index

import io.github.aspen_ddp.amoebagraph.{GraphDatabase, IndexedElement}
import io.github.aspen_ddp.amoebagraph.impl.commit.CommitLoop
import io.github.aspen_ddp.aspen.client.{AspenClient, InvalidObject, KeyValueObjectState}
import io.github.aspen_ddp.aspen.common.objects.{Key, KeyValueObjectPointer, ObjectRevision}
import io.github.aspen_ddp.aspen.common.util.{LogRateLimit, byte2uuid, uuid2byte}
import io.github.aspen_ddp.aspen.compute.{DurableTask, DurableTaskFactory, DurableTaskPointer, TaskExecutor, TaskStopped}
import scribe.Logging

import java.nio.charset.StandardCharsets.UTF_8
import java.util.UUID
import scala.concurrent.duration.Duration
import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.util.{Failure, Success}

/** The system durable task that deletes the tree of a dropped property index (`IndexDrop`), enrolled by the drop
  * (`IndexAdmin.drop`) in the transaction that removes the definition. Aspen hosts run it: they load this type from
  * AmoebaGraph's jar. Its state names the database, the index's host and whether the index is on a vertex or an edge
  * label, and never changes; the deletion's progress is `DropProgress`, kept in the host under `IndexDrop.DropKey`.
  * A type UUID never changes once used.
  */
object IndexDropTask extends DurableTaskFactory:

  val typeUUID: UUID = UUID.fromString("e3c19b58-2f74-4d0a-8b6e-71a4c5d0f3b2")

  val DatabaseKey: Key = Key(1)
  val HostKey: Key = Key(2)
  /** The element kind, encoded as `IndexBuildTask.ElementKey`: the `IndexedElement` case's name. Renaming a case
    * breaks every task enrolled under the old name
    */
  val ElementKey: Key = Key(3)

  /** The most nodes a step deletes */
  val Batch: Int = 100

  def initialState(database: UUID, host: KeyValueObjectPointer, element: IndexedElement): Map[Key, Array[Byte]] =
    Map(DatabaseKey -> uuid2byte(database), HostKey -> host.toArray,
      ElementKey -> element.toString.getBytes(UTF_8))

  /** The task id of an index's drop: fixed by the index's UUID, so an attempt after one of unknown outcome does not
    * enrol it again. It is not the build's id (the index's UUID), as both tasks can exist at once
    */
  def taskId(index: UUID): UUID = UUID.nameUUIDFromBytes("drop".getBytes(UTF_8) ++ uuid2byte(index))

  def createTask(client: AspenClient,
                 pointer: DurableTaskPointer,
                 revision: ObjectRevision,
                 state: Map[Key, KeyValueObjectState.ValueState],
                 taskExecutor: TaskExecutor): DurableTask =
    new IndexDropTask(client, pointer, byte2uuid(state(DatabaseKey).value.bytes),
      KeyValueObjectPointer(state(HostKey).value.bytes),
      IndexedElement.valueOf(String(state(ElementKey).value.bytes, UTF_8)))

/** Runs `IndexDrop.step` until one is `Finished`, loading the database `database` through its own client first. A
  * failed load or step is tried again after a random wait of up to a second (`CommitLoop.defaultBackoff`), with no
  * limit on attempts. A race is logged at debug; any other failure at warn, at most once a minute. Completes
  * `completed` with None when done; fails it with `TaskStopped` when stopped.
  */
class IndexDropTask(client: AspenClient, val taskPointer: DurableTaskPointer, database: UUID,
                    host: KeyValueObjectPointer, element: IndexedElement) extends DurableTask with Logging:

  private given ExecutionContext = client.clientContext

  private val promise = Promise[Option[AnyRef]]()

  def completed: Future[Option[AnyRef]] = promise.future

  override protected def onStop(): Unit =
    promise.tryFailure(TaskStopped())

  private val unexpectedLog = LogRateLimit(IndexBuildTask.UnexpectedFailureLogPeriod.toMillis)

  private def describe =
    s"the drop task ${taskPointer.kvPointer.id} of the ${element.toString.toLowerCase} index tree at ${host.id}"

  /** A step's failure that only means it raced: as `IndexBuildTask.isRace`, or a node proved deleted, which another
    * runner of this task (Aspen starts one when a task's state is unchanged for long) deleted first
    */
  private def isRace(e: Throwable): Boolean = e match
    case i: InvalidObject => i.provesDeletion
    case _ => IndexBuildTask.isRace(e)

  private def report(what: String, e: Throwable): Unit =
    if isRace(e) then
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

  private def drop(db: GraphDatabase, failures: Int): Future[Unit] =
    if isStopped then
      Future.failed(TaskStopped())
    else
      Future.delegate(IndexDrop.step(db, host, IndexDropTask.Batch)).transformWith:
        case Success(BuildOutcome.Finished) => Future.unit
        case Success(BuildOutcome.Continue) => drop(db, 0)
        case Failure(e) =>
          afterFailure("A step", e, failures).flatMap(_ => drop(db, failures + 1))

  load(0).flatMap(drop(_, 0)).onComplete:
    case Success(_) => promise.trySuccess(None)
    case Failure(e) => promise.tryFailure(e)
