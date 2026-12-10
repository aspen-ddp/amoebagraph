package io.github.aspen_ddp.amoebagraph.impl.removal

import io.github.aspen_ddp.amoebagraph.{GraphDatabase, GraphId}
import io.github.aspen_ddp.amoebagraph.impl.commit.CommitLoop
import io.github.aspen_ddp.aspen.client.{AspenClient, KeyValueObjectState}
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, Key, ObjectRevision}
import io.github.aspen_ddp.aspen.common.util.{byte2uuid, uuid2byte}
import io.github.aspen_ddp.aspen.compute.{DurableTask, DurableTaskFactory, DurableTaskPointer, TaskExecutor, TaskStopped}

import java.util.UUID
import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.util.{Failure, Success}

/** The system durable task that runs a durable vertex removal's cleanup (`VertexCleanup`) to its end. A graph
  * transaction's commit enrols one per vertex it removes durably (`CommitAttempt`), and Aspen hosts run it: they load
  * this type from AmoebaGraph's jar. Its state names the database, the vertex's object and the removing transaction's
  * token; the cleanup's own progress is in the vertex's edge lists, so the state never changes. A type UUID never
  * changes once used.
  */
object VertexCleanupTask extends DurableTaskFactory:

  val typeUUID: UUID = UUID.fromString("0c266cd8-5fa1-457b-90aa-0889c205da8a")

  val DatabaseKey: Key = Key(1)
  val VertexKey: Key = Key(2)
  val TokenKey: Key = Key(3)

  def initialState(database: UUID, vertex: DataObjectPointer, token: UUID): Map[Key, Array[Byte]] =
    Map(DatabaseKey -> uuid2byte(database), VertexKey -> vertex.toArray, TokenKey -> uuid2byte(token))

  /** The task id of one graph transaction's removal of one vertex: the same in every attempt, so that an attempt after
    * one of unknown outcome does not enrol the task again
    */
  def taskId(token: UUID, vertexId: GraphId): UUID =
    UUID.nameUUIDFromBytes(uuid2byte(token) ++ vertexId.bytes.toByteArray)

  def createTask(client: AspenClient,
                 pointer: DurableTaskPointer,
                 revision: ObjectRevision,
                 state: Map[Key, KeyValueObjectState.ValueState],
                 taskExecutor: TaskExecutor): DurableTask =
    new VertexCleanupTask(client, pointer, byte2uuid(state(DatabaseKey).value.bytes),
      DataObjectPointer(state(VertexKey).value.bytes), byte2uuid(state(TokenKey).value.bytes))

/** Runs `VertexCleanup.step` on the vertex at `vertex` until it is `Done`, loading the database `database` through
  * its own client first. A failed load or step (a batch that raced, an unreachable store) is tried again after a
  * random wait of up to a second (`CommitLoop.defaultBackoff`), with no limit on attempts: the removal must finish.
  * Completes `completed` with None when done; fails it with `TaskStopped` when stopped.
  */
class VertexCleanupTask(client: AspenClient, val taskPointer: DurableTaskPointer, database: UUID,
                        vertex: DataObjectPointer, token: UUID) extends DurableTask:

  private given ExecutionContext = client.clientContext

  private val promise = Promise[Option[AnyRef]]()

  def completed: Future[Option[AnyRef]] = promise.future

  override protected def onStop(): Unit =
    promise.tryFailure(TaskStopped())

  /** Runs `f` until it succeeds, unless stopped, waiting after each failure */
  private def untilSuccess[T](failures: Int)(f: => Future[T]): Future[T] =
    if isStopped then
      Future.failed(TaskStopped())
    else
      Future.delegate(f).recoverWith:
        case _ if !isStopped =>
          CommitLoop.delay(CommitLoop.defaultBackoff(failures)).flatMap(_ => untilSuccess(failures + 1)(f))

  private def run(db: GraphDatabase): Future[Unit] =
    untilSuccess(0)(VertexCleanup.step(db, vertex, token)).flatMap:
      case CleanupProgress.Done => Future.unit
      case CleanupProgress.Continuing => run(db)

  untilSuccess(0)(GraphDatabase.loadByUuid(client, database)).flatMap(run).onComplete:
    case Success(_) => promise.trySuccess(None)
    case Failure(e) => promise.tryFailure(e)
