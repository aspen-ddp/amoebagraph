package io.github.aspen_ddp.amoebagraph.impl.removal

import io.github.aspen_ddp.amoebagraph.GraphDatabase
import io.github.aspen_ddp.amoebagraph.impl.Limits
import io.github.aspen_ddp.amoebagraph.impl.commit.{Collided, CommitLoop}
import io.github.aspen_ddp.aspen.client.{AspenClient, KeyValueObjectState, TransactionAborted, TransactionOutcomeUnknown}
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, Key, ObjectRevision}
import io.github.aspen_ddp.aspen.common.util.{LogRateLimit, byte2uuid, uuid2byte}
import io.github.aspen_ddp.aspen.compute.{DurableTask, DurableTaskFactory, DurableTaskPointer, TaskExecutor, TaskStopped}
import scribe.Logging

import java.nio.ByteBuffer
import java.util.UUID
import java.util.concurrent.TimeUnit
import scala.concurrent.duration.{Duration, FiniteDuration}
import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.util.{Failure, Success}

/** The system durable task that runs the cleanups (`VertexCleanup`) of the vertices one graph transaction removes
  * durably to their end, one vertex after the other. A graph transaction's commit enrols one for all of them
  * (`CommitAttempt`): Aspen updates the system task tree's node once per enrolment, so a transaction can enrol only one
  * task. Aspen hosts run it: they load this type from AmoebaGraph's jar. Its state names the database, the vertices'
  * objects and the removing transaction's token; each cleanup's own progress is in its vertex's edge lists, so the
  * state never changes. A type UUID never changes once used.
  */
object VertexCleanupTask extends DurableTaskFactory:

  val typeUUID: UUID = UUID.fromString("0c266cd8-5fa1-457b-90aa-0889c205da8a")

  val DatabaseKey: Key = Key(1)
  /** The vertices' pointers, in order, each after its length (`encodeVertices`) */
  val VerticesKey: Key = Key(2)
  val TokenKey: Key = Key(3)

  def initialState(database: UUID, vertices: Vector[DataObjectPointer], token: UUID): Map[Key, Array[Byte]] =
    Map(DatabaseKey -> uuid2byte(database), VerticesKey -> encodeVertices(vertices), TokenKey -> uuid2byte(token))

  /** The task id of one graph transaction's durable removal of the vertices at `vertices`: the same in every attempt
    * that removes the same objects, so that an attempt after one of unknown outcome does not enrol the task again. It
    * depends on the objects, not the vertices' ids: an id removed by that attempt and created again since is another
    * object, whose removal by the retry needs a task of its own
    */
  def taskId(token: UUID, vertices: Vector[DataObjectPointer]): UUID =
    val ids = vertices.map(_.id.uuid).distinct.sorted
    UUID.nameUUIDFromBytes(uuid2byte(token) ++ ids.flatMap(uuid2byte))

  def encodeVertices(vertices: Vector[DataObjectPointer]): Array[Byte] =
    val arrays = vertices.map(_.toArray)
    val buf = ByteBuffer.allocate(arrays.map(4 + _.length).sum)
    arrays.foreach(a => buf.putInt(a.length).put(a))
    buf.array()

  def decodeVertices(bytes: Array[Byte]): Vector[DataObjectPointer] =
    val buf = ByteBuffer.wrap(bytes)
    Vector.unfold(buf): b =>
      Option.when(b.hasRemaining):
        val a = new Array[Byte](b.getInt())
        b.get(a)
        (DataObjectPointer(a), b)

  /** A failure that only means the step raced another transaction (`VertexCleanup.step`): expected, and retried
    * quietly. Any other is unexpected, and logged
    */
  def isRace(e: Throwable): Boolean = e match
    case _: TransactionAborted | _: TransactionOutcomeUnknown | _: Collided => true
    case _ => false

  /** The byte budget of the step after one that took `budget`: the full budget after a success (`failure` None); half
    * of it, but not below `floor`, after a race (`isRace`); unchanged after any other failure. A batch filled to the
    * budget spans many neighbours, and a concurrent edge added to any of them aborts it: a smaller batch is likelier
    * to commit. `floor` is the smallest budget a batch of one edge fits (`Limits.minTransactionBytes`); a batch takes
    * at least one edge whatever its budget
    */
  def nextBudget(budget: Long, full: Long, floor: Long, failure: Option[Throwable]): Long = failure match
    case None => full
    case Some(e) if isRace(e) => math.max(math.min(floor, full), budget / 2)
    case Some(_) => budget

  /** Whether the step after one that ended with `failure` runs apart (`VertexCleanup.step`): after a race only. A
    * batch that raced may have raced a busy neighbour's node, which changes faster than a whole batch reads
    */
  def apartAfter(failure: Option[Throwable]): Boolean = failure.exists(isRace)

  /** The least time between two log lines of one task's unexpected failures */
  val UnexpectedFailureLogPeriod: FiniteDuration = Duration(1, TimeUnit.MINUTES)

  def createTask(client: AspenClient,
                 pointer: DurableTaskPointer,
                 revision: ObjectRevision,
                 state: Map[Key, KeyValueObjectState.ValueState],
                 taskExecutor: TaskExecutor): DurableTask =
    new VertexCleanupTask(client, pointer, byte2uuid(state(DatabaseKey).value.bytes),
      decodeVertices(state(VerticesKey).value.bytes), byte2uuid(state(TokenKey).value.bytes))

/** Runs `VertexCleanup.step` on each vertex of `vertices` in turn until it is `Done`, loading the database `database`
  * through its own client first. A failed load or step (a batch that raced, an unreachable store) is tried again after
  * a random wait of up to a second (`CommitLoop.defaultBackoff`), with no limit on attempts: giving up would leave the
  * removal's register entry forever. A step that raced is tried again with half the byte budget, down to a floor, and
  * the full budget is back after a step that commits (`nextBudget`); it also runs apart, removing the neighbours'
  * copies in small transactions of their own first (`apartAfter`). A race is logged at debug; any other failure at
  * warn, at most once a minute (`UnexpectedFailureLogPeriod`), since one that persists (a bug, a host with an old jar)
  * would otherwise keep the entry with no trace. Completes `completed` with None when done; fails it with
  * `TaskStopped` when stopped.
  */
class VertexCleanupTask(client: AspenClient, val taskPointer: DurableTaskPointer, database: UUID,
                        vertices: Vector[DataObjectPointer], token: UUID) extends DurableTask with Logging:

  private given ExecutionContext = client.clientContext

  private val promise = Promise[Option[AnyRef]]()

  def completed: Future[Option[AnyRef]] = promise.future

  override protected def onStop(): Unit =
    promise.tryFailure(TaskStopped())

  private val unexpectedLog = LogRateLimit(VertexCleanupTask.UnexpectedFailureLogPeriod.toMillis)

  private def describe =
    s"the cleanup task ${taskPointer.kvPointer.id} of vertex objects ${vertices.map(_.id).mkString(", ")} " +
      s"(removal $token)"

  private def report(what: String, e: Throwable): Unit =
    if VertexCleanupTask.isRace(e) then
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

  /** Runs the steps of the vertex's cleanup until one is `Done`, each with the byte budget `nextBudget` gives, and
    * apart after a race (`apartAfter`)
    */
  private def clean(db: GraphDatabase, vertex: DataObjectPointer, budget: Long, failures: Int,
                    apart: Boolean): Future[Unit] =
    val full = db.limits.config.maxTransactionBytes.toLong
    val floor = Limits.minTransactionBytes(db.limits.objectLimit, db.limits.indexNodeSize)
    if isStopped then
      Future.failed(TaskStopped())
    else
      Future.delegate(VertexCleanup.step(db, vertex, token, budget, apart)).transformWith:
        case Success(CleanupProgress.Done) => Future.unit
        case Success(CleanupProgress.Continuing) => clean(db, vertex, full, 0, apart = false)
        case Failure(e) =>
          afterFailure("A step", e, failures).flatMap: _ =>
            clean(db, vertex, VertexCleanupTask.nextBudget(budget, full, floor, Some(e)), failures + 1,
              VertexCleanupTask.apartAfter(Some(e)))

  private def run(db: GraphDatabase): Future[Unit] =
    vertices.foldLeft(Future.unit): (done, vertex) =>
      done.flatMap(_ => clean(db, vertex, db.limits.config.maxTransactionBytes.toLong, 0, apart = false))

  load(0).flatMap(run).onComplete:
    case Success(_) => promise.trySuccess(None)
    case Failure(e) => promise.tryFailure(e)
