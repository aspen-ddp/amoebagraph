package io.github.aspen_ddp.amoebagraph

import io.github.aspen_ddp.amoebagraph.impl.{IndexKind, ObjectReads, RemovalEntry, RemovalRegister}
import io.github.aspen_ddp.amoebagraph.impl.commit.Collided
import io.github.aspen_ddp.amoebagraph.impl.records.{IndexEntry, RecordCodec}
import io.github.aspen_ddp.amoebagraph.impl.removal.{CleanupProgress, VertexCleanup}
import io.github.aspen_ddp.aspen.client.{Transaction, TransactionAborted, TransactionOutcomeUnknown}
import io.github.aspen_ddp.aspen.client.tkvl.TKVLInsert
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, Value}

import java.util.UUID
import scala.concurrent.{ExecutionContext, Future}
import scala.util.{Failure, Success}

/** Helpers shared by the suites of durable vertex removal */
object RemovalTestSupport:

  /** Simulates the first transaction of `v`'s durable removal, in one Aspen transaction: tombstones its vertex index
    * entry at its key's revision, deletes its entry from its label's tree, and adds its pointer to the removal
    * register. Its object, its edges' copies in its neighbours and their index entries stay. Returns the removal's
    * token, once the transaction has completed
    */
  def beginRemoval(db: GraphDatabase, v: GraphId)(using suite: GraphTestSuite): Future[UUID] =
    given ExecutionContext = suite.executionContext
    val token = UUID.randomUUID()
    val key = ObjectReads.idKey(v)
    for
      entry <- db.reads.indexEntry(IndexKind.Vertex, v).map(_.getOrElse(throw missing(v)))
      ptr = entry.entry.live.getOrElse(throw missing(v))
      vertex <- db.reads.readVertex(ptr)
      labelHost <- db.reads.labelHost(IndexKind.VertexLabel, vertex.record.label).map(_.get)
      labelTree <- db.indexes.labelTree(labelHost)
      labelEntry <- labelTree.get(key).map(_.get)
      vertexIndex <- db.indexes.tree(IndexKind.Vertex)
      register <- db.reads.removals()
      _ <- db.client.transact: t =>
        given Transaction = t
        RemovalRegister.stageAdd(register, RemovalEntry(ptr, token))
        for
          _ <- vertexIndex.prepareUpdates(
            TKVLInsert(key, Value(RecordCodec.encode(IndexEntry.Removed(token))),
              requiredRevision = Some(entry.revision)) :: Nil, Nil)
          _ <- labelTree.prepareUpdates(Nil, Nil, deletesAtRevision = (key -> labelEntry.revision) :: Nil)
        yield ()
      _ <- suite.waitForTransactionsToComplete()
    yield
      token

  /** How many failed steps in a row `cleanUp` runs again before it gives up */
  val MaxFailedSteps = 50

  /** Runs the cleanup of the vertex at `v`, whose removal `token` began, to its end: `VertexCleanup.step` again and
    * again, a step that failed as a race does (TransactionAborted, TransactionOutcomeUnknown, Collided) run again,
    * until one is `Done`; any other failure fails it. Waits for the transactions to settle after each step. Returns
    * the number of steps that did not fail. As `VertexCleanupTask` does, a step after a race runs apart
    *
    * @param budget the byte budget of each batch, None for the database's
    * @param everyStepApart run every step apart, not only those after a race
    */
  def cleanUp(db: GraphDatabase, v: DataObjectPointer, token: UUID, budget: Option[Long] = None,
              everyStepApart: Boolean = false)(using suite: GraphTestSuite): Future[Int] =
    given ExecutionContext = suite.executionContext
    val bytes = budget.getOrElse(db.limits.config.maxTransactionBytes.toLong)
    def loop(steps: Int, failed: Int): Future[Int] =
      VertexCleanup.step(db, v, token, bytes, apart = everyStepApart || failed > 0).transformWith: result =>
        suite.waitForTransactionsToComplete().flatMap: _ =>
          result match
            case Success(CleanupProgress.Done) => Future.successful(steps + 1)
            case Success(CleanupProgress.Continuing) => loop(steps + 1, 0)
            case Failure(_: TransactionAborted | _: TransactionOutcomeUnknown | _: Collided)
                if failed < MaxFailedSteps =>
              loop(steps, failed + 1)
            case Failure(e) => Future.failed(e)
    loop(0, 0)

  /** What a walk hands its function, in order */
  def collect[A](walk: (A => Future[Unit]) => Future[Unit])(using ExecutionContext): Future[Vector[A]] =
    var found = Vector.empty[A]
    walk(a => Future.successful { found :+= a }).map(_ => found)

  def collectEdges(walk: (Edge => Future[Unit]) => Future[Unit])(using ExecutionContext): Future[Vector[Edge]] =
    collect(walk)

  /** The vertex's edges in the direction, as `r` reads them */
  def edges(r: GraphReads, v: GraphId, d: Direction)(using ExecutionContext): Future[Vector[Edge]] =
    collectEdges(r.foreachEdge(v, d))

  private def missing(v: GraphId) = IllegalStateException(s"no vertex $v to begin removing")
