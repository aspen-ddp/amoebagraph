package io.github.aspen_ddp.amoebagraph.impl.removal

import io.github.aspen_ddp.amoebagraph.GraphDatabase
import io.github.aspen_ddp.amoebagraph.impl.RemovalRegister
import io.github.aspen_ddp.aspen.common.objects.DataObjectPointer

import java.util.UUID
import scala.concurrent.{ExecutionContext, Future}

/** Where a cleanup stands after a step */
enum CleanupProgress:
  case Continuing, Done

/** The cleanup of a vertex V whose durable removal began: its vertex index entry is a tombstone, its label entry gone,
  * and the removal register names it, while its edges' copies, index entries, label entries and property trees stay
  * until this removes them, batch by batch. V's edge lists are the progress record: a batch removes the copies it
  * took from them, so the next one goes on from what they then hold (`CleanupBatch`)
  */
object VertexCleanup:

  /** `step` within the database's byte budget (`DatabaseConfig.maxTransactionBytes`) */
  def step(db: GraphDatabase, vertex: DataObjectPointer, token: UUID): Future[CleanupProgress] =
    step(db, vertex, token, db.limits.config.maxTransactionBytes.toLong)

  /** One batch of the cleanup of the vertex at `vertex`, removed by the graph transaction `token`, committed as one
    * Aspen transaction of at most `maxTransactionBytes`. Done once the vertex object is deleted and the register no
    * longer names it, and Done at once, writing nothing, when the register's entry for it holds another token: that
    * entry is another removal's. Fails (TransactionAborted, TransactionOutcomeUnknown, Collided) when a batch raced;
    * the caller runs it again. `apart` (a step after a raced step) removes the neighbours' copies in small
    * transactions of their own first (`CleanupBatch.commitApart`)
    */
  def step(db: GraphDatabase, vertex: DataObjectPointer, token: UUID,
           maxTransactionBytes: Long, apart: Boolean = false): Future[CleanupProgress] =
    given ExecutionContext = db.client.clientContext
    db.reads.removals().flatMap: register =>
      if !register.entries.get(vertex.id).exists(_.token == token) then
        Future.successful(CleanupProgress.Done)
      else
        CleanupBatch.optional(db.reads.readVertex(vertex)).flatMap:
          case None => forget(db, register, vertex)
          case Some(v) => new CleanupBatch(db, register, v, token, maxTransactionBytes).run(apart)

  /** Removes the register's entry of a vertex already deleted, in a transaction of its own */
  private def forget(db: GraphDatabase, register: RemovalRegister, vertex: DataObjectPointer)
                    (using ExecutionContext): Future[CleanupProgress] =
    val tx = db.client.newTransaction()
    RemovalRegister.stageRemove(register, vertex)(using tx)
    tx.commit().map(_ => CleanupProgress.Done)
