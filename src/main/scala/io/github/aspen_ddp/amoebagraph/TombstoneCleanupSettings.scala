package io.github.aspen_ddp.amoebagraph

import io.github.aspen_ddp.amoebagraph.impl.commit.CommitLoop
import io.github.aspen_ddp.aspen.common.transaction.TransactionHorizon

import scala.concurrent.duration.*

/** How index tombstones are deleted once they are safe to delete.
  *
  * A tombstone may only be deleted when no transaction that could still depend on it can commit. Such a transaction
  * started no more than `TransactionHorizon.MaxStartLead` after the tombstone's timestamp and lives for at most the
  * transaction horizon; a graph commit that met an unknown outcome retries for `CommitLoop.UnknownOutcomeDeadline` more.
  * Their sum is the `floor`, below which no age is accepted.
  *
  * @param queueDelay how long a tombstone a commit created waits in the queue before it is considered for deletion
  * @param queueCapacity the most tombstones the queue holds; further ones are left to the sweep
  * @param sweepInterval the mean time between sweeps of the indexes; each delay is drawn from [0.5, 1.5] times it
  * @param sweepMinAge how old a tombstone found by a sweep must be to be deleted
  * @param batchSize the most tombstones one deletion transaction deletes
  * @param batchPause the pause between deletion transactions
  * @param transactionHorizon the transaction horizon of the Aspen system the database runs in
  */
final case class TombstoneCleanupSettings(queueDelay: FiniteDuration = 3.minutes,
                                          queueCapacity: Int = 100000,
                                          sweepInterval: FiniteDuration = 24.hours,
                                          sweepMinAge: FiniteDuration = 1.hour,
                                          batchSize: Int = 100,
                                          batchPause: FiniteDuration = 1.second,
                                          transactionHorizon: FiniteDuration = TransactionHorizon.Horizon):

  /** The shortest age at which a tombstone may be deleted */
  def floor: FiniteDuration = TombstoneCleanupSettings.floor(transactionHorizon)

  require(queueDelay >= floor, s"queueDelay $queueDelay is below the floor $floor")
  require(sweepMinAge >= floor, s"sweepMinAge $sweepMinAge is below the floor $floor")
  require(queueCapacity >= 1, s"queueCapacity $queueCapacity is below 1")
  require(batchSize >= 1, s"batchSize $batchSize is below 1")
  require(sweepInterval > Duration.Zero, s"sweepInterval $sweepInterval is not positive")
  require(batchPause >= Duration.Zero, s"batchPause $batchPause is negative")

object TombstoneCleanupSettings:

  /** The shortest age at which a tombstone may be deleted in a system with `horizon`: the longest a transaction that
    * saw the key can still be live, plus the longest a commit retries after an unknown outcome
    */
  def floor(horizon: FiniteDuration): FiniteDuration =
    CommitLoop.UnknownOutcomeDeadline + horizon + TransactionHorizon.MaxStartLead
