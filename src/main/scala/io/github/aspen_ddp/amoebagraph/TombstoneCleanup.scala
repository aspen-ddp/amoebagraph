package io.github.aspen_ddp.amoebagraph

import scala.concurrent.Future

/** The running tombstone cleanup of one `GraphDatabase` instance (`GraphDatabase.startTombstoneCleanup`).
  *
  * It deletes the index tombstones this instance's own commits write, a while after each commit (the queue), and
  * sweeps both indexes now and then for the rest: those of other processes, of durable removals, and those the queue
  * dropped or failed to delete. Each sweep also deletes the empty label trees.
  */
trait TombstoneCleanup:

  /** Cancels the timers and drops the queue. A drain already running stops after its current batch, a sweep already
    * running runs to its end. Another cleanup may then be started on the database
    */
  def stop(): Unit

  /** Runs a sweep at once, with the settings' `sweepMinAge`, batch size and pause */
  def sweepNow(): Future[SweepReport]

  /** How many tombstones are queued */
  def queued: Int

  /** How many tombstones were not queued because the queue was full */
  def dropped: Long

  /** Drains the queue at once, as its timer does: deletes the tombstones past the queue delay. Returns how many it
    * deleted. Nothing once stopped
    */
  private[amoebagraph] def drainNow(): Future[Int]
