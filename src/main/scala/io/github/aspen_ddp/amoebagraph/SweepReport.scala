package io.github.aspen_ddp.amoebagraph

/** What a sweep of the index tombstones did.
  *
  * @param examined the index keys it read
  * @param tombstones the tombstones among them
  * @param deleted the tombstones it deleted
  * @param skipped the tombstones it met and did not delete: too young, held by a removal in progress, or in a batch
  *                that failed (another sweep or a create got there first)
  */
final case class SweepReport(examined: Long, tombstones: Long, deleted: Long, skipped: Long):

  /** Both reports' counts summed */
  def +(other: SweepReport): SweepReport =
    SweepReport(examined + other.examined, tombstones + other.tombstones, deleted + other.deleted,
      skipped + other.skipped)

object SweepReport:
  val Empty: SweepReport = SweepReport(0, 0, 0, 0)
