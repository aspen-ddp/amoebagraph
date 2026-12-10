package io.github.aspen_ddp.amoebagraph

/** What a sweep of the index tombstones and the empty label trees did.
  *
  * @param examined the index keys it read
  * @param tombstones the tombstones among them
  * @param deleted the tombstones it deleted
  * @param skipped the tombstones it met and did not delete: too young, held by a removal in progress, or in a batch
  *                that failed (another sweep or a create got there first)
  * @param labels the label index keys it read, of vertex and edge labels
  * @param labelsDeleted the empty label trees it deleted, each with its host and label index entry
  * @param labelsSkipped the empty label trees it left: one changed while being deleted, one too large, or one whose
  *                      deletion failed. A later sweep tries again
  */
final case class SweepReport(examined: Long, tombstones: Long, deleted: Long, skipped: Long,
                             labels: Long = 0, labelsDeleted: Long = 0, labelsSkipped: Long = 0):

  /** Both reports' counts summed */
  def +(other: SweepReport): SweepReport =
    SweepReport(examined + other.examined, tombstones + other.tombstones, deleted + other.deleted,
      skipped + other.skipped, labels + other.labels, labelsDeleted + other.labelsDeleted,
      labelsSkipped + other.labelsSkipped)

object SweepReport:
  val Empty: SweepReport = SweepReport(0, 0, 0, 0)
