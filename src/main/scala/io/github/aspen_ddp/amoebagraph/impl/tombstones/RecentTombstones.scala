package io.github.aspen_ddp.amoebagraph.impl.tombstones

import io.github.aspen_ddp.amoebagraph.GraphId
import io.github.aspen_ddp.amoebagraph.impl.IndexKind

import java.util.UUID
import scala.collection.mutable

/** An index tombstone a commit of this process wrote: the id's key in the index of `kind` holds
  * `IndexEntry.Removed(token)`, written by a commit that finished at `committedAt` (millis, by the service's clock)
  */
final case class QueuedTombstone(kind: IndexKind, id: GraphId, token: UUID, committedAt: Long)

/** The bounded queue of the tombstones this process's commits wrote, oldest first.
  *
  * Entries are offered in commit order, each stamped with the time its commit finished, so the head is always the
  * oldest and the entries due are a prefix of the queue. A full queue drops what is offered rather than the entries it
  * holds: those are the nearest to being deleted, and the sweep finds what was dropped. Thread-safe.
  *
  * @param capacity the most entries the queue holds
  */
class RecentTombstones(capacity: Int):

  private val entries = mutable.ArrayDeque.empty[QueuedTombstone]
  private var droppedCount = 0L

  /** Appends as many of `offered` as fit, in order, and drops the rest. Returns how many it took */
  def offer(offered: Seq[QueuedTombstone]): Int = synchronized:
    val taken = math.max(0, math.min(offered.size, capacity - entries.size))
    entries ++= offered.iterator.take(taken)
    droppedCount += offered.size - taken
    taken

  /** Removes and returns the entries at the head committed at or before `olderThanMillis`, in offer order */
  def takeDue(olderThanMillis: Long): Vector[QueuedTombstone] = synchronized:
    val due = entries.iterator.takeWhile(_.committedAt <= olderThanMillis).toVector
    entries.remove(0, due.size)
    due

  /** Drops every entry held, without counting them as dropped */
  def clear(): Unit = synchronized:
    entries.clear()

  /** How many offered entries were dropped because the queue was full */
  def dropped: Long = synchronized(droppedCount)

  /** How many entries the queue holds */
  def size: Int = synchronized(entries.size)
