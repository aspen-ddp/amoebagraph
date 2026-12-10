package io.github.aspen_ddp.amoebagraph.impl.commit

import java.util.concurrent.atomic.AtomicLong

/** An upper estimate of the bytes one staging pass adds to its Aspen transaction: whole objects regardless of IDA.
  * `CommitAttempt` counts at each place it stages, and compares the total with the byte budget
  */
final class StagedBytes:
  private val sum = AtomicLong(0)

  def add(n: Long): Unit =
    sum.addAndGet(n)

  def total: Long = sum.get

object StagedBytes:

  /** What one deleted or version-bumped object, or one refcount change, adds: its descriptor entry */
  val DeletionAllowance: Int = 128
