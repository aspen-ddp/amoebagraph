package io.github.aspen_ddp.amoebagraph.impl.commit

import io.github.aspen_ddp.amoebagraph.error.{CommitOutcomeUnknown, TooManyCollisions}

import java.util.concurrent.{CompletableFuture, ThreadLocalRandom, TimeUnit}
import scala.concurrent.duration.{Duration, FiniteDuration}
import scala.concurrent.{ExecutionContext, Future, Promise}

/** How one commit attempt ended, when it did not fail outright */
enum AttemptOutcome:
  case Committed
  /** It aborted against other transactions: a fresh attempt may commit */
  case Collision
  /** Aspen could not find out whether it committed (`TransactionOutcomeUnknown`) */
  case Unknown

object CommitLoop:

  /** The longest wait between two attempts */
  val MaxBackoff: FiniteDuration = Duration(1, TimeUnit.SECONDS)

  /** A random wait in [0, 10 ms * 2^attempt), the window capped at one second */
  def defaultBackoff(attempt: Int): FiniteDuration =
    val window = math.min(10L << math.min(attempt, 20), MaxBackoff.toMillis)
    Duration(ThreadLocalRandom.current().nextLong(window), TimeUnit.MILLISECONDS)

  /** Runs `attempt` until one commits, at most `maxAttempts` times, waiting `backoff(n)` after the n-th.
    *
    * `attempt` is given `mayHaveCommitted`, true once an earlier attempt ended `Unknown`. A `Collision` or `Unknown`
    * is retried; a failed attempt fails the loop at once. Fails `TooManyCollisions` when no attempt commits, or
    * `CommitOutcomeUnknown` when one of them may have (an attempt ended `Unknown`, the last one included).
    */
  def run(maxAttempts: Int, backoff: Int => FiniteDuration, attempt: Boolean => Future[AttemptOutcome])
         (using ExecutionContext): Future[Unit] =
    def retry(n: Int, mayHaveCommitted: Boolean): Future[Unit] =
      if n >= maxAttempts then
        Future.failed:
          if mayHaveCommitted then CommitOutcomeUnknown(s"no attempt of $maxAttempts settled an unknown outcome")
          else TooManyCollisions(maxAttempts)
      else
        delay(backoff(n)).flatMap(_ => loop(n + 1, mayHaveCommitted))

    def loop(n: Int, mayHaveCommitted: Boolean): Future[Unit] =
      Future.delegate(attempt(mayHaveCommitted)).flatMap:
        case AttemptOutcome.Committed => Future.unit
        case AttemptOutcome.Collision => retry(n, mayHaveCommitted)
        case AttemptOutcome.Unknown => retry(n, true)

    if maxAttempts < 1 then
      Future.failed(IllegalArgumentException(s"maxAttempts must be positive, not $maxAttempts"))
    else
      loop(1, false)

  /** Completes after `d` */
  private[amoebagraph] def delay(d: FiniteDuration): Future[Unit] =
    if d <= Duration.Zero then
      Future.unit
    else
      val p = Promise[Unit]()
      CompletableFuture.delayedExecutor(d.toNanos, TimeUnit.NANOSECONDS).execute(() => p.success(()))
      p.future
