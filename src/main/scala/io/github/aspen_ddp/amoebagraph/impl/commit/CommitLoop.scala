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

  /** How long after the start of the first attempt that ended `Unknown` a further attempt may still commit.
    *
    * An attempt of unknown outcome may yet commit, so its writes can land late. Bounding the retries bounds how long
    * a commit can be unsettled, which lets other code treat anything older than this as settled.
    */
  val UnknownOutcomeDeadline: FiniteDuration = Duration(2, TimeUnit.MINUTES)

  /** The instant, `at` milliseconds on the clock `now`, from which no attempt of a commit may commit its Aspen
    * transaction: the start of the first attempt that ended `Unknown` plus the deadline. An attempt checks it again
    * just before committing (`CommitAttempt`), as Aspen takes a transaction's start timestamp when it commits, and an
    * attempt's reads and staging may take any time after the loop let it start
    */
  final case class Deadline(at: Long, now: () => Long):
    def passed: Boolean = now() >= at

  /** Runs `attempt` until one commits, at most `maxAttempts` times, waiting `backoff(n)` after the n-th.
    *
    * `attempt` is given the deadline once an earlier attempt ended `Unknown` (it may have committed), None before. A
    * `Collision` or `Unknown` is retried; a failed attempt fails the loop at once. Fails `TooManyCollisions` when no
    * attempt commits, or `CommitOutcomeUnknown` when one of them may have (an attempt ended `Unknown`, the last one
    * included).
    *
    * Once an attempt has ended `Unknown`, no attempt's Aspen transaction is committed (and so started, as Aspen
    * starts it at commit) `deadline` or more after the start of the first such attempt: the loop starts no attempt
    * then (checked after the backoff wait), and an attempt that reaches its commit past it aborts instead
    * (`Deadline`); the commit fails `CommitOutcomeUnknown`. Collisions alone have no deadline. `now` is the clock in
    * milliseconds, a parameter so tests can control it.
    */
  def run(maxAttempts: Int, backoff: Int => FiniteDuration, attempt: Option[Deadline] => Future[AttemptOutcome],
          deadline: FiniteDuration = UnknownOutcomeDeadline, now: () => Long = () => System.currentTimeMillis())
         (using ExecutionContext): Future[Unit] =
    // firstUnknownStart is the start time of the first attempt that ended Unknown, once there is one
    def retry(n: Int, firstUnknownStart: Option[Long]): Future[Unit] =
      if n >= maxAttempts then
        Future.failed:
          if firstUnknownStart.isDefined then
            CommitOutcomeUnknown(s"no attempt of $maxAttempts settled an unknown outcome")
          else TooManyCollisions(maxAttempts)
      else
        delay(backoff(n)).flatMap: _ =>
          firstUnknownStart match
            case Some(t0) if now() - t0 >= deadline.toMillis =>
              Future.failed(CommitOutcomeUnknown(s"no attempt settled an unknown outcome within $deadline"))
            case _ =>
              loop(n + 1, firstUnknownStart)

    def loop(n: Int, firstUnknownStart: Option[Long]): Future[Unit] =
      val start = now()
      Future.delegate(attempt(firstUnknownStart.map(t0 => Deadline(t0 + deadline.toMillis, now)))).flatMap:
        case AttemptOutcome.Committed => Future.unit
        case AttemptOutcome.Collision => retry(n, firstUnknownStart)
        case AttemptOutcome.Unknown => retry(n, firstUnknownStart.orElse(Some(start)))

    if maxAttempts < 1 then
      Future.failed(IllegalArgumentException(s"maxAttempts must be positive, not $maxAttempts"))
    else
      loop(1, None)

  /** Completes after `d` */
  private[amoebagraph] def delay(d: FiniteDuration): Future[Unit] =
    if d <= Duration.Zero then
      Future.unit
    else
      val p = Promise[Unit]()
      CompletableFuture.delayedExecutor(d.toNanos, TimeUnit.NANOSECONDS).execute(() => p.success(()))
      p.future
