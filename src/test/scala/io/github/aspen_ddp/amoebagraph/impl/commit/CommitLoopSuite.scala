package io.github.aspen_ddp.amoebagraph.impl.commit

import io.github.aspen_ddp.amoebagraph.GraphId
import io.github.aspen_ddp.amoebagraph.error.{CommitOutcomeUnknown, TooManyCollisions, VertexNotFound}
import org.scalatest.funsuite.AsyncFunSuite
import org.scalatest.matchers.should.Matchers

import scala.concurrent.Future
import scala.concurrent.duration.{Duration, FiniteDuration}

class CommitLoopSuite extends AsyncFunSuite with Matchers:

  private val noDelay: Int => FiniteDuration = _ => Duration.Zero

  /** An attempt function answering from `outcomes` in turn, recording whether each call was given a deadline (an
    * earlier attempt may have committed)
    */
  private class Script(outcomes: Future[AttemptOutcome]*):
    private var remaining = outcomes.toList
    var calls: Vector[Boolean] = Vector()

    def attempt(deadline: Option[CommitLoop.Deadline]): Future[AttemptOutcome] = synchronized:
      calls :+= deadline.isDefined
      val next = remaining.head
      remaining = remaining.tail
      next

  private def ok(o: AttemptOutcome): Future[AttemptOutcome] = Future.successful(o)

  test("a first attempt that commits succeeds after one call"):
    val s = Script(ok(AttemptOutcome.Committed))
    CommitLoop.run(10, noDelay, s.attempt).map: _ =>
      s.calls should be(Vector(false))

  test("collisions are retried until an attempt commits"):
    val s = Script(ok(AttemptOutcome.Collision), ok(AttemptOutcome.Collision), ok(AttemptOutcome.Committed))
    CommitLoop.run(10, noDelay, s.attempt).map: _ =>
      s.calls should be(Vector(false, false, false))

  test("exhausting the attempts on collisions fails TooManyCollisions"):
    val s = Script(Seq.fill(10)(ok(AttemptOutcome.Collision))*)
    CommitLoop.run(10, noDelay, s.attempt).failed.map: err =>
      err shouldBe a[TooManyCollisions]
      s.calls.size should be(10)

  test("after an unknown outcome every later attempt may have committed"):
    val s = Script(ok(AttemptOutcome.Unknown), ok(AttemptOutcome.Collision), ok(AttemptOutcome.Committed))
    CommitLoop.run(10, noDelay, s.attempt).map: _ =>
      s.calls should be(Vector(false, true, true))

  test("exhausting the attempts after an unknown outcome fails CommitOutcomeUnknown"):
    val s = Script(ok(AttemptOutcome.Unknown) +: Seq.fill(9)(ok(AttemptOutcome.Collision))*)
    CommitLoop.run(10, noDelay, s.attempt).failed.map: err =>
      err shouldBe a[CommitOutcomeUnknown]
      s.calls.size should be(10)

  test("a last attempt of unknown outcome fails CommitOutcomeUnknown"):
    val s = Script(ok(AttemptOutcome.Collision), ok(AttemptOutcome.Unknown))
    CommitLoop.run(2, noDelay, s.attempt).failed.map: err =>
      err shouldBe a[CommitOutcomeUnknown]
      s.calls should be(Vector(false, false))

  test("a failure other than a collision is not retried"):
    val s = Script(Future.failed(VertexNotFound(GraphId(com.google.protobuf.ByteString.copyFromUtf8("v")))))
    CommitLoop.run(10, noDelay, s.attempt).failed.map: err =>
      err shouldBe a[VertexNotFound]
      s.calls.size should be(1)

  /** Scripted attempts that advance a fake clock (milliseconds) by the given step as each one runs */
  private class TimedScript(steps: (AttemptOutcome, FiniteDuration)*):
    private var remaining = steps.toList
    private var clock = 0L
    var starts: Vector[Long] = Vector()
    var deadlines: Vector[Option[Long]] = Vector()

    def now(): Long = synchronized(clock)

    def attempt(deadline: Option[CommitLoop.Deadline]): Future[AttemptOutcome] = synchronized:
      starts :+= clock
      deadlines :+= deadline.map(_.at)
      val (outcome, step) = remaining.head
      remaining = remaining.tail
      clock += step.toMillis
      Future.successful(outcome)

  private def secs(n: Int): FiniteDuration = Duration(n, "seconds")

  test("stops retrying past the deadline after an unknown outcome"):
    // 50 s per attempt: attempts start at t0, t0 + 50 s and t0 + 100 s; a 4th would start at t0 + 150 s
    val s = TimedScript((AttemptOutcome.Unknown +: Seq.fill(9)(AttemptOutcome.Collision)).map(_ -> secs(50))*)
    CommitLoop.run(10, noDelay, s.attempt, now = s.now).failed.map: err =>
      err shouldBe a[CommitOutcomeUnknown]
      s.starts.size should be(3)

  test("collisions alone have no deadline"):
    val s = TimedScript((Seq.fill(4)(AttemptOutcome.Collision) :+ AttemptOutcome.Committed).map(_ -> secs(600))*)
    CommitLoop.run(10, noDelay, s.attempt, now = s.now).map: _ =>
      s.starts.size should be(5)

  test("the deadline counts from the first unknown attempt's start"):
    val s = TimedScript(
      AttemptOutcome.Collision -> secs(600), AttemptOutcome.Collision -> secs(600),
      AttemptOutcome.Unknown -> secs(30), AttemptOutcome.Committed -> secs(30))
    CommitLoop.run(10, noDelay, s.attempt, now = s.now).map: _ =>
      s.starts.size should be(4)

  test("attempts after an unknown one are given the instant the deadline passes, on the loop's clock"):
    val s = TimedScript(
      AttemptOutcome.Collision -> secs(10), AttemptOutcome.Unknown -> secs(20),
      AttemptOutcome.Collision -> secs(30), AttemptOutcome.Committed -> secs(1))
    CommitLoop.run(10, noDelay, s.attempt, now = s.now).map: _ =>
      s.deadlines should be(Vector(None, None, Some(10000L + 120000L), Some(10000L + 120000L)))

  test("the default backoff stays within its window and under one second"):
    for attempt <- 1 to 20 do
      val d = CommitLoop.defaultBackoff(attempt).toMillis
      val window = math.min(10L << math.min(attempt, 20), 1000L)
      (d >= 0L && d < window) should be(true)
    succeed
