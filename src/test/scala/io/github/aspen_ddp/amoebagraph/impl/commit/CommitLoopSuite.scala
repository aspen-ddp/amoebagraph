package io.github.aspen_ddp.amoebagraph.impl.commit

import io.github.aspen_ddp.amoebagraph.GraphId
import io.github.aspen_ddp.amoebagraph.error.{CommitOutcomeUnknown, TooManyCollisions, VertexNotFound}
import org.scalatest.funsuite.AsyncFunSuite
import org.scalatest.matchers.should.Matchers

import scala.concurrent.Future
import scala.concurrent.duration.{Duration, FiniteDuration}

class CommitLoopSuite extends AsyncFunSuite with Matchers:

  private val noDelay: Int => FiniteDuration = _ => Duration.Zero

  /** An attempt function answering from `outcomes` in turn, recording the `mayHaveCommitted` of each call */
  private class Script(outcomes: Future[AttemptOutcome]*):
    private var remaining = outcomes.toList
    var calls: Vector[Boolean] = Vector()

    def attempt(mayHaveCommitted: Boolean): Future[AttemptOutcome] = synchronized:
      calls :+= mayHaveCommitted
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

  test("the default backoff stays within its window and under one second"):
    for attempt <- 1 to 20 do
      val d = CommitLoop.defaultBackoff(attempt).toMillis
      val window = math.min(10L << math.min(attempt, 20), 1000L)
      (d >= 0L && d < window) should be(true)
    succeed
