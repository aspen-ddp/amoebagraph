package io.github.aspen_ddp.amoebagraph.impl.removal

import io.github.aspen_ddp.amoebagraph.impl.commit.Collided
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, ObjectId}
import io.github.aspen_ddp.aspen.common.pool.PoolId
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.util.UUID

/** The pure parts of `VertexCleanupTask`: its state, its task id and the budget of its steps */
class VertexCleanupTaskSuite extends AnyFunSuite with Matchers:

  private def ptr(): DataObjectPointer =
    DataObjectPointer(ObjectId(UUID.randomUUID()), PoolId(UUID.randomUUID()), Array[Byte](0, 0, 0, 7))

  test("the budget halves after each race, down to the floor, and is back in full after a success"):
    val full = 1000L
    val floor = 100L
    // TransactionAborted and TransactionOutcomeUnknown are races too (`isRace`)
    val races = Vector.fill(4)(Collided("raced"))
    val budgets = races.scanLeft(full)((b, e) => VertexCleanupTask.nextBudget(b, full, floor, Some(e)))
    budgets shouldBe Vector(1000L, 500L, 250L, 125L, 100L)
    VertexCleanupTask.nextBudget(100L, full, floor, None) shouldBe full

  test("any other failure leaves the budget as it was"):
    VertexCleanupTask.nextBudget(250L, 1000L, 100L, Some(IllegalStateException("bug"))) shouldBe 250L

  test("a step after a race runs apart; after a success or another failure it does not"):
    VertexCleanupTask.apartAfter(Some(Collided("raced"))) shouldBe true
    VertexCleanupTask.apartAfter(None) shouldBe false
    VertexCleanupTask.apartAfter(Some(IllegalStateException("bug"))) shouldBe false

  test("the vertices' pointers are decoded as encoded, in order"):
    val ps = Vector(ptr(), ptr(), ptr())
    VertexCleanupTask.decodeVertices(VertexCleanupTask.encodeVertices(ps)) shouldBe ps
    VertexCleanupTask.decodeVertices(VertexCleanupTask.encodeVertices(Vector())) shouldBe empty

  test("the task id depends on the token and the objects, not their order"):
    val (a, b) = (ptr(), ptr())
    val token = UUID.randomUUID()
    VertexCleanupTask.taskId(token, Vector(a, b)) shouldBe VertexCleanupTask.taskId(token, Vector(b, a))
    VertexCleanupTask.taskId(token, Vector(a)) should not be VertexCleanupTask.taskId(token, Vector(b))
    VertexCleanupTask.taskId(token, Vector(a)) should not be VertexCleanupTask.taskId(UUID.randomUUID(), Vector(a))
