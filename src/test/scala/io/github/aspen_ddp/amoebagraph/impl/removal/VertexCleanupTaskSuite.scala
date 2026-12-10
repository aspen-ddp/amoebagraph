package io.github.aspen_ddp.amoebagraph.impl.removal

import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, ObjectId}
import io.github.aspen_ddp.aspen.common.pool.PoolId
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.util.UUID

/** The pure parts of `VertexCleanupTask`: its state and its task id */
class VertexCleanupTaskSuite extends AnyFunSuite with Matchers:

  private def ptr(): DataObjectPointer =
    DataObjectPointer(ObjectId(UUID.randomUUID()), PoolId(UUID.randomUUID()), Array[Byte](0, 0, 0, 7))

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
