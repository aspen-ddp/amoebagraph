package io.github.aspen_ddp.amoebagraph.impl.tombstones

import com.google.protobuf.ByteString
import io.github.aspen_ddp.amoebagraph.GraphId
import io.github.aspen_ddp.amoebagraph.impl.IndexKind
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.util.UUID

class RecentTombstonesSuite extends AnyFunSuite with Matchers:

  private val token = UUID.randomUUID()

  private def entry(i: Int, at: Long): QueuedTombstone =
    QueuedTombstone(IndexKind.Vertex, GraphId(ByteString.copyFromUtf8(s"v$i")), token, at)

  test("a full queue takes what fits and drops the rest, keeping the oldest"):
    val q = RecentTombstones(3)
    val offered = (1 to 5).map(i => entry(i, i.toLong))
    q.offer(offered) should be (3)
    q.dropped should be (2)
    q.size should be (3)
    q.takeDue(Long.MaxValue) should be (offered.take(3).toVector)

  test("takeDue removes and returns the entries at or before the cut-off, in offer order"):
    val q = RecentTombstones(10)
    val offered = (1 to 5).map(i => entry(i, i * 10L))
    q.offer(offered) should be (5)
    q.takeDue(30) should be (offered.take(3).toVector)
    q.size should be (2)
    q.takeDue(30) shouldBe empty
    q.takeDue(50) should be (offered.drop(3).toVector)
    q.size should be (0)
    q.dropped should be (0)

  test("clear empties the queue"):
    val q = RecentTombstones(10)
    q.offer(Seq(entry(1, 1)))
    q.clear()
    q.size should be (0)
    q.takeDue(Long.MaxValue) shouldBe empty
