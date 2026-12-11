package io.github.aspen_ddp.amoebagraph

import com.google.protobuf.ByteString
import io.github.aspen_ddp.amoebagraph.error.TransactionTooLarge
import io.github.aspen_ddp.amoebagraph.impl.commit.{AttemptOutcome, CommitAttempt, Operation}

import java.util.UUID

/** The byte budget of one commit: what an attempt stages is counted, and an attempt over the budget writes nothing.
  * The limits are those of `OverflowSuite`, so that a 1500-byte value is a large one.
  */
class TransactionBudgetSuite extends GraphTestSuite:

  override def testPoolMaxSliceSize: Option[Int] = Some(8 * 1024)

  private def smallLimits(c: DatabaseConfig): DatabaseConfig =
    c.copy(vertexEmbeddedPropertiesLimit = 2 * 1024, edgeEmbeddedPropertiesLimit = 1024,
      propertyTreeNodeSize = 4 * 1024, embeddedValueLimit = 512, propertyKeyLimit = 256,
      indexedValueLimit = 8)

  private def id(s: String): GraphId = GraphId(ByteString.copyFromUtf8(s))
  private def filled(size: Int, b: Int): ByteString = ByteString.copyFrom(Array.fill[Byte](size)(b.toByte))

  // Five vertices each with a 1500-byte value: about 8 KiB staged
  private def fiveBigVertices: Vector[Operation] =
    (1 to 5).toVector.map(i => Operation.AddVertex(id(s"v$i"), "person", Map("p" -> filled(1500, i))))

  atest("a commit over the budget fails TransactionTooLarge and writes nothing"):
    for
      db <- newDatabase(config = smallLimits)
      err <- new CommitAttempt(db, fiveBigVertices, UUID.randomUUID(), false, maxTransactionBytes = 4 * 1024)
        .run().failed
      v1 <- db.getVertex(id("v1"))
    yield
      err shouldBe a[TransactionTooLarge]
      err.asInstanceOf[TransactionTooLarge].limit shouldBe 4 * 1024
      err.asInstanceOf[TransactionTooLarge].bytes should be > 4L * 1024
      v1 shouldBe None

  atest("a commit within the budget commits"):
    for
      db <- newDatabase(config = smallLimits)
      outcome <- new CommitAttempt(db, fiveBigVertices, UUID.randomUUID(), false, maxTransactionBytes = 64 * 1024).run()
      v1 <- db.getVertex(id("v1"))
    yield
      outcome shouldBe AttemptOutcome.Committed
      v1 shouldBe Some(Vertex(id("v1"), "person"))
