package io.github.aspen_ddp.amoebagraph.impl.removal

import com.google.protobuf.ByteString
import io.github.aspen_ddp.amoebagraph.{DatabaseConfig, GraphDatabase, GraphId, GraphTestSuite, GraphTransaction, RemovalTestSupport}
import io.github.aspen_ddp.amoebagraph.impl.IndexKind
import io.github.aspen_ddp.amoebagraph.impl.commit.Collided
import io.github.aspen_ddp.amoebagraph.impl.records.{EdgeSet, IndexEntry, OverflowNode, RecordCodec}
import io.github.aspen_ddp.aspen.client.TransactionAborted
import io.github.aspen_ddp.aspen.common.objects.DataObjectPointer

import java.util.UUID
import scala.concurrent.{ExecutionContext, Future}

/** A cleanup batch (`CleanupBatch`) racing changes to a neighbour between its read (`prepare`) and its commit.
  *
  * As in VertexCleanupSuite, the bootstrap pool has an 8 KiB slice size and the database's limits are lowered with
  * it, so that some tens of edges overflow a vertex.
  */
class CleanupBatchSuite extends GraphTestSuite:

  import RemovalTestSupport.{beginRemoval, cleanUp}

  private given GraphTestSuite = this

  override def testPoolMaxSliceSize: Option[Int] = Some(8 * 1024)

  private def smallLimits(c: DatabaseConfig): DatabaseConfig =
    c.copy(vertexEmbeddedPropertiesLimit = 2 * 1024, edgeEmbeddedPropertiesLimit = 1024,
      propertyTreeNodeSize = 4 * 1024, embeddedValueLimit = 512, propertyKeyLimit = 256)

  private def id(s: String): GraphId = GraphId(ByteString.copyFromUtf8(s))

  private def commit(db: GraphDatabase)(ops: GraphTransaction => Unit)(using ExecutionContext): Future[Unit] =
    val tx = db.newTransaction()
    ops(tx)
    tx.commit().flatMap(_ => waitForTransactionsToComplete())

  private def pointer(db: GraphDatabase, v: GraphId)(using ExecutionContext): Future[DataObjectPointer] =
    db.reads.vertexPointer(v).map(_.getOrElse(fail(s"no vertex $v")))

  private def listNodes(head: Option[DataObjectPointer])(using ExecutionContext): Future[Vector[OverflowNode]] =
    head match
      case None => Future.successful(Vector())
      case Some(p) =>
        client.read(p).flatMap: state =>
          val node = RecordCodec.decodeOverflowNode(state.data.getByteArray)
          listNodes(node.next).map(node +: _)

  private def inList(db: GraphDatabase, v: GraphId)(using ExecutionContext): Future[Vector[OverflowNode]] =
    pointer(db, v).flatMap(db.reads.readVertex).flatMap: rv =>
      rv.record.edges match
        case EdgeSet.Overflow(_, in) => listNodes(in)
        case EdgeSet.Embedded(_, _) => Future.successful(Vector())

  /** v -> h as `e`, then o -> h twenty a transaction until h's in list has at least three nodes, `e`'s copy then
    * outside its head
    */
  private def hub()(using ExecutionContext): Future[GraphDatabase] =
    def round(db: GraphDatabase, n: Int): Future[Vector[OverflowNode]] =
      commit(db)(tx => (0 until 20).foreach(i => tx.addEdge(id(s"f-$n-$i"), "knows", id("o"), id("h"))))
        .flatMap(_ => inList(db, id("h")))
        .flatMap(nodes => if nodes.size >= 3 then Future.successful(nodes) else round(db, n + 1))
    for
      db <- newDatabase(config = smallLimits)
      _ <- commit(db): tx =>
        Seq("v", "h", "o").foreach(x => tx.addVertex(id(x), "person"))
        tx.addEdge(id("e"), "knows", id("v"), id("h"))
      nodes <- round(db, 0)
    yield
      nodes.head.edges.map(_.edgeId) should not contain id("e")
      db

  /** A batch of v's cleanup, with the database's full budget */
  private def batch(db: GraphDatabase, v: DataObjectPointer, token: UUID)
                   (using ExecutionContext): Future[CleanupBatch] =
    for
      register <- db.reads.removals()
      rv <- db.reads.readVertex(v)
    yield
      new CleanupBatch(db, register, rv, token, db.limits.config.maxTransactionBytes.toLong)

  atest("a batch commits though an edge is added to the neighbour's list after it read it"):
    given ExecutionContext = executionContext
    for
      db <- hub()
      v <- pointer(db, id("v"))
      token <- beginRemoval(db, id("v"))
      b <- batch(db, v, token)
      p <- b.prepare()
      _ <- commit(db)(_.addEdge(id("late"), "knows", id("o"), id("h")))
      progress <- b.commit(p)
      _ <- waitForTransactionsToComplete()
      after <- inList(db, id("h"))
      entry <- db.reads.indexEntry(IndexKind.Edge, id("e")).map(_.map(_.entry))
    yield
      progress shouldBe CleanupProgress.Done
      val ids = after.flatMap(_.edges).map(_.edgeId)
      ids should contain(id("late"))
      ids should not contain id("e")
      entry shouldBe Some(IndexEntry.Removed(token))

  atest("a change to the node holding the copy, after the batch read it, aborts the batch"):
    given ExecutionContext = executionContext
    for
      db <- hub()
      nodes <- inList(db, id("h"))
      holding = nodes.find(_.edges.exists(_.edgeId == id("e"))).get
      f = holding.edges.map(_.edgeId).find(_ != id("e")).getOrElse(fail("e's node holds no other edge"))
      v <- pointer(db, id("v"))
      token <- beginRemoval(db, id("v"))
      b <- batch(db, v, token)
      p <- b.prepare()
      _ <- commit(db)(_.setEdgeProperty(f, "k", ByteString.copyFromUtf8("x")))
      failure <- recoverToExceptionIf[Throwable](b.commit(p))
      _ <- waitForTransactionsToComplete()
      _ <- cleanUp(db, v, token)
      after <- inList(db, id("h"))
      register <- db.reads.removals()
    yield
      failure should (be(a[TransactionAborted]) or be(a[Collided]))
      after.flatMap(_.edges).map(_.edgeId) should not contain id("e")
      register.entries shouldBe empty
