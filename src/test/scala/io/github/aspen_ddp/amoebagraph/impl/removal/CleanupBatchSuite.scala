package io.github.aspen_ddp.amoebagraph.impl.removal

import com.google.protobuf.ByteString
import io.github.aspen_ddp.amoebagraph.{DatabaseConfig, Direction, GraphDatabase, GraphId, GraphTestSuite, GraphTransaction, RemovalTestSupport}
import io.github.aspen_ddp.amoebagraph.impl.{IndexKind, Limits}
import io.github.aspen_ddp.amoebagraph.impl.commit.{Collided, StagedBytes}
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
      propertyTreeNodeSize = 4 * 1024, embeddedValueLimit = 512, propertyKeyLimit = 256,
      indexedValueLimit = 8)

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

  private def outList(db: GraphDatabase, v: GraphId)(using ExecutionContext): Future[Vector[OverflowNode]] =
    pointer(db, v).flatMap(db.reads.readVertex).flatMap: rv =>
      rv.record.edges match
        case EdgeSet.Overflow(out, _) => listNodes(out)
        case EdgeSet.Embedded(_, _) => Future.successful(Vector())

  /** Edges `from` -> `to`, twenty a transaction, until `from`'s out list has at least two nodes */
  private def outRounds(db: GraphDatabase, from: String, to: String, n: Int)(using ExecutionContext): Future[Unit] =
    commit(db)(tx => (0 until 20).foreach(i => tx.addEdge(id(s"$from-$n-$i"), "knows", id(from), id(to))))
      .flatMap(_ => outList(db, id(from)))
      .flatMap(nodes => if nodes.size >= 2 then Future.unit else outRounds(db, from, to, n + 1))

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

  atest("a batch that unlinks the emptied node holding its copies aborts when that node's predecessor changes"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase(config = smallLimits)
      _ <- commit(db)(tx => Seq("v", "h", "o").foreach(x => tx.addVertex(id(x), "person")))
      // Edges v -> h until v's out list has two nodes: h's in list, built by the same adds, has the same nodes
      _ <- outRounds(db, "v", "h", 0)
      vNodes <- outList(db, id("v"))
      // Then o -> h, all in one transaction too large for h's head: new heads are pushed in front of it
      _ <- commit(db)(tx => (0 until 60).foreach(i => tx.addEdge(id(s"p-$i"), "knows", id("o"), id("h"))))
      before <- inList(db, id("h"))
      vHead = vNodes.head.edges.map(_.edgeId)
      at = before.indexWhere(_.edges.map(_.edgeId) == vHead)
      v <- pointer(db, id("v"))
      token <- beginRemoval(db, id("v"))
      b <- batch(db, v, token)
      p <- b.prepare()
      f = before(at - 1).edges.head.edgeId
      _ <- commit(db)(_.setEdgeProperty(f, "k", ByteString.copyFromUtf8("x")))
      failure <- recoverToExceptionIf[Throwable](b.commit(p))
      _ <- waitForTransactionsToComplete()
      _ <- cleanUp(db, v, token)
      after <- inList(db, id("h"))
      register <- db.reads.removals()
    yield
      // The batch takes v's whole out head, empties h's node holding the same copies, and unlinks it
      at should be > 0
      p.unlink shouldBe true
      p.plan.works.map(_.copy.edgeId) shouldBe vHead
      failure should (be(a[TransactionAborted]) or be(a[Collided]))
      after.flatMap(_.edges).map(_.edgeId).toSet shouldBe (0 until 60).map(i => id(s"p-$i")).toSet
      register.entries shouldBe empty

  atest("a neighbour's estimate counts what the batch writes, nothing for what it only reads"):
    given ExecutionContext = executionContext
    import CleanupPlan.{Bytes, NeighbourRead, Plan}
    for
      db <- hub()
      vp <- pointer(db, id("v"))
      rh <- pointer(db, id("h")).flatMap(db.reads.readVertex)
      head = rh.record.edges match
        case EdgeSet.Overflow(_, in) => in
        case EdgeSet.Embedded(_, _) => fail("h's edges did not overflow")
      nodes <- db.reads.listNodes(head, ns => ns.exists(_.node.edges.exists(_.edgeId == id("e"))))
    yield
      nodes.size should be > 1
      val read = NeighbourRead.Read(rh, Map(Direction.In -> nodes))
      Plan.neighbourBytes(read, Map(), vp) shouldBe Bytes.zero
      // h keeps edges, so only the node holding the copy is written
      Plan.neighbourBytes(read, Map(Direction.In -> Set(id("e"))), vp).keeping shouldBe nodes.last.state.data.size

  atest("a neighbour's estimate, unlinking a node it empties, counts its deletion and its predecessor's rewrite"):
    given ExecutionContext = executionContext
    import CleanupPlan.{Bytes, NeighbourRead, Plan}
    for
      db <- hub()
      op <- pointer(db, id("o"))
      rh <- pointer(db, id("h")).flatMap(db.reads.readVertex)
      head = rh.record.edges match
        case EdgeSet.Overflow(_, in) => in
        case EdgeSet.Embedded(_, _) => fail("h's edges did not overflow")
      nodes <- db.reads.listNodes(head)
    yield
      // A node other than the head holding only o's copies, removed as if o were the vertex cleaned up
      val i = nodes.indices.find(j => j > 0 && nodes(j).node.edges.forall(_.other.id == op.id)).get
      val ids = nodes(i).node.edges.map(_.edgeId).toSet
      val read = NeighbourRead.Read(rh, Map(Direction.In -> nodes))
      val size = nodes(i).state.data.size.toLong
      val relink = StagedBytes.DeletionAllowance + nodes(i - 1).state.data.size.toLong + Limits.PointerAllowance
      Plan.neighbourBytes(read, Map(Direction.In -> ids), op) shouldBe Bytes(size + relink, size)

  atest("a neighbour's estimate, for a list the batch empties, counts the vertex and a deletion for each node"):
    given ExecutionContext = executionContext
    import CleanupPlan.{Bytes, NeighbourRead, Plan}
    // Edges v -> h, twenty a transaction, until h's in list has at least two nodes
    def round(db: GraphDatabase, n: Int): Future[Unit] =
      commit(db)(tx => (0 until 20).foreach(i => tx.addEdge(id(s"g-$n-$i"), "knows", id("v"), id("h"))))
        .flatMap(_ => inList(db, id("h")))
        .flatMap(nodes => if nodes.size >= 2 then Future.unit else round(db, n + 1))
    for
      db <- newDatabase(config = smallLimits)
      _ <- commit(db)(tx => Seq("v", "h").foreach(x => tx.addVertex(id(x), "person")))
      _ <- round(db, 0)
      vp <- pointer(db, id("v"))
      rh <- pointer(db, id("h")).flatMap(db.reads.readVertex)
      head = rh.record.edges match
        case EdgeSet.Overflow(_, in) => in
        case EdgeSet.Embedded(_, _) => fail("h's edges did not overflow")
      nodes <- db.reads.listNodes(head)
    yield
      val ids = nodes.flatMap(_.node.edges).map(_.edgeId).toSet
      val read = NeighbourRead.Read(rh, Map(Direction.In -> nodes))
      val expected = rh.state.data.size.toLong + nodes.size.toLong * StagedBytes.DeletionAllowance
      Plan.neighbourBytes(read, Map(Direction.In -> ids), vp) shouldBe Bytes(expected, expected)

  /** o -> h twenty a transaction until h's in list has at least two nodes, then v -> h as `e`: `e`'s copy is in h's
    * in head, which every edge added to h rewrites
    */
  private def headHub()(using ExecutionContext): Future[GraphDatabase] =
    def round(db: GraphDatabase, n: Int): Future[Unit] =
      commit(db)(tx => (0 until 20).foreach(i => tx.addEdge(id(s"f-$n-$i"), "knows", id("o"), id("h"))))
        .flatMap(_ => inList(db, id("h")))
        .flatMap(nodes => if nodes.size >= 2 then Future.unit else round(db, n + 1))
    for
      db <- newDatabase(config = smallLimits)
      _ <- commit(db)(tx => Seq("v", "h", "o").foreach(x => tx.addVertex(id(x), "person")))
      _ <- round(db, 0)
      _ <- commit(db)(_.addEdge(id("e"), "knows", id("v"), id("h")))
      nodes <- inList(db, id("h"))
    yield
      nodes.head.edges.map(_.edgeId) should contain(id("e"))
      db

  atest("a batch apart commits though an edge is added to the neighbour's head after it read it"):
    given ExecutionContext = executionContext
    for
      db <- headHub()
      v <- pointer(db, id("v"))
      token <- beginRemoval(db, id("v"))
      b <- batch(db, v, token)
      p <- b.prepare()
      _ <- commit(db)(_.addEdge(id("late"), "knows", id("o"), id("h")))
      progress <- b.commitApart(p)
      _ <- waitForTransactionsToComplete()
      after <- inList(db, id("h"))
      entry <- db.reads.indexEntry(IndexKind.Edge, id("e")).map(_.map(_.entry))
      register <- db.reads.removals()
    yield
      progress shouldBe CleanupProgress.Done
      val ids = after.flatMap(_.edges).map(_.edgeId)
      ids should contain(id("late"))
      ids should not contain id("e")
      entry shouldBe Some(IndexEntry.Removed(token))
      register.entries shouldBe empty

  atest("a batch apart leaves a node it empties in the neighbour's list"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase(config = smallLimits)
      _ <- commit(db)(tx => Seq("v", "h", "o").foreach(x => tx.addVertex(id(x), "person")))
      _ <- outRounds(db, "v", "h", 0)
      vNodes <- outList(db, id("v"))
      _ <- commit(db)(tx => (0 until 60).foreach(i => tx.addEdge(id(s"p-$i"), "knows", id("o"), id("h"))))
      before <- inList(db, id("h"))
      vHead = vNodes.head.edges.map(_.edgeId)
      at = before.indexWhere(_.edges.map(_.edgeId) == vHead)
      v <- pointer(db, id("v"))
      token <- beginRemoval(db, id("v"))
      b <- batch(db, v, token)
      p <- b.prepare()
      progress <- b.commitApart(p)
      _ <- waitForTransactionsToComplete()
      after <- inList(db, id("h"))
      read <- RemovalTestSupport.edges(db, id("h"), Direction.In)
    yield
      at should be > 0
      p.plan.works.map(_.copy.edgeId) shouldBe vHead
      progress shouldBe CleanupProgress.Continuing
      after.size shouldBe before.size
      after(at).edges shouldBe empty
      val ps = (0 until 60).map(i => id(s"p-$i")).toSet
      after.flatMap(_.edges).map(_.edgeId).toSet shouldBe before.flatMap(_.edges).map(_.edgeId).toSet -- vHead
      // v's copies the batch did not take are dangling: reads hide them
      read.map(_.id).toSet shouldBe ps

  atest("a batch apart clears several copies in one neighbour, and writes nothing for a neighbour already cleared"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase(config = smallLimits)
      _ <- commit(db): tx =>
        Seq("v", "h", "x").foreach(x => tx.addVertex(id(x), "person"))
        tx.addEdge(id("e1"), "knows", id("v"), id("h"))
        tx.addEdge(id("e2"), "knows", id("v"), id("h"))
        tx.addEdge(id("e3"), "knows", id("v"), id("x"))
      v <- pointer(db, id("v"))
      hp <- pointer(db, id("h"))
      token <- beginRemoval(db, id("v"))
      b <- batch(db, v, token)
      p <- b.prepare()
      b2 <- batch(db, v, token)
      p2 <- b2.prepare()
      progress <- b.commitApart(p)
      _ <- waitForTransactionsToComplete()
      hAfter <- db.reads.readVertex(hp)
      hEdges <- RemovalTestSupport.edges(db, id("h"), Direction.In)
      xEdges <- RemovalTestSupport.edges(db, id("x"), Direction.In)
      failure2 <- recoverToExceptionIf[Throwable](b2.commitApart(p2))
      _ <- waitForTransactionsToComplete()
      hLater <- db.reads.readVertex(hp)
      _ <- cleanUp(db, v, token)
      register <- db.reads.removals()
    yield
      progress shouldBe CleanupProgress.Done
      hAfter.record.edges shouldBe EdgeSet.Embedded(Vector(), Vector())
      hEdges shouldBe empty
      xEdges shouldBe empty
      failure2 should (be(a[TransactionAborted]) or be(a[Collided]))
      hLater.state.revision shouldBe hAfter.state.revision
      register.entries shouldBe empty

  /** v with embedded out edges e1 -> h1, e2 -> h1, e3 -> h2, e4 -> h1, in that order */
  private def interleaved()(using ExecutionContext): Future[GraphDatabase] =
    for
      db <- newDatabase(config = smallLimits)
      _ <- commit(db)(tx => Seq("v", "h1", "h2").foreach(x => tx.addVertex(id(x), "person")))
      _ <- commit(db)(_.addEdge(id("e1"), "knows", id("v"), id("h1")))
      _ <- commit(db)(_.addEdge(id("e2"), "knows", id("v"), id("h1")))
      _ <- commit(db)(_.addEdge(id("e3"), "knows", id("v"), id("h2")))
      _ <- commit(db)(_.addEdge(id("e4"), "knows", id("v"), id("h1")))
    yield
      db

  /** The ids of the vertex's stored copies in the direction, dangling ones included */
  private def stored(db: GraphDatabase, v: GraphId, d: Direction)(using ExecutionContext): Future[Vector[GraphId]] =
    pointer(db, v).flatMap(storedAt(db, _, d))

  private def storedAt(db: GraphDatabase, v: DataObjectPointer, d: Direction)
                      (using ExecutionContext): Future[Vector[GraphId]] =
    db.reads.readVertex(v).flatMap(rv => db.reads.edgeCopies(rv.record, d))
      .map((out, in) => (if d == Direction.Out then out else in).map(_.edgeId))

  atest("a batch's works are cut into runs that each clear one neighbour, in order"):
    given ExecutionContext = executionContext
    for
      db <- interleaved()
      v <- pointer(db, id("v"))
      h1 <- pointer(db, id("h1"))
      h2 <- pointer(db, id("h2"))
      token <- beginRemoval(db, id("v"))
      b <- batch(db, v, token)
      p <- b.prepare()
    yield
      p.plan.works.map(_.copy.edgeId) shouldBe Vector("e1", "e2", "e3", "e4").map(id)
      CleanupBatch.runs(p) shouldBe Vector(
        CleanupBatch.Run(2, Some(h1 -> Map(Direction.In -> Set(id("e1"), id("e2"))))),
        CleanupBatch.Run(3, Some(h2 -> Map(Direction.In -> Set(id("e3"))))),
        CleanupBatch.Run(4, Some(h1 -> Map(Direction.In -> Set(id("e4"))))))

  atest("a step apart whose clearing of a later neighbour fails commits the works before it, and fails"):
    given ExecutionContext = executionContext
    for
      db <- interleaved()
      v <- pointer(db, id("v"))
      h2 <- pointer(db, id("h2"))
      token <- beginRemoval(db, id("v"))
      b <- batch(db, v, token)
      p <- b.prepare()
      failure <- recoverToExceptionIf[Collided](b.commitApart(p, (n, removes) =>
        if n.id == h2.id then Future.failed(Collided("injected")) else b.clearNeighbour(n, removes)))
      _ <- waitForTransactionsToComplete()
      vOut <- storedAt(db, v, Direction.Out)
      h1In <- stored(db, id("h1"), Direction.In)
      h2In <- stored(db, id("h2"), Direction.In)
      e1 <- db.reads.indexEntry(IndexKind.Edge, id("e1")).map(_.map(_.entry))
      e3 <- db.reads.indexEntry(IndexKind.Edge, id("e3")).map(_.map(_.entry))
      _ <- cleanUp(db, v, token)
      register <- db.reads.removals()
      h1After <- stored(db, id("h1"), Direction.In)
    yield
      failure.getMessage should include("injected")
      vOut shouldBe Vector(id("e3"), id("e4"))
      h1In shouldBe Vector(id("e4"))
      h2In shouldBe Vector(id("e3"))
      e1 shouldBe Some(IndexEntry.Removed(token))
      e3.exists(_.live.isDefined) shouldBe true
      register.entries shouldBe empty
      h1After shouldBe empty
