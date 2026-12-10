package io.github.aspen_ddp.amoebagraph

import com.google.protobuf.ByteString
import io.github.aspen_ddp.amoebagraph.error.{EdgeNotFound, ReadConflict}
import io.github.aspen_ddp.amoebagraph.impl.{IndexKind, ObjectReads}
import io.github.aspen_ddp.amoebagraph.impl.commit.{AttemptOutcome, CommitAttempt, Operation}

import java.util.UUID

import scala.concurrent.{ExecutionContext, Future}

/** Reads while a vertex's durable removal runs: its index entries are gone, but its neighbours still hold copies of its
  * edges, which every read must treat as absent
  */
class DanglingReadsSuite extends GraphTestSuite:

  import RemovalTestSupport.{beginRemoval, collectEdges, edges}

  private given GraphTestSuite = this

  private def id(s: String): GraphId = GraphId(ByteString.copyFromUtf8(s))
  private def str(s: String): ByteString = ByteString.copyFromUtf8(s)

  /** `a -e1-> v`, `v -e2-> b`, and `a -e3-> b`, which does not touch v: e1 labelled `knows`, e2 and e3 `likes` */
  private def graph()(using ExecutionContext): Future[GraphDatabase] =
    for
      db <- newDatabase()
      tx = db.newTransaction()
      _ = Seq("a", "v", "b").foreach(x => tx.addVertex(id(x), "person"))
      _ = tx.addEdge(id("e1"), "knows", id("a"), id("v"))
      _ = tx.addEdge(id("e2"), "likes", id("v"), id("b"))
      _ = tx.addEdge(id("e3"), "likes", id("a"), id("b"))
      _ <- tx.commit()
      _ <- waitForTransactionsToComplete()
    yield
      db

  private val e3 = Edge(id("e3"), "likes", id("a"), id("b"))

  /** Commits `ops` in a new transaction and waits for it to settle */
  private def commit(db: GraphDatabase)(ops: GraphTransaction => Unit)(using ExecutionContext): Future[Unit] =
    val tx = db.newTransaction()
    ops(tx)
    tx.commit().flatMap(_ => waitForTransactionsToComplete())

  atest("scans, getEdge and walks hide the edges of a vertex being removed"):
    given ExecutionContext = executionContext
    for
      db <- graph()
      _ <- beginRemoval(db, id("v"))
      aOut <- edges(db, id("a"), Direction.Out)
      bIn <- edges(db, id("b"), Direction.In)
      e1 <- db.getEdge(id("e1"))
      e2 <- db.getEdge(id("e2"))
      control <- db.getEdge(id("e3"))
      all <- collectEdges(db.foreachEdge)
      knows <- collectEdges(db.foreachEdgeWithLabel("knows"))
      likes <- collectEdges(db.foreachEdgeWithLabel("likes"))
      v <- db.getVertex(id("v"))
    yield
      aOut shouldBe Vector(e3)
      bIn shouldBe Vector(e3)
      e1 shouldBe None // v is e1's in end
      e2 shouldBe None // v is e2's out end
      control shouldBe Some(e3)
      all shouldBe Vector(e3)
      knows shouldBe empty
      likes shouldBe Vector(e3)
      v shouldBe None

  atest("a transaction's reads hide them too"):
    given ExecutionContext = executionContext
    for
      db <- graph()
      _ <- beginRemoval(db, id("v"))
      tx = db.newTransaction()
      e1 <- tx.getEdge(id("e1"))
      e2 <- tx.getEdge(id("e2"))
      control <- tx.getEdge(id("e3"))
      aOut <- edges(tx, id("a"), Direction.Out)
      bIn <- edges(tx, id("b"), Direction.In)
    yield
      e1 shouldBe None
      e2 shouldBe None
      control shouldBe Some(e3)
      aOut shouldBe Vector(e3)
      bIn shouldBe Vector(e3)

  atest("a transaction that read edges conflicts when a removal starts before its commit"):
    given ExecutionContext = executionContext
    for
      db <- graph()
      tx = db.newTransaction()
      aOut <- edges(tx, id("a"), Direction.Out)
      _ = tx.setVertexProperty(id("a"), "p", str("1"))
      _ <- beginRemoval(db, id("v"))
      err <- tx.commit().failed
    yield
      aOut.map(_.id).toSet shouldBe Set(id("e1"), id("e3"))
      err shouldBe a[ReadConflict]

  atest("a transaction that read no edges does not read the register"):
    given ExecutionContext = executionContext
    for
      db <- graph()
      tx = db.newTransaction()
      a <- tx.getVertex(id("a"))
      _ = tx.setVertexProperty(id("a"), "p", str("1"))
      _ <- beginRemoval(db, id("v"))
      _ <- tx.commit()
      _ <- waitForTransactionsToComplete()
      p <- db.vertexProperty(id("a"), "p")
    yield
      a.map(_.id) shouldBe Some(id("a"))
      tx.readSet.objects.keySet should not contain db.removalRegister.id
      p shouldBe Some(str("1"))

  atest("removing an edge of a vertex being removed fails EdgeNotFound"):
    given ExecutionContext = executionContext
    for
      db <- graph()
      _ <- beginRemoval(db, id("v"))
      removed <- commit(db)(_.removeEdge(id("e1"))).failed
      set <- commit(db)(_.setEdgeProperty(id("e2"), "p", str("1"))).failed
      _ <- commit(db)(_.setEdgeProperty(id("e3"), "p", str("1")))
      p <- db.edgeProperty(id("e3"), "p")
    yield
      removed shouldBe a[EdgeNotFound]
      set shouldBe a[EdgeNotFound]
      p shouldBe Some(str("1"))

  atest("an edge id of a dangling edge can be used again"):
    given ExecutionContext = executionContext
    val e1 = Edge(id("e1"), "likes", id("a"), id("b"))
    for
      db <- graph()
      _ <- beginRemoval(db, id("v"))
      _ <- commit(db)(_.addEdge(id("e1"), "likes", id("a"), id("b")))
      found <- db.getEdge(id("e1"))
      aOut <- edges(db, id("a"), Direction.Out)
      bIn <- edges(db, id("b"), Direction.In)
      control <- db.getEdge(id("e3"))
      knows <- collectEdges(db.foreachEdgeWithLabel("knows"))
      likes <- collectEdges(db.foreachEdgeWithLabel("likes"))
    yield
      found shouldBe Some(e1)
      knows shouldBe empty // the dangling e1's entry is still in the tree
      likes.toSet shouldBe Set(e1, e3)
      aOut.toSet shouldBe Set(e1, e3)
      aOut.size shouldBe 2
      bIn.toSet shouldBe Set(e1, e3)
      control shouldBe Some(e3)

  atest("removing a neighbour leaves the dangling edge's entries to the task"):
    given ExecutionContext = executionContext
    for
      db <- graph()
      _ <- beginRemoval(db, id("v"))
      _ <- commit(db)(_.removeVertex(id("a")))
      a <- db.getVertex(id("a"))
      e1 <- db.reads.indexEntry(IndexKind.Edge, id("e1"))
      knowsHost <- db.reads.labelHost(IndexKind.EdgeLabel, "knows")
      knowsTree <- db.indexes.labelTree(knowsHost.get)
      e1Label <- knowsTree.get(ObjectReads.idKey(id("e1")))
      control <- db.reads.indexEntry(IndexKind.Edge, id("e3"))
      bIn <- edges(db, id("b"), Direction.In)
    yield
      a shouldBe None
      e1.flatMap(_.entry.live) shouldBe defined
      e1Label shouldBe defined
      // The control edge is removed with a, as any edge of a removed vertex
      control.map(_.entry.live) shouldBe Some(None)
      bIn shouldBe empty

  atest("a retry recognises its own edge, though the edge's other end is being removed since"):
    given ExecutionContext = executionContext
    val token = UUID.randomUUID()
    val ops = Vector(Operation.AddEdge(id("e4"), "knows", id("a"), id("v"), Map()))
    for
      db <- graph()
      first <- new CommitAttempt(db, ops, token, false).run()
      _ <- waitForTransactionsToComplete()
      _ <- beginRemoval(db, id("v"))
      again <- new CommitAttempt(db, ops, token, true).run()
      _ <- waitForTransactionsToComplete()
      aOut <- edges(db, id("a"), Direction.Out)
    yield
      first shouldBe AttemptOutcome.Committed
      again shouldBe AttemptOutcome.Committed
      aOut shouldBe Vector(e3)

  atest("a retry recognises its own edge that used a dangling edge's id again"):
    given ExecutionContext = executionContext
    val token = UUID.randomUUID()
    val e1 = Edge(id("e1"), "likes", id("a"), id("b"))
    val ops = Vector(Operation.AddEdge(id("e1"), "likes", id("a"), id("b"), Map()))
    for
      db <- graph()
      _ <- beginRemoval(db, id("v"))
      first <- new CommitAttempt(db, ops, token, false).run()
      _ <- waitForTransactionsToComplete()
      again <- new CommitAttempt(db, ops, token, true).run()
      _ <- waitForTransactionsToComplete()
      aOut <- edges(db, id("a"), Direction.Out)
    yield
      first shouldBe AttemptOutcome.Committed
      again shouldBe AttemptOutcome.Committed
      aOut.toSet shouldBe Set(e1, e3)
      aOut.size shouldBe 2
