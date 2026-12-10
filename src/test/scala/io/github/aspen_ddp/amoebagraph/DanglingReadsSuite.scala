package io.github.aspen_ddp.amoebagraph

import com.google.protobuf.ByteString
import io.github.aspen_ddp.amoebagraph.error.ReadConflict

import scala.concurrent.{ExecutionContext, Future}

/** Reads while a vertex's durable removal runs: its index entries are gone, but its neighbours still hold copies of its
  * edges, which every read must treat as absent
  */
class DanglingReadsSuite extends GraphTestSuite:

  import RemovalTestSupport.{beginRemoval, collectEdges, edges}

  private given GraphTestSuite = this

  private def id(s: String): GraphId = GraphId(ByteString.copyFromUtf8(s))
  private def str(s: String): ByteString = ByteString.copyFromUtf8(s)

  /** `a -e1-> v`, `v -e2-> b`: e1 labelled `knows`, e2 `likes` */
  private def graph()(using ExecutionContext): Future[GraphDatabase] =
    for
      db <- newDatabase()
      tx = db.newTransaction()
      _ = Seq("a", "v", "b").foreach(x => tx.addVertex(id(x), "person"))
      _ = tx.addEdge(id("e1"), "knows", id("a"), id("v"))
      _ = tx.addEdge(id("e2"), "likes", id("v"), id("b"))
      _ <- tx.commit()
      _ <- waitForTransactionsToComplete()
    yield
      db

  atest("scans, getEdge and walks hide the edges of a vertex being removed"):
    given ExecutionContext = executionContext
    for
      db <- graph()
      _ <- beginRemoval(db, id("v"))
      aOut <- edges(db, id("a"), Direction.Out)
      bIn <- edges(db, id("b"), Direction.In)
      e1 <- db.getEdge(id("e1"))
      e2 <- db.getEdge(id("e2"))
      all <- collectEdges(db.foreachEdge)
      knows <- collectEdges(db.foreachEdgeWithLabel("knows"))
      likes <- collectEdges(db.foreachEdgeWithLabel("likes"))
      v <- db.getVertex(id("v"))
    yield
      aOut shouldBe empty
      bIn shouldBe empty
      e1 shouldBe None // v is e1's in end
      e2 shouldBe None // v is e2's out end
      all shouldBe empty
      knows shouldBe empty
      likes shouldBe empty
      v shouldBe None

  atest("a transaction's reads hide them too"):
    given ExecutionContext = executionContext
    for
      db <- graph()
      _ <- beginRemoval(db, id("v"))
      tx = db.newTransaction()
      e1 <- tx.getEdge(id("e1"))
      e2 <- tx.getEdge(id("e2"))
      aOut <- edges(tx, id("a"), Direction.Out)
      bIn <- edges(tx, id("b"), Direction.In)
    yield
      e1 shouldBe None
      e2 shouldBe None
      aOut shouldBe empty
      bIn shouldBe empty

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
      aOut.map(_.id) shouldBe Vector(id("e1"))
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
