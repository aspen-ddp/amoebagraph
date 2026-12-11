package io.github.aspen_ddp.amoebagraph

import com.google.protobuf.ByteString
import io.github.aspen_ddp.amoebagraph.error.{IndexNotFound, IndexNotReady}
import io.github.aspen_ddp.amoebagraph.impl.commit.{AttemptOutcome, CommitAttempt, Operation}

import java.util.UUID
import scala.concurrent.{ExecutionContext, Future}

/** Committed lookups of edge indexes. Each test creates its edges first, then declares and builds the index */
class EdgeIndexLookupSuite extends SystemTaskSuite:

  private given GraphTestSuite = this

  private val Kind = IndexedElement.Edge

  private def id(s: String): GraphId = GraphId(ByteString.copyFromUtf8(s))
  private def bytes(s: String): ByteString = ByteString.copyFromUtf8(s)
  private def raw(b: Int*): ByteString = ByteString.copyFrom(b.map(_.toByte).toArray)

  private def commitAll(db: GraphDatabase, ops: Vector[GraphTransaction => Unit])
                       (using ExecutionContext): Future[Unit] =
    val tx = db.newTransaction()
    ops.foreach(_(tx))
    tx.commit().flatMap(_ => waitForTransactionsToComplete())

  /** Vertices `o` and `i`, and an edge of `label` with each `(name, value)`, from `o` to `i` */
  private def edges(label: String, entries: (String, ByteString)*): Vector[GraphTransaction => Unit] =
    Vector[GraphTransaction => Unit](tx =>
      tx.addVertex(id("o"), "v")
      tx.addVertex(id("i"), "v")) ++
      entries.toVector.map[GraphTransaction => Unit]: (name, value) =>
        _.addEdge(id(name), label, id("o"), id("i"), Map("k" -> value))

  private def declareReady(db: GraphDatabase, label: String)
                          (using ExecutionContext): Future[Unit] =
    db.declareIndex(label, "k", element = Kind)
      .flatMap(_ => withTaskRunner(awaitState(db, label, "k", IndexState.Ready, _, Kind))).map(_ => ())

  private def exact(db: GraphDatabase, label: String, value: ByteString)
                   (using ExecutionContext): Future[Vector[Edge]] =
    var found = Vector.empty[Edge]
    db.foreachEdgeWithValue(label, "k", value)(e => Future.successful { found :+= e }).map(_ => found)

  private def range(db: GraphDatabase, label: String, from: Option[Bound], to: Option[Bound])
                   (using ExecutionContext): Future[Vector[String]] =
    var found = Vector.empty[Edge]
    db.foreachEdgeInRange(label, "k", from, to)(e => Future.successful { found :+= e })
      .map(_ => found.map(_.id.bytes.toStringUtf8))

  private def e(label: String, name: String): Edge = Edge(id(name), label, id("o"), id("i"))

  atest("an exact edge lookup yields each edge with the value, in id order, with both endpoints"):
    given ExecutionContext = executionContext
    val values = Vector("ab", "ab\u0000", "abc", "a")
    val entries = values.zipWithIndex.flatMap: (value, i) =>
      Vector((s"e${i}b", bytes(value)), (s"e${i}a", bytes(value)))
    for
      db <- newDatabase()
      _ <- commitAll(db, edges("t", entries*))
      _ <- declareReady(db, "t")
      ab <- exact(db, "t", bytes("ab"))
      abz <- exact(db, "t", bytes("ab\u0000"))
      a <- exact(db, "t", bytes("a"))
      none <- exact(db, "t", bytes("b"))
    yield
      ab shouldBe Vector(e("t", "e0a"), e("t", "e0b"))
      abz shouldBe Vector(e("t", "e1a"), e("t", "e1b"))
      a shouldBe Vector(e("t", "e3a"), e("t", "e3b"))
      none shouldBe Vector()

  atest("an edge range lookup orders by value then id"):
    given ExecutionContext = executionContext
    val values = Vector(0x00, 0x01, 0x7f, 0x80, 0xff)
    val entries = values.zipWithIndex.flatMap((value, i) => Vector((s"n${i}b", raw(value)), (s"n${i}a", raw(value))))
    def names(is: Int*) = is.flatMap(i => Vector(s"n${i}a", s"n${i}b")).toVector
    def b(value: Int, inclusive: Boolean) = Some(Bound(raw(value), inclusive))
    for
      db <- newDatabase()
      _ <- commitAll(db, edges("t", entries*))
      _ <- declareReady(db, "t")
      ii <- range(db, "t", b(0x01, true), b(0x80, true))
      ee <- range(db, "t", b(0x01, false), b(0x80, false))
      ie <- range(db, "t", b(0x01, true), b(0x80, false))
      ei <- range(db, "t", b(0x01, false), b(0x80, true))
      open <- range(db, "t", None, None)
      empty <- range(db, "t", b(0x7f, false), b(0x7f, true))
    yield
      ii shouldBe names(1, 2, 3)
      ee shouldBe names(2)
      ie shouldBe names(1, 2)
      ei shouldBe names(2, 3)
      open shouldBe names(0, 1, 2, 3, 4)
      empty shouldBe Vector()

  atest("an edge lookup fails IndexNotFound without an index and IndexNotReady while Building"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      _ <- commitAll(db, edges("b", ("x", bytes("x"))))
      missing <- exact(db, "m", bytes("x")).failed
      missingRange <- range(db, "m", None, None).failed
      _ <- db.declareIndex("b", "k", element = Kind)
      building <- exact(db, "b", bytes("x")).failed
      buildingRange <- range(db, "b", None, None).failed
    yield
      missing shouldBe a[IndexNotFound]
      missingRange shouldBe a[IndexNotFound]
      building.asInstanceOf[IndexNotReady].state shouldBe IndexState.Building
      buildingRange shouldBe a[IndexNotReady]

  atest("an edge lookup hides edges whose out or in vertex is being removed durably"):
    given ExecutionContext = executionContext
    def remove(db: GraphDatabase, v: String) =
      new CommitAttempt(db, Vector(Operation.RemoveVertex(id(v))), UUID.randomUUID(), false,
        maxObjectsPerRemoval = 0).run()
    for
      db <- newDatabase()
      _ <- commitAll(db, Vector(tx =>
        Seq("a", "b", "c", "d", "x", "y").foreach(v => tx.addVertex(id(v), "v"))
        tx.addEdge(id("e1"), "t", id("a"), id("b"), Map("k" -> bytes("v")))
        tx.addEdge(id("e2"), "t", id("c"), id("d"), Map("k" -> bytes("v")))
        tx.addEdge(id("e3"), "t", id("x"), id("y"), Map("k" -> bytes("v")))))
      _ <- declareReady(db, "t")
      before <- exact(db, "t", bytes("v"))
      // a is e1's out end, d is e2's in end; neither cleanup is run
      o1 <- remove(db, "a")
      o2 <- remove(db, "d")
      _ <- waitForTransactionsToComplete()
      exactAfter <- exact(db, "t", bytes("v"))
      rangeAfter <- range(db, "t", None, None)
      // Both cleanups run: the entries are deleted
      register <- db.reads.removals()
      _ <- register.entries.values.foldLeft(Future.successful(0)): (done, e) =>
        done.flatMap(_ => RemovalTestSupport.cleanUp(db, e.vertex, e.token))
      exactCleaned <- exact(db, "t", bytes("v"))
      rangeCleaned <- range(db, "t", None, None)
      entries <- edgeIndexEntries(db, "t", "k")
    yield
      before.map(_.id) shouldBe Vector(id("e1"), id("e2"), id("e3"))
      o1 shouldBe AttemptOutcome.Committed
      o2 shouldBe AttemptOutcome.Committed
      exactAfter shouldBe Vector(Edge(id("e3"), "t", id("x"), id("y")))
      rangeAfter shouldBe Vector("e3")
      register.entries.size shouldBe 2
      exactCleaned shouldBe Vector(Edge(id("e3"), "t", id("x"), id("y")))
      rangeCleaned shouldBe Vector("e3")
      entries.values.map(_.id).toSet shouldBe Set(id("e3"))

  atest("an edge lookup and a vertex lookup of one label name are separate"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      _ <- commitAll(db, Vector(tx =>
        tx.addVertex(id("p"), "same", Map("k" -> bytes("v")))
        tx.addVertex(id("q"), "v")
        tx.addEdge(id("e1"), "same", id("p"), id("q"), Map("k" -> bytes("v")))))
      _ <- declareReady(db, "same")
      edge <- exact(db, "same", bytes("v"))
      vertexMissing <- {
        var found = Vector.empty[Vertex]
        db.foreachVertexWithValue("same", "k", bytes("v"))(x => Future.successful { found :+= x })
          .map(_ => found).failed
      }
    yield
      edge shouldBe Vector(Edge(id("e1"), "same", id("p"), id("q")))
      vertexMissing shouldBe a[IndexNotFound]
