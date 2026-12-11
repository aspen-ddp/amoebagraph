package io.github.aspen_ddp.amoebagraph

import com.google.protobuf.ByteString
import io.github.aspen_ddp.amoebagraph.error.{IndexNotFound, IndexNotReady, IndexedValueTooLarge, VertexNotFound}
import io.github.aspen_ddp.amoebagraph.impl.index.{IndexCatalog, IndexDefinition}
import io.github.aspen_ddp.aspen.client.Transaction
import io.github.aspen_ddp.amoebagraph.impl.commit.{AttemptOutcome, CommitAttempt, Operation}

import java.util.UUID
import scala.concurrent.{ExecutionContext, Future}

/** Lookups of edge indexes, committed and in a transaction. Each test creates its edges first, then declares and
  * builds the index
  */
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

  private def declareReady(db: GraphDatabase, label: String, unique: Boolean = false)
                          (using ExecutionContext): Future[Unit] =
    db.declareIndex(label, "k", unique, element = Kind)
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
      // The messages name the kind
      missing.getMessage should startWith("No edge index on")
      building.getMessage should startWith("The edge index on")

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

  // In a transaction: its buffered writes overlaid on the committed lookup

  private def txExact(tx: GraphTransaction, label: String, value: ByteString)
                     (using ExecutionContext): Future[Vector[Edge]] =
    var found = Vector.empty[Edge]
    tx.foreachEdgeWithValue(label, "k", value)(e => Future.successful { found :+= e }).map(_ => found)

  private def txRange(tx: GraphTransaction, label: String, from: Option[Bound], to: Option[Bound])
                     (using ExecutionContext): Future[Vector[Edge]] =
    var found = Vector.empty[Edge]
    tx.foreachEdgeInRange(label, "k", from, to)(e => Future.successful { found :+= e }).map(_ => found)

  private def names(edges: Vector[Edge]): Vector[String] = edges.map(_.id.bytes.toStringUtf8)

  atest("a transaction's edge lookup shows its added edges, hides removed ones and moves changed values"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      _ <- commitAll(db, edges("t", ("a", bytes("x")), ("b", bytes("x")), ("c", bytes("y")), ("e", bytes("x")),
        ("h", bytes("x"))) ++ Vector[GraphTransaction => Unit](tx =>
        tx.addEdge(id("u1"), "u", id("o"), id("i"), Map("k" -> bytes("a")))
        tx.addEdge(id("u2"), "u", id("o"), id("i"), Map("k" -> bytes("b")))))
      _ <- declareReady(db, "t")
      _ <- declareReady(db, "u", unique = true)
      tx = db.newTransaction()
      _ = tx.addVertex(id("p"), "v")
      _ = tx.addVertex(id("q"), "v")
      // Added: one between new vertices, one between committed ones, one of another label
      _ = tx.addEdge(id("g"), "t", id("q"), id("p"), Map("k" -> bytes("x")))
      _ = tx.addEdge(id("d"), "t", id("o"), id("i"), Map("k" -> bytes("x")))
      _ = tx.addEdge(id("f"), "other", id("o"), id("i"), Map("k" -> bytes("x")))
      _ = tx.removeEdge(id("b"))
      _ = tx.setEdgeProperty(id("c"), "k", bytes("x"))
      _ = tx.setEdgeProperty(id("a"), "k", bytes("z"))
      _ = tx.removeEdgeProperty(id("h"), "k")
      // An unchanged value with another property set stays where it is
      _ = tx.setEdgeProperty(id("e"), "other", bytes("1"))
      // Removed and added again under its id, between other vertices
      _ = tx.removeEdge(id("u1"))
      _ = tx.addEdge(id("u1"), "u", id("p"), id("q"), Map("k" -> bytes("c")))
      _ = tx.addEdge(id("u0"), "u", id("q"), id("o"), Map("k" -> bytes("a")))
      x <- txExact(tx, "t", bytes("x"))
      y <- txExact(tx, "t", bytes("y"))
      z <- txExact(tx, "t", bytes("z"))
      all <- txRange(tx, "t", None, None)
      bounded <- txRange(tx, "t", Some(Bound(bytes("x"), false)), None)
      unique <- txRange(tx, "u", None, None)
      uniqueA <- txExact(tx, "u", bytes("a"))
      committed <- exact(db, "t", bytes("x"))
    yield
      x shouldBe Vector(e("t", "c"), e("t", "d"), e("t", "e"), Edge(id("g"), "t", id("q"), id("p")))
      y shouldBe Vector()
      z shouldBe Vector(e("t", "a"))
      names(all) shouldBe Vector("c", "d", "e", "g", "a")
      names(bounded) shouldBe Vector("a")
      unique shouldBe Vector(Edge(id("u0"), "u", id("q"), id("o")), e("u", "u2"), Edge(id("u1"), "u", id("p"), id("q")))
      names(uniqueA) shouldBe Vector("u0")
      names(committed) shouldBe Vector("a", "b", "e", "h")
      tx.readSet.isEmpty shouldBe true

  atest("removing a vertex in the transaction hides its edges from edge lookups"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      _ <- commitAll(db, Vector(tx =>
        Seq("a", "b", "c", "d").foreach(v => tx.addVertex(id(v), "v"))
        tx.addEdge(id("e1"), "t", id("a"), id("b"), Map("k" -> bytes("v")))
        tx.addEdge(id("e2"), "t", id("c"), id("a"), Map("k" -> bytes("v")))
        tx.addEdge(id("e3"), "t", id("c"), id("d"), Map("k" -> bytes("v")))))
      _ <- declareReady(db, "t")
      tx = db.newTransaction()
      _ = tx.addEdge(id("e4"), "t", id("b"), id("d"), Map("k" -> bytes("v")))
      _ = tx.addEdge(id("e5"), "t", id("b"), id("c"), Map("k" -> bytes("v")))
      // a is e1's out end and e2's in end; d is e3's in end and the added e4's
      _ = tx.removeVertex(id("a"))
      _ = tx.removeVertex(id("d"))
      // Added after the removal: shown
      _ = tx.addVertex(id("d"), "v")
      _ = tx.addEdge(id("e6"), "t", id("c"), id("d"), Map("k" -> bytes("v")))
      exactIn <- txExact(tx, "t", bytes("v"))
      rangeIn <- txRange(tx, "t", None, None)
      recorded = tx.readSet.isEmpty
      _ <- tx.commit()
      _ <- waitForTransactionsToComplete()
      after <- exact(db, "t", bytes("v"))
    yield
      exactIn shouldBe Vector(Edge(id("e5"), "t", id("b"), id("c")), Edge(id("e6"), "t", id("c"), id("d")))
      rangeIn shouldBe exactIn
      recorded shouldBe true
      after shouldBe exactIn

  atest("an edge whose endpoint is being removed durably stays hidden from a transaction's edge lookup"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      _ <- commitAll(db, Vector(tx =>
        Seq("a", "b", "c").foreach(v => tx.addVertex(id(v), "v"))
        tx.addEdge(id("e1"), "t", id("a"), id("b"), Map("k" -> bytes("v")))
        tx.addEdge(id("e2"), "t", id("b"), id("c"), Map("k" -> bytes("v")))))
      _ <- declareReady(db, "t")
      // a's removal commits durably, its cleanup not run: e1 dangles, its entry still in the tree
      _ <- new CommitAttempt(db, Vector(Operation.RemoveVertex(id("a"))), UUID.randomUUID(), false,
        maxObjectsPerRemoval = 0).run()
      _ <- waitForTransactionsToComplete()
      tx = db.newTransaction()
      _ = tx.setEdgeProperty(id("e1"), "k", bytes("v"))
      _ = tx.setEdgeProperty(id("e2"), "other", bytes("1"))
      found <- txExact(tx, "t", bytes("v"))
    yield
      found shouldBe Vector(Edge(id("e2"), "t", id("b"), id("c")))

  atest("an edge lookup in a transaction records nothing in the read set"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      _ <- commitAll(db, edges("t", ("a", bytes("x")), ("b", bytes("x"))))
      _ <- declareReady(db, "t")
      tx = db.newTransaction()
      _ = tx.setEdgeProperty(id("a"), "other", bytes("1"))
      x <- txExact(tx, "t", bytes("x"))
      all <- txRange(tx, "t", None, None)
      recorded = tx.readSet.isEmpty
      // Concurrent changes to both looked-up edges, the one the transaction writes included
      _ <- commitAll(db, Vector(_.setEdgeProperty(id("b"), "k", bytes("y")),
        _.setEdgeProperty(id("a"), "k", bytes("w"))))
      _ <- tx.commit()
      _ <- waitForTransactionsToComplete()
      after <- exact(db, "t", bytes("w"))
      other <- db.edgeProperty(id("a"), "other")
    yield
      names(x) shouldBe Vector("a", "b")
      names(all) shouldBe Vector("a", "b")
      recorded shouldBe true
      after shouldBe Vector(e("t", "a"))
      other shouldBe Some(bytes("1"))

  atest("a value over indexedValueLimit set in the transaction fails the lookup IndexedValueTooLarge"):
    given ExecutionContext = executionContext
    val big = ByteString.copyFrom(Array.fill[Byte](65)('b'.toByte))
    for
      db <- newDatabase(config = _.copy(indexedValueLimit = 64, propertyKeyLimit = 64))
      _ <- commitAll(db, edges("t", ("a", bytes("x")), ("b", bytes("y"))) :+ (tx =>
        tx.addEdge(id("c"), "o", id("o"), id("i"), Map("k" -> bytes("z")))))
      _ <- declareReady(db, "t")
      // A value over the limit on an edge of another label does not fail the lookup
      other = db.newTransaction()
      _ = other.setEdgeProperty(id("c"), "k", big)
      fine <- txRange(other, "t", None, None)
      tx = db.newTransaction()
      _ = tx.setEdgeProperty(id("a"), "k", big)
      lookup <- txRange(tx, "t", None, None).failed
      exactLookup <- txExact(tx, "t", bytes("y")).failed
      commit <- tx.commit().failed
    yield
      names(fine) shouldBe Vector("a", "b")
      lookup shouldBe an[IndexedValueTooLarge]
      exactLookup shouldBe an[IndexedValueTooLarge]
      commit shouldBe an[IndexedValueTooLarge]

  atest("a transaction's edge lookup takes a committed value over the limit as no value, as its commit does"):
    given ExecutionContext = executionContext
    val big = ByteString.copyFrom(Array.fill[Byte](65)('b'.toByte))
    def writeDefinitions(db: GraphDatabase, defs: Vector[IndexDefinition]): Future[Unit] =
      IndexCatalog.read(client, db.indexCatalog, Kind, "t").flatMap: read =>
        client.transact: tx =>
          given Transaction = tx
          IndexCatalog.stageWrite(db.indexCatalog, read, defs)
          Future.unit
      .flatMap(_ => waitForTransactionsToComplete())
    for
      db <- newDatabase(config = _.copy(indexedValueLimit = 64, propertyKeyLimit = 64))
      _ <- commitAll(db, edges("t", ("a", bytes("x"))))
      _ <- declareReady(db, "t")
      d <- IndexCatalog.read(client, db.indexCatalog, Kind, "t").map(_.find("k").get)
      // b gets a value over the limit while the index is out of the catalog, so the Ready index has no entry of it
      _ <- writeDefinitions(db, Vector())
      _ <- commitAll(db, Vector(_.addEdge(id("b"), "t", id("o"), id("i"), Map("k" -> big))))
      _ <- writeDefinitions(db, Vector(d))
      tx = db.newTransaction()
      _ = tx.setEdgeProperty(id("b"), "other", bytes("1"))
      all <- txRange(tx, "t", None, None)
      committed <- range(db, "t", None, None)
    yield
      committed shouldBe Vector("a")
      names(all) shouldBe Vector("a")

  atest("an edge added to a vertex that does not exist is shown by the transaction's lookup; its commit fails " +
    "VertexNotFound"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      _ <- commitAll(db, edges("t", ("a", bytes("x"))))
      _ <- declareReady(db, "t")
      tx = db.newTransaction()
      _ = tx.addEdge(id("n"), "t", id("o"), id("missing"), Map("k" -> bytes("x")))
      found <- txExact(tx, "t", bytes("x"))
      commit <- tx.commit().failed
      after <- exact(db, "t", bytes("x"))
    yield
      found shouldBe Vector(e("t", "a"), Edge(id("n"), "t", id("o"), id("missing")))
      commit shouldBe a[VertexNotFound]
      commit.asInstanceOf[VertexNotFound].id shouldBe id("missing")
      after shouldBe Vector(e("t", "a"))
