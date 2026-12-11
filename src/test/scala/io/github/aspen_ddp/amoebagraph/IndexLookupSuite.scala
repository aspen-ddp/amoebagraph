package io.github.aspen_ddp.amoebagraph

import io.github.aspen_ddp.amoebagraph.impl.Limits
import com.google.protobuf.ByteString
import io.github.aspen_ddp.aspen.common.objects.Key
import io.github.aspen_ddp.amoebagraph.error.{IndexNotFound, IndexNotReady, IndexedValueTooLarge}

import io.github.aspen_ddp.amoebagraph.impl.index.{BuildOutcome, IndexCatalog, IndexDefinition, IndexDrop, IndexKeys,
  IndexTrees}
import io.github.aspen_ddp.aspen.client.Transaction

import scala.concurrent.{ExecutionContext, Future}

/** Committed lookups of property indexes. Each test builds its indexes over data that does not change afterwards;
  * `IndexMaintenanceSuite` covers commits keeping them current
  */
class IndexLookupSuite extends SystemTaskSuite:

  private def id(s: String): GraphId = GraphId(ByteString.copyFromUtf8(s))
  private def bytes(s: String): ByteString = ByteString.copyFromUtf8(s)
  private def raw(b: Int*): ByteString = ByteString.copyFrom(b.map(_.toByte).toArray)

  private def commitAll(db: GraphDatabase, ops: Vector[GraphTransaction => Unit])
                       (using ExecutionContext): Future[Unit] =
    val tx = db.newTransaction()
    ops.foreach(_(tx))
    tx.commit().flatMap(_ => waitForTransactionsToComplete())

  private def vertices(label: String, entries: (String, ByteString)*): Vector[GraphTransaction => Unit] =
    entries.toVector.map[GraphTransaction => Unit]: (name, value) =>
      tx =>
        tx.addVertex(id(name), label)
        tx.setVertexProperty(id(name), "k", value)

  private def declareReady(db: GraphDatabase, label: String, unique: Boolean = false)
                          (using ExecutionContext): Future[Unit] =
    db.declareIndex(label, "k", unique)
      .flatMap(_ => withTaskRunner(awaitState(db, label, "k", IndexState.Ready, _))).map(_ => ())

  private def exact(db: GraphDatabase, label: String, value: ByteString)
                   (using ExecutionContext): Future[Vector[Vertex]] =
    var found = Vector.empty[Vertex]
    db.foreachVertexWithValue(label, "k", value)(v => Future.successful { found :+= v }).map(_ => found)

  private def range(db: GraphDatabase, label: String, from: Option[Bound], to: Option[Bound])
                   (using ExecutionContext): Future[Vector[String]] =
    var found = Vector.empty[Vertex]
    db.foreachVertexInRange(label, "k", from, to)(v => Future.successful { found :+= v })
      .map(_ => found.map(_.id.bytes.toStringUtf8))

  private def v(label: String, names: String*): Vector[Vertex] = names.toVector.map(n => Vertex(id(n), label))

  atest("an exact lookup yields every vertex with the value and no other"):
    given ExecutionContext = executionContext
    val values = Vector("ab", "ab\u0000", "abc", "a")
    val entries = values.zipWithIndex.flatMap: (value, i) =>
      Vector((s"v${i}b", bytes(value)), (s"v${i}a", bytes(value)))
    val ops = vertices("t", entries*)
    for
      db <- newDatabase()
      _ <- commitAll(db, ops)
      _ <- declareReady(db, "t")
      ab <- exact(db, "t", bytes("ab"))
      abz <- exact(db, "t", bytes("ab\u0000"))
      a <- exact(db, "t", bytes("a"))
      none <- exact(db, "t", bytes("b"))
    yield
      ab shouldBe v("t", "v0a", "v0b")
      abz shouldBe v("t", "v1a", "v1b")
      a shouldBe v("t", "v3a", "v3b")
      none shouldBe Vector()

  atest("range lookups honour inclusive and exclusive bounds, in value then id order"):
    given ExecutionContext = executionContext
    val values = Vector(0x00, 0x01, 0x7f, 0x80, 0xff)
    val entries = values.zipWithIndex.flatMap((value, i) => Vector((s"n${i}b", raw(value)), (s"n${i}a", raw(value))))
    val ops = vertices("t", entries*)
    def names(is: Int*) = is.flatMap(i => Vector(s"n${i}a", s"n${i}b")).toVector
    def b(value: Int, inclusive: Boolean) = Some(Bound(raw(value), inclusive))
    for
      db <- newDatabase()
      _ <- commitAll(db, ops)
      _ <- declareReady(db, "t")
      ii <- range(db, "t", b(0x01, true), b(0x80, true))
      ie <- range(db, "t", b(0x01, true), b(0x80, false))
      ei <- range(db, "t", b(0x01, false), b(0x80, true))
      ee <- range(db, "t", b(0x01, false), b(0x80, false))
      fromOnly <- range(db, "t", b(0x7f, false), None)
      toOnly <- range(db, "t", None, b(0x7f, true))
      all <- range(db, "t", None, None)
      empty <- range(db, "t", b(0x80, true), b(0x01, true))
    yield
      ii shouldBe names(1, 2, 3)
      ie shouldBe names(1, 2)
      ei shouldBe names(2, 3)
      ee shouldBe names(2)
      fromOnly shouldBe names(3, 4)
      toOnly shouldBe names(0, 1, 2)
      all shouldBe names(0, 1, 2, 3, 4)
      empty shouldBe Vector()

  atest("a unique index's exact and range lookups"):
    given ExecutionContext = executionContext
    val ops = vertices("u", ("u0", raw(0x00)), ("u1", raw(0x01)), ("u2", raw(0x7f)), ("u3", raw(0x80)),
      ("u4", raw(0xff)), ("u5", raw(0x01, 0x00)))
    def b(value: ByteString, inclusive: Boolean) = Some(Bound(value, inclusive))
    for
      db <- newDatabase()
      _ <- commitAll(db, ops)
      _ <- declareReady(db, "u", unique = true)
      one <- exact(db, "u", raw(0x01))
      two <- exact(db, "u", raw(0x01, 0x00))
      none <- exact(db, "u", raw(0x02))
      ii <- range(db, "u", b(raw(0x01), true), b(raw(0x80), true))
      ee <- range(db, "u", b(raw(0x01), false), b(raw(0x80), false))
      ie <- range(db, "u", b(raw(0x01), true), b(raw(0x80), false))
      ei <- range(db, "u", b(raw(0x01), false), b(raw(0x80), true))
      open <- range(db, "u", None, None)
    yield
      one shouldBe v("u", "u1")
      two shouldBe v("u", "u5")
      none shouldBe Vector()
      ii shouldBe Vector("u1", "u5", "u2", "u3")
      ee shouldBe Vector("u5", "u2")
      ie shouldBe Vector("u1", "u5", "u2")
      ei shouldBe Vector("u5", "u2", "u3")
      open shouldBe Vector("u0", "u1", "u5", "u2", "u3", "u4")

  atest("a lookup on an undeclared index fails IndexNotFound; on a Building or Failed one IndexNotReady"):
    given ExecutionContext = executionContext
    val dup = vertices("d", ("d0", bytes("x")), ("d1", bytes("x")))
    for
      db <- newDatabase()
      _ <- commitAll(db, vertices("b", ("b0", bytes("x"))) ++ dup)
      missing <- exact(db, "b", bytes("x")).failed
      missingRange <- range(db, "b", None, None).failed
      // No task runner is running, so the index stays Building
      _ <- db.declareIndex("b", "k")
      building <- exact(db, "b", bytes("x")).failed
      buildingRange <- range(db, "b", None, None).failed
      _ <- db.declareIndex("d", "k", unique = true)
      _ <- withTaskRunner(awaitState(db, "d", "k", _)(_.isInstanceOf[IndexState.Failed]))
      failed <- exact(db, "d", bytes("x")).failed
    yield
      missing shouldBe a[IndexNotFound]
      missingRange shouldBe a[IndexNotFound]
      building.asInstanceOf[IndexNotReady].state shouldBe IndexState.Building
      buildingRange shouldBe a[IndexNotReady]
      failed.asInstanceOf[IndexNotReady].state shouldBe a[IndexState.Failed]
      failed.asInstanceOf[IndexNotReady].label shouldBe "d"

  atest("a lookup on a label with other labels' vertices holding the key yields only that label's"):
    given ExecutionContext = executionContext
    val ops = vertices("t", ("t0", bytes("x")), ("t1", bytes("y"))) ++ vertices("o", ("o0", bytes("x")))
    for
      db <- newDatabase()
      _ <- commitAll(db, ops)
      _ <- declareReady(db, "t")
      x <- exact(db, "t", bytes("x"))
      all <- range(db, "t", None, None)
    yield
      x shouldBe v("t", "t0")
      all shouldBe Vector("t0", "t1")

  atest("a failing callback ends the lookup and fails it with its own failure"):
    given ExecutionContext = executionContext
    val seen = java.util.concurrent.atomic.AtomicInteger(0)
    def fail(): Future[Unit] =
      seen.incrementAndGet()
      Future.failed(IllegalStateException("boom"))
    for
      db <- newDatabase()
      _ <- commitAll(db, vertices("t", ("t0", bytes("x")), ("t1", bytes("x"))))
      _ <- declareReady(db, "t")
      err <- db.foreachVertexWithValue("t", "k", bytes("x"))(_ => fail()).failed
    yield
      err.getMessage shouldBe "boom"
      seen.get shouldBe 1

  atest("lookups across the nodes of an index tree yield exactly the expected ids, in order"):
    given ExecutionContext = executionContext
    // Values 0..59 three vertices each, 180 entries in nodes of 4 KiB
    val entries = (0 until 60).flatMap: n =>
      (0 until 3).map(i => (f"n$n%02d-$i", bytes(f"val$n%02d")))
    def small(c: DatabaseConfig) = c.copy(indexTreeNodeSize = Limits.requiredIndexNodeFloor(64, 64), propertyKeyLimit = 64, indexedValueLimit = 64)
    def idsOf(ns: Range): Vector[String] = ns.toVector.flatMap(n => (0 until 3).map(i => f"n$n%02d-$i"))
    for
      db <- newDatabase(config = small)
      _ <- commitAll(db, vertices("t", entries*))
      _ <- declareReady(db, "t")
      d <- IndexCatalog.read(client, db.indexCatalog, IndexedElement.Vertex, "t").map(_.find("k").get)
      nodes <- IndexTrees.tree(client, d.host).flatMap(_.foldLeft(Vector.empty[Vector[Key]])((acc, contents) =>
        acc :+ contents.keys.toVector.sortWith((a, b) =>
          java.util.Arrays.compareUnsigned(a.bytes, b.bytes) < 0)))
      // A node's first key opens the node; the value it holds is a node boundary
      boundaries = nodes.drop(1).map: n =>
        val k = n.head.bytes
        ByteString.copyFrom(k, 0, k.indexOf(0.toByte))
      all <- range(db, "t", None, None)
      exacts <- Future.sequence((0 until 60).map(n => exact(db, "t", bytes(f"val$n%02d"))))
      inclusive <- Future.sequence(boundaries.map(b =>
        range(db, "t", Some(Bound(b, true)), Some(Bound(b, true)))))
      lowerAtNode <- Future.sequence(boundaries.map(b => range(db, "t", Some(Bound(b, true)), None)))
      upperAtNode <- Future.sequence(boundaries.map(b => range(db, "t", None, Some(Bound(b, false)))))
    yield
      nodes.size should be > 2
      all shouldBe idsOf(0 until 60)
      exacts.map(_.map(_.id.bytes.toStringUtf8)) shouldBe (0 until 60).map(n => idsOf(n to n))
      def num(b: ByteString) = b.toStringUtf8.drop(3).toInt
      inclusive.zip(boundaries).foreach((got, b) => got shouldBe idsOf(num(b) to num(b)))
      lowerAtNode.zip(boundaries).foreach((got, b) => got shouldBe idsOf(num(b) until 60))
      upperAtNode.zip(boundaries).foreach((got, b) => got shouldBe idsOf(0 until num(b)))
      succeed

  atest("lookups of a unique index across nodes: bounds equal to node minimums"):
    given ExecutionContext = executionContext
    val entries = (0 until 150).map(n => (f"u$n%03d", bytes(f"v$n%03d")))
    def small(c: DatabaseConfig) = c.copy(indexTreeNodeSize = Limits.requiredIndexNodeFloor(64, 64), propertyKeyLimit = 64, indexedValueLimit = 64)
    def names(ns: Range): Vector[String] = ns.toVector.map(n => f"u$n%03d")
    for
      db <- newDatabase(config = small)
      _ <- commitAll(db, vertices("t", entries*))
      _ <- declareReady(db, "t", unique = true)
      d <- IndexCatalog.read(client, db.indexCatalog, IndexedElement.Vertex, "t").map(_.find("k").get)
      nodes <- IndexTrees.tree(client, d.host).flatMap(_.foldLeft(Vector.empty[Vector[Key]])((acc, contents) =>
        acc :+ contents.keys.toVector))
      // The minimum of each node after the first, as a value (a unique entry's key is its value)
      minimums = nodes.drop(1).map(n => ByteString.copyFrom(n.map(_.bytes).minBy(_.toSeq.map(_ & 0xff))(
        using Ordering.Implicits.seqOrdering[Seq, Int])))
      lowers <- Future.sequence(minimums.map(m => range(db, "t", Some(Bound(m, true)), None)))
      uppers <- Future.sequence(minimums.map(m => range(db, "t", None, Some(Bound(m, false)))))
      exacts <- Future.sequence(minimums.map(m => exact(db, "t", m)))
    yield
      nodes.size should be > 2
      def num(b: ByteString) = b.toStringUtf8.drop(1).toInt
      lowers.zip(minimums).foreach((got, m) => got shouldBe names(num(m) until 150))
      uppers.zip(minimums).foreach((got, m) => got shouldBe names(0 until num(m)))
      exacts.zip(minimums).foreach((got, m) => got.map(_.id.bytes.toStringUtf8) shouldBe names(num(m) to num(m)))
      succeed

  private def txExact(tx: GraphTransaction, label: String, value: ByteString)
                     (using ExecutionContext): Future[Vector[String]] =
    var found = Vector.empty[Vertex]
    tx.foreachVertexWithValue(label, "k", value)(v => Future.successful { found :+= v })
      .map(_ => found.map(_.id.bytes.toStringUtf8))

  private def txRange(tx: GraphTransaction, label: String, from: Option[Bound], to: Option[Bound])
                     (using ExecutionContext): Future[Vector[String]] =
    var found = Vector.empty[Vertex]
    tx.foreachVertexInRange(label, "k", from, to)(v => Future.successful { found :+= v })
      .map(_ => found.map(_.id.bytes.toStringUtf8))

  atest("a transaction's lookup shows its created vertex, hides its removed one, and moves a changed one"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      _ <- commitAll(db, vertices("t", ("a", bytes("x")), ("b", bytes("x")), ("c", bytes("y")), ("e", bytes("x"))))
      _ <- declareReady(db, "t")
      tx = db.newTransaction()
      _ = tx.addVertex(id("d"), "t", Map("k" -> bytes("x")))
      _ = tx.addVertex(id("o"), "other", Map("k" -> bytes("x")))
      _ = tx.removeVertex(id("b"))
      _ = tx.setVertexProperty(id("c"), "k", bytes("x"))
      _ = tx.setVertexProperty(id("a"), "k", bytes("z"))
      // An unchanged value with another property set stays where it is
      _ = tx.setVertexProperty(id("e"), "other", bytes("1"))
      x <- txExact(tx, "t", bytes("x"))
      y <- txExact(tx, "t", bytes("y"))
      z <- txExact(tx, "t", bytes("z"))
      committed <- exact(db, "t", bytes("x"))
    yield
      x shouldBe Vector("c", "d", "e")
      y shouldBe Vector()
      z shouldBe Vector("a")
      committed shouldBe v("t", "a", "b", "e")

  atest("a transaction's range lookup merges its own vertices in value then id order"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      _ <- commitAll(db, vertices("t", ("a1", bytes("b")), ("a3", bytes("d")), ("a5", bytes("f"))))
      _ <- commitAll(db, vertices("u", ("u1", bytes("b"))))
      _ <- declareReady(db, "t")
      _ <- declareReady(db, "u", unique = true)
      tx = db.newTransaction()
      _ = tx.addVertex(id("n2"), "t", Map("k" -> bytes("c")))
      _ = tx.addVertex(id("n0"), "t", Map("k" -> bytes("d")))
      _ = tx.setVertexProperty(id("a5"), "k", bytes("a"))
      _ = tx.addVertex(id("z"), "t", Map("k" -> bytes("e")))
      _ = tx.addVertex(id("g"), "t", Map("k" -> bytes("g")))
      _ = tx.addVertex(id("u2"), "u", Map("k" -> bytes("c")))
      _ = tx.addVertex(id("u0"), "u", Map("k" -> bytes("a")))
      bounded <- txRange(tx, "t", Some(Bound(bytes("a"), true)), Some(Bound(bytes("f"), false)))
      open <- txRange(tx, "t", None, None)
      unique <- txRange(tx, "u", None, None)
      uniqueFrom <- txRange(tx, "u", Some(Bound(bytes("b"), false)), None)
    yield
      bounded shouldBe Vector("a5", "a1", "n2", "a3", "n0", "z")
      open shouldBe Vector("a5", "a1", "n2", "a3", "n0", "z", "g")
      unique shouldBe Vector("u0", "u1", "u2")
      uniqueFrom shouldBe Vector("u2")

  atest("a transaction's lookup records nothing in its read set"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      _ <- commitAll(db, vertices("t", ("a", bytes("x")), ("b", bytes("x"))))
      _ <- declareReady(db, "t")
      tx = db.newTransaction()
      _ = tx.setVertexProperty(id("a"), "other", bytes("1"))
      x <- txExact(tx, "t", bytes("x"))
      all <- txRange(tx, "t", None, None)
      recorded = tx.readSet.isEmpty
      // Concurrent changes to both looked-up vertices, the one the transaction writes included
      _ <- commitAll(db, Vector(_.setVertexProperty(id("b"), "k", bytes("y")),
        _.setVertexProperty(id("a"), "k", bytes("w"))))
      _ <- tx.commit()
      after <- exact(db, "t", bytes("w"))
    yield
      x shouldBe Vector("a", "b")
      all shouldBe Vector("a", "b")
      recorded shouldBe true
      after shouldBe v("t", "a")

  atest("a transaction's lookup expands its buffered removals without recording them"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      _ <- commitAll(db, vertices("t", ("a", bytes("x")), ("b", bytes("x")), ("c", bytes("x"))) ++ Vector(
        _.addEdge(id("e1"), "l", id("a"), id("b")), _.addEdge(id("e2"), "l", id("b"), id("c"))))
      _ <- declareReady(db, "t")
      tx = db.newTransaction()
      _ = tx.removeVertex(id("a"))
      _ = tx.removeEdge(id("e2"))
      x <- txExact(tx, "t", bytes("x"))
      range <- txRange(tx, "t", None, None)
    yield
      x shouldBe Vector("b", "c")
      range shouldBe Vector("b", "c")
      tx.readSet.isEmpty shouldBe true

  atest("a transaction's lookup of vertices removed and recreated, or with the key removed"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      _ <- commitAll(db, vertices("t", ("a", bytes("x")), ("b", bytes("x")), ("c", bytes("x")), ("d", bytes("x"))))
      _ <- declareReady(db, "t")
      tx = db.newTransaction()
      _ = tx.removeVertex(id("a"))
      _ = tx.addVertex(id("a"), "t", Map("k" -> bytes("y")))
      _ = tx.removeVertex(id("b"))
      _ = tx.addVertex(id("b"), "o", Map("k" -> bytes("x")))
      _ = tx.removeVertexProperty(id("c"), "k")
      // Recreated with its old value
      _ = tx.removeVertex(id("d"))
      _ = tx.addVertex(id("d"), "t", Map("k" -> bytes("x")))
      x <- txExact(tx, "t", bytes("x"))
      y <- txExact(tx, "t", bytes("y"))
      all <- txRange(tx, "t", None, None)
    yield
      x shouldBe Vector("d")
      y shouldBe Vector("a")
      all shouldBe Vector("d", "a")

  atest("a transaction's vertex moved later in key order is visited once, at its new place"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      _ <- commitAll(db, vertices("t", ("a1", bytes("b")), ("a2", bytes("c")), ("a3", bytes("e"))))
      _ <- declareReady(db, "t")
      tx = db.newTransaction()
      _ = tx.setVertexProperty(id("a1"), "k", bytes("d"))
      all <- txRange(tx, "t", None, None)
      bounded <- txRange(tx, "t", Some(Bound(bytes("b"), true)), Some(Bound(bytes("d"), true)))
    yield
      all shouldBe Vector("a2", "a1", "a3")
      bounded shouldBe Vector("a2", "a1")

  atest("a transaction's lookup of a unique index with a moved and a removed vertex"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      _ <- commitAll(db, vertices("u", ("u1", bytes("a")), ("u2", bytes("b")), ("u3", bytes("c"))))
      _ <- declareReady(db, "u", unique = true)
      tx = db.newTransaction()
      _ = tx.setVertexProperty(id("u1"), "k", bytes("d"))
      _ = tx.removeVertex(id("u2"))
      all <- txRange(tx, "u", None, None)
      a <- txExact(tx, "u", bytes("a"))
      b <- txExact(tx, "u", bytes("b"))
      d <- txExact(tx, "u", bytes("d"))
    yield
      all shouldBe Vector("u3", "u1")
      a shouldBe Vector()
      b shouldBe Vector()
      d shouldBe Vector("u1")

  // The transaction's values as the commit indexes them (`IndexKeys.indexable`, `checkIndexed`)

  /** Values up to 64 bytes are indexed */
  private def smallIndexed(c: DatabaseConfig) = c.copy(indexedValueLimit = 64, propertyKeyLimit = 64)

  atest("a transaction's lookup fails IndexedValueTooLarge on a value it gives the key over the limit, as its " +
    "commit would"):
    given ExecutionContext = executionContext
    val big = ByteString.copyFrom(Array.fill[Byte](65)('b'.toByte))
    for
      db <- newDatabase(config = smallIndexed)
      _ <- commitAll(db, vertices("t", ("a", bytes("x")), ("b", bytes("y"))))
      _ <- declareReady(db, "t")
      tx = db.newTransaction()
      _ = tx.setVertexProperty(id("a"), "k", big)
      lookup <- txRange(tx, "t", None, None).failed
      commit <- tx.commit().failed
    yield
      lookup shouldBe an[IndexedValueTooLarge]
      commit shouldBe an[IndexedValueTooLarge]

  atest("a transaction's lookup takes a committed value over the limit as no value, as its commit does"):
    given ExecutionContext = executionContext
    val big = ByteString.copyFrom(Array.fill[Byte](65)('b'.toByte))
    def writeDefinitions(db: GraphDatabase, defs: Vector[IndexDefinition]): Future[Unit] =
      IndexCatalog.read(client, db.indexCatalog, IndexedElement.Vertex, "t").flatMap: read =>
        client.transact: tx =>
          given Transaction = tx
          IndexCatalog.stageWrite(db.indexCatalog, read, defs)
          Future.unit
      .flatMap(_ => waitForTransactionsToComplete())
    for
      db <- newDatabase(config = smallIndexed)
      _ <- commitAll(db, vertices("t", ("a", bytes("x"))))
      _ <- declareReady(db, "t")
      d <- IndexCatalog.read(client, db.indexCatalog, IndexedElement.Vertex, "t").map(_.find("k").get)
      // b gets a value over the limit while the index is out of the catalog, so the Ready index has no entry of it
      _ <- writeDefinitions(db, Vector())
      _ <- commitAll(db, vertices("t", ("b", big)))
      _ <- writeDefinitions(db, Vector(d))
      tx = db.newTransaction()
      _ = tx.setVertexProperty(id("b"), "other", bytes("1"))
      all <- txRange(tx, "t", None, None)
      committed <- range(db, "t", None, None)
    yield
      committed shouldBe Vector("a")
      all shouldBe Vector("a")

  atest("a lookup whose index is dropped and its tree deleted during the walk fails IndexNotFound"):
    given ExecutionContext = executionContext
    val entries = (0 until 180).map(n => (f"n$n%03d", bytes(f"val$n%03d")))
    def small(c: DatabaseConfig) = c.copy(indexTreeNodeSize = Limits.requiredIndexNodeFloor(64, 64), propertyKeyLimit = 64, indexedValueLimit = 64)
    for
      db <- newDatabase(config = small)
      _ <- commitAll(db, vertices("t", entries*))
      _ <- declareReady(db, "t")
      d <- IndexCatalog.read(client, db.indexCatalog, IndexedElement.Vertex, "t").map(_.find("k").get)
      nodes <- IndexTrees.tree(client, d.host).flatMap(_.foldLeft(0)((n, _) => n + 1))
      // At the first entry, the index is dropped and its drop task's steps, run here, delete the whole tree: the walk
      // then reads the next node, deleted
      seen = java.util.concurrent.atomic.AtomicInteger()
      err <- db.foreachVertexInRange("t", "k", None, None): _ =>
        if seen.incrementAndGet() > 1 then Future.unit
        else
          def drop(): Future[Unit] = IndexDrop.step(db, d.host, 100).flatMap:
            case BuildOutcome.Finished => Future.unit
            case BuildOutcome.Continue => drop()
          db.dropIndex("t", "k").flatMap(_ => drop())
      .failed
    yield
      nodes should be > 2
      seen.get should be < 180
      err shouldBe an[IndexNotFound]
