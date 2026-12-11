package io.github.aspen_ddp.amoebagraph

import com.google.protobuf.ByteString
import io.github.aspen_ddp.amoebagraph.error.{IndexNotFound, IndexNotReady}

import scala.concurrent.{ExecutionContext, Future}

/** Committed lookups of property indexes. Commits do not maintain indexes yet, so each test builds its indexes over
  * data that does not change afterwards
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
