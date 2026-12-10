package io.github.aspen_ddp.amoebagraph

import com.google.protobuf.ByteString
import io.github.aspen_ddp.amoebagraph.error.{IdAlreadyInUse, IdTooLarge, LabelTooLarge, PropertyKeyTooLarge, VertexNotFound}
import io.github.aspen_ddp.amoebagraph.impl.IndexKind
import io.github.aspen_ddp.amoebagraph.impl.commit.{AttemptOutcome, CommitAttempt, CommitLoop, Operation}
import io.github.aspen_ddp.amoebagraph.impl.records.{PropertySet, RecordCodec, StoredValue}
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, Key, KeyValueObjectPointer}

import java.util.UUID
import scala.concurrent.{ExecutionContext, Future}
import scala.concurrent.duration.Duration

class VertexSuite extends GraphTestSuite:

  private def id(s: String): GraphId = GraphId(ByteString.copyFromUtf8(s))
  private def str(s: String): ByteString = ByteString.copyFromUtf8(s)
  private def filled(size: Int, b: Int): ByteString = ByteString.copyFrom(Array.fill[Byte](size)(b.toByte))

  /** Commits `ops` in a new transaction and waits for it to settle */
  private def commit(db: GraphDatabase)(ops: GraphTransaction => Unit)(using ExecutionContext): Future[Unit] =
    val tx = db.newTransaction()
    ops(tx)
    tx.commit().flatMap(_ => waitForTransactionsToComplete())

  /** The host of `label`'s tree in the vertex label index */
  private def labelHost(db: GraphDatabase, label: String)(using ExecutionContext): Future[Option[KeyValueObjectPointer]] =
    db.indexes.tree(IndexKind.VertexLabel).flatMap(_.get(Key(label))).map(_.map(vs => KeyValueObjectPointer(vs.value.bytes)))

  private def largePointer(db: GraphDatabase, v: GraphId, key: String)(using ExecutionContext): Future[DataObjectPointer] =
    db.reads.vertex(v).map: rv =>
      rv.get.record.properties match
        case PropertySet.Embedded(entries) =>
          entries(key) match
            case StoredValue.Large(p, _) => p
            case other => fail(s"not a large value: $other")
        case other => fail(s"not embedded: $other")

  atest("a vertex added with properties reads back from a new transaction and from the database"):
    given ExecutionContext = executionContext
    val props = Map("name" -> str("alice"), "age" -> str("30"))
    for
      db <- newDatabase()
      _ <- commit(db)(_.addVertex(id("a"), "person", props))
      fromDb <- db.getVertex(id("a"))
      dbProps <- db.vertexProperties(id("a"))
      tx = db.newTransaction()
      fromTx <- tx.getVertex(id("a"))
      txName <- tx.vertexProperty(id("a"), "name")
      missing <- db.getVertex(id("nobody"))
    yield
      fromDb should be(Some(Vertex(id("a"), "person")))
      dbProps should be(props)
      fromTx should be(Some(Vertex(id("a"), "person")))
      txName should be(Some(str("alice")))
      missing should be(None)

  atest("the label index holds a new vertex under its label"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      _ <- commit(db)(_.addVertex(id("a"), "person"))
      host <- labelHost(db, "person")
      tree <- db.indexes.labelTree(host.get)
      entry <- tree.get(Key(id("a").bytes.toByteArray))
      vertexEntry <- db.indexes.tree(IndexKind.Vertex).flatMap(_.get(Key(id("a").bytes.toByteArray)))
    yield
      // The label tree holds the pointer the vertex index entry holds
      entry.map(e => RecordCodec.decodeLabelEntry(e.value.bytes).pointer.toArray.toList) should
        be(vertexEntry.map: vs =>
        RecordCodec.decodeIndexEntry(vs.value.bytes).live.get.toArray.toList)
      entry should not be empty

  atest("property sets and removes are visible after commit"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      _ <- commit(db)(_.addVertex(id("a"), "person", Map("x" -> str("1"), "y" -> str("2"))))
      _ <- commit(db): tx =>
        tx.setVertexProperty(id("a"), "x", str("one"))
        tx.setVertexProperty(id("a"), "z", str("3"))
        tx.removeVertexProperty(id("a"), "y")
      props <- db.vertexProperties(id("a"))
      y <- db.vertexProperty(id("a"), "y")
    yield
      props should be(Map("x" -> str("one"), "z" -> str("3")))
      y should be(None)

  atest("properties beyond the embedded limit move to a property tree and read back whole"):
    given ExecutionContext = executionContext
    val values = (1 to 4).map(i => s"k$i" -> filled(50 * 1024, i)).toMap
    for
      db <- newDatabase()
      _ <- commit(db)(_.addVertex(id("a"), "person", Map("k1" -> values("k1"))))
      _ <- commit(db): tx =>
        tx.setVertexProperty(id("a"), "k2", values("k2"))
        tx.setVertexProperty(id("a"), "k3", values("k3"))
        tx.setVertexProperty(id("a"), "k4", values("k4"))
      moved <- db.reads.vertex(id("a"))
      props <- db.vertexProperties(id("a"))
      // Changes to a vertex already in a tree go to the tree
      _ <- commit(db): tx =>
        tx.setVertexProperty(id("a"), "k5", str("five"))
        tx.removeVertexProperty(id("a"), "k1")
      after <- db.vertexProperties(id("a"))
      k3 <- db.vertexProperty(id("a"), "k3")
      stillTree <- db.reads.vertex(id("a"))
    yield
      moved.get.record.properties shouldBe a[PropertySet.Tree]
      props should be(values)
      after should be(values - "k1" + ("k5" -> str("five")))
      k3 should be(Some(values("k3")))
      stillTree.get.record.properties should be(moved.get.record.properties)

  atest("a new property tree whose entries exceed one node takes later inserts"):
    given ExecutionContext = executionContext
    // 320 KiB at once: the tree's initial node is over the 256 KiB node size
    val values = (1 to 5).map(i => s"k$i" -> filled(64 * 1024, i)).toMap
    for
      db <- newDatabase()
      _ <- commit(db)(_.addVertex(id("a"), "person", values))
      _ <- commit(db)(_.setVertexProperty(id("a"), "k6", filled(64 * 1024, 6)))
      props <- db.vertexProperties(id("a"))
    yield
      props should be(values + ("k6" -> filled(64 * 1024, 6)))

  atest("a 1 MiB value is a large-value object, and overwriting it deletes the old object"):
    given ExecutionContext = executionContext
    val big = filled(1024 * 1024, 7)
    for
      db <- newDatabase()
      _ <- commit(db)(_.addVertex(id("a"), "person", Map("blob" -> big)))
      blob <- db.vertexProperty(id("a"), "blob")
      old <- largePointer(db, id("a"), "blob")
      oldBefore <- client.readOptional(old)
      _ <- commit(db)(_.setVertexProperty(id("a"), "blob", str("small")))
      oldAfter <- client.readOptional(old)
      now <- db.vertexProperty(id("a"), "blob")
    yield
      blob should be(Some(big))
      oldBefore should not be empty
      oldAfter should be(None)
      now should be(Some(str("small")))

  atest("adding an id in use fails IdAlreadyInUse and changes nothing"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      _ <- commit(db)(_.addVertex(id("a"), "person"))
      tx = db.newTransaction()
      _ = tx.addVertex(id("a"), "robot")
      _ = tx.addVertex(id("b"), "robot")
      err <- tx.commit().failed
      // The same operations, counting the attempts the commit loop makes
      ops = Vector(Operation.AddVertex(id("a"), "robot", Map()), Operation.AddVertex(id("b"), "robot", Map()))
      attempts = java.util.concurrent.atomic.AtomicInteger()
      loopErr <- CommitLoop.run(10, _ => Duration.Zero, may =>
        attempts.incrementAndGet()
        new CommitAttempt(db, ops, UUID.randomUUID(), may.isDefined).run()).failed
      _ <- waitForTransactionsToComplete()
      first <- db.getVertex(id("a"))
      second <- db.getVertex(id("b"))
    yield
      err shouldBe a[IdAlreadyInUse]
      loopErr shouldBe a[IdAlreadyInUse]
      attempts.get should be(1)
      first should be(Some(Vertex(id("a"), "person")))
      second should be(None)

  atest("an id created and removed between plan and staging is a collision; one created then is IdAlreadyInUse"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      // The id's key becomes a tombstone after the plan read it absent
      tombstoned <- new CommitAttempt(db, Vector(Operation.AddVertex(id("a"), "robot", Map())), UUID.randomUUID(),
        false, () => commit(db)(_.addVertex(id("a"), "person")).flatMap(_ => commit(db)(_.removeVertex(id("a")))))
        .run()
      live <- attemptWithRace(db, Vector(Operation.AddVertex(id("b"), "robot", Map())))(_.addVertex(id("b"), "person"))
        .failed
    yield
      tombstoned should be(AttemptOutcome.Collision)
      live shouldBe a[IdAlreadyInUse]

  /** The stored value of a property of a vertex */
  private def stored(db: GraphDatabase, v: GraphId, key: String)(using ExecutionContext): Future[Option[StoredValue]] =
    db.reads.vertex(v).flatMap(rv => db.reads.storedValues(rv.get.record.properties, Set(key))).map(_.get(key))

  private def largeOf(sv: Option[StoredValue]): DataObjectPointer = sv match
    case Some(StoredValue.Large(p, _)) => p
    case other => fail(s"not a large value: $other")

  /** Runs one CommitAttempt of `ops`, committing `racing` between its plan and its staging */
  private def attemptWithRace(db: GraphDatabase, ops: Vector[Operation])(racing: GraphTransaction => Unit)
                             (using ExecutionContext): Future[AttemptOutcome] =
    new CommitAttempt(db, ops, UUID.randomUUID(), false, () => commit(db)(racing)).run()

  // Puts the vertex's properties in a tree, 200 KiB of them
  private val treeProps = (1 to 4).map(i => s"k$i" -> filled(50 * 1024, i)).toMap

  atest("a large value set in a property tree between plan and staging is not orphaned by a put"):
    given ExecutionContext = executionContext
    val racingBig = filled(1024 * 1024, 9)
    for
      db <- newDatabase()
      _ <- commit(db)(_.addVertex(id("a"), "person", treeProps))
      // The plan reads "blob" absent; the racing commit makes it a large value
      outcome <- attemptWithRace(db, Vector(Operation.SetVertexProperty(id("a"), "blob", str("small")))):
        _.setVertexProperty(id("a"), "blob", racingBig)
      _ <- waitForTransactionsToComplete()
      raced <- stored(db, id("a"), "blob")
      racedPtr = largeOf(raced)
      // A fresh attempt plans against the large value and frees it
      retried <- new CommitAttempt(db, Vector(Operation.SetVertexProperty(id("a"), "blob", str("small"))),
        UUID.randomUUID(), false).run()
      _ <- waitForTransactionsToComplete()
      gone <- client.readOptional(racedPtr)
      now <- db.vertexProperty(id("a"), "blob")
    yield
      outcome should be(AttemptOutcome.Collision)
      retried should be(AttemptOutcome.Committed)
      gone should be(None)
      now should be(Some(str("small")))

  atest("a large value set in a property tree between plan and staging is not orphaned by a remove"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      _ <- commit(db)(_.addVertex(id("a"), "person", treeProps + ("blob" -> str("inline"))))
      // The plan reads an inline value, so frees nothing; the racing commit makes it a large value
      outcome <- attemptWithRace(db, Vector(Operation.RemoveVertexProperty(id("a"), "blob"))):
        _.setVertexProperty(id("a"), "blob", filled(1024 * 1024, 2))
      _ <- waitForTransactionsToComplete()
      second <- stored(db, id("a"), "blob")
      secondPtr = largeOf(second)
      retried <- new CommitAttempt(db, Vector(Operation.RemoveVertexProperty(id("a"), "blob")),
        UUID.randomUUID(), false).run()
      _ <- waitForTransactionsToComplete()
      gone <- client.readOptional(secondPtr)
      now <- db.vertexProperty(id("a"), "blob")
    yield
      outcome should be(AttemptOutcome.Collision)
      retried should be(AttemptOutcome.Committed)
      gone should be(None)
      now should be(None)

  atest("setting a property of a missing vertex fails VertexNotFound"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      tx = db.newTransaction()
      _ = tx.setVertexProperty(id("nobody"), "x", str("1"))
      err <- tx.commit().failed
      readErr <- db.vertexProperty(id("nobody"), "x").failed
    yield
      err shouldBe a[VertexNotFound]
      readErr shouldBe a[VertexNotFound]

  atest("reads inside a transaction see its own buffered vertices and properties"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      _ <- commit(db)(_.addVertex(id("old"), "person", Map("x" -> str("1"), "y" -> str("2"))))
      tx = db.newTransaction()
      _ = tx.addVertex(id("new"), "person", Map("p" -> str("q")))
      _ = tx.setVertexProperty(id("old"), "x", str("changed"))
      _ = tx.removeVertexProperty(id("old"), "y")
      newVertex <- tx.getVertex(id("new"))
      newProps <- tx.vertexProperties(id("new"))
      oldX <- tx.vertexProperty(id("old"), "x")
      oldProps <- tx.vertexProperties(id("old"))
      outside <- db.getVertex(id("new"))
      outsideX <- db.vertexProperty(id("old"), "x")
    yield
      newVertex should be(Some(Vertex(id("new"), "person")))
      newProps should be(Map("p" -> str("q")))
      oldX should be(Some(str("changed")))
      oldProps should be(Map("x" -> str("changed")))
      outside should be(None)
      outsideX should be(Some(str("1")))

  atest("two vertices with a new label in one transaction create one label host"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      _ <- commit(db): tx =>
        tx.addVertex(id("a"), "fresh")
        tx.addVertex(id("b"), "fresh")
      host <- labelHost(db, "fresh")
      tree <- db.indexes.labelTree(host.get)
      entryA <- tree.get(Key(id("a").bytes.toByteArray))
      entryB <- tree.get(Key(id("b").bytes.toByteArray))
      // A later vertex with the label goes into the same tree
      _ <- commit(db)(_.addVertex(id("c"), "fresh"))
      hostAfter <- labelHost(db, "fresh")
      c <- db.indexes.labelTree(host.get).flatMap(_.get(Key(id("c").bytes.toByteArray)))
    yield
      entryA should not be empty
      entryB should not be empty
      hostAfter should be(host)
      c should not be empty

  atest("a second commit fails IllegalStateException and applies nothing again"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      tx = db.newTransaction()
      _ = tx.addVertex(id("a"), "person", Map("p" -> str("1")))
      _ <- tx.commit()
      _ <- waitForTransactionsToComplete()
      _ <- commit(db)(_.setVertexProperty(id("a"), "p", str("2")))
      again <- tx.commit().failed
      empty = db.newTransaction()
      _ <- empty.commit()
      emptyAgain <- empty.commit().failed
      p <- db.vertexProperty(id("a"), "p")
    yield
      again shouldBe a[IllegalStateException]
      emptyAgain shouldBe a[IllegalStateException]
      p should be(Some(str("2")))

  atest("ids, labels and keys over the limit fail the call at once"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
    yield
      val limit = db.config.propertyKeyLimit
      val tx = db.newTransaction()
      an[IdTooLarge] should be thrownBy tx.addVertex(GraphId(filled(limit + 1, 1)), "person")
      an[LabelTooLarge] should be thrownBy tx.addVertex(id("a"), "l" * (limit + 1))
      a[PropertyKeyTooLarge] should be thrownBy tx.setVertexProperty(id("a"), "k" * (limit + 1), str("v"))
      // Exactly at the limit is accepted
      noException should be thrownBy tx.addVertex(GraphId(filled(limit, 1)), "l" * limit)
