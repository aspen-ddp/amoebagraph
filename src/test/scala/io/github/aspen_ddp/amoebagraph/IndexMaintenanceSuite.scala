package io.github.aspen_ddp.amoebagraph

import com.google.protobuf.ByteString
import io.github.aspen_ddp.amoebagraph.error.{IndexedValueTooLarge, UniqueValueInUse, VertexNotFound}
import io.github.aspen_ddp.amoebagraph.impl.commit.{AttemptOutcome, CommitAttempt, Operation}
import io.github.aspen_ddp.amoebagraph.impl.index.{BuildOutcome, IndexBuild, IndexBuildTask, IndexCatalog,
  IndexDefinition, IndexKeys, IndexTrees, LabelIndexes}
import io.github.aspen_ddp.amoebagraph.impl.records.{LabelEntry, PropertySet, RecordCodec, UniqueEntry}
import io.github.aspen_ddp.aspen.client.Transaction
import io.github.aspen_ddp.aspen.common.objects.{KeyValueObjectPointer, ObjectRevision}

import java.nio.charset.StandardCharsets.UTF_8
import java.util.UUID
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import scala.collection.concurrent.TrieMap
import scala.concurrent.duration.FiniteDuration
import scala.concurrent.{ExecutionContext, Future}

/** Commits maintain the property indexes of their vertices' labels in the same transaction: each test declares an
  * index on (`person`, `email`), unique or not, lets it build to Ready, commits, and compares the index tree with the
  * entries expected
  */
class IndexMaintenanceSuite extends SystemTaskSuite:

  /** Small enough that a vertex with a few KiB of properties keeps them in a property tree */
  private def smallLimits(c: DatabaseConfig): DatabaseConfig =
    c.copy(vertexEmbeddedPropertiesLimit = 2 * 1024, propertyTreeNodeSize = 4 * 1024, embeddedValueLimit = 512,
      propertyKeyLimit = 256)

  private def id(s: String): GraphId = GraphId(ByteString.copyFromUtf8(s))
  private def bytes(s: String): ByteString = ByteString.copyFromUtf8(s)
  private def filled(size: Int, b: Int): ByteString = ByteString.copyFrom(Array.fill[Byte](size)(b.toByte))

  private def commit(db: GraphDatabase)(ops: GraphTransaction => Unit)(using ExecutionContext): Future[Unit] =
    val tx = db.newTransaction()
    ops(tx)
    tx.commit().flatMap(_ => waitForTransactionsToComplete())

  /** A database with a Ready index on (`person`, `email`), declared over no vertices */
  private def indexed(config: DatabaseConfig => DatabaseConfig = identity)
                     (using ExecutionContext): Future[GraphDatabase] =
    for
      db <- newDatabase(config = config)
      _ <- db.declareIndex("person", "email")
      _ <- withTaskRunner(awaitState(db, "person", "email", IndexState.Ready, _))
    yield
      db

  /** The (value, vertex name) of every entry of the index on (`person`, `email`) */
  private def entries(db: GraphDatabase)(using ExecutionContext): Future[Set[(String, String)]] =
    for
      d <- definition(db, "person", "email")
      found <- treeEntries(d.host)
    yield
      found.keySet.map: k =>
        val vertex = IndexKeys.idOf(k)
        val expected = IndexKeys.entryKey(ByteString.EMPTY, vertex).bytes.length
        // The key is the escaped value, the terminator and the id: the values here hold no 0x00
        val value = ByteString.copyFrom(k.bytes, 0, k.bytes.length - expected)
        (value.toStringUtf8, vertex.bytes.toStringUtf8)

  /** The revisions of the index tree's host and of every node of it */
  private def revisions(host: KeyValueObjectPointer)(using ExecutionContext): Future[Vector[ObjectRevision]] =
    val nodes = TrieMap.empty[KeyValueObjectPointer, Unit]
    for
      tree <- IndexTrees.tree(client, host)
      _ <- tree.foreachNode((_, p) => Future.successful(nodes.put(p, ())))
      hostRead <- client.read(host)
      nodeReads <- Future.sequence(nodes.keys.toVector.sortBy(_.id.toString).map(client.read(_)))
    yield
      hostRead.revision +: nodeReads.map(_.revision)

  /** Removes the vertex durably, the cleanup task held: no task runner runs it */
  private def removeDurably(db: GraphDatabase, name: String)(using ExecutionContext): Future[Unit] =
    new CommitAttempt(db, Vector(Operation.RemoveVertex(id(name))), UUID.randomUUID(), false,
      maxObjectsPerRemoval = 0).run().flatMap: outcome =>
        outcome shouldBe AttemptOutcome.Committed
        waitForTransactionsToComplete()

  // ---- Tests ----

  atest("adding a vertex with the key adds its entry; without it adds none"):
    given ExecutionContext = executionContext
    for
      db <- indexed()
      _ <- commit(db): tx =>
        tx.addVertex(id("a"), "person", Map("email" -> bytes("a@x")))
        tx.addVertex(id("b"), "person", Map("name" -> bytes("b")))
        tx.addVertex(id("c"), "city", Map("email" -> bytes("c@x")))
      found <- entries(db)
      d <- definition(db, "person", "email")
      raw <- treeEntries(d.host)
      a <- db.reads.vertex(id("a"))
    yield
      found shouldBe Set(("a@x", "a"))
      raw.values.map(RecordCodec.decodeLabelEntry).toSet shouldBe
        Set(LabelEntry(a.get.pointer, a.get.record.token))

  atest("setting the key moves the entry; setting the same value writes nothing"):
    given ExecutionContext = executionContext
    for
      db <- indexed()
      _ <- commit(db)(_.addVertex(id("a"), "person", Map("email" -> bytes("a@x"))))
      _ <- commit(db)(_.setVertexProperty(id("a"), "email", bytes("a@y")))
      moved <- entries(db)
      d <- definition(db, "person", "email")
      raw <- treeEntries(d.host)
      a <- db.reads.vertex(id("a"))
      before <- revisions(d.host)
      _ <- commit(db)(_.setVertexProperty(id("a"), "email", bytes("a@y")))
      after <- revisions(d.host)
      same <- entries(db)
    yield
      moved shouldBe Set(("a@y", "a"))
      // The entry holds the vertex's creating token, not the setter's
      raw.values.map(RecordCodec.decodeLabelEntry).toSet shouldBe Set(LabelEntry(a.get.pointer, a.get.record.token))
      after shouldBe before
      same shouldBe Set(("a@y", "a"))

  atest("removing the key deletes the entry"):
    given ExecutionContext = executionContext
    for
      db <- indexed()
      _ <- commit(db): tx =>
        tx.addVertex(id("a"), "person", Map("email" -> bytes("a@x")))
        tx.addVertex(id("b"), "person", Map("email" -> bytes("b@x")))
      _ <- commit(db)(_.removeVertexProperty(id("a"), "email"))
      found <- entries(db)
    yield
      found shouldBe Set(("b@x", "b"))

  atest("removing a vertex inline deletes its entry"):
    given ExecutionContext = executionContext
    for
      db <- indexed()
      _ <- commit(db): tx =>
        tx.addVertex(id("a"), "person", Map("email" -> bytes("a@x")))
        tx.addVertex(id("b"), "person", Map("email" -> bytes("b@x")))
      _ <- commit(db)(_.removeVertex(id("a")))
      found <- entries(db)
    yield
      found shouldBe Set(("b@x", "b"))

  atest("removing a vertex durably deletes its entry in the removal's commit"):
    given ExecutionContext = executionContext
    for
      db <- indexed()
      _ <- commit(db): tx =>
        tx.addVertex(id("a"), "person", Map("email" -> bytes("a@x")))
        tx.addVertex(id("b"), "person", Map("email" -> bytes("b@x")))
      // No task runner runs here, so the cleanup task is held: only the commit has run
      outcome <- new CommitAttempt(db, Vector(Operation.RemoveVertex(id("a"))), UUID.randomUUID(), false,
        maxObjectsPerRemoval = 0).run()
      _ <- waitForTransactionsToComplete()
      register <- db.reads.removals()
      found <- entries(db)
    yield
      outcome shouldBe AttemptOutcome.Committed
      register.entries should not be empty
      found shouldBe Set(("b@x", "b"))

  atest("a vertex whose properties are in a property tree is maintained like an embedded one"):
    given ExecutionContext = executionContext
    for
      db <- indexed(smallLimits)
      _ <- commit(db): tx =>
        tx.addVertex(id("a"), "person")
        (0 until 6).foreach(n => tx.setVertexProperty(id("a"), s"bio$n", filled(400, n)))
      inTree <- db.reads.vertex(id("a"))
      _ <- commit(db)(_.setVertexProperty(id("a"), "email", bytes("a@x")))
      set <- entries(db)
      d <- definition(db, "person", "email")
      raw <- treeEntries(d.host)
      _ <- commit(db)(_.setVertexProperty(id("a"), "email", bytes("a@y")))
      changed <- entries(db)
      _ <- commit(db)(_.removeVertexProperty(id("a"), "email"))
      removedKey <- entries(db)
      _ <- commit(db)(_.setVertexProperty(id("a"), "email", bytes("a@z")))
      again <- entries(db)
      _ <- commit(db)(_.removeVertex(id("a")))
      removedVertex <- entries(db)
    yield
      inTree.get.record.properties shouldBe a[PropertySet.Tree]
      set shouldBe Set(("a@x", "a"))
      raw.values.map(RecordCodec.decodeLabelEntry).toSet shouldBe
        Set(LabelEntry(inTree.get.pointer, inTree.get.record.token))
      changed shouldBe Set(("a@y", "a"))
      removedKey shouldBe Set()
      again shouldBe Set(("a@z", "a"))
      removedVertex shouldBe Set()

  atest("set then remove of the vertex in one transaction leaves no entry"):
    given ExecutionContext = executionContext
    for
      db <- indexed()
      _ <- commit(db)(_.addVertex(id("a"), "person", Map("email" -> bytes("a@x"))))
      _ <- commit(db): tx =>
        tx.setVertexProperty(id("a"), "email", bytes("a@y"))
        tx.removeVertex(id("a"))
        tx.addVertex(id("n"), "person", Map("email" -> bytes("n@x")))
        tx.removeVertex(id("n"))
      found <- entries(db)
    yield
      found shouldBe Set()

  atest("setting the key twice in one transaction indexes only the last value"):
    given ExecutionContext = executionContext
    for
      db <- indexed()
      _ <- commit(db)(_.addVertex(id("a"), "person", Map("email" -> bytes("a@x"))))
      _ <- commit(db): tx =>
        tx.setVertexProperty(id("a"), "email", bytes("a@y"))
        tx.setVertexProperty(id("a"), "email", bytes("a@z"))
      found <- entries(db)
    yield
      found shouldBe Set(("a@z", "a"))

  atest("a vertex removed and created again in one transaction has one entry, of its new object"):
    given ExecutionContext = executionContext
    for
      db <- indexed()
      _ <- commit(db): tx =>
        tx.addVertex(id("a"), "person", Map("email" -> bytes("a@x")))
        tx.addVertex(id("b"), "person", Map("email" -> bytes("b@x")))
      _ <- commit(db): tx =>
        tx.removeVertex(id("a"))
        tx.addVertex(id("a"), "person", Map("email" -> bytes("a@x")))
        tx.removeVertex(id("b"))
        tx.addVertex(id("b"), "person", Map("email" -> bytes("b@y")))
      found <- entries(db)
      d <- definition(db, "person", "email")
      raw <- treeEntries(d.host)
      a <- db.reads.vertex(id("a"))
      b <- db.reads.vertex(id("b"))
    yield
      found shouldBe Set(("a@x", "a"), ("b@y", "b"))
      raw.values.map(RecordCodec.decodeLabelEntry).toSet shouldBe
        Set(LabelEntry(a.get.pointer, a.get.record.token), LabelEntry(b.get.pointer, b.get.record.token))

  atest("an indexed value over indexedValueLimit fails IndexedValueTooLarge and commits nothing"):
    given ExecutionContext = executionContext
    for
      db <- indexed()
      _ <- commit(db)(_.addVertex(id("a"), "person", Map("email" -> bytes("a@x"))))
      addErr <- commit(db)(_.addVertex(id("b"), "person", Map("email" -> filled(300, 1)))).failed
      setErr <- commit(db): tx =>
        tx.setVertexProperty(id("a"), "email", filled(257, 1))
        tx.setVertexProperty(id("a"), "name", bytes("a"))
      .failed
      b <- db.getVertex(id("b"))
      aEmail <- db.vertexProperty(id("a"), "email")
      aName <- db.vertexProperty(id("a"), "name")
      found <- entries(db)
    yield
      addErr shouldBe an[IndexedValueTooLarge]
      val e = addErr.asInstanceOf[IndexedValueTooLarge]
      (e.label, e.key, e.size, e.limit) shouldBe ("person", "email", 300, 256)
      setErr shouldBe an[IndexedValueTooLarge]
      setErr.asInstanceOf[IndexedValueTooLarge].size shouldBe 257
      b shouldBe None
      aEmail shouldBe Some(bytes("a@x"))
      aName shouldBe None
      found shouldBe Set(("a@x", "a"))

  atest("an index in Failed state is not maintained and does not refuse large values"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      _ <- commit(db)(_.addVertex(id("big"), "person", Map("email" -> filled(300, 1))))
      _ <- db.declareIndex("person", "email")
      _ <- withTaskRunner(awaitState(db, "person", "email", _)(_.isInstanceOf[IndexState.Failed]))
      _ <- commit(db): tx =>
        tx.addVertex(id("a"), "person", Map("email" -> bytes("a@x")))
        tx.addVertex(id("b"), "person", Map("email" -> filled(400, 2)))
      b <- db.vertexProperty(id("b"), "email")
      found <- entries(db)
    yield
      b shouldBe Some(filled(400, 2))
      found shouldBe Set()

  atest("a definition declared between a commit's plan and its staging bounces it once, then it maintains the new " +
    "index"):
    given ExecutionContext = executionContext
    val attempts = AtomicInteger()
    for
      db <- newDatabase()
      tx = db.newTransaction()
      _ <- commitRacing(db, tx, Vector(Operation.AddVertex(id("a"), "person", Map("email" -> bytes("a@x")))),
        attempts)(db.declareIndex("person", "email"))
      _ <- waitForTransactionsToComplete()
      _ <- withTaskRunner(awaitState(db, "person", "email", IndexState.Ready, _))
      found <- entries(db)
    yield
      attempts.get shouldBe 2
      found shouldBe Set(("a@x", "a"))

  atest("an edge-only commit reads no vertex label's catalog key"):
    given ExecutionContext = executionContext
    val attempts = AtomicInteger()
    for
      db <- newDatabase()
      _ <- commit(db): tx =>
        tx.addVertex(id("a"), "person", Map("email" -> bytes("a@x")))
        tx.addVertex(id("b"), "person", Map("email" -> bytes("b@x")))
      tx = db.newTransaction()
      _ <- commitRacing(db, tx, Vector(Operation.AddEdge(id("e"), "knows", id("a"), id("b"), Map())), attempts)(
        db.declareIndex("person", "email"))
      _ <- waitForTransactionsToComplete()
      edge <- db.getEdge(id("e"))
    yield
      attempts.get shouldBe 1
      edge shouldBe Some(Edge(id("e"), "knows", id("a"), id("b")))

  atest("a property set planned before a durable removal of its vertex commits collides, and its retry finds the " +
    "vertex removed"):
    given ExecutionContext = executionContext
    val attempts = AtomicInteger()
    for
      db <- indexed()
      _ <- commit(db)(_.addVertex(id("a"), "person", Map("email" -> bytes("a@x"))))
      tx = db.newTransaction()
      err <- commitRacing(db, tx, Vector(Operation.SetVertexProperty(id("a"), "email", bytes("a@y"))), attempts)(
        removeDurably(db, "a")).failed
      _ <- waitForTransactionsToComplete()
      found <- entries(db)
    yield
      err shouldBe a[VertexNotFound]
      attempts.get shouldBe 2
      found shouldBe Set()

  atest("a build step that read a vertex before its durable removal committed aborts, and its retry indexes " +
    "nothing for it"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      _ <- commit(db): tx =>
        tx.addVertex(id("a"), "person", Map("email" -> bytes("a@x")))
        tx.addVertex(id("b"), "person", Map("email" -> bytes("b@x")))
      _ <- db.declareIndex("person", "email")
      d <- definition(db, "person", "email")
      // The first step takes the label's tree; the next reads both vertices, and a is removed before it commits
      _ <- IndexBuild.step(db, IndexedElement.Vertex, "person", "email", d.uuid, 100)
      raced <- IndexBuild.runStep(db, IndexedElement.Vertex, "person", "email", d.uuid, 100, () => Future.unit,
        () => removeDurably(db, "a")).failed
      _ <- {
        def loop(): Future[Unit] = IndexBuild.step(db, IndexedElement.Vertex, "person", "email", d.uuid, 100).flatMap:
          case BuildOutcome.Finished => Future.unit
          case BuildOutcome.Continue => loop()
        loop()
      }
      listed <- db.listIndexes()
      found <- entries(db)
    yield
      IndexBuildTask.isRace(raced) shouldBe true
      listed.map(_.state) shouldBe Vector(IndexState.Ready)
      found shouldBe Set(("b@x", "b"))

  atest("two setters of different indexed properties of one vertex both commit at their first attempt"):
    given ExecutionContext = executionContext
    for
      db <- indexed(smallLimits)
      _ <- db.declareIndex("person", "phone")
      _ <- withTaskRunner(awaitState(db, "person", "phone", IndexState.Ready, _))
      // The fillers sort between email and phone, so the two keys are in different nodes of the property tree
      _ <- commit(db): tx =>
        tx.addVertex(id("a"), "person", Map("email" -> bytes("a@x"), "phone" -> bytes("1")))
        (0 until 20).foreach(n => tx.setVertexProperty(id("a"), f"f$n%02d", filled(400, n)))
      inTree <- db.reads.vertex(id("a"))
      (attempts, together) <- commitTogether(db, Vector(
        db.newTransaction() -> Vector(Operation.SetVertexProperty(id("a"), "email", bytes("a@y"))),
        db.newTransaction() -> Vector(Operation.SetVertexProperty(id("a"), "phone", bytes("2")))))
      _ <- waitForTransactionsToComplete()
      emails <- entries(db)
      email <- db.vertexProperty(id("a"), "email")
      phone <- db.vertexProperty(id("a"), "phone")
    yield
      inTree.get.record.properties shouldBe a[PropertySet.Tree]
      attempts shouldBe Vector(1, 1)
      together shouldBe true
      emails shouldBe Set(("a@y", "a"))
      email shouldBe Some(bytes("a@y"))
      phone shouldBe Some(bytes("2"))

  /** A durable removal of a, planned before a setter of its email commits and staged after: the removal collides
    * once, and its retry deletes the setter's entry
    */
  private def removalRacingSetter(config: DatabaseConfig => DatabaseConfig, props: GraphTransaction => Unit)
                                 (using ExecutionContext): Future[(Int, Set[(String, String)], Option[Vertex])] =
    val attempts = AtomicInteger()
    for
      db <- indexed(config)
      _ <- commit(db): tx =>
        tx.addVertex(id("a"), "person", Map("email" -> bytes("a@x")))
        props(tx)
      _ <- commit(db)(_.addVertex(id("b"), "person", Map("email" -> bytes("b@x"))))
      tx = db.newTransaction()
      _ <- commitRacing(db, tx, Vector(Operation.RemoveVertex(id("a"))), attempts, maxObjectsPerRemoval = 0)(
        commit(db)(_.setVertexProperty(id("a"), "email", bytes("a@y"))))
      _ <- waitForTransactionsToComplete()
      register <- db.reads.removals()
      found <- entries(db)
      a <- db.getVertex(id("a"))
    yield
      register.entries should not be empty
      (attempts.get, found, a)

  atest("a durable removal planned before a setter of an indexed value commits collides, then leaves no entry"):
    given ExecutionContext = executionContext
    removalRacingSetter(identity, _ => ()).map: (attempts, found, a) =>
      attempts shouldBe 2
      found shouldBe Set(("b@x", "b"))
      a shouldBe None

  atest("a durable removal planned before a setter of an indexed value in a property tree commits collides, then " +
    "leaves no entry"):
    given ExecutionContext = executionContext
    def spill(tx: GraphTransaction) = (0 until 6).foreach(n => tx.setVertexProperty(id("a"), s"bio$n", filled(400, n)))
    removalRacingSetter(smallLimits, spill).map: (attempts, found, a) =>
      attempts shouldBe 2
      found shouldBe Set(("b@x", "b"))
      a shouldBe None

  atest("a durable removal of a vertex the transaction read locks each object once, and deletes its entry"):
    given ExecutionContext = executionContext
    val attempts = AtomicInteger()
    for
      db <- indexed(smallLimits)
      _ <- commit(db): tx =>
        tx.addVertex(id("a"), "person", Map("email" -> bytes("a@x")))
        (0 until 6).foreach(n => tx.setVertexProperty(id("a"), s"bio$n", filled(400, n)))
        tx.addVertex(id("b"), "person", Map("email" -> bytes("b@x")))
      tx = db.newTransaction()
      email <- tx.vertexProperty(id("a"), "email")
      bEmail <- tx.vertexProperty(id("b"), "email")
      _ <- commitRacing(db, tx, Vector(Operation.RemoveVertex(id("a")), Operation.RemoveVertex(id("b"))), attempts,
        maxObjectsPerRemoval = 0)(Future.unit)
      _ <- waitForTransactionsToComplete()
      found <- entries(db)
    yield
      email shouldBe Some(bytes("a@x"))
      bEmail shouldBe Some(bytes("b@x"))
      attempts.get shouldBe 1
      found shouldBe Set()

  atest("a durable removal of a vertex whose property tree has no node, planned before the tree's first insert sets " +
    "its indexed value, collides, then leaves no entry"):
    given ExecutionContext = executionContext
    val attempts = AtomicInteger()
    for
      db <- indexed()
      _ <- commit(db)(_.addVertex(id("a"), "person"))
      _ <- withEmptyTree(db, id("a"))
      _ <- commit(db)(_.addVertex(id("b"), "person", Map("email" -> bytes("b@x"))))
      // The setter writes only the tree, creating its first node: the removal's guard of the tree's root key, as read
      // empty (`IndexLock.EmptyTree`), alone catches it
      _ <- commitRacing(db, db.newTransaction(), Vector(Operation.RemoveVertex(id("a"))), attempts,
        maxObjectsPerRemoval = 0)(commit(db)(_.setVertexProperty(id("a"), "email", bytes("a@y"))))
      _ <- waitForTransactionsToComplete()
      register <- db.reads.removals()
      found <- entries(db)
      a <- db.getVertex(id("a"))
    yield
      register.entries should not be empty
      attempts.get shouldBe 2
      found shouldBe Set(("b@x", "b"))
      a shouldBe None

  atest("a durable removal that removes an edge of its vertex inline rewrites the vertex, which then needs no lock, " +
    "and deletes its entry"):
    given ExecutionContext = executionContext
    val attempts = AtomicInteger()
    for
      db <- indexed()
      _ <- commit(db): tx =>
        tx.addVertex(id("a"), "person", Map("email" -> bytes("a@x")))
        tx.addVertex(id("b"), "person", Map("email" -> bytes("b@x")))
        tx.addEdge(id("e"), "knows", id("a"), id("b"))
      before <- db.reads.vertex(id("a"))
      // The removal stages a's rewrite without its copy of e before the index locks: its lock of a is skipped
      // (`tx.updates`), the rewrite at the revision read binding a's value as the lock would
      _ <- commitRacing(db, db.newTransaction(), Vector(Operation.RemoveEdge(id("e")), Operation.RemoveVertex(id("a"))),
        attempts, maxObjectsPerRemoval = 0)(Future.unit)
      _ <- waitForTransactionsToComplete()
      after <- client.read(before.get.pointer)
      register <- db.reads.removals()
      found <- entries(db)
      edge <- db.getEdge(id("e"))
      a <- db.getVertex(id("a"))
    yield
      register.entries should not be empty
      attempts.get shouldBe 1
      after.revision should not be before.get.state.revision
      found shouldBe Set(("b@x", "b"))
      edge shouldBe None
      a shouldBe None

  // ---- Unique indexes ----

  /** A database with a Ready unique index on (`person`, `email`), declared over no vertices */
  private def uniqueIndexed(config: DatabaseConfig => DatabaseConfig = identity)
                           (using ExecutionContext): Future[GraphDatabase] =
    for
      db <- newDatabase(config = config)
      _ <- db.declareIndex("person", "email", unique = true)
      _ <- withTaskRunner(awaitState(db, "person", "email", IndexState.Ready, _))
    yield
      db

  /** Every entry of the unique index on (`person`, `email`), by value */
  private def uniqueRaw(db: GraphDatabase)(using ExecutionContext): Future[Map[String, UniqueEntry]] =
    for
      d <- definition(db, "person", "email")
      found <- treeEntries(d.host)
    yield
      found.map((k, v) => String(k.bytes, UTF_8) -> RecordCodec.decodeUniqueEntry(v))

  /** The vertex name of every entry of the unique index on (`person`, `email`), by value */
  private def uniqueEntries(db: GraphDatabase)(using ExecutionContext): Future[Map[String, String]] =
    uniqueRaw(db).map(_.view.mapValues(_.id.bytes.toStringUtf8).toMap)

  atest("a unique index refuses a value another vertex holds with UniqueValueInUse, committing nothing"):
    given ExecutionContext = executionContext
    for
      db <- uniqueIndexed()
      _ <- commit(db): tx =>
        tx.addVertex(id("a"), "person", Map("email" -> bytes("a@x")))
        tx.addVertex(id("b"), "person", Map("email" -> bytes("b@x")))
      addErr <- commit(db)(_.addVertex(id("c"), "person", Map("email" -> bytes("a@x")))).failed
      setErr <- commit(db): tx =>
        tx.setVertexProperty(id("b"), "email", bytes("a@x"))
        tx.setVertexProperty(id("b"), "name", bytes("b"))
      .failed
      bothErr <- commit(db): tx =>
        tx.addVertex(id("d"), "person", Map("email" -> bytes("d@x")))
        tx.addVertex(id("e"), "person", Map("email" -> bytes("d@x")))
      .failed
      c <- db.getVertex(id("c"))
      d <- db.getVertex(id("d"))
      bEmail <- db.vertexProperty(id("b"), "email")
      bName <- db.vertexProperty(id("b"), "name")
      raw <- uniqueRaw(db)
      a <- db.reads.vertex(id("a"))
    yield
      addErr shouldBe an[UniqueValueInUse]
      val e = addErr.asInstanceOf[UniqueValueInUse]
      (e.label, e.key) shouldBe ("person", "email")
      setErr shouldBe an[UniqueValueInUse]
      bothErr shouldBe an[UniqueValueInUse]
      c shouldBe None
      d shouldBe None
      bEmail shouldBe Some(bytes("b@x"))
      bName shouldBe None
      raw.view.mapValues(_.id.bytes.toStringUtf8).toMap shouldBe Map("a@x" -> "a", "b@x" -> "b")
      raw("a@x") shouldBe UniqueEntry(id("a"), a.get.pointer, a.get.record.token)

  atest("two concurrent commits claiming one unique value: one commits, the other fails UniqueValueInUse"):
    given ExecutionContext = executionContext
    for
      db <- uniqueIndexed()
      // The claims collide, so one commit waits for the hold's deadline: a short one, within the transaction horizon
      (outcomes, _) <- commitTogetherSettled(db, Vector(
        db.newTransaction() -> Vector(Operation.AddVertex(id("c"), "person", Map("email" -> bytes("z@x")))),
        db.newTransaction() -> Vector(Operation.AddVertex(id("d"), "person", Map("email" -> bytes("z@x"))))),
        releaseAfter = FiniteDuration(5, TimeUnit.SECONDS))
      _ <- waitForTransactionsToComplete()
      found <- uniqueEntries(db)
      c <- db.getVertex(id("c"))
      d <- db.getVertex(id("d"))
    yield
      outcomes.count(_.isSuccess) shouldBe 1
      outcomes.flatMap(_.failed.toOption).map(_.getClass) shouldBe Vector(classOf[UniqueValueInUse])
      val winner = if outcomes(0).isSuccess then "c" else "d"
      found shouldBe Map("z@x" -> winner)
      Vector(c, d).flatten.map(_.id) shouldBe Vector(id(winner))

  atest("a unique value claimed between a commit's plan and its staging fails the commit UniqueValueInUse"):
    given ExecutionContext = executionContext
    val attempts = AtomicInteger()
    for
      db <- uniqueIndexed()
      _ <- commit(db)(_.addVertex(id("a"), "person", Map("email" -> bytes("a@x"))))
      tx = db.newTransaction()
      err <- commitRacing(db, tx, Vector(Operation.SetVertexProperty(id("a"), "email", bytes("z@x"))), attempts)(
        commit(db)(_.addVertex(id("b"), "person", Map("email" -> bytes("z@x"))))).failed
      _ <- waitForTransactionsToComplete()
      found <- uniqueEntries(db)
    yield
      err shouldBe an[UniqueValueInUse]
      found shouldBe Map("a@x" -> "a", "z@x" -> "b")

  atest("a unique value moved from one vertex to another in one transaction commits"):
    given ExecutionContext = executionContext
    for
      db <- uniqueIndexed()
      _ <- commit(db): tx =>
        tx.addVertex(id("a"), "person", Map("email" -> bytes("x")))
        tx.addVertex(id("b"), "person", Map("name" -> bytes("b")))
      _ <- commit(db): tx =>
        tx.setVertexProperty(id("a"), "email", bytes("y"))
        tx.setVertexProperty(id("b"), "email", bytes("x"))
      moved <- uniqueEntries(db)
      // The swap: a holds y and b holds x
      _ <- commit(db): tx =>
        tx.setVertexProperty(id("a"), "email", bytes("x"))
        tx.setVertexProperty(id("b"), "email", bytes("y"))
      swapped <- uniqueEntries(db)
      // A removed vertex's value taken by a new one
      _ <- commit(db): tx =>
        tx.removeVertex(id("a"))
        tx.addVertex(id("c"), "person", Map("email" -> bytes("x")))
      taken <- uniqueEntries(db)
      // A vertex removed and created again with its value
      _ <- commit(db): tx =>
        tx.removeVertex(id("c"))
        tx.addVertex(id("c"), "person", Map("email" -> bytes("x")))
      again <- uniqueRaw(db)
      c <- db.reads.vertex(id("c"))
    yield
      moved shouldBe Map("x" -> "b", "y" -> "a")
      swapped shouldBe Map("x" -> "a", "y" -> "b")
      taken shouldBe Map("x" -> "c", "y" -> "b")
      again("x") shouldBe UniqueEntry(id("c"), c.get.pointer, c.get.record.token)
      again.keySet shouldBe Set("x", "y")

  atest("a vertex not yet indexed changing a value an indexed vertex holds does not delete that vertex's entry"):
    given ExecutionContext = executionContext
    def writeDefinitions(db: GraphDatabase, defs: LabelIndexes => Vector[IndexDefinition]): Future[Unit] =
      IndexCatalog.read(client, db.indexCatalog, IndexedElement.Vertex, "person").flatMap: read =>
        client.transact: tx =>
          given Transaction = tx
          IndexCatalog.stageWrite(db.indexCatalog, read, defs(read))
          Future.unit
      .flatMap(_ => waitForTransactionsToComplete())
    for
      db <- newDatabase()
      // A unique definition in Building, with no build task enrolled
      host <- client.transact: tx =>
        given Transaction = tx
        IndexTrees.newHost(client, db.indexAllocator, db.limits.indexNodeSize).flatMap: host =>
          IndexCatalog.read(client, db.indexCatalog, IndexedElement.Vertex, "person").map: read =>
            IndexCatalog.stageWrite(db.indexCatalog, read,
              Vector(IndexDefinition("email", true, UUID.randomUUID(), host, IndexState.Building)))
            host
      _ <- waitForTransactionsToComplete()
      d <- definition(db, "person", "email")
      _ <- commit(db)(_.addVertex(id("y"), "person", Map("email" -> bytes("x"))))
      // X gets the value while the definition is absent: no entry
      _ <- writeDefinitions(db, _ => Vector())
      _ <- commit(db)(_.addVertex(id("x"), "person", Map("email" -> bytes("x"))))
      _ <- writeDefinitions(db, _ => Vector(d))
      _ <- commit(db)(_.setVertexProperty(id("x"), "email", bytes("z")))
      found <- uniqueEntries(db)
    yield
      host shouldBe d.host
      found shouldBe Map("x" -> "y", "z" -> "x")

  // Through Recognition: an add's retry finds its vertex's token and stages nothing, a set's finds the value unchanged.
  // The own-entry rule itself (id and creating token) is covered by `UniqueWritesSuite`
  atest("a retry after an unknown outcome leaves its unique entries as they are"):
    given ExecutionContext = executionContext
    val addToken = UUID.randomUUID()
    val setToken = UUID.randomUUID()
    val add = Vector(Operation.AddVertex(id("v"), "person", Map("email" -> bytes("v@x"))))
    val set = Vector(Operation.SetVertexProperty(id("a"), "email", bytes("a@y")))
    for
      db <- uniqueIndexed()
      _ <- commit(db)(_.addVertex(id("a"), "person", Map("email" -> bytes("a@x"))))
      d <- definition(db, "person", "email")
      added <- new CommitAttempt(db, add, addToken, false).run()
      set1 <- new CommitAttempt(db, set, setToken, false).run()
      _ <- waitForTransactionsToComplete()
      before <- revisions(d.host)
      addedAgain <- new CommitAttempt(db, add, addToken, true).run()
      setAgain <- new CommitAttempt(db, set, setToken, true).run()
      _ <- waitForTransactionsToComplete()
      after <- revisions(d.host)
      raw <- uniqueRaw(db)
      a <- db.reads.vertex(id("a"))
      v <- db.reads.vertex(id("v"))
    yield
      Vector(added, set1, addedAgain, setAgain) shouldBe Vector.fill(4)(AttemptOutcome.Committed)
      after shouldBe before
      raw shouldBe Map("a@y" -> UniqueEntry(id("a"), a.get.pointer, a.get.record.token),
        "v@x" -> UniqueEntry(id("v"), v.get.pointer, addToken))

  atest("removing a unique key deletes the vertex's entry"):
    given ExecutionContext = executionContext
    for
      db <- uniqueIndexed()
      _ <- commit(db): tx =>
        tx.addVertex(id("a"), "person", Map("email" -> bytes("a@x")))
        tx.addVertex(id("b"), "person", Map("email" -> bytes("b@x")))
      _ <- commit(db)(_.removeVertexProperty(id("a"), "email"))
      found <- uniqueEntries(db)
      // The value is free again
      _ <- commit(db)(_.setVertexProperty(id("b"), "email", bytes("a@x")))
      taken <- uniqueEntries(db)
    yield
      found shouldBe Map("b@x" -> "b")
      taken shouldBe Map("a@x" -> "b")

  atest("removing a vertex durably deletes its unique entry in the removal's commit"):
    given ExecutionContext = executionContext
    for
      db <- uniqueIndexed()
      _ <- commit(db): tx =>
        tx.addVertex(id("a"), "person", Map("email" -> bytes("a@x")))
        tx.addVertex(id("b"), "person", Map("email" -> bytes("b@x")))
      // No task runner runs here, so the cleanup task is held: only the commit has run
      outcome <- new CommitAttempt(db, Vector(Operation.RemoveVertex(id("a"))), UUID.randomUUID(), false,
        maxObjectsPerRemoval = 0).run()
      _ <- waitForTransactionsToComplete()
      register <- db.reads.removals()
      found <- uniqueEntries(db)
    yield
      outcome shouldBe AttemptOutcome.Committed
      register.entries should not be empty
      found shouldBe Map("b@x" -> "b")

  atest("a vertex whose properties are in a property tree is maintained in a unique index like an embedded one"):
    given ExecutionContext = executionContext
    for
      db <- uniqueIndexed(smallLimits)
      _ <- commit(db): tx =>
        tx.addVertex(id("a"), "person")
        (0 until 6).foreach(n => tx.setVertexProperty(id("a"), s"bio$n", filled(400, n)))
      inTree <- db.reads.vertex(id("a"))
      own = UniqueEntry(id("a"), inTree.get.pointer, inTree.get.record.token)
      _ <- commit(db)(_.setVertexProperty(id("a"), "email", bytes("a@x")))
      set <- uniqueRaw(db)
      _ <- commit(db)(_.setVertexProperty(id("a"), "email", bytes("a@y")))
      changed <- uniqueRaw(db)
      _ <- commit(db)(_.removeVertexProperty(id("a"), "email"))
      removedKey <- uniqueRaw(db)
      _ <- commit(db)(_.setVertexProperty(id("a"), "email", bytes("a@z")))
      again <- uniqueRaw(db)
      _ <- commit(db)(_.removeVertex(id("a")))
      removedVertex <- uniqueRaw(db)
    yield
      inTree.get.record.properties shouldBe a[PropertySet.Tree]
      set shouldBe Map("a@x" -> own)
      changed shouldBe Map("a@y" -> own)
      removedKey shouldBe Map()
      again shouldBe Map("a@z" -> own)
      removedVertex shouldBe Map()
