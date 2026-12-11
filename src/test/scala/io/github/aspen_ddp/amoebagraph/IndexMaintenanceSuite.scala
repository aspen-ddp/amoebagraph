package io.github.aspen_ddp.amoebagraph

import com.google.protobuf.ByteString
import io.github.aspen_ddp.amoebagraph.error.IndexedValueTooLarge
import io.github.aspen_ddp.amoebagraph.impl.commit.{AttemptOutcome, CommitAttempt, Operation}
import io.github.aspen_ddp.amoebagraph.impl.index.{IndexKeys, IndexTrees}
import io.github.aspen_ddp.amoebagraph.impl.records.{LabelEntry, PropertySet, RecordCodec}
import io.github.aspen_ddp.aspen.common.objects.{KeyValueObjectPointer, ObjectRevision}

import java.util.UUID
import java.util.concurrent.atomic.AtomicInteger
import scala.collection.concurrent.TrieMap
import scala.concurrent.{ExecutionContext, Future}

/** Commits maintain the non-unique property indexes of their vertices' labels in the same transaction: each test
  * declares an index on (`person`, `email`), lets it build to Ready, commits, and compares the index tree with the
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
      before <- revisions(d.host)
      _ <- commit(db)(_.setVertexProperty(id("a"), "email", bytes("a@y")))
      after <- revisions(d.host)
      same <- entries(db)
    yield
      moved shouldBe Set(("a@y", "a"))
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

  atest("an edge-only commit does not read the catalog"):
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
