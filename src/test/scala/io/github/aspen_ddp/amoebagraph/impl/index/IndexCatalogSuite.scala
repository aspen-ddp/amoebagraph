package io.github.aspen_ddp.amoebagraph.impl.index

import io.github.aspen_ddp.amoebagraph.{GraphTestSuite, IndexState, IndexedElement}
import io.github.aspen_ddp.aspen.client.{Transaction, TransactionAborted}
import io.github.aspen_ddp.aspen.common.objects.KeyValueObjectPointer

import java.util.UUID
import scala.concurrent.{ExecutionContext, Future}

class IndexCatalogSuite extends GraphTestSuite:

  private def definition(key: String, unique: Boolean, state: IndexState, host: KeyValueObjectPointer) =
    IndexDefinition(key, unique, UUID.randomUUID(), host, state)

  /** Stages `definitions` for the label read, and commits */
  private def write(db: io.github.aspen_ddp.amoebagraph.GraphDatabase, label: String,
                    definitions: Vector[IndexDefinition], element: IndexedElement = IndexedElement.Vertex)
                   (using ExecutionContext): Future[Unit] =
    for
      read <- IndexCatalog.read(client, db.indexCatalog, element, label)
      _ <- client.transact: tx =>
        given Transaction = tx
        IndexCatalog.stageWrite(db.indexCatalog, read, definitions)
        Future.unit
      _ <- waitForTransactionsToComplete()
    yield ()

  atest("reading an absent label gives no definitions and no revision"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      read <- IndexCatalog.read(client, db.indexCatalog, IndexedElement.Vertex, "Person")
      all <- IndexCatalog.readAll(client, db.indexCatalog)
    yield
      read.definitions shouldBe Vector()
      read.revision shouldBe None
      all shouldBe Vector()

  atest("written definitions read back, each state included, and the label is found among all"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      host = db.removalRegister
      defs = Vector(definition("name", true, IndexState.Failed("x"), host), definition("age", false, IndexState.Ready, host),
        definition("zip", false, IndexState.Building, host))
      _ <- write(db, "Person", defs)
      read <- IndexCatalog.read(client, db.indexCatalog, IndexedElement.Vertex, "Person")
      all <- IndexCatalog.readAll(client, db.indexCatalog)
    yield
      read.definitions shouldBe defs
      read.revision.isDefined shouldBe true
      read.maintained shouldBe defs.tail
      read.find("age") shouldBe Some(defs(1))
      read.find("none") shouldBe None
      all shouldBe Vector(read)

  test("a vertex label and an edge label of one name have separate keys"):
    val vertex = IndexCatalog.labelKey(IndexedElement.Vertex, "x")
    val edge = IndexCatalog.labelKey(IndexedElement.Edge, "x")
    vertex.bytes.head shouldBe 0x01
    edge.bytes.head shouldBe 0x02
    vertex should not equal edge

  atest("a vertex label and an edge label of one name hold separate definitions"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      host = db.removalRegister
      vertexDefs = Vector(definition("a", false, IndexState.Ready, host))
      edgeDefs = Vector(definition("b", true, IndexState.Building, host))
      _ <- write(db, "x", vertexDefs)
      edgeBefore <- IndexCatalog.read(client, db.indexCatalog, IndexedElement.Edge, "x")
      _ <- write(db, "x", edgeDefs, IndexedElement.Edge)
      vertexRead <- IndexCatalog.read(client, db.indexCatalog, IndexedElement.Vertex, "x")
      edgeRead <- IndexCatalog.read(client, db.indexCatalog, IndexedElement.Edge, "x")
      all <- IndexCatalog.readAll(client, db.indexCatalog)
    yield
      edgeBefore.definitions shouldBe Vector()
      edgeBefore.revision shouldBe None
      edgeBefore.element shouldBe IndexedElement.Edge
      vertexRead.definitions shouldBe vertexDefs
      edgeRead.definitions shouldBe edgeDefs
      all.map(l => (l.element, l.label, l.definitions)) shouldBe
        Vector((IndexedElement.Vertex, "x", vertexDefs), (IndexedElement.Edge, "x", edgeDefs))

  atest("writing no definitions deletes the label's key"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      _ <- write(db, "Person", Vector(definition("name", false, IndexState.Ready, db.removalRegister)))
      _ <- write(db, "Person", Vector())
      read <- IndexCatalog.read(client, db.indexCatalog, IndexedElement.Vertex, "Person")
      all <- IndexCatalog.readAll(client, db.indexCatalog)
    yield
      read.definitions shouldBe Vector()
      read.revision shouldBe None
      all shouldBe Vector()

  atest("a write against a stale revision aborts"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      host = db.removalRegister
      _ <- write(db, "Person", Vector(definition("a", false, IndexState.Ready, host)))
      stale <- IndexCatalog.read(client, db.indexCatalog, IndexedElement.Vertex, "Person")
      _ <- write(db, "Person", Vector(definition("b", false, IndexState.Ready, host)))
      outcome <- client.transact: tx =>
        given Transaction = tx
        IndexCatalog.stageWrite(db.indexCatalog, stale, Vector(definition("c", false, IndexState.Ready, host)))
        Future.unit
      .map(_ => "committed").recover { case _: TransactionAborted => "aborted" }
      _ <- waitForTransactionsToComplete()
      read <- IndexCatalog.read(client, db.indexCatalog, IndexedElement.Vertex, "Person")
    yield
      outcome shouldBe "aborted"
      read.definitions.map(_.propertyKey) shouldBe Vector("b")

  atest("a write of an absent label aborts when the label was created meanwhile"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      host = db.removalRegister
      stale <- IndexCatalog.read(client, db.indexCatalog, IndexedElement.Vertex, "Person")
      _ <- write(db, "Person", Vector(definition("b", false, IndexState.Ready, host)))
      outcome <- client.transact: tx =>
        given Transaction = tx
        IndexCatalog.stageWrite(db.indexCatalog, stale, Vector(definition("c", false, IndexState.Ready, host)))
        Future.unit
      .map(_ => "committed").recover { case _: TransactionAborted => "aborted" }
    yield
      outcome shouldBe "aborted"

  /** Whether a transaction staging `definitions` for `read` commits */
  private def commits(db: io.github.aspen_ddp.amoebagraph.GraphDatabase, read: LabelIndexes,
                      definitions: Vector[IndexDefinition])(using ExecutionContext): Future[Boolean] =
    client.transact: tx =>
      given Transaction = tx
      IndexCatalog.stageWrite(db.indexCatalog, read, definitions)
      Future.unit
    .map(_ => true).recover { case _: TransactionAborted => false }

  atest("a write of an absent label commits without being marked replay-safe"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      read <- IndexCatalog.read(client, db.indexCatalog, IndexedElement.Vertex, "Person")
      // An unpinned transaction is refused when built, so committing shows the generation key pinned it
      ok <- commits(db, read, Vector(definition("a", false, IndexState.Ready, db.removalRegister)))
      _ <- waitForTransactionsToComplete()
      after <- IndexCatalog.read(client, db.indexCatalog, IndexedElement.Vertex, "Person")
    yield
      ok shouldBe true
      after.generationCounter shouldBe read.generationCounter + 1
      after.generation should not be read.generation

  atest("writes of two labels from the same generation: the second aborts, a fresh read commits"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      host = db.removalRegister
      a <- IndexCatalog.read(client, db.indexCatalog, IndexedElement.Vertex, "A")
      b <- IndexCatalog.read(client, db.indexCatalog, IndexedElement.Vertex, "B")
      first <- commits(db, a, Vector(definition("x", false, IndexState.Ready, host)))
      _ <- waitForTransactionsToComplete()
      second <- commits(db, b, Vector(definition("y", false, IndexState.Ready, host)))
      fresh <- IndexCatalog.read(client, db.indexCatalog, IndexedElement.Vertex, "B")
      third <- commits(db, fresh, Vector(definition("y", false, IndexState.Ready, host)))
      _ <- waitForTransactionsToComplete()
      all <- IndexCatalog.readAll(client, db.indexCatalog)
    yield
      first shouldBe true
      second shouldBe false
      third shouldBe true
      all.map(_.label) shouldBe Vector("A", "B")

  atest("a label named generation round-trips and leaves the generation counter working"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      host = db.removalRegister
      defs = Vector(definition("k", false, IndexState.Ready, host))
      before <- IndexCatalog.read(client, db.indexCatalog, IndexedElement.Vertex, "generation")
      _ <- write(db, "generation", defs)
      read <- IndexCatalog.read(client, db.indexCatalog, IndexedElement.Vertex, "generation")
      all <- IndexCatalog.readAll(client, db.indexCatalog)
      _ <- write(db, "Person", defs)
      other <- IndexCatalog.read(client, db.indexCatalog, IndexedElement.Vertex, "Person")
    yield
      read.definitions shouldBe defs
      all.map(_.label) shouldBe Vector("generation")
      read.generationCounter shouldBe before.generationCounter + 1
      other.generationCounter shouldBe before.generationCounter + 2

  /** Whether a transaction guarding `read` and pinning the removal register commits */
  private def guardCommits(db: io.github.aspen_ddp.amoebagraph.GraphDatabase, read: LabelIndexes)
                          (using ExecutionContext): Future[Boolean] =
    for
      reg <- client.read(db.removalRegister)
      ok <- client.transact: tx =>
        given Transaction = tx
        IndexCatalog.guard(db.indexCatalog, read)
        // A pin of another object, which a standalone guard does not give
        tx.bumpVersion(db.removalRegister, reg.revision)
        Future.unit
      .map(_ => true).recover { case _: TransactionAborted => false }
      _ <- waitForTransactionsToComplete()
    yield ok

  atest("a guard at the current revision commits alongside a pin of another object"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      _ <- write(db, "Person", Vector(definition("a", false, IndexState.Ready, db.removalRegister)))
      read <- IndexCatalog.read(client, db.indexCatalog, IndexedElement.Vertex, "Person")
      ok <- guardCommits(db, read)
    yield ok shouldBe true

  atest("a guard at a stale revision aborts"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      host = db.removalRegister
      _ <- write(db, "Person", Vector(definition("a", false, IndexState.Ready, host)))
      stale <- IndexCatalog.read(client, db.indexCatalog, IndexedElement.Vertex, "Person")
      _ <- write(db, "Person", Vector(definition("b", false, IndexState.Ready, host)))
      ok <- guardCommits(db, stale)
    yield ok shouldBe false

  atest("a guard of an absent label aborts when the label is created before the commit"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      stale <- IndexCatalog.read(client, db.indexCatalog, IndexedElement.Vertex, "Person")
      _ <- write(db, "Person", Vector(definition("a", false, IndexState.Ready, db.removalRegister)))
      ok <- guardCommits(db, stale)
    yield ok shouldBe false
