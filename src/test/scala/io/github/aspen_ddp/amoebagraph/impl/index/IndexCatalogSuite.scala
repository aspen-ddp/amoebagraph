package io.github.aspen_ddp.amoebagraph.impl.index

import io.github.aspen_ddp.amoebagraph.{GraphTestSuite, IndexState}
import io.github.aspen_ddp.aspen.client.{Transaction, TransactionAborted}
import io.github.aspen_ddp.aspen.common.objects.KeyValueObjectPointer

import java.util.UUID
import scala.concurrent.{ExecutionContext, Future}

class IndexCatalogSuite extends GraphTestSuite:

  private def definition(key: String, unique: Boolean, state: IndexState, host: KeyValueObjectPointer) =
    IndexDefinition(key, unique, UUID.randomUUID(), host, state)

  /** Stages `definitions` for the label read, and commits */
  private def write(db: io.github.aspen_ddp.amoebagraph.GraphDatabase, label: String,
                    definitions: Vector[IndexDefinition])(using ExecutionContext): Future[Unit] =
    for
      read <- IndexCatalog.read(client, db.indexCatalog, label)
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
      read <- IndexCatalog.read(client, db.indexCatalog, "Person")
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
      read <- IndexCatalog.read(client, db.indexCatalog, "Person")
      all <- IndexCatalog.readAll(client, db.indexCatalog)
    yield
      read.definitions shouldBe defs
      read.revision.isDefined shouldBe true
      read.maintained shouldBe defs.tail
      read.find("age") shouldBe Some(defs(1))
      read.find("none") shouldBe None
      all shouldBe Vector(read)

  atest("writing no definitions deletes the label's key"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      _ <- write(db, "Person", Vector(definition("name", false, IndexState.Ready, db.removalRegister)))
      _ <- write(db, "Person", Vector())
      read <- IndexCatalog.read(client, db.indexCatalog, "Person")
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
      stale <- IndexCatalog.read(client, db.indexCatalog, "Person")
      _ <- write(db, "Person", Vector(definition("b", false, IndexState.Ready, host)))
      outcome <- client.transact: tx =>
        given Transaction = tx
        IndexCatalog.stageWrite(db.indexCatalog, stale, Vector(definition("c", false, IndexState.Ready, host)))
        Future.unit
      .map(_ => "committed").recover { case _: TransactionAborted => "aborted" }
      _ <- waitForTransactionsToComplete()
      read <- IndexCatalog.read(client, db.indexCatalog, "Person")
    yield
      outcome shouldBe "aborted"
      read.definitions.map(_.propertyKey) shouldBe Vector("b")

  atest("a write of an absent label aborts when the label was created meanwhile"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      host = db.removalRegister
      stale <- IndexCatalog.read(client, db.indexCatalog, "Person")
      _ <- write(db, "Person", Vector(definition("b", false, IndexState.Ready, host)))
      outcome <- client.transact: tx =>
        given Transaction = tx
        IndexCatalog.stageWrite(db.indexCatalog, stale, Vector(definition("c", false, IndexState.Ready, host)))
        Future.unit
      .map(_ => "committed").recover { case _: TransactionAborted => "aborted" }
    yield
      outcome shouldBe "aborted"
