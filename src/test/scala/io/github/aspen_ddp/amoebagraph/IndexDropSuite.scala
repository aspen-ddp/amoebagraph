package io.github.aspen_ddp.amoebagraph

import com.google.protobuf.ByteString
import io.github.aspen_ddp.amoebagraph.error.IndexNotFound
import io.github.aspen_ddp.amoebagraph.impl.index.{BuildOutcome, IndexCatalog, IndexDefinition, IndexDrop, IndexDropTask, IndexTrees}
import io.github.aspen_ddp.aspen.client.InvalidObject
import io.github.aspen_ddp.aspen.common.objects.KeyValueObjectPointer
import io.github.aspen_ddp.aspen.compute.systemtask.SystemTaskRunner

import scala.concurrent.duration.{Duration, MILLISECONDS}
import scala.concurrent.{ExecutionContext, Future}

/** Dropping a property index removes its definition at once, and a system durable task (`IndexDropTask`), run here by
  * a `SystemTaskRunner` as an Aspen host runs it, deletes its tree and host
  */
class IndexDropSuite extends SystemTaskSuite:

  private def id(s: String): GraphId = GraphId(ByteString.copyFromUtf8(s))

  private def definition(db: GraphDatabase, label: String, key: String)
                        (using ExecutionContext): Future[IndexDefinition] =
    IndexCatalog.read(client, db.indexCatalog, label).map(_.find(key).getOrElse(fail(s"no index on $label.$key")))

  private def addPeople(db: GraphDatabase, count: Int)(using ExecutionContext): Future[Unit] =
    (0 until count).toVector.grouped(50).foldLeft(Future.unit): (done, group) =>
      done.flatMap: _ =>
        val tx = db.newTransaction()
        group.foreach: i =>
          tx.addVertex(id(s"p$i"), "person")
          tx.setVertexProperty(id(s"p$i"), "email", ByteString.copyFromUtf8(s"person-$i@example.com"))
        tx.commit()
    .flatMap(_ => waitForTransactionsToComplete())

  /** Whether reading the object proves it deleted */
  private def deleted(host: KeyValueObjectPointer)(using ExecutionContext): Future[Boolean] =
    client.read(host).map(_ => false).recover { case e: InvalidObject => e.provesDeletion }

  /** Hands the runner the dispatched tasks until the host is deleted, for at most 30 s */
  private def awaitDeleted(host: KeyValueObjectPointer, runner: SystemTaskRunner)
                          (using ExecutionContext): Future[Unit] =
    val deadline = System.nanoTime() + Duration(30, "s").toNanos
    def loop(): Future[Unit] =
      deliverTasks(runner)
      deleted(host).flatMap:
        case true => Future.unit
        case false if System.nanoTime() > deadline => Future.failed(AssertionError(s"the host ${host.id} is there"))
        case false => sleep(Duration(50, MILLISECONDS)).flatMap(_ => loop())
    loop()

  private def awaitReady(db: GraphDatabase, runner: SystemTaskRunner)(using ExecutionContext): Future[Unit] =
    val deadline = System.nanoTime() + Duration(30, "s").toNanos
    def loop(): Future[Unit] =
      deliverTasks(runner)
      db.listIndexes().flatMap: all =>
        if all.exists(_.state == IndexState.Ready) then Future.unit
        else if System.nanoTime() > deadline then Future.failed(AssertionError("never Ready"))
        else sleep(Duration(50, MILLISECONDS)).flatMap(_ => loop())
    loop()

  atest("dropping a Ready index removes its definition and deletes its tree and host"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      _ <- addPeople(db, 60)
      _ <- db.declareIndex("person", "email")
      d <- withTaskRunner: runner =>
        for
          _ <- awaitReady(db, runner)
          d <- definition(db, "person", "email")
          _ <- db.dropIndex("person", "email")
          listed <- db.listIndexes()
          _ = listed shouldBe Vector.empty
          _ <- awaitDeleted(d.host, runner)
        yield d
      gone <- deleted(d.host)
    yield
      gone shouldBe true

  atest("dropping a Building index stops its build"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      _ <- addPeople(db, 500)
      _ <- db.declareIndex("person", "email")
      d <- definition(db, "person", "email")
      _ <- withTaskRunner: runner =>
        for
          _ <- db.dropIndex("person", "email")
          _ <- awaitDeleted(d.host, runner)
          // Neither the build nor the drop brings anything back
          _ <- sleep(Duration(2000, MILLISECONDS))
          _ = deliverTasks(runner)
          listed <- db.listIndexes()
          still <- deleted(d.host)
        yield
          listed shouldBe Vector.empty
          still shouldBe true
    yield succeed

  atest("dropping an index that does not exist fails IndexNotFound"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      _ <- db.declareIndex("person", "email")
      first <- db.dropIndex("person", "name").failed
      second <- db.dropIndex("ghost", "email").failed
    yield
      first shouldBe a[IndexNotFound]
      second shouldBe a[IndexNotFound]

  atest("an index declared again after a drop builds afresh"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      _ <- addPeople(db, 60)
      _ <- db.declareIndex("person", "email")
      first <- definition(db, "person", "email")
      again <- withTaskRunner: runner =>
        for
          _ <- awaitReady(db, runner)
          _ <- db.dropIndex("person", "email")
          _ <- awaitDeleted(first.host, runner)
          _ <- db.declareIndex("person", "email")
          _ <- awaitReady(db, runner)
          again <- definition(db, "person", "email")
          entries <- IndexTrees.tree(client, again.host).flatMap(_.foldLeft(0)((n, node) => n + node.size))
          listed <- db.listIndexes()
        yield (again, entries, listed)
    yield
      again._1.uuid should not be first.uuid
      again._2 shouldBe 60
      again._3 shouldBe Vector(PropertyIndex("person", "email", false, IndexState.Ready, None))

  atest("steps of a few nodes delete the whole tree, the host last"):
    given ExecutionContext = executionContext
    for
      // Small nodes, so that the tree has several tiers
      db <- newDatabase(config = _.copy(propertyKeyLimit = 64, indexedValueLimit = 64, indexTreeNodeSize = 4 * 1024))
      _ <- addPeople(db, 300)
      _ <- db.declareIndex("person", "email")
      d <- definition(db, "person", "email")
      _ <- withTaskRunner(awaitReady(db, _))
      _ <- db.dropIndex("person", "email")
      steps <- stepsToFinish(db, d.host, 1)
      gone <- deleted(d.host)
    yield
      steps should be > 5
      gone shouldBe true

  private def stepsToFinish(db: GraphDatabase, host: KeyValueObjectPointer, batch: Int)
                           (using ExecutionContext): Future[Int] =
    def loop(n: Int): Future[Int] =
      IndexDrop.step(db, host, batch).flatMap:
        case BuildOutcome.Finished => Future.successful(n + 1)
        case BuildOutcome.Continue => loop(n + 1)
    loop(0)
