package io.github.aspen_ddp.amoebagraph

import com.google.protobuf.ByteString
import io.github.aspen_ddp.amoebagraph.error.{IndexAlreadyExists, IndexCatalogFull}
import io.github.aspen_ddp.amoebagraph.impl.index.{BuildOutcome, IndexBuild, IndexCatalog, IndexDefinition, IndexKeys, IndexTrees}
import io.github.aspen_ddp.amoebagraph.impl.records.{LabelEntry, PropertySet, RecordCodec, UniqueEntry}
import io.github.aspen_ddp.aspen.client.RegisteredTypeFactory
import io.github.aspen_ddp.aspen.common.metadata.HostId
import io.github.aspen_ddp.aspen.common.network.ExecuteSystemTask
import io.github.aspen_ddp.aspen.common.objects.{Key, KeyValueObjectPointer}
import io.github.aspen_ddp.aspen.compute.ServiceEntry
import io.github.aspen_ddp.aspen.compute.impl.SimpleDurableServiceExecutor
import io.github.aspen_ddp.aspen.compute.systemtask.{SystemTaskExecutorService, SystemTaskRunner}

import scala.concurrent.duration.{Duration, MILLISECONDS}
import scala.concurrent.{ExecutionContext, Future, Promise}

/** Declaring a property index builds it over the label's existing vertices: a system durable task
  * (`IndexBuildTask`), run here by a `SystemTaskRunner` as an Aspen host runs it, or steps run directly. Commits do
  * not maintain indexes yet, so the data does not change during a build
  */
class IndexBuildSuite extends GraphTestSuite:

  /** The system task service runs the build tasks */
  override def userTypeFactories: List[RegisteredTypeFactory] =
    SystemTaskExecutorService :: GraphDatabase.typeFactories

  /** Small enough that a vertex with a few KiB of properties keeps them in a property tree */
  private def smallLimits(c: DatabaseConfig): DatabaseConfig =
    c.copy(vertexEmbeddedPropertiesLimit = 2 * 1024, propertyTreeNodeSize = 4 * 1024, embeddedValueLimit = 512,
      propertyKeyLimit = 256)

  private def id(s: String): GraphId = GraphId(ByteString.copyFromUtf8(s))
  private def bytes(s: String): ByteString = ByteString.copyFromUtf8(s)
  private def filled(size: Int, b: Int): ByteString = ByteString.copyFrom(Array.fill[Byte](size)(b.toByte))

  /** Commits `ops` in transactions of at most 50 each */
  private def commitAll(db: GraphDatabase, ops: Vector[GraphTransaction => Unit])
                       (using ExecutionContext): Future[Unit] =
    ops.grouped(50).foldLeft(Future.unit): (done, group) =>
      done.flatMap: _ =>
        val tx = db.newTransaction()
        group.foreach(_(tx))
        tx.commit()
    .flatMap(_ => waitForTransactionsToComplete())

  private def definition(db: GraphDatabase, label: String, key: String)
                        (using ExecutionContext): Future[IndexDefinition] =
    IndexCatalog.read(client, db.indexCatalog, label).map(_.find(key).getOrElse(fail(s"no index on $label.$key")))

  /** Every entry of the index tree hosted at `host` */
  private def treeEntries(host: KeyValueObjectPointer)(using ExecutionContext): Future[Map[Key, Array[Byte]]] =
    IndexTrees.tree(client, host).flatMap(_.foldLeft(Map.empty[Key, Array[Byte]])((acc, node) =>
      acc ++ node.map((k, vs) => k -> vs.value.bytes)))

  /** The label entry the vertex's label tree holds for it: its pointer and creating token */
  private def labelEntry(db: GraphDatabase, v: GraphId)(using ExecutionContext): Future[LabelEntry] =
    db.reads.vertex(v).map: o =>
      val rv = o.getOrElse(fail(s"no vertex $v"))
      LabelEntry(rv.pointer, rv.record.token)

  // ---- Running system tasks, as DurableRemovalSuite does ----

  private def newExecutor(): SimpleDurableServiceExecutor =
    new SimpleDurableServiceExecutor(client, HostId.BootstrapHostId, client.backgroundTaskManager,
      leaseDuration = Duration(2000, MILLISECONDS), renewalInterval = Duration(200, MILLISECONDS),
      minScanInterval = Duration(40, MILLISECONDS), maxScanInterval = Duration(80, MILLISECONDS),
      claimDelayPerService = Duration(0, MILLISECONDS))

  private def serviceStatePtr(exec: SimpleDurableServiceExecutor)
                             (using ExecutionContext): Future[KeyValueObjectPointer] =
    exec.servicesTkvl.get(Key(SystemTaskExecutorService.ServiceUUID))
      .map(vs => ServiceEntry.decode(vs.get.value.bytes).statePointer)

  private def sleep(d: Duration): Future[Unit] =
    val p = Promise[Unit]()
    client.backgroundTaskManager.schedule(d)(p.success(()))
    p.future

  /** Runs `f` with the system task service running and a runner executing what it dispatches */
  private def withTaskRunner[T](f: SystemTaskRunner => Future[T])(using ExecutionContext): Future[T] =
    SystemTaskExecutorService.reconcilePeriod = Duration(100, MILLISECONDS)
    SystemTaskExecutorService.monitorPeriod = Duration(100, MILLISECONDS)
    SystemTaskExecutorService.firstCheckDelay = Duration(200, MILLISECONDS)
    SystemTaskExecutorService.stallTimeout = Duration(1000, MILLISECONDS)
    val exec = newExecutor()
    val result = serviceStatePtr(exec).flatMap: statePtr =>
      val runner = new SystemTaskRunner(client, statePtr, HostId.BootstrapHostId)
      f(runner).andThen(_ => runner.shutdown())
    result.andThen: _ =>
      exec.shutdown()
      SystemTaskExecutorService.reconcilePeriod = SystemTaskExecutorService.DefaultReconcilePeriod
      SystemTaskExecutorService.monitorPeriod = SystemTaskExecutorService.DefaultMonitorPeriod
      SystemTaskExecutorService.firstCheckDelay = SystemTaskExecutorService.DefaultFirstCheckDelay
      SystemTaskExecutorService.stallTimeout = SystemTaskExecutorService.DefaultStallTimeout

  /** Polls `listIndexes`, handing the runner the tasks the service dispatches, until the index of (label, key) has a
    * state `matches` holds for, for at most 30 s. Yields the index as then listed
    */
  private def awaitState(db: GraphDatabase, label: String, key: String, runner: SystemTaskRunner)
                        (matches: IndexState => Boolean)(using ExecutionContext): Future[PropertyIndex] =
    val deadline = System.nanoTime() + Duration(30, "s").toNanos
    def loop(): Future[PropertyIndex] =
      net.takeCapturedHostMessages().foreach:
        case m: ExecuteSystemTask => runner.receive(m)
        case _ => ()
      db.listIndexes().flatMap: all =>
        val found = all.find(i => i.label == label && i.key == key)
        found match
          case Some(i) if matches(i.state) => Future.successful(i)
          case _ if System.nanoTime() > deadline =>
            Future.failed(AssertionError(s"the index on $label.$key is still $found"))
          case _ => sleep(Duration(50, MILLISECONDS)).flatMap(_ => loop())
    loop()

  private def awaitState(db: GraphDatabase, label: String, key: String, state: IndexState, runner: SystemTaskRunner)
                        (using ExecutionContext): Future[PropertyIndex] =
    awaitState(db, label, key, runner)(_ == state)

  /** Runs build steps of the index directly until one is `Finished`, yielding how many ran */
  private def runSteps(db: GraphDatabase, label: String, key: String, batch: Int)
                      (using ExecutionContext): Future[Int] =
    definition(db, label, key).flatMap: d =>
      def loop(n: Int): Future[Int] =
        IndexBuild.step(db, label, key, d.uuid, batch).flatMap:
          case BuildOutcome.Finished => Future.successful(n + 1)
          case BuildOutcome.Continue => loop(n + 1)
      loop(0)

  // ---- Tests ----

  atest("declaring an index on existing vertices builds it to Ready, one entry per vertex with the key"):
    given ExecutionContext = executionContext
    val people = (0 until 250).toVector
    def email(i: Int) = bytes(s"person-$i@example.com")
    // Every tenth person with an email keeps its properties in a property tree
    val ops = people.map[GraphTransaction => Unit]: i =>
      tx =>
        tx.addVertex(id(s"p$i"), "person")
        if i < 200 then tx.setVertexProperty(id(s"p$i"), "email", email(i))
        if i < 200 && i % 10 == 0 then
          (0 until 6).foreach(n => tx.setVertexProperty(id(s"p$i"), s"bio$n", filled(400, i)))
    val city: GraphTransaction => Unit = tx =>
      tx.addVertex(id("c"), "city")
      tx.setVertexProperty(id("c"), "email", bytes("mayor@example.com"))
    for
      db <- newDatabase(config = smallLimits)
      _ <- commitAll(db, ops :+ city)
      inTree <- db.reads.vertex(id("p0"))
      _ <- db.declareIndex("person", "email")
      ready <- withTaskRunner(awaitState(db, "person", "email", IndexState.Ready, _))
      d <- definition(db, "person", "email")
      entries <- treeEntries(d.host)
      expected <- Future.sequence((0 until 200).map(i =>
        labelEntry(db, id(s"p$i")).map(e => IndexKeys.entryKey(email(i), id(s"p$i")) -> e)))
    yield
      inTree.get.record.properties shouldBe a[PropertySet.Tree]
      ready.indexed shouldBe None
      entries.keySet shouldBe expected.map(_._1).toSet
      entries.map((k, v) => k -> RecordCodec.decodeLabelEntry(v)) shouldBe expected.toMap

  atest("an index declared on a label with no vertices is Ready at once"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      _ <- db.declareIndex("ghost", "name")
      before <- db.listIndexes()
      steps <- runSteps(db, "ghost", "name", 100)
      after <- db.listIndexes()
    yield
      before shouldBe Vector(PropertyIndex("ghost", "name", false, IndexState.Building, Some(0)))
      steps shouldBe 1
      after shouldBe Vector(PropertyIndex("ghost", "name", false, IndexState.Ready, None))

  atest("a unique index over distinct values builds to Ready"):
    given ExecutionContext = executionContext
    val ops = (0 until 30).toVector.map[GraphTransaction => Unit]: i =>
      tx =>
        tx.addVertex(id(s"u$i"), "user")
        tx.setVertexProperty(id(s"u$i"), "login", bytes(s"login$i"))
    for
      db <- newDatabase()
      _ <- commitAll(db, ops)
      _ <- db.declareIndex("user", "login", unique = true)
      _ <- withTaskRunner(awaitState(db, "user", "login", IndexState.Ready, _))
      d <- definition(db, "user", "login")
      entries <- treeEntries(d.host)
      expected <- Future.sequence((0 until 30).map(i =>
        labelEntry(db, id(s"u$i")).map(e => IndexKeys.uniqueKey(bytes(s"login$i")) -> UniqueEntry(id(s"u$i"),
          e.pointer, e.token))))
    yield
      d.unique shouldBe true
      entries.map((k, v) => k -> RecordCodec.decodeUniqueEntry(v)) shouldBe expected.toMap

  atest("a unique index over a duplicated value fails the index"):
    given ExecutionContext = executionContext
    val ops = (0 until 10).toVector.map[GraphTransaction => Unit]: i =>
      tx =>
        tx.addVertex(id(s"u$i"), "user")
        tx.setVertexProperty(id(s"u$i"), "login", bytes(if i == 7 then "login2" else s"login$i"))
    for
      db <- newDatabase()
      _ <- commitAll(db, ops)
      _ <- db.declareIndex("user", "login", unique = true)
      failed <- withTaskRunner(awaitState(db, "user", "login", _)(_.isInstanceOf[IndexState.Failed]))
    yield
      failed.state.asInstanceOf[IndexState.Failed].reason should include("duplicate")

  atest("a duplicated value in a later batch of a unique index fails the index"):
    given ExecutionContext = executionContext
    val ops = (0 until 10).toVector.map[GraphTransaction => Unit]: i =>
      tx =>
        tx.addVertex(id(s"u$i"), "user")
        tx.setVertexProperty(id(s"u$i"), "login", bytes(if i == 7 then "login2" else s"login$i"))
    for
      db <- newDatabase()
      _ <- commitAll(db, ops)
      _ <- db.declareIndex("user", "login", unique = true)
      // One vertex a step: u7's value is found in the tree, written by u2's step
      _ <- runSteps(db, "user", "login", 1)
      listed <- db.listIndexes()
    yield
      listed.head.state.asInstanceOf[IndexState.Failed].reason should include("duplicate")

  atest("an existing value over indexedValueLimit fails the index"):
    given ExecutionContext = executionContext
    val ops = (0 until 5).toVector.map[GraphTransaction => Unit]: i =>
      tx =>
        tx.addVertex(id(s"d$i"), "doc")
        tx.setVertexProperty(id(s"d$i"), "body", if i == 3 then filled(300, 1) else bytes(s"body$i"))
    for
      db <- newDatabase()
      _ <- commitAll(db, ops)
      _ <- db.declareIndex("doc", "body")
      failed <- withTaskRunner(awaitState(db, "doc", "body", _)(_.isInstanceOf[IndexState.Failed]))
    yield
      failed.state.asInstanceOf[IndexState.Failed].reason should include("300")

  atest("an existing value held as a large value fails the index"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase(config = smallLimits)
      _ <- commitAll(db, Vector(tx =>
        tx.addVertex(id("d"), "doc")
        tx.setVertexProperty(id("d"), "body", filled(600, 2))))
      _ <- db.declareIndex("doc", "body")
      _ <- runSteps(db, "doc", "body", 100)
      listed <- db.listIndexes()
    yield
      listed.head.state.asInstanceOf[IndexState.Failed].reason should include("600")

  atest("declaring an index twice fails IndexAlreadyExists"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      _ <- db.declareIndex("person", "email")
      second <- db.declareIndex("person", "email", unique = true).failed
      listed <- db.listIndexes()
    yield
      second shouldBe an[IndexAlreadyExists]
      listed.map(i => (i.label, i.key, i.unique)) shouldBe Vector(("person", "email", false))

  atest("the 65th index of a label fails IndexCatalogFull"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      _ <- (0 until 64).foldLeft(Future.unit)((done, i) => done.flatMap(_ => db.declareIndex("many", f"k$i%02d")))
      full <- db.declareIndex("many", "k64").failed
      other <- db.declareIndex("other", "k")
      listed <- db.listIndexes()
    yield
      full shouldBe an[IndexCatalogFull]
      listed.count(_.label == "many") shouldBe 64
      listed.map(_.label).distinct shouldBe Vector("many", "other")
      listed.filter(_.label == "many").map(_.key) shouldBe (0 until 64).map(i => f"k$i%02d")

  atest("listIndexes shows Building with progress, then Ready"):
    given ExecutionContext = executionContext
    val ops = (0 until 50).toVector.map[GraphTransaction => Unit]: i =>
      tx =>
        tx.addVertex(id(f"v$i%02d"), "item")
        tx.setVertexProperty(id(f"v$i%02d"), "sku", bytes(s"sku$i"))
    def step(db: GraphDatabase, uuid: java.util.UUID) = IndexBuild.step(db, "item", "sku", uuid, 10)
    for
      db <- newDatabase()
      _ <- commitAll(db, ops)
      _ <- db.declareIndex("item", "sku")
      d <- definition(db, "item", "sku")
      // The enrolled task is never run here: no runner takes what the service dispatches
      start <- step(db, d.uuid)
      first <- step(db, d.uuid)
      second <- step(db, d.uuid)
      midway <- db.listIndexes()
      steps <- runSteps(db, "item", "sku", 10)
      done <- db.listIndexes()
      entries <- treeEntries(d.host)
    yield
      Vector(start, first, second) shouldBe Vector.fill(3)(BuildOutcome.Continue)
      midway shouldBe Vector(PropertyIndex("item", "sku", false, IndexState.Building, Some(20)))
      // Three batches of ten, then the walk's end
      steps shouldBe 4
      done shouldBe Vector(PropertyIndex("item", "sku", false, IndexState.Ready, None))
      entries.size shouldBe 50
