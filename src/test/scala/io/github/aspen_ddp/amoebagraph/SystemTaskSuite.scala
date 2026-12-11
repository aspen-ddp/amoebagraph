package io.github.aspen_ddp.amoebagraph

import io.github.aspen_ddp.amoebagraph.impl.index.{IndexCatalog, IndexDefinition, IndexKeys, IndexTrees}
import io.github.aspen_ddp.amoebagraph.impl.records.{EdgeIndexEntry, LabelEntry, RecordCodec, UniqueEntry}
import io.github.aspen_ddp.aspen.client.RegisteredTypeFactory
import io.github.aspen_ddp.aspen.common.metadata.HostId
import io.github.aspen_ddp.aspen.common.network.ExecuteSystemTask
import io.github.aspen_ddp.aspen.common.objects.{Key, KeyValueObjectPointer}
import io.github.aspen_ddp.aspen.compute.ServiceEntry
import io.github.aspen_ddp.aspen.compute.impl.SimpleDurableServiceExecutor
import io.github.aspen_ddp.aspen.compute.systemtask.{SystemTaskExecutorService, SystemTaskRunner}

import scala.concurrent.duration.{Duration, MILLISECONDS}
import scala.concurrent.{ExecutionContext, Future, Promise}

/** A `GraphTestSuite` whose tests run AmoebaGraph's system durable tasks (`VertexCleanupTask`, `IndexBuildTask`) as
  * Aspen's SystemTaskExecutorServiceSuite does: the system task service runs, and a `SystemTaskRunner` executes what
  * it dispatches, as an Aspen host would, once a test hands it the dispatches (`deliverTasks`)
  */
abstract class SystemTaskSuite extends GraphTestSuite:

  /** The system task service runs the tasks */
  override def userTypeFactories: List[RegisteredTypeFactory] =
    SystemTaskExecutorService :: GraphDatabase.typeFactories

  protected def newExecutor(): SimpleDurableServiceExecutor =
    new SimpleDurableServiceExecutor(client, HostId.BootstrapHostId, client.backgroundTaskManager,
      leaseDuration = Duration(2000, MILLISECONDS), renewalInterval = Duration(200, MILLISECONDS),
      minScanInterval = Duration(40, MILLISECONDS), maxScanInterval = Duration(80, MILLISECONDS),
      claimDelayPerService = Duration(0, MILLISECONDS))

  /** The state object of the system task service, which holds the enrolled tasks */
  protected def serviceStatePtr(exec: SimpleDurableServiceExecutor)
                               (using ExecutionContext): Future[KeyValueObjectPointer] =
    exec.servicesTkvl.get(Key(SystemTaskExecutorService.ServiceUUID))
      .map(vs => ServiceEntry.decode(vs.get.value.bytes).statePointer)

  protected def sleep(d: Duration): Future[Unit] =
    val p = Promise[Unit]()
    client.backgroundTaskManager.schedule(d)(p.success(()))
    p.future

  /** Runs `f` with the system task service running and a runner executing what it dispatches. The service's periods
    * are global and suites run in parallel: they are fast while any runner runs (`SystemTaskSuite.fastPeriods`)
    */
  protected def withTaskRunner[T](f: SystemTaskRunner => Future[T])(using ExecutionContext): Future[T] =
    SystemTaskSuite.fastPeriods(true)
    val exec = newExecutor()
    val result = serviceStatePtr(exec).flatMap: statePtr =>
      val runner = new SystemTaskRunner(client, statePtr, HostId.BootstrapHostId)
      f(runner).andThen(_ => runner.shutdown())
    result.andThen: _ =>
      exec.shutdown()
      SystemTaskSuite.fastPeriods(false)

  /** Hands the runner the tasks the service has dispatched since the last call */
  protected def deliverTasks(runner: SystemTaskRunner): Unit =
    net.takeCapturedHostMessages().foreach:
      case m: ExecuteSystemTask => runner.receive(m)
      case _ => ()

  /** Polls `listIndexes`, handing the runner the tasks the service dispatches, until the index of (label, key) of
    * `element`s has a state `matches` holds for, for at most 120 s. Yields the index as then listed
    */
  protected def awaitState(db: GraphDatabase, label: String, key: String, runner: SystemTaskRunner,
                           element: IndexedElement = IndexedElement.Vertex)
                          (matches: IndexState => Boolean)(using ExecutionContext): Future[PropertyIndex] =
    val deadline = System.nanoTime() + Duration(120, "s").toNanos
    def loop(): Future[PropertyIndex] =
      deliverTasks(runner)
      db.listIndexes().flatMap: all =>
        val found = all.find(i => i.element == element && i.label == label && i.key == key)
        found match
          case Some(i) if matches(i.state) => Future.successful(i)
          case _ if System.nanoTime() > deadline =>
            Future.failed(AssertionError(s"the index on $label.$key is still $found"))
          case _ => sleep(Duration(50, MILLISECONDS)).flatMap(_ => loop())
    loop()

  protected def awaitState(db: GraphDatabase, label: String, key: String, state: IndexState, runner: SystemTaskRunner)
                        (using ExecutionContext): Future[PropertyIndex] =
    awaitState(db, label, key, runner)(_ == state)

  protected def awaitState(db: GraphDatabase, label: String, key: String, state: IndexState, runner: SystemTaskRunner,
                           element: IndexedElement)(using ExecutionContext): Future[PropertyIndex] =
    awaitState(db, label, key, runner, element)(_ == state)

  /** The definition of the index on (label, key) of `element`s, as the catalog holds it */
  protected def definition(db: GraphDatabase, label: String, key: String,
                           element: IndexedElement = IndexedElement.Vertex)
                          (using ExecutionContext): Future[IndexDefinition] =
    IndexCatalog.read(client, db.indexCatalog, element, label)
      .map(_.find(key).getOrElse(fail(s"no $element index on $label.$key")))

  /** Every entry of the index tree hosted at `host` */
  protected def treeEntries(host: KeyValueObjectPointer)(using ExecutionContext): Future[Map[Key, Array[Byte]]] =
    IndexTrees.tree(client, host).flatMap(_.foldLeft(Map.empty[Key, Array[Byte]])((acc, node) =>
      acc ++ node.map((k, vs) => k -> vs.value.bytes)))

  /** The label entry the vertex's label tree holds for it: its pointer and creating token */
  protected def labelEntry(db: GraphDatabase, v: GraphId)(using ExecutionContext): Future[LabelEntry] =
    db.reads.vertex(v).map: o =>
      val rv = o.getOrElse(fail(s"no vertex $v"))
      LabelEntry(rv.pointer, rv.record.token)

  /** The entries the index on (label, key) should hold, each as a unique entry holds it (the vertex's id, pointer and
    * creating token): one for each vertex of the label holding the key, found by walking the label's vertices and
    * reading each one's value
    */
  protected def scanned(db: GraphDatabase, label: String, key: String)
                       (using ExecutionContext): Future[Map[Key, UniqueEntry]] =
    val ids = java.util.concurrent.ConcurrentLinkedQueue[GraphId]()
    for
      d <- definition(db, label, key)
      _ <- db.foreachVertexWithLabel(label)(v => Future.successful(ids.add(v.id)))
      found <- Future.sequence(ids.toArray(Array.empty[GraphId]).toVector.map: v =>
        db.vertexProperty(v, key).flatMap:
          case Some(value) =>
            val k = if d.unique then IndexKeys.uniqueKey(value) else IndexKeys.entryKey(value, v)
            labelEntry(db, v).map(e => Some(k -> UniqueEntry(v, e.pointer, e.token)))
          case None => Future.successful(None))
    yield
      found.flatten.toMap

  /** The entries of the index on (label, key) of `element`s, decoded, each as a unique entry holds it: a non-unique
    * vertex entry's id is its key's; an edge entry's pointer is its outgoing vertex's
    */
  protected def indexEntries(db: GraphDatabase, label: String, key: String,
                             element: IndexedElement = IndexedElement.Vertex)
                            (using ExecutionContext): Future[Map[Key, UniqueEntry]] =
    definition(db, label, key, element).flatMap: d =>
      treeEntries(d.host).map(_.map: (k, v) =>
        if element == IndexedElement.Edge then
          val e = RecordCodec.decodeEdgeIndexEntry(v)
          k -> UniqueEntry(e.id, e.out, e.token)
        else if d.unique then k -> RecordCodec.decodeUniqueEntry(v)
        else
          val e = RecordCodec.decodeLabelEntry(v)
          k -> UniqueEntry(IndexKeys.idOf(k), e.pointer, e.token))

  /** Asserts that the index on (label, key) of `element`s is Ready and exact: it holds the entries a scan of the label
    * finds
    */
  protected def assertExact(db: GraphDatabase, label: String, key: String,
                            element: IndexedElement = IndexedElement.Vertex)(using ExecutionContext): Future[Unit] =
    if element == IndexedElement.Edge then
      assertExactEdges(db, label, key)
    else
      for
        listed <- db.listIndexes()
        found <- indexEntries(db, label, key)
        expected <- scanned(db, label, key)
      yield
        listed.filter(i => i.element == element && i.label == label && i.key == key).map(_.state) shouldBe
          Vector(IndexState.Ready)
        found shouldBe expected

  /** The entries of the edge index on (label, key), decoded */
  protected def edgeIndexEntries(db: GraphDatabase, label: String, key: String)
                                (using ExecutionContext): Future[Map[Key, EdgeIndexEntry]] =
    definition(db, label, key, IndexedElement.Edge).flatMap: d =>
      treeEntries(d.host).map(_.map((k, v) => k -> RecordCodec.decodeEdgeIndexEntry(v)))

  /** The entries the edge index on (label, key) should hold: one for each edge of the label holding the key, found by
    * walking the label's edges (dangling ones are not walked) and reading each one's value
    */
  protected def scannedEdges(db: GraphDatabase, label: String, key: String)
                            (using ExecutionContext): Future[Map[Key, EdgeIndexEntry]] =
    val edges = java.util.concurrent.ConcurrentLinkedQueue[impl.ReadEdge]()
    for
      d <- definition(db, label, key, IndexedElement.Edge)
      _ <- db.walks.edgesWithLabel(label)(e => Future.successful(edges.add(e)))
      found <- Future.sequence(edges.toArray(Array.empty[impl.ReadEdge]).toVector.map: re =>
        db.edgeProperty(re.copy.edgeId, key).map(_.map: value =>
          val id = re.copy.edgeId
          val k = if d.unique then IndexKeys.uniqueKey(value) else IndexKeys.entryKey(value, id)
          k -> EdgeIndexEntry(id, re.outVertex.record.id, re.outVertex.pointer, re.copy.otherId, re.copy.other,
            re.copy.token)))
    yield
      found.flatten.toMap

  /** Asserts that the edge index on (label, key) is Ready and exact: it holds the entries a scan of the label's edges
    * finds, dangling edges excluded
    */
  protected def assertExactEdges(db: GraphDatabase, label: String, key: String)
                                (using ExecutionContext): Future[Unit] =
    for
      listed <- db.listIndexes()
      found <- edgeIndexEntries(db, label, key)
      expected <- scannedEdges(db, label, key)
    yield
      listed.filter(i => i.element == IndexedElement.Edge && i.label == label && i.key == key).map(_.state) shouldBe
        Vector(IndexState.Ready)
      found shouldBe expected

object SystemTaskSuite:
  private var runners = 0

  /** Counts a runner starting (`on`) or ending. The first to start sets the system task service's global periods fast;
    * the last to end restores the defaults. Without the count, a runner ending in one suite would slow every runner
    * still running in the suites running beside it, the defaults being far longer than the tests wait
    */
  def fastPeriods(on: Boolean): Unit = synchronized:
    runners += (if on then 1 else -1)
    if on && runners == 1 then
      SystemTaskExecutorService.reconcilePeriod = Duration(100, MILLISECONDS)
      SystemTaskExecutorService.monitorPeriod = Duration(100, MILLISECONDS)
      SystemTaskExecutorService.firstCheckDelay = Duration(200, MILLISECONDS)
      SystemTaskExecutorService.stallTimeout = Duration(1000, MILLISECONDS)
    else if !on && runners == 0 then
      SystemTaskExecutorService.reconcilePeriod = SystemTaskExecutorService.DefaultReconcilePeriod
      SystemTaskExecutorService.monitorPeriod = SystemTaskExecutorService.DefaultMonitorPeriod
      SystemTaskExecutorService.firstCheckDelay = SystemTaskExecutorService.DefaultFirstCheckDelay
      SystemTaskExecutorService.stallTimeout = SystemTaskExecutorService.DefaultStallTimeout
