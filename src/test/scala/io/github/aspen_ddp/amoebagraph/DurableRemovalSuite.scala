package io.github.aspen_ddp.amoebagraph

import com.google.protobuf.ByteString
import io.github.aspen_ddp.amoebagraph.error.TooManyRemovalsInProgress
import io.github.aspen_ddp.amoebagraph.impl.{IndexKind, Limits, ObjectReads, RemovalRegister}
import io.github.aspen_ddp.amoebagraph.impl.commit.{AttemptOutcome, CommitAttempt, Operation}
import io.github.aspen_ddp.amoebagraph.impl.records.{EdgeCopy, EdgeSet, IndexEntry}
import io.github.aspen_ddp.amoebagraph.impl.removal.VertexCleanupTask
import io.github.aspen_ddp.aspen.client.RegisteredTypeFactory
import io.github.aspen_ddp.aspen.common.metadata.HostId
import io.github.aspen_ddp.aspen.common.network.ExecuteSystemTask
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, Key, KeyValueObjectPointer, ObjectPointer}
import io.github.aspen_ddp.aspen.compute.ServiceEntry
import io.github.aspen_ddp.aspen.compute.impl.SimpleDurableServiceExecutor
import io.github.aspen_ddp.aspen.compute.systemtask.{SystemTaskExecutorService, SystemTaskRunner, SystemTaskServiceState}
import org.scalatest.Assertion

import java.util.UUID
import scala.concurrent.duration.{Duration, MILLISECONDS}
import scala.concurrent.{ExecutionContext, Future, Promise}

/** A vertex removal over the object limit or the byte budget commits durably: the vertex is gone at once, its edges
  * hidden by the removal register, and a system durable task (`VertexCleanupTask`), run here by a
  * `SystemTaskRunner` as an Aspen host runs it, removes them. The limits are those of `RemovalSuite`.
  */
class DurableRemovalSuite extends GraphTestSuite:

  import RemovalTestSupport.{beginRemoval, edges}

  private given GraphTestSuite = this

  override def testPoolMaxSliceSize: Option[Int] = Some(8 * 1024)

  /** The system task service runs the cleanup tasks */
  override def userTypeFactories: List[RegisteredTypeFactory] =
    SystemTaskExecutorService :: GraphDatabase.typeFactories

  private def smallLimits(c: DatabaseConfig): DatabaseConfig =
    c.copy(vertexEmbeddedPropertiesLimit = 2 * 1024, edgeEmbeddedPropertiesLimit = 1024,
      propertyTreeNodeSize = 4 * 1024, embeddedValueLimit = 512, propertyKeyLimit = 256,
      indexedValueLimit = 8)

  private def id(s: String): GraphId = GraphId(ByteString.copyFromUtf8(s))
  private def filled(size: Int, b: Int): ByteString = ByteString.copyFrom(Array.fill[Byte](size)(b.toByte))

  private def commit(db: GraphDatabase)(ops: GraphTransaction => Unit)(using ExecutionContext): Future[Unit] =
    val tx = db.newTransaction()
    ops(tx)
    tx.commit().flatMap(_ => waitForTransactionsToComplete())

  private def pointer(db: GraphDatabase, v: GraphId)(using ExecutionContext): Future[DataObjectPointer] =
    db.reads.vertexPointer(v).map(_.getOrElse(fail(s"no vertex $v")))

  private def exists(p: ObjectPointer)(using ExecutionContext): Future[Boolean] =
    client.readMetadataOptional(p).map(_.isDefined)

  /** The copies stored in the object at `p`, out and in, dangling ones included */
  private def storedCopies(db: GraphDatabase, p: DataObjectPointer)(using ExecutionContext): Future[Vector[EdgeCopy]] =
    db.reads.readVertex(p).flatMap(rv => db.reads.edgeCopies(rv.record)).map((out, in) => out ++ in)

  private def indexEntry(db: GraphDatabase, e: GraphId)(using ExecutionContext): Future[Option[IndexEntry]] =
    db.reads.indexEntry(IndexKind.Edge, e).map(_.map(_.entry))

  private val neighbours = Vector("n1", "n2", "n3", "n4")

  /** v with an edge out to each of n1 and n2, and one in from each of n3 and n4 */
  private def graph()(using ExecutionContext): Future[GraphDatabase] =
    for
      db <- newDatabase(config = smallLimits)
      _ <- commit(db): tx =>
        tx.addVertex(id("v"), "person")
        neighbours.foreach(n => tx.addVertex(id(n), "person"))
        tx.addEdge(id("e1"), "knows", id("v"), id("n1"))
        tx.addEdge(id("e2"), "knows", id("v"), id("n2"))
        tx.addEdge(id("e3"), "knows", id("n3"), id("v"))
        tx.addEdge(id("e4"), "knows", id("n4"), id("v"))
    yield
      db

  private val vEdges = Vector("e1", "e2", "e3", "e4")

  // ---- Running system tasks, as Aspen's SystemTaskExecutorServiceSuite does ----

  private def newExecutor(): SimpleDurableServiceExecutor =
    new SimpleDurableServiceExecutor(client, HostId.BootstrapHostId, client.backgroundTaskManager,
      leaseDuration = Duration(2000, MILLISECONDS), renewalInterval = Duration(200, MILLISECONDS),
      minScanInterval = Duration(40, MILLISECONDS), maxScanInterval = Duration(80, MILLISECONDS),
      claimDelayPerService = Duration(0, MILLISECONDS))

  /** The state object of the system task service, which holds the enrolled tasks */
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

  /** Hands the runner the tasks the service dispatches until the removal register is empty */
  private def driveUntilNoRemovals(db: GraphDatabase, runner: SystemTaskRunner, timeout: Duration)
                                  (using ExecutionContext): Future[Unit] =
    val deadline = System.nanoTime() + timeout.toNanos
    def loop(): Future[Unit] =
      net.takeCapturedHostMessages().foreach:
        case m: ExecuteSystemTask => runner.receive(m)
        case _ => ()
      db.reads.removals().flatMap: register =>
        if register.entries.isEmpty then Future.unit
        else if System.nanoTime() > deadline then Future.failed(AssertionError(s"still removing: ${register.entries}"))
        else sleep(Duration(50, MILLISECONDS)).flatMap(_ => loop())
    loop()

  // ---- Tests ----

  atest("a removal over the object limit goes durable and the task finishes it"):
    given ExecutionContext = executionContext
    val token = UUID.randomUUID()
    for
      db <- graph()
      v <- pointer(db, id("v"))
      outcome <- new CommitAttempt(db, Vector(Operation.RemoveVertex(id("v"))), token, false,
        maxObjectsPerRemoval = 5).run()
      _ <- waitForTransactionsToComplete()
      vAfter <- db.getVertex(id("v"))
      neighbourEdges <- Future.sequence(neighbours.flatMap(n =>
        Vector(edges(db, id(n), Direction.Out), edges(db, id(n), Direction.In))))
      register <- db.reads.removals()
      vStays <- exists(v)
      neighbourPointers <- Future.sequence(neighbours.map(n => pointer(db, id(n))))
      _ <- withTaskRunner(runner => driveUntilNoRemovals(db, runner, Duration(20000, MILLISECONDS)))
      _ <- waitForTransactionsToComplete()
      vLeft <- exists(v)
      entries <- Future.sequence(vEdges.map(e => indexEntry(db, id(e))))
      copies <- Future.sequence(neighbourPointers.map(p => storedCopies(db, p)))
    yield
      outcome shouldBe AttemptOutcome.Committed
      vAfter shouldBe None
      all(neighbourEdges) shouldBe empty
      register.entries.values.map(_.vertex.id) shouldBe Iterable(v.id)
      register.entries.values.map(_.token) shouldBe Iterable(token)
      vStays shouldBe true
      vLeft shouldBe false
      all(entries) shouldBe Some(IndexEntry.Removed(token))
      all(copies) shouldBe empty

  atest("a removal over the byte budget goes durable"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase(config = smallLimits)
      budget = Limits.minTransactionBytes(db.limits.objectLimit, db.limits.indexNodeSize)
      // Each neighbour holds about 1.5 KiB of properties, and the inline removal rewrites every one of them
      count = (budget / 1500).toInt + 2
      ns = (1 to count).toVector.map(i => id(s"n$i"))
      _ <- commit(db): tx =>
        tx.addVertex(id("v"), "person")
        ns.zipWithIndex.foreach: (n, i) =>
          tx.addVertex(n, "person", (1 to 3).map(k => s"p$k" -> filled(500, i + k)).toMap)
      _ <- commit(db)(tx => ns.foreach(n => tx.addEdge(id(s"e-${n.bytes.toStringUtf8}"), "knows", id("v"), n)))
      v <- pointer(db, id("v"))
      outcome <- new CommitAttempt(db, Vector(Operation.RemoveVertex(id("v"))), UUID.randomUUID(), false,
        maxTransactionBytes = budget).run()
      _ <- waitForTransactionsToComplete()
      vAfter <- db.getVertex(id("v"))
      register <- db.reads.removals()
      n1In <- edges(db, ns.head, Direction.In)
    yield
      outcome shouldBe AttemptOutcome.Committed
      vAfter shouldBe None
      register.entries.keySet shouldBe Set(v.id)
      n1In shouldBe empty

  atest("an explicitly removed edge of a durable vertex is removed inline"):
    given ExecutionContext = executionContext
    val token = UUID.randomUUID()
    for
      db <- graph()
      v <- pointer(db, id("v"))
      n1 <- pointer(db, id("n1"))
      outcome <- new CommitAttempt(db, Vector(Operation.RemoveEdge(id("e1")), Operation.RemoveVertex(id("v"))), token,
        false, maxObjectsPerRemoval = 1).run()
      _ <- waitForTransactionsToComplete()
      register <- db.reads.removals()
      e1Entry <- indexEntry(db, id("e1"))
      e2Entry <- indexEntry(db, id("e2"))
      vCopies <- storedCopies(db, v)
      n1Copies <- storedCopies(db, n1)
    yield
      outcome shouldBe AttemptOutcome.Committed
      register.entries.keySet shouldBe Set(v.id)
      e1Entry shouldBe Some(IndexEntry.Removed(token))
      e2Entry.flatMap(_.live).map(_.id) shouldBe Some(v.id)
      vCopies.map(_.edgeId).toSet shouldBe Set(id("e2"), id("e3"), id("e4"))
      n1Copies shouldBe empty

  atest("a vertex removed durably with an edge reusing a dangling id keeps the dangling copy for the task"):
    given ExecutionContext = executionContext
    val token = UUID.randomUUID()
    for
      db <- newDatabase(config = smallLimits)
      _ <- commit(db): tx =>
        Seq("a", "v", "b").foreach(x => tx.addVertex(id(x), "person"))
        tx.addEdge(id("e1"), "knows", id("a"), id("v"))
      a <- pointer(db, id("a"))
      _ <- beginRemoval(db, id("v"))
      _ <- commit(db)(_.addEdge(id("e1"), "likes", id("a"), id("b")))
      // a goes durable, losing its copy of the new e1, removed inline (`stageDurableCopies`)
      outcome <- new CommitAttempt(db, Vector(Operation.RemoveEdge(id("e1")), Operation.RemoveVertex(id("a"))), token,
        false, maxObjectsPerRemoval = 1).run()
      _ <- waitForTransactionsToComplete()
      register <- db.reads.removals()
      aCopies <- storedCopies(db, a)
      e1Entry <- indexEntry(db, id("e1"))
    yield
      outcome shouldBe AttemptOutcome.Committed
      register.entries.keySet should contain(a.id)
      aCopies.filter(_.edgeId == id("e1")).map(_.otherId) shouldBe Vector(id("v"))
      e1Entry shouldBe Some(IndexEntry.Removed(token))

  atest("a vertex removed durably and created again in one transaction"):
    given ExecutionContext = executionContext
    val token = UUID.randomUUID()
    for
      db <- graph()
      old <- pointer(db, id("v"))
      outcome <- new CommitAttempt(db, Vector(Operation.RemoveEdge(id("e1")), Operation.RemoveVertex(id("v")),
        Operation.AddVertex(id("v"), "robot", Map())), token, false, maxObjectsPerRemoval = 1).run()
      _ <- waitForTransactionsToComplete()
      vAfter <- db.getVertex(id("v"))
      fresh <- pointer(db, id("v"))
      vOut <- edges(db, id("v"), Direction.Out)
      register <- db.reads.removals()
      oldCopies <- storedCopies(db, old)
      e1Entry <- indexEntry(db, id("e1"))
    yield
      outcome shouldBe AttemptOutcome.Committed
      vAfter shouldBe Some(Vertex(id("v"), "robot"))
      fresh.id should not be old.id
      vOut shouldBe empty
      register.entries.keySet shouldBe Set(old.id)
      oldCopies.map(_.edgeId).toSet shouldBe Set(id("e2"), id("e3"), id("e4"))
      e1Entry shouldBe Some(IndexEntry.Removed(token))

  atest("a full register fails TooManyRemovalsInProgress"):
    given ExecutionContext = executionContext
    for
      db <- graph()
      v <- pointer(db, id("v"))
      capacity = RemovalRegister.entrySize(v)
      first <- new CommitAttempt(db, Vector(Operation.RemoveVertex(id("n1"))), UUID.randomUUID(), false,
        maxObjectsPerRemoval = 1, removalCapacity = capacity).run()
      _ <- waitForTransactionsToComplete()
      second <- new CommitAttempt(db, Vector(Operation.RemoveVertex(id("v"))), UUID.randomUUID(), false,
        maxObjectsPerRemoval = 1, removalCapacity = capacity).run().failed
      _ <- waitForTransactionsToComplete()
      vAfter <- db.getVertex(id("v"))
      register <- db.reads.removals()
    yield
      first shouldBe AttemptOutcome.Committed
      second shouldBe a[TooManyRemovalsInProgress]
      second.asInstanceOf[TooManyRemovalsInProgress].limit shouldBe capacity
      vAfter shouldBe Some(Vertex(id("v"), "person"))
      register.entries.size shouldBe 1

  atest("enrolment needs the type"):
    given ExecutionContext = executionContext
    // A client without VertexCleanupTask among its types: Aspen refuses to enrol a task of a type it cannot resolve
    val unregistered = UUID.randomUUID()
    for
      db <- graph()
      err <- new CommitAttempt(db, Vector(Operation.RemoveVertex(id("v"))), UUID.randomUUID(), false,
        maxObjectsPerRemoval = 1,
        enrolTask = Some((tx, _, state, taskId) =>
          db.client.prepareSystemDurableTask(unregistered, state, pinned = false, taskId = Some(taskId))(using tx)))
        .run().failed
      _ <- waitForTransactionsToComplete()
      vAfter <- db.getVertex(id("v"))
      register <- db.reads.removals()
      n1In <- edges(db, id("n1"), Direction.In)
    yield
      err shouldBe an[IllegalArgumentException]
      err.getMessage should include(unregistered.toString)
      vAfter shouldBe Some(Vertex(id("v"), "person"))
      register.entries shouldBe empty
      n1In.map(_.id) shouldBe Vector(id("e1"))

  atest("a retry after an unknown outcome recognises the durable removal"):
    given ExecutionContext = executionContext
    val token = UUID.randomUUID()
    val ops = Vector(Operation.RemoveVertex(id("v")))
    for
      db <- graph()
      v <- pointer(db, id("v"))
      registerBefore <- db.reads.removals()
      _ = net.reportCommitAsUnknown(_.allReferencedObjectsSet.exists(_.id == registerBefore.pointer.id))
      unknown <- new CommitAttempt(db, ops, token, false, maxObjectsPerRemoval = 1).run()
      _ <- waitForTransactionsToComplete()
      retried <- new CommitAttempt(db, ops, token, true, maxObjectsPerRemoval = 1).run()
      _ <- waitForTransactionsToComplete()
      register <- db.reads.removals()
      exec = newExecutor()
      statePtr <- serviceStatePtr(exec).andThen(_ => exec.shutdown())
      tasks <- SystemTaskServiceState.scan(client, statePtr)
    yield
      unknown shouldBe AttemptOutcome.Unknown
      retried shouldBe AttemptOutcome.Committed
      register.entries.size shouldBe 1
      register.entries.values.head.token shouldBe token
      tasks.map(_._1) shouldBe List(VertexCleanupTask.taskId(token, Vector(v)))

  // ---- A vertex removed durably with a neighbour, the two sharing an edge ----

  /** Commits `named` and the removal of v and of its neighbour `n`, which share the edge `e`, in one transaction: v is
    * removed durably (over `maxObjects`), `n` inline unless `nDurable`. Then runs the task to its end, and checks that
    * nothing of `e` is left: its index entry a tombstone, its label entry gone, both vertices' objects deleted. Unless
    * `named` removes `e`, v keeps its copy until the task removes it
    */
  private def removeWithNeighbour(db: GraphDatabase, n: GraphId, e: GraphId, label: String, named: Vector[Operation],
                                  maxObjects: Int, nDurable: Boolean = false)
                                 (using ExecutionContext): Future[Assertion] =
    val token = UUID.randomUUID()
    for
      v <- pointer(db, id("v"))
      nPtr <- pointer(db, n)
      outcome <- new CommitAttempt(db, named ++ Vector(Operation.RemoveVertex(id("v")), Operation.RemoveVertex(n)),
        token, false, maxObjectsPerRemoval = maxObjects).run()
      _ <- waitForTransactionsToComplete()
      register <- db.reads.removals()
      nStays <- exists(nPtr)
      vCopies <- storedCopies(db, v)
      exec = newExecutor()
      statePtr <- serviceStatePtr(exec).andThen(_ => exec.shutdown())
      tasks <- SystemTaskServiceState.scan(client, statePtr)
      _ <- withTaskRunner(runner => driveUntilNoRemovals(db, runner, Duration(20000, MILLISECONDS)))
      _ <- waitForTransactionsToComplete()
      vLeft <- exists(v)
      nLeft <- exists(nPtr)
      entry <- indexEntry(db, e)
      host <- db.reads.labelHost(IndexKind.EdgeLabel, label)
      labelEntry <- db.indexes.labelTree(host.get).flatMap(_.get(ObjectReads.idKey(e)))
    yield
      outcome shouldBe AttemptOutcome.Committed
      register.entries.keySet shouldBe (if nDurable then Set(v.id, nPtr.id) else Set(v.id))
      tasks.map(_._1) shouldBe List(VertexCleanupTask.taskId(token, if nDurable then Vector(v, nPtr) else Vector(v)))
      nStays shouldBe nDurable
      vCopies.exists(_.edgeId == e) shouldBe named.isEmpty
      vLeft shouldBe false
      nLeft shouldBe false
      entry shouldBe Some(IndexEntry.Removed(token))
      labelEntry shouldBe None

  // v's inline removal touches 15 objects, n1's or n3's 6

  atest("a durable vertex and an out-neighbour removed inline together"):
    given ExecutionContext = executionContext
    graph().flatMap(db => removeWithNeighbour(db, id("n1"), id("e1"), "knows", Vector(), 10))

  atest("a durable vertex and an in-neighbour removed inline together"):
    given ExecutionContext = executionContext
    graph().flatMap(db => removeWithNeighbour(db, id("n3"), id("e3"), "knows", Vector(), 10))

  atest("a durable vertex and a neighbour removed inline together, their edge named"):
    given ExecutionContext = executionContext
    graph().flatMap(db =>
      removeWithNeighbour(db, id("n1"), id("e1"), "knows", Vector(Operation.RemoveEdge(id("e1"))), 10))

  atest("a durable vertex and an in-neighbour removed inline together, their edge named"):
    given ExecutionContext = executionContext
    graph().flatMap(db =>
      removeWithNeighbour(db, id("n3"), id("e3"), "knows", Vector(Operation.RemoveEdge(id("e3"))), 10))

  atest("two neighbours removed durably together"):
    given ExecutionContext = executionContext
    graph().flatMap(db => removeWithNeighbour(db, id("n1"), id("e1"), "knows", Vector(), 5, nDurable = true))

  atest("two neighbours removed durably together, their edge named"):
    given ExecutionContext = executionContext
    graph().flatMap(db =>
      removeWithNeighbour(db, id("n3"), id("e3"), "knows", Vector(Operation.RemoveEdge(id("e3"))), 5, nDurable = true))

  private val longLabel = "knows-" + "x" * 100

  /** v with an edge out to each of 60 neighbours, of a label long enough that its copies go to an overflow list */
  private def overflowedGraph()(using ExecutionContext): Future[(GraphDatabase, Vector[GraphId])] =
    val ns = (1 to 60).toVector.map(i => id(s"n$i"))
    for
      db <- newDatabase(config = smallLimits)
      _ <- commit(db): tx =>
        tx.addVertex(id("v"), "person")
        ns.foreach(n => tx.addVertex(n, "person"))
      _ <- commit(db)(tx => ns.foreach(n => tx.addEdge(id(s"e-${n.bytes.toStringUtf8}"), longLabel, id("v"), n)))
      vr <- pointer(db, id("v")).flatMap(db.reads.readVertex)
    yield
      vr.record.edges shouldBe a[EdgeSet.Overflow]
      (db, ns)

  atest("an overflowed durable vertex and a neighbour removed inline together"):
    given ExecutionContext = executionContext
    overflowedGraph().flatMap: (db, ns) =>
      removeWithNeighbour(db, ns.last, id("e-n60"), longLabel, Vector(), 50)

  atest("an overflowed durable vertex and a neighbour removed inline together, their edge named"):
    given ExecutionContext = executionContext
    overflowedGraph().flatMap: (db, ns) =>
      removeWithNeighbour(db, ns.last, id("e-n60"), longLabel, Vector(Operation.RemoveEdge(id("e-n60"))), 50)

  atest("a vertex created again after an unknown durable removal gets a task of its own on the retry"):
    given ExecutionContext = executionContext
    val token = UUID.randomUUID()
    val ops = Vector(Operation.RemoveVertex(id("v")))
    for
      db <- graph()
      first <- pointer(db, id("v"))
      registerBefore <- db.reads.removals()
      _ = net.reportCommitAsUnknown(_.allReferencedObjectsSet.exists(_.id == registerBefore.pointer.id))
      unknown <- new CommitAttempt(db, ops, token, false, maxObjectsPerRemoval = 1).run()
      _ <- waitForTransactionsToComplete()
      // The id is used again before the retry, which removes the new vertex
      _ <- commit(db)(tx => tx.addVertex(id("v"), "person"))
      second <- pointer(db, id("v"))
      retried <- new CommitAttempt(db, ops, token, true, maxObjectsPerRemoval = 1).run()
      _ <- waitForTransactionsToComplete()
      register <- db.reads.removals()
      exec = newExecutor()
      statePtr <- serviceStatePtr(exec).andThen(_ => exec.shutdown())
      tasks <- SystemTaskServiceState.scan(client, statePtr)
      _ <- withTaskRunner(runner => driveUntilNoRemovals(db, runner, Duration(20000, MILLISECONDS)))
      firstLeft <- exists(first)
      secondLeft <- exists(second)
    yield
      unknown shouldBe AttemptOutcome.Unknown
      retried shouldBe AttemptOutcome.Committed
      register.entries.keySet shouldBe Set(first.id, second.id)
      tasks.map(_._1).toSet shouldBe Set(VertexCleanupTask.taskId(token, Vector(first)),
        VertexCleanupTask.taskId(token, Vector(second)))
      firstLeft shouldBe false
      secondLeft shouldBe false
