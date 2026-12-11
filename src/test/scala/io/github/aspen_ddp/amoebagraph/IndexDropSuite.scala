package io.github.aspen_ddp.amoebagraph

import com.google.protobuf.ByteString
import io.github.aspen_ddp.amoebagraph.error.IndexNotFound
import io.github.aspen_ddp.amoebagraph.impl.index.{BuildOutcome, IndexBuild, IndexDrop, IndexDropTask, IndexTrees}
import io.github.aspen_ddp.amoebagraph.impl.Indexes
import io.github.aspen_ddp.aspen.client.{InvalidObject, Transaction}
import io.github.aspen_ddp.aspen.client.tkvl.{ListNode, NodeEncoding, PutRequirement, Root, TreeKind}
import io.github.aspen_ddp.aspen.common.transaction.KeyValueUpdate
import io.github.aspen_ddp.aspen.common.objects.{ByteArrayKeyOrdering, Insert, Key, KeyValueObjectPointer, ObjectPointer, Value}
import io.github.aspen_ddp.aspen.compute.systemtask.{SystemTaskRunner, SystemTaskServiceState}

import java.util.UUID
import scala.concurrent.duration.{Duration, MILLISECONDS}
import scala.concurrent.{ExecutionContext, Future}

/** Dropping a property index removes its definition at once, and a system durable task (`IndexDropTask`), run here by
  * a `SystemTaskRunner` as an Aspen host runs it, deletes its tree and host
  */
class IndexDropSuite extends SystemTaskSuite:

  private def id(s: String): GraphId = GraphId(ByteString.copyFromUtf8(s))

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
  private def deleted(host: ObjectPointer)(using ExecutionContext): Future[Boolean] =
    client.read(KeyValueObjectPointer(host.toArray)).map(_ => false)
      .recover { case e: InvalidObject => e.provesDeletion }

  /** Hands the runner the dispatched tasks until the host is deleted, for at most 120 s */
  private def awaitDeleted(host: KeyValueObjectPointer, runner: SystemTaskRunner)
                          (using ExecutionContext): Future[Unit] =
    val deadline = System.nanoTime() + Duration(120, "s").toNanos
    def loop(): Future[Unit] =
      deliverTasks(runner)
      deleted(host).flatMap:
        case true => Future.unit
        case false if System.nanoTime() > deadline => Future.failed(AssertionError(s"the host ${host.id} is there"))
        case false => sleep(Duration(50, MILLISECONDS)).flatMap(_ => loop())
    loop()

  private def buildUntilIndexing(db: GraphDatabase, index: UUID, steps: Int)(using ExecutionContext): Future[Unit] =
    IndexBuild.step(db, IndexedElement.Vertex, "person", "email", index, 100).flatMap: _ =>
      db.listIndexes().flatMap: all =>
        if all.exists(_.indexed.exists(_ > 0)) then Future.unit
        else if steps > 1 then buildUntilIndexing(db, index, steps - 1)
        else Future.failed(AssertionError("the build never indexed a vertex"))

  /** Hands the runner the dispatched tasks until no task is enrolled in the system task service, for at most 120 s */
  private def awaitNoTasks(statePtr: KeyValueObjectPointer, runner: SystemTaskRunner)
                          (using ExecutionContext): Future[Unit] =
    val deadline = System.nanoTime() + Duration(120, "s").toNanos
    def loop(): Future[Unit] =
      deliverTasks(runner)
      SystemTaskServiceState.scan(client, statePtr).flatMap:
        case Nil => Future.unit
        case tasks if System.nanoTime() > deadline =>
          Future.failed(AssertionError(s"still enrolled: ${tasks.map(_._1)}"))
        case _ => sleep(Duration(50, MILLISECONDS)).flatMap(_ => loop())
    loop()

  private def awaitReady(db: GraphDatabase, runner: SystemTaskRunner)(using ExecutionContext): Future[Unit] =
    val deadline = System.nanoTime() + Duration(120, "s").toNanos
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
      // Steps of the build until it has entered vertices (the first only starts it), so that it is in flight when
      // the index is dropped
      _ <- buildUntilIndexing(db, d.uuid, 5)
      building <- db.listIndexes()
      _ <- db.dropIndex("person", "email")
      exec = newExecutor()
      statePtr <- serviceStatePtr(exec).andThen(_ => exec.shutdown())
      _ <- withTaskRunner: runner =>
        for
          _ <- awaitDeleted(d.host, runner)
          // Neither the build task nor the drop task stays enrolled
          _ <- awaitNoTasks(statePtr, runner)
          listed <- db.listIndexes()
          still <- deleted(d.host)
        yield
          listed shouldBe Vector.empty
          still shouldBe true
    yield
      building.map(i => (i.state, i.indexed.exists(_ > 0))) shouldBe Vector((IndexState.Building, true))

  atest("dropping an index that does not exist fails IndexNotFound"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      _ <- db.declareIndex("person", "email")
      first <- db.dropIndex("person", "name").failed
      second <- db.dropIndex("ghost", "email").failed
      edge <- db.dropIndex("person", "email", IndexedElement.Edge).failed
    yield
      first shouldBe a[IndexNotFound]
      first.getMessage should startWith("No vertex index on")
      second shouldBe a[IndexNotFound]
      edge.asInstanceOf[IndexNotFound].element shouldBe IndexedElement.Edge
      edge.getMessage should startWith("No edge index on")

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
      again._3 shouldBe Vector(PropertyIndex(IndexedElement.Vertex, "person", "email", false, IndexState.Ready, None))

  atest("steps of a few nodes delete the whole tree, the host last"):
    given ExecutionContext = executionContext
    for
      // Small nodes, so that the tree has several tiers
      db <- newDatabase(config = _.copy(propertyKeyLimit = 64, indexedValueLimit = 64, indexTreeNodeSize = 4 * 1024))
      _ <- addPeople(db, 300)
      _ <- db.declareIndex("person", "email")
      d <- definition(db, "person", "email")
      _ <- withTaskRunner(awaitReady(db, _))
      nodes <- allNodes(d.host)
      // The drop task it enrols is deliberately not run: no runner takes what the service dispatches, and the test
      // calls `IndexDrop.step` itself
      _ <- db.dropIndex("person", "email")
      steps <- stepsToFinish(db, d.host, 1)
      gone <- Future.sequence((d.host +: nodes).map(deleted))
    yield
      nodes.size should be > 5
      // The step that deletes the last node deletes the host too
      steps shouldBe nodes.size
      all(gone) shouldBe true

  atest("a tier-0 node reachable only by a right link is deleted too"):
    given ExecutionContext = executionContext
    val encoding = NodeEncoding(TreeKind.KeyValueObjects)
    def read(p: ObjectPointer) = encoding.read(client, p, Key.AbsoluteMinimum, ByteArrayKeyOrdering, "test")
    def rightmost(n: ListNode): Future[ListNode] = n.link match
      case Some(l) => read(l.pointer).flatMap(rightmost)
      case None => Future.successful(n)
    // Splits whose finalization actions never run: no tier above tier 0 enters the nodes the splits make
    def insert(db: GraphDatabase, host: KeyValueObjectPointer, i: Int): Future[Unit] =
      client.read(host).flatMap: kvos =>
        val first = Root(client, kvos.contents(Indexes.RootKey).value.bytes).orootObject.get
        read(first).flatMap(rightmost).flatMap: node =>
          client.transact: tx =>
            given Transaction = tx
            tx.replaySafe("a test tree no one else knows")
            encoding.insert(node, Key(f"k$i%03d"), Value(Array.fill[Byte](100)(1)), 300, db.indexAllocator,
              (_, _) => Future.unit, PutRequirement.Checked)
    for
      db <- newDatabase()
      host <- client.transact: tx =>
        given Transaction = tx
        tx.replaySafe("a test tree no one else knows")
        IndexTrees.newHost(client, db.indexAllocator, db.limits.indexNodeSize)
      _ <- (0 until 20).foldLeft(Future.unit)((done, i) => done.flatMap(_ => insert(db, host, i)))
      kvos <- client.read(host)
      root = Root(client, kvos.contents(Indexes.RootKey).value.bytes)
      chain <- read(root.orootObject.get).flatMap(chainFrom)
      steps <- stepsToFinish(db, host, 3)
      gone <- Future.sequence((host +: chain).map(deleted))
    yield
      root.tier shouldBe 0
      chain.size should be > 4
      steps shouldBe (chain.size + 2) / 3
      all(gone) shouldBe true

  atest("a tier added after the first step is deleted too"):
    given ExecutionContext = executionContext
    val encoding = NodeEncoding(TreeKind.KeyValueObjects)
    def read(p: ObjectPointer) = encoding.read(client, p, Key.AbsoluteMinimum, ByteArrayKeyOrdering, "test")
    def rightmost(n: ListNode): Future[ListNode] = n.link match
      case Some(l) => read(l.pointer).flatMap(rightmost)
      case None => Future.successful(n)
    def insert(db: GraphDatabase, host: KeyValueObjectPointer, i: Int): Future[Unit] =
      client.read(host).flatMap: kvos =>
        val first = Root(client, kvos.contents(Indexes.RootKey).value.bytes).orootObject.get
        read(first).flatMap(rightmost).flatMap: node =>
          client.transact: tx =>
            given Transaction = tx
            tx.replaySafe("a test tree no one else knows")
            encoding.insert(node, Key(f"k$i%03d"), Value(Array.fill[Byte](100)(1)), 300, db.indexAllocator,
              (_, _) => Future.unit, PutRequirement.Checked)
    // What a split finalization does to a tree whose root node has split: a new root node, over the old one, in the
    // root key, which it rewrites at the revision read
    def addTier(db: GraphDatabase, host: KeyValueObjectPointer): Future[ObjectPointer] =
      client.read(host).flatMap: kvos =>
        val rootValue = kvos.contents(Indexes.RootKey)
        val root = Root(client, rootValue.value.bytes)
        client.transact: tx =>
          given Transaction = tx
          encoding.allocate(db.indexAllocator, ByteArrayKeyOrdering,
            Map(Key.AbsoluteMinimum -> Value(root.orootObject.get.toArray))).map: newRoot =>
              tx.update(host, None, None, KeyValueUpdate.KeyRevision(Indexes.RootKey, rootValue.revision) :: Nil,
                Insert(Indexes.RootKey, root.copy(tier = 1, orootObject = Some(newRoot)).encode()) :: Nil)
              newRoot
    for
      db <- newDatabase()
      host <- client.transact: tx =>
        given Transaction = tx
        tx.replaySafe("a test tree no one else knows")
        IndexTrees.newHost(client, db.indexAllocator, db.limits.indexNodeSize)
      _ <- (0 until 20).foldLeft(Future.unit)((done, i) => done.flatMap(_ => insert(db, host, i)))
      kvos <- client.read(host)
      chain <- read(Root(client, kvos.contents(Indexes.RootKey).value.bytes).orootObject.get).flatMap(chainFrom)
      first <- IndexDrop.step(db, host, 3)
      newRoot <- addTier(db, host)
      _ <- stepsToFinish(db, host, 3)
      gone <- Future.sequence((host +: newRoot +: chain).map(deleted))
    yield
      first shouldBe BuildOutcome.Continue
      all(gone) shouldBe true

  /** `node` and the nodes to its right, as pointers */
  private def chainFrom(node: ListNode)(using ExecutionContext): Future[Vector[ObjectPointer]] =
    node.link match
      case Some(l) =>
        NodeEncoding(TreeKind.KeyValueObjects).read(client, l.pointer, Key.AbsoluteMinimum, ByteArrayKeyOrdering,
          "test").flatMap(chainFrom).map(node.pointer +: _)
      case None => Future.successful(Vector(node.pointer))

  /** Every node of the tree hosted at `host`, of every tier */
  private def allNodes(host: KeyValueObjectPointer)(using ExecutionContext): Future[Vector[ObjectPointer]] =
    val found = java.util.concurrent.ConcurrentLinkedQueue[ObjectPointer]()
    IndexTrees.tree(client, host).flatMap(_.foreachNode((_, p) => Future.successful(found.add(p))))
      .map(_ => Vector.from(found.toArray.map(_.asInstanceOf[ObjectPointer])))

  private def stepsToFinish(db: GraphDatabase, host: KeyValueObjectPointer, batch: Int)
                           (using ExecutionContext): Future[Int] =
    def loop(n: Int): Future[Int] =
      IndexDrop.step(db, host, batch).flatMap:
        case BuildOutcome.Finished => Future.successful(n + 1)
        case BuildOutcome.Continue => loop(n + 1)
    loop(0)
