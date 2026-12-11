package io.github.aspen_ddp.amoebagraph

import com.google.protobuf.ByteString
import io.github.aspen_ddp.amoebagraph.error.{IndexAlreadyExists, IndexCatalogFull}
import io.github.aspen_ddp.amoebagraph.impl.IndexKind
import io.github.aspen_ddp.amoebagraph.impl.commit.{CommitAttempt, Operation}
import io.github.aspen_ddp.amoebagraph.impl.index.{BuildOutcome, IndexBuild, IndexBuildTask, IndexKeys}
import io.github.aspen_ddp.amoebagraph.impl.records.{LabelEntry, PropertySet, RecordCodec, UniqueEntry}
import io.github.aspen_ddp.aspen.common.objects.Key
import io.github.aspen_ddp.aspen.compute.systemtask.SystemTaskRunner

import java.util.concurrent.atomic.{AtomicInteger, AtomicReference}
import scala.concurrent.duration.{Duration, MILLISECONDS}
import scala.concurrent.{ExecutionContext, Future}
import scala.util.{Failure, Success}

/** Declaring a property index builds it over the label's existing vertices: a system durable task
  * (`IndexBuildTask`), run here by a `SystemTaskRunner` as an Aspen host runs it, or steps run directly. Commits
  * maintain indexes during a build (`IndexMaintenanceSuite`)
  */
class IndexBuildSuite extends SystemTaskSuite:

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

  /** Runs build steps of the index directly until one is `Finished`, yielding how many ran */
  private def runSteps(db: GraphDatabase, label: String, key: String, batch: Int)
                      (using ExecutionContext): Future[Int] =
    definition(db, label, key).flatMap: d =>
      def loop(n: Int): Future[Int] =
        IndexBuild.step(db, IndexedElement.Vertex, label, key, d.uuid, batch).flatMap:
          case BuildOutcome.Finished => Future.successful(n + 1)
          case BuildOutcome.Continue => loop(n + 1)
      loop(0)

  /** Runs build steps of the index directly until one is `Finished`, running again a step that raced */
  private def buildToEnd(db: GraphDatabase, label: String, key: String, batch: Int)
                        (using ExecutionContext): Future[Unit] =
    definition(db, label, key).flatMap: d =>
      def loop(): Future[Unit] =
        IndexBuild.step(db, IndexedElement.Vertex, label, key, d.uuid, batch).transformWith:
          case Success(BuildOutcome.Finished) => Future.unit
          case Success(BuildOutcome.Continue) => loop()
          case Failure(e) if IndexBuildTask.isRace(e) => loop()
          case Failure(e) => Future.failed(e)
      loop()

  /** The entries of the non-unique index on (label, key), decoded */
  private def indexed(db: GraphDatabase, label: String, key: String)
                     (using ExecutionContext): Future[Map[Key, LabelEntry]] =
    indexEntries(db, label, key).map(_.view.mapValues(e => LabelEntry(e.pointer, e.token)).toMap)

  /** Ten vertices p0 to p9 of label person, each with an email; those `inTree` with their properties in a tree */
  private def people(db: GraphDatabase, inTree: Int => Boolean = _ => false)(using ExecutionContext): Future[Unit] =
    commitAll(db, (0 until 10).toVector.map[GraphTransaction => Unit]: i =>
      tx =>
        tx.addVertex(id(s"p$i"), "person")
        tx.setVertexProperty(id(s"p$i"), "email", bytes(s"p$i@x"))
        if inTree(i) then
          (0 until 6).foreach(n => tx.setVertexProperty(id(s"p$i"), s"bio$n", filled(400, i))))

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
      before shouldBe Vector(PropertyIndex(IndexedElement.Vertex, "ghost", "name", false, IndexState.Building, Some(0)))
      steps shouldBe 1
      after shouldBe Vector(PropertyIndex(IndexedElement.Vertex, "ghost", "name", false, IndexState.Ready, None))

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

  atest("a value over the limit changed before the Failed write does not fail the index"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      _ <- commitAll(db, Vector(tx =>
        tx.addVertex(id("d"), "doc")
        tx.setVertexProperty(id("d"), "body", filled(300, 1))))
      _ <- db.declareIndex("doc", "body")
      d <- definition(db, "doc", "body")
      start <- IndexBuild.step(db, IndexedElement.Vertex, "doc", "body", d.uuid, 100)
      // The step reads the 300 bytes; a commit makes the value small before the step writes Failed
      raced <- IndexBuild.runStep(db, IndexedElement.Vertex, "doc", "body", d.uuid, 100, () =>
        commitAll(db, Vector(tx => tx.setVertexProperty(id("d"), "body", bytes("small"))))).failed
      building <- db.listIndexes()
      _ <- runSteps(db, "doc", "body", 100)
      ready <- db.listIndexes()
      entries <- treeEntries(d.host)
    yield
      start shouldBe BuildOutcome.Continue
      IndexBuildTask.isRace(raced) shouldBe true
      building.head.state shouldBe IndexState.Building
      ready.head.state shouldBe IndexState.Ready
      entries.keySet shouldBe Set(IndexKeys.entryKey(bytes("small"), id("d")))

  atest("a unique value held by another vertex that changed before the Failed write is a race"):
    given ExecutionContext = executionContext
    val ops = (0 until 10).toVector.map[GraphTransaction => Unit]: i =>
      tx =>
        tx.addVertex(id(s"u$i"), "user")
        tx.setVertexProperty(id(s"u$i"), "login", bytes(if i == 7 then "login2" else s"login$i"))
    def changeU2(db: GraphDatabase) =
      commitAll(db, Vector(tx => tx.setVertexProperty(id("u2"), "login", bytes("renamed"))))
    for
      db <- newDatabase()
      _ <- commitAll(db, ops)
      _ <- db.declareIndex("user", "login", unique = true)
      d <- definition(db, "user", "login")
      // The start, then u0 to u6 one at a time: u2's entry is in the tree
      _ <- (0 until 8).foldLeft(Future.unit)((done, _) =>
        done.flatMap(_ => IndexBuild.step(db, IndexedElement.Vertex, "user", "login", d.uuid, 1).map(_ => ())))
      // u7's step finds u2's entry and u2 holding the value; u2 changes before the Failed write
      raced <- IndexBuild.runStep(db, IndexedElement.Vertex, "user", "login", d.uuid, 1, () => changeU2(db)).failed
      // u2's change moved its entry to its new value: the next step indexes u7
      _ <- IndexBuild.step(db, IndexedElement.Vertex, "user", "login", d.uuid, 1)
      listed <- db.listIndexes()
      found <- treeEntries(d.host)
    yield
      IndexBuildTask.isRace(raced) shouldBe true
      listed.head.state shouldBe IndexState.Building
      found.get(IndexKeys.uniqueKey(bytes("login2"))).map(RecordCodec.decodeUniqueEntry(_).id) shouldBe Some(id("u7"))
      found.get(IndexKeys.uniqueKey(bytes("renamed"))).map(RecordCodec.decodeUniqueEntry(_).id) shouldBe Some(id("u2"))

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
    def step(db: GraphDatabase, uuid: java.util.UUID) =
      IndexBuild.step(db, IndexedElement.Vertex, "item", "sku", uuid, 10)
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
      midway shouldBe Vector(PropertyIndex(IndexedElement.Vertex, "item", "sku", false, IndexState.Building, Some(20)))
      // Three batches of ten, then the walk's end
      steps shouldBe 4
      done shouldBe Vector(PropertyIndex(IndexedElement.Vertex, "item", "sku", false, IndexState.Ready, None))
      entries.size shouldBe 50

  // ---- Builds racing commits: each ends with the index Ready and exact ----

  atest("a commit changing an embedded value between a build step's read and commit aborts the step; the retry " +
    "indexes the new value"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      _ <- people(db)
      _ <- db.declareIndex("person", "email")
      d <- definition(db, "person", "email")
      _ <- IndexBuild.step(db, IndexedElement.Vertex, "person", "email", d.uuid, 100)
      // The step reads p3's value, then p3's value changes before the step commits
      raced <- IndexBuild.runStep(db, IndexedElement.Vertex, "person", "email", d.uuid, 100, () => Future.unit, () =>
        commitAll(db, Vector(tx => tx.setVertexProperty(id("p3"), "email", bytes("changed@x"))))).failed
      progress <- db.listIndexes()
      _ <- buildToEnd(db, "person", "email", 100)
      found <- indexed(db, "person", "email")
      _ <- assertExact(db, "person", "email")
    yield
      IndexBuildTask.isRace(raced) shouldBe true
      // The aborted step entered nothing and did not advance
      progress.head.indexed shouldBe Some(0)
      found.keySet should contain(IndexKeys.entryKey(bytes("changed@x"), id("p3")))
      found.keySet should not contain IndexKeys.entryKey(bytes("p3@x"), id("p3"))
      found.size shouldBe 10

  atest("a commit changing a value in a property tree between a build step's read and commit aborts the step"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase(config = smallLimits)
      _ <- people(db, _ == 3)
      _ <- db.declareIndex("person", "email")
      d <- definition(db, "person", "email")
      _ <- IndexBuild.step(db, IndexedElement.Vertex, "person", "email", d.uuid, 100)
      before <- db.reads.vertex(id("p3"))
      // p3's value is in its property tree: the change writes the tree's node, and the step's lock on that node, as
      // read, aborts it
      raced <- IndexBuild.runStep(db, IndexedElement.Vertex, "person", "email", d.uuid, 100, () => Future.unit, () =>
        commitAll(db, Vector(tx => tx.setVertexProperty(id("p3"), "email", bytes("changed@x"))))).failed
      after <- db.reads.vertex(id("p3"))
      _ <- buildToEnd(db, "person", "email", 100)
      found <- indexed(db, "person", "email")
      _ <- assertExact(db, "person", "email")
    yield
      before.get.record.properties shouldBe a[PropertySet.Tree]
      // The vertex object is unchanged: only the lock on the node catches the change
      after.get.state.revision shouldBe before.get.state.revision
      IndexBuildTask.isRace(raced) shouldBe true
      found.keySet should contain(IndexKeys.entryKey(bytes("changed@x"), id("p3")))
      found.keySet should not contain IndexKeys.entryKey(bytes("p3@x"), id("p3"))
      found.size shouldBe 10

  atest("a commit adding a vertex to the label during a build is indexed exactly once"):
    given ExecutionContext = executionContext
    def add(db: GraphDatabase, name: String) = commitAll(db, Vector(tx =>
      tx.addVertex(id(name), "person")
      tx.setVertexProperty(id(name), "email", bytes(s"$name@x"))))
    for
      db <- newDatabase()
      _ <- people(db)
      _ <- db.declareIndex("person", "email")
      d <- definition(db, "person", "email")
      _ <- IndexBuild.step(db, IndexedElement.Vertex, "person", "email", d.uuid, 3)
      // Between a step's read and its commit, one vertex is added behind the walk and one ahead of it, which the walk
      // reaches and enters again
      hooked <- IndexBuild.runStep(db, IndexedElement.Vertex, "person", "email", d.uuid, 3, () => Future.unit, () =>
        add(db, "a-new").flatMap(_ => add(db, "q-new")))
      before <- indexed(db, "person", "email")
      _ <- buildToEnd(db, "person", "email", 3)
      found <- indexed(db, "person", "email")
      _ <- assertExact(db, "person", "email")
    yield
      // Adding vertices writes none the step read: it commits
      hooked shouldBe BuildOutcome.Continue
      // Both new vertices were entered by their commits, before the walk reached q-new
      Seq("a-new", "q-new").foreach: name =>
        before.keySet should contain(IndexKeys.entryKey(bytes(s"$name@x"), id(name)))
      found.size shouldBe 12
      // One entry names each vertex
      found.values.groupBy(_.pointer).values.map(_.size).toSet shouldBe Set(1)

  atest("a vertex removed during a build leaves no entry"):
    given ExecutionContext = executionContext
    def remove(db: GraphDatabase, name: String) = commitAll(db, Vector(_.removeVertex(id(name))))
    for
      db <- newDatabase()
      _ <- people(db)
      _ <- db.declareIndex("person", "email")
      d <- definition(db, "person", "email")
      _ <- IndexBuild.step(db, IndexedElement.Vertex, "person", "email", d.uuid, 100)
      // p3 is removed between the step's read and its commit; p7 after the aborted step, before the next reads it
      raced <- IndexBuild.runStep(db, IndexedElement.Vertex, "person", "email", d.uuid, 100, () => Future.unit,
        () => remove(db, "p3")).failed
      _ <- remove(db, "p7")
      _ <- buildToEnd(db, "person", "email", 100)
      found <- indexed(db, "person", "email")
      _ <- assertExact(db, "person", "email")
    yield
      IndexBuildTask.isRace(raced) shouldBe true
      found.size shouldBe 8
      found.keySet should not contain IndexKeys.entryKey(bytes("p3@x"), id("p3"))
      found.keySet should not contain IndexKeys.entryKey(bytes("p7@x"), id("p7"))

  atest("the label's tree deleted by the sweep during a build ends the walk and the index is Ready and exact"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      _ <- people(db)
      _ <- db.declareIndex("person", "email")
      d <- definition(db, "person", "email")
      // The start takes the label's tree; a step enters p0 to p2
      _ <- IndexBuild.step(db, IndexedElement.Vertex, "person", "email", d.uuid, 3)
      _ <- IndexBuild.step(db, IndexedElement.Vertex, "person", "email", d.uuid, 3)
      oldTree <- db.reads.labelHostRead(IndexKind.VertexLabel, "person")
      // 1. Every vertex is removed, deleting the entries the build made
      _ <- commitAll(db, (0 until 10).toVector.map[GraphTransaction => Unit](i => _.removeVertex(id(s"p$i"))))
      // 2. The sweep deletes the empty label tree
      report <- db.sweepTombstones(batchPause = Duration.Zero)
      _ <- waitForTransactionsToComplete()
      deleted <- client.readMetadataOptional(oldTree.get.host)
      // 3. New vertices of the label go in a new tree, their entries made by their commits
      _ <- commitAll(db, (0 until 5).toVector.map[GraphTransaction => Unit]: i =>
        tx =>
          tx.addVertex(id(s"n$i"), "person")
          tx.setVertexProperty(id(s"n$i"), "email", bytes(s"n$i@x")))
      newTree <- db.reads.labelHostRead(IndexKind.VertexLabel, "person")
      // 4. The build resumes: its walk of the deleted tree ends at once
      steps <- runSteps(db, "person", "email", 3)
      found <- indexed(db, "person", "email")
      _ <- assertExact(db, "person", "email")
    yield
      report.labelsDeleted shouldBe 1L
      deleted shouldBe None
      newTree.map(_.host) should not be oldTree.map(_.host)
      steps shouldBe 1
      found.keySet shouldBe (0 until 5).map(i => IndexKeys.entryKey(bytes(s"n$i@x"), id(s"n$i"))).toSet

  atest("a drop during a build step ends the build without writing entries"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      _ <- people(db)
      _ <- db.declareIndex("person", "email")
      d <- definition(db, "person", "email")
      _ <- IndexBuild.step(db, IndexedElement.Vertex, "person", "email", d.uuid, 100)
      // The index is dropped between the step's read and its commit; its drop task is never run here
      raced <- IndexBuild.runStep(db, IndexedElement.Vertex, "person", "email", d.uuid, 100, () => Future.unit, () =>
        db.dropIndex("person", "email").flatMap(_ => waitForTransactionsToComplete())).failed
      next <- IndexBuild.step(db, IndexedElement.Vertex, "person", "email", d.uuid, 100)
      listed <- db.listIndexes()
      entries <- treeEntries(d.host)
    yield
      IndexBuildTask.isRace(raced) shouldBe true
      next shouldBe BuildOutcome.Finished
      listed shouldBe Vector.empty
      entries shouldBe Map.empty

  // ---- Build steps racing commits: a step commits inside a commit's window, after its reads ----

  /** Commits `op`, a change of p3, while the build has not reached p3: a build step that reads p3 as it was, and
    * enters p3's old value, commits after the commit's plan read that value's key absent, either before the commit
    * stages or (`atCommit`) once it is staged, just before it commits. The step writes nothing the commit writes, so
    * it commits; the commit's binding of the old value's key as read fails it once, and its retry deletes the step's
    * entry. The build then runs to its end. Yields the commit's attempts and the step's outcome
    */
  private def stepInsideCommit(unique: Boolean, op: Operation, atCommit: Boolean, durable: Boolean = false)
                              (using ExecutionContext): Future[(GraphDatabase, Int, BuildOutcome)] =
    val attempts = AtomicInteger()
    val stepped = AtomicReference[Option[BuildOutcome]](None)
    for
      db <- newDatabase()
      _ <- people(db)
      _ <- db.declareIndex("person", "email", unique)
      d <- definition(db, "person", "email")
      // The first step takes the label's tree and enters nothing
      _ <- IndexBuild.step(db, IndexedElement.Vertex, "person", "email", d.uuid, 100)
      _ <- commitRacing(db, db.newTransaction(), Vector(op), attempts,
        maxObjectsPerRemoval = if durable then 0 else CommitAttempt.MaxObjectsPerRemoval, atCommit = atCommit)(
        IndexBuild.step(db, IndexedElement.Vertex, "person", "email", d.uuid, 100).map(o => stepped.set(Some(o))))
      _ <- waitForTransactionsToComplete()
      _ <- buildToEnd(db, "person", "email", 100)
      _ <- assertExact(db, "person", "email")
    yield
      (db, attempts.get, stepped.get.getOrElse(fail("the step did not run")))

  private val p3Changes = Vector(
    ("a set", Operation.SetVertexProperty(id("p3"), "email", bytes("changed@x")), false),
    ("an inline removal", Operation.RemoveVertex(id("p3")), false),
    ("a durable removal", Operation.RemoveVertex(id("p3")), true))

  for
    unique <- Vector(false, true)
    (name, op, durable) <- p3Changes
    atCommit <- Vector(false, true)
  do
    val kind = if unique then "unique" else "non-unique"
    val when = if atCommit then "just before it commits" else "between its plan and its staging"
    atest(s"a build step entering p3's old value $when of $name of p3, $kind: the commit collides once and the " +
      "index is exact"):
      given ExecutionContext = executionContext
      stepInsideCommit(unique, op, atCommit, durable).flatMap: (db, attempts, step) =>
        indexEntries(db, "person", "email").map: found =>
          step shouldBe BuildOutcome.Continue
          attempts shouldBe 2
          def key(value: String) =
            if unique then IndexKeys.uniqueKey(bytes(value)) else IndexKeys.entryKey(bytes(value), id("p3"))
          // p3's old value has no entry: only its new one, if it has one
          found.filter(_._2.id == id("p3")).keySet shouldBe
            (if name == "a set" then Set(key("changed@x")) else Set())
          found.size shouldBe (if name == "a set" then 10 else 9)
