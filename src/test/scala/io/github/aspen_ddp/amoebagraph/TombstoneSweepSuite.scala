package io.github.aspen_ddp.amoebagraph

import com.google.protobuf.ByteString
import io.github.aspen_ddp.amoebagraph.impl.{IndexKind, Limits}
import io.github.aspen_ddp.amoebagraph.impl.records.{IndexEntry, RecordCodec}
import io.github.aspen_ddp.amoebagraph.impl.removal.{CleanupProgress, VertexCleanup}
import io.github.aspen_ddp.amoebagraph.impl.tombstones.{TombstoneDeletion, TombstoneSweep}
import io.github.aspen_ddp.aspen.common.objects.Key

import java.util.UUID
import scala.concurrent.{ExecutionContext, Future}
import scala.concurrent.duration.*

/** `GraphDatabase.sweepTombstones`: the tombstones of the vertex and edge indexes past their age, and not held by a
  * removal in progress, are deleted, in batches. The clock is the wall clock moved forward by an offset, so a
  * tombstone just written can be made old.
  */
class TombstoneSweepSuite extends GraphTestSuite:

  import RemovalTestSupport.{beginRemoval, cleanUp, collect}

  private given GraphTestSuite = this

  /** Small objects and limits, so a durable removal's cleanup takes several batches, as in `VertexCleanupSuite` */
  override def testPoolMaxSliceSize: Option[Int] = Some(8 * 1024)

  override def defaultConfig: DatabaseConfig =
    super.defaultConfig.copy(vertexEmbeddedPropertiesLimit = 2 * 1024, edgeEmbeddedPropertiesLimit = 1024,
      propertyTreeNodeSize = 4 * 1024, embeddedValueLimit = 512, propertyKeyLimit = 256,
      indexedValueLimit = 8)

  private def id(s: String): GraphId = GraphId(ByteString.copyFromUtf8(s))

  private def clock(offset: FiniteDuration): () => Long = () => System.currentTimeMillis() + offset.toMillis

  private def sweep(db: GraphDatabase, offset: FiniteDuration, batchSize: Int = 100)
                   (using ExecutionContext): Future[SweepReport] =
    db.sweepTombstones(batchPause = Duration.Zero, batchSize = batchSize, now = clock(offset))
      .flatMap(r => waitForTransactionsToComplete().map(_ => r))

  private def commit(db: GraphDatabase)(ops: GraphTransaction => Unit)(using ExecutionContext): Future[Unit] =
    val tx = db.newTransaction()
    ops(tx)
    tx.commit().flatMap(_ => waitForTransactionsToComplete())

  /** Every entry of the index of `kind`, decoded, by key */
  private def entries(db: GraphDatabase, kind: IndexKind)(using ExecutionContext): Future[Vector[(Key, IndexEntry)]] =
    var found = Vector.empty[(Key, IndexEntry)]
    db.indexes.tree(kind).flatMap: t =>
      t.foreach((_, key, vs) => Future.successful { found :+= key -> RecordCodec.decodeIndexEntry(vs.value.bytes) })
    .map(_ => found)

  private def tombstones(db: GraphDatabase, kind: IndexKind)(using ExecutionContext): Future[Vector[(Key, UUID)]] =
    entries(db, kind).map(_.collect { case (k, IndexEntry.Removed(token)) => k -> token })

  private val vertices = Vector("a", "b", "c", "d", "e")

  /** Five vertices, d and e kept, and edges x and y between them; then a, b, c and both edges removed */
  private def removedFive()(using ExecutionContext): Future[GraphDatabase] =
    for
      db <- newDatabase()
      _ <- commit(db): tx =>
        vertices.foreach(v => tx.addVertex(id(v), "person"))
        tx.addEdge(id("x"), "knows", id("d"), id("e"))
        tx.addEdge(id("y"), "knows", id("e"), id("d"))
      _ <- commit(db): tx =>
        Vector("a", "b", "c").foreach(v => tx.removeVertex(id(v)))
        tx.removeEdge(id("x"))
        tx.removeEdge(id("y"))
    yield
      db

  atest("an empty database sweeps to a report of zeros"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      report <- sweep(db, 2.hours)
      vs <- entries(db, IndexKind.Vertex)
      es <- entries(db, IndexKind.Edge)
    yield
      report should be (SweepReport(examined = vs.size + es.size, tombstones = 0, deleted = 0, skipped = 0,
        labels = 0, labelsDeleted = 0, labelsSkipped = 0))

  atest("young tombstones are kept, old ones deleted"):
    given ExecutionContext = executionContext
    for
      db <- removedFive()
      young <- sweep(db, Duration.Zero)
      old <- sweep(db, 2.hours)
      vertexTombstones <- tombstones(db, IndexKind.Vertex)
      edgeTombstones <- tombstones(db, IndexKind.Edge)
    yield
      // "person" is kept; "knows", emptied, is deleted by the first sweep
      young should be (SweepReport(examined = 7, tombstones = 5, deleted = 0, skipped = 5,
        labels = 2, labelsDeleted = 1, labelsSkipped = 0))
      old should be (SweepReport(examined = 7, tombstones = 5, deleted = 5, skipped = 0,
        labels = 1, labelsDeleted = 0, labelsSkipped = 0))
      vertexTombstones shouldBe empty
      edgeTombstones shouldBe empty

  atest("ids swept can be created again"):
    given ExecutionContext = executionContext
    for
      db <- removedFive()
      _ <- sweep(db, 2.hours)
      _ <- commit(db): tx =>
        Vector("a", "b", "c").foreach(v => tx.addVertex(id(v), "person"))
        tx.addEdge(id("x"), "knows", id("a"), id("b"))
        tx.addEdge(id("y"), "knows", id("b"), id("c"))
      a <- db.getVertex(id("a"))
      x <- db.getEdge(id("x"))
      y <- db.getEdge(id("y"))
    yield
      a should be (Some(Vertex(id("a"), "person")))
      x should be (Some(Edge(id("x"), "knows", id("a"), id("b"))))
      y should be (Some(Edge(id("y"), "knows", id("b"), id("c"))))

  private def filled(size: Int, b: Int): ByteString = ByteString.copyFrom(Array.fill[Byte](size)(b.toByte))

  atest("a durable removal's tombstones wait for its register entry"):
    given ExecutionContext = executionContext
    val ns = (1 to 30).map(i => s"n$i").toVector
    for
      db <- newDatabase()
      _ <- commit(db): tx =>
        tx.addVertex(id("v"), "person")
        ns.foreach(n => tx.addVertex(id(n), "person", Map("p" -> filled(400, 1), "q" -> filled(400, 2))))
      _ <- commit(db)(tx => ns.foreach(n => tx.addEdge(id(s"e-$n"), "knows", id("v"), id(n))))
      v <- db.reads.vertexPointer(id("v")).map(_.get)
      token <- beginRemoval(db, id("v"))
      // One batch of the cleanup, small enough to leave the removal in progress with some of its edges tombstoned
      progress <- VertexCleanup.step(db, v, token,
        Limits.minTransactionBytes(db.limits.objectLimit, db.limits.indexNodeSize))
      _ <- waitForTransactionsToComplete()
      register <- db.reads.removals()
      heldBefore <- held(db, token)
      during <- sweep(db, 2.hours)
      heldDuring <- held(db, token)
      _ <- cleanUp(db, v, token)
      after <- sweep(db, 2.hours)
      heldAfter <- held(db, token)
    yield
      progress should be (CleanupProgress.Continuing)
      register.entries.values.map(_.token).toSet should be (Set(token))
      heldBefore.size should be > 1
      during.deleted should be (0)
      heldDuring should be (heldBefore)
      after.deleted should be >= heldBefore.size.toLong
      heldAfter shouldBe empty

  /** The keys of the vertex and edge index tombstones holding `token` */
  private def held(db: GraphDatabase, token: UUID)(using ExecutionContext): Future[Set[(IndexKind, Key)]] =
    for
      vs <- tombstones(db, IndexKind.Vertex)
      es <- tombstones(db, IndexKind.Edge)
    yield
      (vs.map((k, t) => (IndexKind.Vertex, k, t)) ++ es.map((k, t) => (IndexKind.Edge, k, t)))
        .collect { case (kind, k, t) if t == token => (kind, k) }.toSet

  atest("racing sweeps delete each tombstone once"):
    given ExecutionContext = executionContext
    val ids = (0 until 250).map(i => id(f"v$i%03d")).toVector
    for
      db <- newDatabase()
      _ <- commit(db)(tx => ids.foreach(tx.addVertex(_, "person")))
      _ <- commit(db)(tx => ids.foreach(tx.removeVertex))
      reports <- Future.sequence(Vector.fill(2)(
        db.sweepTombstones(batchPause = Duration.Zero, batchSize = 100, now = clock(2.hours))))
      _ <- waitForTransactionsToComplete()
      // Racing batches can both abort, each winning a different node, and a batch that committed with an unknown
      // outcome counts as not deleted: a later sweep gets what they left
      followUp <- sweep(db, 2.hours)
      left <- tombstones(db, IndexKind.Vertex)
      remaining <- entries(db, IndexKind.Vertex)
    yield
      reports.map(_.deleted).sum + followUp.deleted should be (250)
      left shouldBe empty
      remaining shouldBe empty

  atest("a sweep survives the nodes it empties being joined"):
    given ExecutionContext = executionContext
    // Long ids in small nodes, so the vertex index spans several nodes
    val ids = (0 until 60).map(i => GraphId(ByteString.copyFromUtf8(f"$i%03d" + "x" * 200))).toVector
    for
      db <- newDatabase(config = _.copy(indexedValueLimit = 8, indexTreeNodeSize = Limits.indexNodeFloor(2 * 8 + 2 + 256)))
      _ <- commit(db)(tx => ids.foreach(tx.addVertex(_, "person")))
      nodes <- tierZeroNodes(db)
      _ <- commit(db)(tx => ids.foreach(tx.removeVertex))
      report <- sweep(db, 2.hours, batchSize = 10)
      remaining <- entries(db, IndexKind.Vertex)
    yield
      nodes should be > 2
      report.deleted should be (60)
      remaining shouldBe empty

  /** How many tier-0 nodes the vertex index has */
  private def tierZeroNodes(db: GraphDatabase)(using ExecutionContext): Future[Int] =
    var count = 0
    db.indexes.tree(IndexKind.Vertex).flatMap: t =>
      t.foreachNode((tier, _) => Future.successful { if tier == 0 then count += 1 })
    .map(_ => count)

  atest("reads and walks are unchanged by a sweep"):
    given ExecutionContext = executionContext
    def snapshot(db: GraphDatabase) =
      for
        vs <- Future.sequence(vertices.map(v => db.getVertex(id(v))))
        es <- Future.sequence(Vector("x", "y", "z").map(e => db.getEdge(id(e))))
        allVertices <- collect[Vertex](db.foreachVertex)
        allEdges <- collect[Edge](db.foreachEdge)
      yield
        (vs, es, allVertices, allEdges)
    for
      db <- removedFive()
      _ <- commit(db)(tx => tx.addEdge(id("z"), "knows", id("d"), id("e")))
      before <- snapshot(db)
      report <- sweep(db, 2.hours)
      after <- snapshot(db)
    yield
      report.deleted should be (5)
      before._3 should be (Vector(Vertex(id("d"), "person"), Vertex(id("e"), "person")))
      before._4 should be (Vector(Edge(id("z"), "knows", id("d"), id("e"))))
      after should be (before)

  atest("a failing batch is dropped and the sweep goes on"):
    given ExecutionContext = executionContext
    var calls = 0
    val failFirst: TombstoneSweep.DeleteBatch = (db, kind, keys) =>
      calls += 1
      if calls == 1 then
        Future.failed(RuntimeException("injected batch failure"))
      else
        TombstoneDeletion.deleteBatch(db, kind, keys)
    for
      db <- removedFive()
      // Batches of the vertex index: (a, b), then (c); of the edge index: (x, y)
      report <- TombstoneSweep.run(db, 1.hour, batchSize = 2, batchPause = Duration.Zero, now = clock(2.hours),
        deleteBatch = failFirst)
      _ <- waitForTransactionsToComplete()
      vertexTombstones <- tombstones(db, IndexKind.Vertex)
      edgeTombstones <- tombstones(db, IndexKind.Edge)
      later <- sweep(db, 2.hours)
    yield
      calls should be (3)
      report should be (SweepReport(examined = 7, tombstones = 5, deleted = 3, skipped = 2))
      vertexTombstones.map(_._1) should be (Vector(Key("a"), Key("b")))
      edgeTombstones shouldBe empty
      later.deleted should be (2)

  atest("minAge below the floor is refused"):
    given ExecutionContext = executionContext
    val floor = TombstoneCleanupSettings.floor(io.github.aspen_ddp.aspen.common.transaction.TransactionHorizon.Horizon)
    for
      db <- newDatabase()
      refused <- db.sweepTombstones(minAge = floor - 1.millis).failed
      accepted <- db.sweepTombstones(minAge = floor, batchPause = Duration.Zero)
    yield
      refused shouldBe an [IllegalArgumentException]
      accepted.deleted should be (0)
