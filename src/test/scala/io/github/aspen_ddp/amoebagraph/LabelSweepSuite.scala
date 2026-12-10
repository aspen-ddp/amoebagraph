package io.github.aspen_ddp.amoebagraph

import com.google.protobuf.ByteString
import io.github.aspen_ddp.amoebagraph.impl.IndexKind
import io.github.aspen_ddp.aspen.common.objects.Key

import scala.concurrent.{ExecutionContext, Future}
import scala.concurrent.duration.*

/** The label pass of a sweep (`LabelSweep`): the vertex and edge label indexes are walked, and each label whose tree
  * is empty is deleted with its host and index entry
  */
class LabelSweepSuite extends GraphTestSuite:

  private def id(s: String): GraphId = GraphId(ByteString.copyFromUtf8(s))

  private def commit(db: GraphDatabase)(ops: GraphTransaction => Unit)(using ExecutionContext): Future[Unit] =
    val tx = db.newTransaction()
    ops(tx)
    tx.commit().flatMap(_ => waitForTransactionsToComplete())

  private def sweep(db: GraphDatabase)(using ExecutionContext): Future[SweepReport] =
    db.sweepTombstones(batchPause = Duration.Zero).flatMap(r => waitForTransactionsToComplete().map(_ => r))

  /** Every key of the label index of `kind` */
  private def labels(db: GraphDatabase, kind: IndexKind)(using ExecutionContext): Future[Vector[Key]] =
    var found = Vector.empty[Key]
    db.indexes.tree(kind).flatMap(_.foreach((_, key, _) => Future.successful { found :+= key })).map(_ => found)

  atest("an emptied vertex label is deleted by the sweep"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      _ <- commit(db): tx =>
        tx.addVertex(id("a"), "person")
        tx.addVertex(id("b"), "temp")
      _ <- commit(db)(_.removeVertex(id("b")))
      report <- sweep(db)
      left <- labels(db, IndexKind.VertexLabel)
    yield
      (report.labels, report.labelsDeleted, report.labelsSkipped) should be ((2L, 1L, 0L))
      left should be (Vector(Key("person")))

  atest("an emptied edge label is deleted by the sweep"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      _ <- commit(db): tx =>
        tx.addVertex(id("a"), "person")
        tx.addVertex(id("b"), "person")
        tx.addEdge(id("x"), "knows", id("a"), id("b"))
        tx.addEdge(id("y"), "temp", id("b"), id("a"))
      _ <- commit(db)(_.removeEdge(id("y")))
      report <- sweep(db)
      left <- labels(db, IndexKind.EdgeLabel)
    yield
      // "person" in the vertex label index, "knows" and "temp" in the edge label index
      (report.labels, report.labelsDeleted, report.labelsSkipped) should be ((3L, 1L, 0L))
      left should be (Vector(Key("knows")))

  atest("two sweeps at once each finish, and the empty label is deleted once"):
    given ExecutionContext = executionContext
    val temps = (1 to 20).map(i => f"temp$i%02d").toVector
    for
      db <- newDatabase()
      _ <- commit(db)(tx => temps.foreach(t => tx.addVertex(id(t), t)))
      _ <- commit(db)(tx => temps.foreach(t => tx.removeVertex(id(t))))
      (first, second) <- sweep(db).zip(sweep(db))
      // Two deletions of one label can abort each other, so the first two sweeps may leave one
      third <- sweep(db)
      left <- labels(db, IndexKind.VertexLabel)
    yield
      first.labelsDeleted + second.labelsDeleted + third.labelsDeleted should be (20)
      left shouldBe empty

  atest("the cleanup service's sweep deletes empty labels"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      _ <- commit(db): tx =>
        tx.addVertex(id("a"), "person")
        tx.addVertex(id("b"), "temp")
      _ <- commit(db)(_.removeVertex(id("b")))
      cleanup = db.startTombstoneCleanup(TombstoneCleanupSettings(batchPause = Duration.Zero))
      report <- cleanup.sweepNow()
      _ <- waitForTransactionsToComplete()
      _ = cleanup.stop()
      left <- labels(db, IndexKind.VertexLabel)
    yield
      report.labelsDeleted should be (1)
      left should be (Vector(Key("person")))
