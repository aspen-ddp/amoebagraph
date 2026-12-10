package io.github.aspen_ddp.amoebagraph.impl.tombstones

import io.github.aspen_ddp.amoebagraph.{GraphDatabase, SweepReport}
import io.github.aspen_ddp.amoebagraph.impl.IndexKind
import io.github.aspen_ddp.amoebagraph.impl.commit.CommitLoop
import io.github.aspen_ddp.amoebagraph.impl.records.{IndexEntry, RecordCodec}
import io.github.aspen_ddp.aspen.client.InvalidObject
import io.github.aspen_ddp.aspen.client.KeyValueObjectState.ValueState
import io.github.aspen_ddp.aspen.client.tkvl.KeyValueListNode
import io.github.aspen_ddp.aspen.common.objects.{Key, ObjectRevision}

import java.util.UUID
import java.util.concurrent.atomic.AtomicReference
import scala.concurrent.{ExecutionContext, Future}
import scala.concurrent.duration.FiniteDuration
import scala.util.{Failure, Success}

/** One sweep of the vertex and edge indexes, deleting the tombstones past their age that no removal in progress holds.
  *
  * The removal register is read once, at the start: a register entry added during the sweep is harmless, as its
  * tombstones are younger than any age a sweep accepts. Each index is walked entry by entry, one node at a time
  * (`TieredKeyValueList.foreach`), never the whole tree in memory. The deletable keys gather, with the revisions they
  * were read at, into batches of `batchSize`, each deleted in one transaction (`TombstoneDeletion.deleteBatch`),
  * with a pause of `batchPause` after it so the sweep stays out of the way of commits. A batch that fails is dropped
  * and counted as skipped: another sweep or a create got there first, and a later sweep gets whatever is left.
  */
object TombstoneSweep:

  /** Sweeps the vertex index, then the edge index. `now` is the clock tombstone ages are measured by, in millis. Fails
    * when an index cannot be read, and when a batch fails other than as a race
    */
  def run(db: GraphDatabase, minAge: FiniteDuration, batchSize: Int, batchPause: FiniteDuration,
          now: () => Long): Future[SweepReport] =
    given ExecutionContext = db.client.clientContext
    TombstoneDeletion.registeredTokens(db).flatMap: registered =>
      def sweep(kind: IndexKind): Future[SweepReport] =
        new TreeSweep(db, kind, registered, minAge, batchSize, batchPause, now).run()
      for
        vertices <- sweep(IndexKind.Vertex)
        edges <- sweep(IndexKind.Edge)
      yield
        vertices + edges

  /** The sweep of one index tree. Its state is changed only by the walk's callback and by what it waits on, one key
    * after another, never concurrently
    */
  private class TreeSweep(db: GraphDatabase, kind: IndexKind, registered: Set[UUID], minAge: FiniteDuration,
                          batchSize: Int, batchPause: FiniteDuration, now: () => Long):

    private given ExecutionContext = db.client.clientContext

    private var report = SweepReport.Empty
    private var batch = Vector.empty[(Key, ObjectRevision)]
    /** The last key visited, from which a walk ended by a deleted node goes on */
    private var last: Option[Key] = None
    /** `TieredKeyValueList.foreach` logs a failing callback and goes on, so the first failure is kept here, ends the
      * walk, and fails the sweep
      */
    private val failure = AtomicReference[Option[Throwable]](None)

    def run(): Future[SweepReport] =
      walk(None).flatMap(_ => flush()).map(_ => report)

    /** Walks the tree from `from`, exclusive, or from its start. Aspen's walk descends again itself when a join deletes
      * the node it is about to read, up to a limit; past that, a read proving the node deleted goes on from the last
      * key visited here, as long as a key was visited since the walk last went on, so a link to a node deleted for good
      * still fails the sweep. Any other failure fails it at once
      */
    private def walk(from: Option[Key]): Future[Unit] =
      db.indexes.tree(kind).flatMap: tree =>
        from match
          case None => tree.foreach(visit, stopWhen = () => failure.get.isDefined)
          case Some(key) => tree.foreachFrom(key, visit, stopWhen = () => failure.get.isDefined)
      .transformWith:
        case Success(_) => failure.get.fold(Future.unit)(Future.failed)
        case Failure(e: InvalidObject) if e.provesDeletion && failure.get.isEmpty && last.isDefined && last != from =>
          walk(last)
        case Failure(e) => Future.failed(failure.get.getOrElse(e))

    private def visit(node: KeyValueListNode, key: Key, state: ValueState): Future[Unit] =
      // `foreachFrom` is inclusive: the key a walk goes on from was visited already
      if last.contains(key) then
        Future.unit
      else
        last = Some(key)
        Future.delegate(consider(key, state)).recover { case e => failure.set(Some(e)) }

    private def consider(key: Key, state: ValueState): Future[Unit] =
      report = report.copy(examined = report.examined + 1)
      RecordCodec.decodeIndexEntry(state.value.bytes) match
        case IndexEntry.Removed(_) =>
          report = report.copy(tombstones = report.tombstones + 1)
          TombstoneDeletion.deletable(state, now(), minAge, registered) match
            case None =>
              report = report.copy(skipped = report.skipped + 1)
              Future.unit
            case Some(_) =>
              batch :+= key -> state.revision
              if batch.size >= batchSize then
                flush().flatMap(_ => CommitLoop.delay(batchPause))
              else
                Future.unit
        case _ => Future.unit

    /** Deletes the gathered keys, if any, in one transaction */
    private def flush(): Future[Unit] =
      if batch.isEmpty then
        Future.unit
      else
        val keys = batch
        batch = Vector.empty
        TombstoneDeletion.deleteBatch(db, kind, keys).map: deleted =>
          if deleted then
            report = report.copy(deleted = report.deleted + keys.size)
          else
            report = report.copy(skipped = report.skipped + keys.size)
