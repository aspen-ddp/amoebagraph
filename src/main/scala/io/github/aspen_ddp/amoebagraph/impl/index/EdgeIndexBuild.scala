package io.github.aspen_ddp.amoebagraph.impl.index

import io.github.aspen_ddp.amoebagraph.{GraphDatabase, GraphId, IndexState, IndexedElement}
import io.github.aspen_ddp.amoebagraph.impl.{IndexKind, ObjectReads, ReadVertex, RemovalRegister}
import io.github.aspen_ddp.amoebagraph.impl.commit.Collided
import io.github.aspen_ddp.amoebagraph.impl.records.{BuildProgress, EdgeCopy, EdgeIndexEntry, EdgeSet, IndexEntry, LabelEntry, RecordCodec, StoredValue}
import io.github.aspen_ddp.aspen.client.{InvalidObject, Transaction}
import io.github.aspen_ddp.aspen.client.tkvl.{TKVLInsert, TieredKeyValueList}
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, Key, KeyAlreadyExists, ObjectPointer, ObjectRevision, Value}

import scala.concurrent.{ExecutionContext, Future}

/** An edge of a batch that holds the key: its id, its outgoing vertex as read, the object holding its out copy (the
  * vertex, or the overflow node) at its revision as read, the copy, its value, the property tree node holding the
  * value when its properties are in a tree, and the revision of its edge index key as read
  */
private final case class FoundEdge(id: GraphId, out: ReadVertex, holder: (ObjectPointer, ObjectRevision),
                                   copy: EdgeCopy, value: StoredValue, node: Option[(ObjectPointer, ObjectRevision)],
                                   index: ObjectRevision):
  /** The objects holding the edge and its value, each at its revision as read */
  def locks: Seq[(ObjectPointer, ObjectRevision)] = holder +: node.toSeq

  def entry: EdgeIndexEntry = EdgeIndexEntry(id, out.record.id, out.pointer, copy.otherId, copy.other, copy.token)

  /** Whether an index entry names this edge: its id and creating token */
  def names(e: HeldEntry): Boolean = e.id == id && e.token == copy.token

/** A step of a started build of an edge index, `read` its progress and `register` the removal register as read after
  * it. As the vertex step (`BuildStep`), for the label's edges: each entry of the edge label's tree names the edge's
  * outgoing vertex, in whose out list (embedded, or along its overflow list from the head) the step finds the edge's
  * copy. An edge is skipped when it has no copy there of its creating token, when its edge index key no longer names
  * it, when the register names an end of it (it dangles: lookups hide it, and its cleanup may have passed it), or
  * when it does not hold the key.
  *
  * The step's transaction shared-locks the object holding each out copy and each property tree node holding a value,
  * at their revisions as read: every change of an edge's embedded properties, and its removal, rewrites both copies;
  * a change in its property tree rewrites the node; a copy moved between overflow nodes rewrites the node it leaves.
  * It guards each edge's edge index key at its revision as read, shared (a durable cleanup tombstones it), the edge
  * catalog key, and updates the `build` key, its pin. A unique key held by a dangling edge is overwritten at its
  * revision as read, as a commit claims it.
  */
private final class EdgeBuildStep(db: GraphDatabase, catalog: LabelIndexes, d: IndexDefinition, read: ReadProgress,
                                  register: RemovalRegister, batch: Int, beforeFailure: () => Future[Unit],
                                  beforeCommit: () => Future[Unit])(using ExecutionContext):

  import IndexBuild.{bytes, size}

  private val client = db.client
  private val limit = db.config.indexedValueLimit

  private def tooLarge(v: StoredValue) = IndexBuild.tooLarge(v, limit)

  def run(): Future[BuildOutcome] =
    IndexBuild.walk(db, d, read, batch).flatMap: taken =>
      if taken.isEmpty then
        IndexBuild.setState(db, catalog, d, IndexState.Ready)
      else
        Future.sequence(taken.map((k, entry) => found(ObjectReads.keyId(k), entry))).flatMap: founds =>
          val fs = founds.flatten
          fs.find(f => tooLarge(f.value)) match
            case Some(f) =>
              fail(s"value of ${size(f.value)} bytes over the limit of $limit bytes", f.locks)
            case None =>
              val progress = IndexBuild.advanced(read, taken.last._1, fs.size)
              IndexTrees.tree(client, d.host).flatMap(tree => enter(tree, fs, progress))

  /** Writes the index Failed, locking `locks`, the objects holding the values that failed it, as read */
  private def fail(reason: String, locks: Seq[(ObjectPointer, ObjectRevision)]): Future[BuildOutcome] =
    distinct(locks).flatMap: ls =>
      beforeFailure().flatMap(_ => IndexBuild.setState(db, catalog, d, IndexState.Failed(reason), ls))

  /** The locks, once each. Two reads of one object at different revisions (it changed between the reads of two
    * edges it holds): the step raced
    */
  private def distinct(locks: Seq[(ObjectPointer, ObjectRevision)]): Future[Seq[(ObjectPointer, ObjectRevision)]] =
    val ls = locks.distinct
    if ls.map(_._1.id).distinct.size == ls.size then Future.successful(ls)
    else Future.failed(Collided("an object holding edges of the batch changed between their reads"))

  /** The edge `id` of the label tree entry, if it still exists as that entry's, is not dangling and holds the key */
  private def found(id: GraphId, entry: LabelEntry): Future[Option[FoundEdge]] =
    if register.names(entry.pointer) then
      Future.successful(None)
    else
      outCopy(entry.pointer, id, entry).flatMap:
        case Some((rv, holder, copy)) if !register.dangling(copy) =>
          // Read after the copy: a key no longer naming the edge is of an edge removed since, which is not entered
          db.reads.indexEntry(IndexKind.Edge, id).flatMap:
            case Some(index) if names(index.entry, rv.pointer, copy) =>
              IndexBuild.lockedValue(db, copy.properties, d.propertyKey).map(_.map: (v, node) =>
                FoundEdge(id, rv, holder, copy, v, node, index.revision))
            case _ => Future.successful(None)
        case _ => Future.successful(None)

  private def names(e: IndexEntry, out: DataObjectPointer, copy: EdgeCopy): Boolean = e match
    case IndexEntry.Live(p, token) => p.id == out.id && token == copy.token
    case IndexEntry.Removed(_) => false

  /** The copy of edge `id` of the entry's creating token in the out list of the vertex at `ptr`, with the vertex as
    * read and the object holding the copy (the vertex, or the overflow node) at its revision as read. None if the
    * vertex is deleted or holds no such copy. An overflow list is read only as far as the node holding the copy, and
    * again from the vertex when a node of it was deleted under the read, up to `ObjectReads.MaxRereads` times; after
    * that the step raced
    */
  private def outCopy(ptr: DataObjectPointer, id: GraphId, entry: LabelEntry)
      : Future[Option[(ReadVertex, (ObjectPointer, ObjectRevision), EdgeCopy)]] =
    def holds(c: EdgeCopy) = c.edgeId == id && c.token == entry.token
    def attempt(n: Int): Future[Option[(ReadVertex, (ObjectPointer, ObjectRevision), EdgeCopy)]] =
      db.reads.readVertex(ptr).map(Some(_))
        .recover { case e: InvalidObject if e.provesDeletion => None }
        .flatMap:
          case None => Future.successful(None)
          case Some(rv) =>
            rv.record.edges match
              case EdgeSet.Embedded(out, _) =>
                Future.successful(out.find(holds).map(c => (rv, rv.pointer -> rv.state.revision, c)))
              case EdgeSet.Overflow(outHead, _) =>
                db.reads.listNodes(outHead, _.last.node.edges.exists(holds)).map: nodes =>
                  nodes.lastOption.flatMap: rn =>
                    rn.node.edges.find(holds).map(c => (rv, rn.pointer -> rn.state.revision, c))
                .recoverWith:
                  case e: InvalidObject if e.provesDeletion =>
                    if n < ObjectReads.MaxRereads then attempt(n + 1)
                    else Future.failed(Collided(s"the out list of the vertex of edge $id changed under each read"))
    attempt(1)

  /** Enters the batch's edges into the index, as the index is unique or not */
  private def enter(tree: TieredKeyValueList, fs: Vector[FoundEdge], progress: BuildProgress): Future[BuildOutcome] =
    def value(f: FoundEdge) = Value(RecordCodec.encode(f.entry))
    if !d.unique then
      val inserts = fs.map(f => TKVLInsert(IndexKeys.entryKey(bytes(f.value), f.id), value(f)))
      commit(tree, inserts, fs, progress)
    else
      val duplicated = fs.groupBy(f => bytes(f.value)).values.filter(_.size > 1).flatten.toSeq
      if duplicated.nonEmpty then
        // The register afresh, as `duplicate` reads it: an edge dangling since the step read it holds no value
        db.reads.removals().flatMap: now =>
          if duplicated.exists(f => now.names(f.out.pointer) || now.dangling(f.copy)) then
            Future.failed(Collided("an edge of the batch holding a duplicated value dangles since the step read it"))
          else
            fail("duplicate value", duplicated.flatMap(_.locks))
      else
        uniqueInserts(tree, fs, value).flatMap(commit(tree, _, fs, progress)).recoverWith:
          case e: KeyAlreadyExists => duplicate(tree, e, fs)

  /** A unique entry for each edge, each requiring its key absent, but none for a key naming the edge already, and a
    * key held by a dangling edge overwritten at its revision as read
    */
  private def uniqueInserts(tree: TieredKeyValueList, fs: Vector[FoundEdge], value: FoundEdge => Value)
      : Future[Vector[TKVLInsert]] =
    Future.sequence(fs.map: f =>
      val key = IndexKeys.uniqueKey(bytes(f.value))
      tree.get(key).map:
        case Some(vs) =>
          val held = HeldEntry.of(IndexedElement.Edge, true, key, vs.value.bytes)
          if f.names(held) then None
          else if held.pointers.exists(register.names) then
            Some(TKVLInsert(key, value(f), requiredRevision = Some(vs.revision)))
          else
            Some(TKVLInsert(key, value(f), requireDoesNotExist = true))
        case None =>
          Some(TKVLInsert(key, value(f), requireDoesNotExist = true)))
    .map(_.flatten)

  /** The unique key `e` names is held. When the entry names another edge that, read afresh, holds the value and is
    * not dangling, read afresh, the index fails, locking both edges' values as read. Otherwise the step raced: it fails
    * `Collided`, and is run again
    */
  private def duplicate(tree: TieredKeyValueList, e: KeyAlreadyExists, fs: Vector[FoundEdge]): Future[BuildOutcome] =
    def raced = Future.failed(Collided(s"the unique index key the build inserts is held: ${e.getMessage}"))
    fs.find(f => IndexKeys.uniqueKey(bytes(f.value)) == e.key) match
      case None => raced
      case Some(ours) =>
        tree.get(e.key).flatMap: held =>
          held.map(vs => RecordCodec.decodeEdgeIndexEntry(vs.value.bytes))
            .filterNot(h => ours.names(HeldEntry(h.id, h.token, Vector(h.out, h.in)))) match
            case None => raced
            case Some(entry) =>
              found(entry.id, LabelEntry(entry.out, entry.token)).flatMap:
                case Some(other) if !tooLarge(other.value) && bytes(other.value) == bytes(ours.value) =>
                  // The register afresh: an edge dangling since the step read it holds no value
                  db.reads.removals().flatMap: now =>
                    if now.names(other.out.pointer) || now.dangling(other.copy) then raced
                    else fail("duplicate value", ours.locks ++ other.locks)
                case _ => raced

  private def commit(tree: TieredKeyValueList, inserts: Vector[TKVLInsert], fs: Vector[FoundEdge],
                     progress: BuildProgress): Future[BuildOutcome] =
    distinct(fs.flatMap(_.locks)).flatMap: locks =>
      beforeCommit().flatMap: _ =>
        client.transact: tx =>
          given Transaction = tx
          locks.foreach((p, r) => tx.sharedLockRevision(p, r))
          IndexCatalog.guard(db.indexCatalog, catalog)
          IndexTrees.stageProgress(d.host, read, progress)
          // Each edge's key in the edge index, guarded at its revision as read: the edge's removal and a durable
          // cleanup of it tombstone it
          val ids = fs.map(f => ObjectReads.idKey(f.id) -> f.index).toList
          for
            _ <- db.indexes.tree(IndexKind.Edge).flatMap(_.prepareGuardKeys(ids, Nil))
            _ <- if inserts.isEmpty then Future.unit else tree.prepareUpdates(inserts.toList, Nil)
          yield ()
        .map(_ => BuildOutcome.Continue)
