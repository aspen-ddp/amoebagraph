package io.github.aspen_ddp.amoebagraph.impl.index

import com.google.protobuf.ByteString
import io.github.aspen_ddp.amoebagraph.{GraphDatabase, IndexState, IndexedElement}
import io.github.aspen_ddp.amoebagraph.impl.{IndexKind, ObjectReads, PropertyTree, ReadVertex}
import io.github.aspen_ddp.amoebagraph.impl.commit.Collided
import io.github.aspen_ddp.amoebagraph.impl.records.{BuildProgress, LabelEntry, PropertySet, RecordCodec, StoredValue, UniqueEntry}
import io.github.aspen_ddp.aspen.client.{InvalidObject, Transaction}
import io.github.aspen_ddp.aspen.client.tkvl.{TKVLInsert, TieredKeyValueList}
import io.github.aspen_ddp.aspen.common.objects.{Key, KeyAlreadyExists, ObjectPointer, ObjectRevision, Value}

import java.util.UUID
import java.util.concurrent.atomic.AtomicReference
import scala.concurrent.{ExecutionContext, Future}

/** Where a build stands after a step */
enum BuildOutcome:
  case Continue
  /** The definition is Ready or Failed, or gone */
  case Finished

/** The build of a property index over the vertices its label had when it was declared (an edge index's: the edges,
  * `EdgeBuildStep`). Each step walks the next batch of the label's tree from the progress kept under the index host's
  * `build` key (`IndexTrees`), and enters the vertices that hold the key in one transaction. That
  * transaction shared-locks each such vertex, and the property tree node holding the value, at its revision as read,
  * so it commits only if the values are still those read; guards each
  * such vertex's key in the vertex index at its revision as read, shared, so a durable removal of the vertex (which
  * tombstones the key and leaves the vertex as it is) aborts it; guards the label's catalog key, so a drop or a failure
  * of the index stops it; and updates the `build` key at its revision as read, its pin, so two runners never apply one
  * step twice. A write of the definition's state (Ready, Failed) is a transaction of its own, the catalog write its
  * pin. A Failed write also shared-locks the objects holding the values that failed the index, at their revisions as
  * read, so a value changed since it was read aborts it: the step then raced, and is run again.
  *
  * Commits made during the build are not seen here: they maintain the index themselves, and an entry the build writes
  * again is the same entry.
  */
object IndexBuild:

  /** One step of the build of index `uuid` of (label, key) of `element`s in database `db`, indexing at most `batch`
    * vertices or edges
    */
  def step(db: GraphDatabase, element: IndexedElement, label: String, key: String, uuid: UUID,
           batch: Int): Future[BuildOutcome] =
    runStep(db, element, label, key, uuid, batch, () => Future.unit)

  /** `step`, running `beforeFailure` before the transaction that writes the index Failed is staged, and
    * `beforeCommit` before the transaction that enters a batch is: tests change a value, or remove a vertex, there
    */
  private[amoebagraph] def runStep(db: GraphDatabase, element: IndexedElement, label: String, key: String, uuid: UUID,
                                   batch: Int, beforeFailure: () => Future[Unit],
                                   beforeCommit: () => Future[Unit] = () => Future.unit): Future[BuildOutcome] =
    given ExecutionContext = db.client.clientContext
    IndexCatalog.read(db.client, db.indexCatalog, element, label).flatMap: catalog =>
      catalog.definitions.find(_.uuid == uuid) match
        case Some(d) if d.state == IndexState.Building =>
          IndexTrees.readProgress(db.client, d.host).flatMap: read =>
            if !read.progress.started then
              start(db, catalog, d, read)
            else
              element match
                case IndexedElement.Vertex =>
                  new BuildStep(db, catalog, d, read, batch, beforeFailure, beforeCommit).run()
                case IndexedElement.Edge =>
                  // Read after the progress: an edge dangling by then is skipped, as its cleanup may have passed
                  db.reads.removals().flatMap: register =>
                    new EdgeBuildStep(db, catalog, d, read, register, batch, beforeFailure, beforeCommit).run()
        case _ => Future.successful(BuildOutcome.Finished)

  /** The label index of `element`s' labels */
  private def labelKind(element: IndexedElement): IndexKind = element match
    case IndexedElement.Vertex => IndexKind.VertexLabel
    case IndexedElement.Edge => IndexKind.EdgeLabel

  /** The first step: takes the host of the label's tree as it is now. A label with no tree has nothing to index */
  private def start(db: GraphDatabase, catalog: LabelIndexes, d: IndexDefinition, read: ReadProgress)
                   (using ExecutionContext): Future[BuildOutcome] =
    db.reads.labelHostRead(labelKind(catalog.element), catalog.label).flatMap:
      case None => setState(db, catalog, d, IndexState.Ready)
      case Some(lh) =>
        db.client.transact: tx =>
          given Transaction = tx
          IndexCatalog.guard(db.indexCatalog, catalog)
          IndexTrees.stageProgress(d.host, read, read.progress.copy(started = true, labelHost = Some(lh.host)))
          Future.unit
        .map(_ => BuildOutcome.Continue)

  /** The next entries of the label's tree after the last one done (`read`), at most `batch`. A label tree found
    * deleted has none: the sweep deletes only an empty tree, and a newer tree of the label holds only vertices or
    * edges added since the declaration, whose commits maintain the index
    */
  private[index] def walk(db: GraphDatabase, d: IndexDefinition, read: ReadProgress, batch: Int)
                         (using ExecutionContext): Future[Vector[(Key, LabelEntry)]] =
    val labelHost = read.progress.labelHost.getOrElse(
      throw IllegalStateException(s"the build of index ${d.uuid} started without a label tree"))
    val last = read.progress.lastKey.map(b => Key(b.toByteArray))
    val taken = AtomicReference(Vector.empty[(Key, LabelEntry)])
    db.indexes.labelTree(labelHost).flatMap: tree =>
      tree.foreachFrom(last.getOrElse(Key.AbsoluteMinimum), (_, k, vs) =>
        if !last.contains(k) && taken.get.size < batch then
          taken.updateAndGet(_ :+ (k -> ObjectReads.labelEntry(vs.value)))
        Future.unit,
        () => taken.get.size >= batch)
    .map(_ => taken.get)
    .recoverWith:
      case e: InvalidObject if e.provesDeletion =>
        db.client.readMetadataOptional(labelHost).flatMap:
          case None => Future.successful(Vector())
          case Some(_) => Future.failed(e)

  /** The progress after a batch whose last label tree key is `last`, `entered` of whose entries hold the key */
  private[index] def advanced(read: ReadProgress, last: Key, entered: Int): BuildProgress =
    read.progress.copy(lastKey = Some(ByteString.copyFrom(last.bytes)), indexed = read.progress.indexed + entered)

  /** A value's size in bytes */
  private[index] def size(v: StoredValue): Int = v match
    case StoredValue.Inline(bytes) => bytes.size
    case StoredValue.Large(_, size) => size

  /** Whether the value is over the limit of indexed values: a large value always is */
  private[index] def tooLarge(v: StoredValue, limit: Int): Boolean = v match
    case StoredValue.Inline(bytes) => bytes.size > limit
    case StoredValue.Large(_, _) => true

  /** The bytes of a value that is not too large */
  private[index] def bytes(v: StoredValue): ByteString = v match
    case StoredValue.Inline(bytes) => bytes
    case StoredValue.Large(_, _) => throw IllegalStateException("a large value is never indexed")

  /** The value of property `key` in `props`, with the property tree node holding it, at its revision as read, when
    * the properties are in a tree: the value is read from the node a step locks, so the lock covers the value as read
    */
  private[index] def lockedValue(db: GraphDatabase, props: PropertySet, key: String)(using ExecutionContext)
      : Future[Option[(StoredValue, Option[(ObjectPointer, ObjectRevision)])]] = props match
    case PropertySet.Embedded(entries) =>
      Future.successful(entries.get(key).map(_ -> None))
    case PropertySet.Tree(host) =>
      val propertyKey = PropertyTree.key(key)
      db.reads.propertyTree(host).flatMap(_.getContainingNode(propertyKey)).map: onode =>
        onode.flatMap: node =>
          node.get(propertyKey).map(v => PropertyTree.storedValue(v) -> Some(node.pointer -> node.revision))

  /** Writes the definition's state at the catalog key's revision as read, in a transaction of its own, which also
    * shared-locks each of `locks` at its revision: the objects holding what the state was decided from
    */
  private[index] def setState(db: GraphDatabase, catalog: LabelIndexes, d: IndexDefinition, state: IndexState,
                              locks: Seq[(ObjectPointer, ObjectRevision)] = Nil)
                             (using ExecutionContext): Future[BuildOutcome] =
    db.client.transact: tx =>
      given Transaction = tx
      locks.distinct.foreach((p, r) => tx.sharedLockRevision(p, r))
      IndexCatalog.stageWrite(db.indexCatalog, catalog,
        catalog.definitions.map(x => if x.uuid == d.uuid then x.copy(state = state) else x))
      Future.unit
    .map(_ => BuildOutcome.Finished)

/** A vertex of a batch that holds the key: as read, its label tree entry, its value, the property tree node
  * holding the value when its properties are in a tree, and the revision of its vertex index key as read
  */
private final case class Found(vertex: ReadVertex, entry: LabelEntry, value: StoredValue,
                               node: Option[(ObjectPointer, ObjectRevision)], index: ObjectRevision):
  /** The objects holding the value, each at its revision as read */
  def locks: Seq[(ObjectPointer, ObjectRevision)] = (vertex.pointer -> vertex.state.revision) +: node.toSeq

/** A step of a started build, `read` its progress */
private final class BuildStep(db: GraphDatabase, catalog: LabelIndexes, d: IndexDefinition, read: ReadProgress,
                              batch: Int, beforeFailure: () => Future[Unit], beforeCommit: () => Future[Unit])
                             (using ExecutionContext):

  import IndexBuild.{bytes, size}

  private val client = db.client
  private val limit = db.config.indexedValueLimit

  private def tooLarge(v: StoredValue) = IndexBuild.tooLarge(v, limit)

  def run(): Future[BuildOutcome] =
    IndexBuild.walk(db, d, read, batch).flatMap: taken =>
      if taken.isEmpty then
        IndexBuild.setState(db, catalog, d, IndexState.Ready)
      else
        Future.sequence(taken.map((_, entry) => found(entry))).flatMap: founds =>
          val fs = founds.flatten
          fs.find(f => tooLarge(f.value)) match
            case Some(f) =>
              fail(s"value of ${size(f.value)} bytes over the limit of $limit bytes", f.locks)
            case None =>
              val progress = IndexBuild.advanced(read, taken.last._1, fs.size)
              IndexTrees.tree(client, d.host).flatMap(tree => enter(tree, fs, progress))

  /** Writes the index Failed, locking `locks`, the objects holding the values that failed it, as read */
  private def fail(reason: String, locks: Seq[(ObjectPointer, ObjectRevision)]): Future[BuildOutcome] =
    beforeFailure().flatMap(_ => IndexBuild.setState(db, catalog, d, IndexState.Failed(reason), locks))

  /** The vertex of the label tree entry, if it still exists as that entry's and holds the key */
  private def found(entry: LabelEntry): Future[Option[Found]] =
    db.reads.readVertex(entry.pointer).map(Some(_))
      .recover { case e: InvalidObject if e.provesDeletion => None }
      .flatMap:
        case Some(rv) if rv.record.token == entry.token =>
          // Read after the vertex: a key no longer holding it is of a vertex removed since, which is not entered
          db.reads.indexEntry(IndexKind.Vertex, rv.record.id).flatMap:
            case Some(index) if index.entry.live.exists(_.id == rv.pointer.id) =>
              IndexBuild.lockedValue(db, rv.record.properties, d.propertyKey).map(_.map: (v, node) =>
                Found(rv, entry, v, node, index.revision))
            case _ => Future.successful(None)
        case _ => Future.successful(None)

  /** Enters the batch's vertices into the index, as the index is unique or not */
  private def enter(tree: TieredKeyValueList, fs: Vector[Found], progress: BuildProgress)
      : Future[BuildOutcome] =
    if !d.unique then
      val inserts = fs.map: f =>
        TKVLInsert(IndexKeys.entryKey(bytes(f.value), f.vertex.record.id),
          Value(RecordCodec.encode(LabelEntry(f.vertex.pointer, f.vertex.record.token))))
      commit(tree, inserts, fs, progress)
    else
      val duplicated = fs.groupBy(f => bytes(f.value)).values.filter(_.size > 1).flatten.toSeq
      if duplicated.nonEmpty then
        fail("duplicate value", duplicated.flatMap(_.locks))
      else
        uniqueInserts(tree, fs).flatMap(commit(tree, _, fs, progress)).recoverWith:
          case e: KeyAlreadyExists => duplicate(tree, e, fs)

  /** A unique entry for each vertex, each requiring its key absent, but those the index already holds for the vertex */
  private def uniqueInserts(tree: TieredKeyValueList, fs: Vector[Found]): Future[Vector[TKVLInsert]] =
    Future.sequence(fs.map: f =>
      val key = IndexKeys.uniqueKey(bytes(f.value))
      tree.get(key).map: held =>
        if held.exists(vs => names(RecordCodec.decodeUniqueEntry(vs.value.bytes), f)) then
          None
        else
          val entry = UniqueEntry(f.vertex.record.id, f.vertex.pointer, f.vertex.record.token)
          Some(TKVLInsert(key, Value(RecordCodec.encode(entry)), requireDoesNotExist = true)))
    .map(_.flatten)

  private def names(e: UniqueEntry, f: Found): Boolean =
    e.id == f.vertex.record.id && e.token == f.vertex.record.token

  /** The unique key `e` names is held. When the entry names another vertex that, read afresh, holds the value, the
    * index fails, locking both vertices' values as read. Otherwise (the entry is gone, is this vertex's, or names a
    * vertex that no longer holds the value) the step raced: it fails `Collided`, and is run again
    */
  private def duplicate(tree: TieredKeyValueList, e: KeyAlreadyExists, fs: Vector[Found]): Future[BuildOutcome] =
    def raced = Future.failed(Collided(s"the unique index key the build inserts is held: ${e.getMessage}"))
    fs.find(f => IndexKeys.uniqueKey(bytes(f.value)) == e.key) match
      case None => raced
      case Some(ours) =>
        tree.get(e.key).flatMap: held =>
          held.map(vs => RecordCodec.decodeUniqueEntry(vs.value.bytes)).filterNot(names(_, ours)) match
            case None => raced
            case Some(entry) =>
              found(LabelEntry(entry.pointer, entry.token)).flatMap:
                case Some(other) if other.vertex.record.id == entry.id && !tooLarge(other.value) &&
                    bytes(other.value) == bytes(ours.value) =>
                  fail("duplicate value", ours.locks ++ other.locks)
                case _ => raced

  private def commit(tree: TieredKeyValueList, inserts: Vector[TKVLInsert], fs: Vector[Found],
                     progress: BuildProgress): Future[BuildOutcome] =
    beforeCommit().flatMap: _ =>
      client.transact: tx =>
        given Transaction = tx
        fs.foreach: f =>
          tx.sharedLockRevision(f.vertex.pointer, f.vertex.state.revision)
          f.node.foreach((node, revision) => tx.sharedLockRevision(node, revision))
        IndexCatalog.guard(db.indexCatalog, catalog)
        IndexTrees.stageProgress(d.host, read, progress)
        // Each vertex's key in the vertex index, guarded at its revision as read: a durable removal of the vertex
        // tombstones it, and writes nothing else the step locks
        val ids = fs.map(f => ObjectReads.idKey(f.vertex.record.id) -> f.index).toList
        for
          _ <- db.indexes.tree(IndexKind.Vertex).flatMap(_.prepareGuardKeys(ids, Nil))
          _ <- if inserts.isEmpty then Future.unit else tree.prepareUpdates(inserts.toList, Nil)
        yield ()
      .map(_ => BuildOutcome.Continue)
