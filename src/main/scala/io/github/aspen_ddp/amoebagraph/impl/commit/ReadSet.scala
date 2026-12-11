package io.github.aspen_ddp.amoebagraph.impl.commit

import io.github.aspen_ddp.amoebagraph.GraphDatabase
import io.github.aspen_ddp.amoebagraph.error.ReadConflict
import io.github.aspen_ddp.amoebagraph.impl.{IndexKind, Indexes}
import io.github.aspen_ddp.aspen.client.{ConflictingRequirements, InvalidObject, Transaction}
import io.github.aspen_ddp.aspen.common.transaction.SharedKeyGuard
import io.github.aspen_ddp.aspen.client.tkvl.{KeyNotAbsent, KeyNotAtRevision, TKVLInsert, TieredKeyValueList}
import io.github.aspen_ddp.aspen.common.objects.{Key, KeyAlreadyExists, KeyValueObjectPointer, ObjectId, ObjectPointer, ObjectRevision}

import scala.concurrent.{ExecutionContext, Future}

/** A KeyValue tree whose keys a transaction can read: one of the four indexes, or a label's tree, named by its host */
enum IndexRef:
  case Index(kind: IndexKind)
  case LabelTree(host: KeyValueObjectPointer)

/** What a graph transaction's own reads saw: the revision of each object they read, of each index key they looked up
  * (None: read absent), and of the root key of each property tree they found empty (a tree with no node has no node
  * to record; the first node's creation rewrites the key, which does not change its host's object revision). Only the first read of each is recorded; the transaction's reads read each once
  * (`TransactionReads`), and a second, different revision would fail the commit anyway. Reads served from the
  * transaction's own buffered writes reach nothing, and record nothing.
  *
  * A commit validates it (`ReadValidation`): if any of it changed, the commit fails `ReadConflict`.
  */
final class ReadSet:
  private var objectRevisions = Map.empty[ObjectId, (ObjectPointer, ObjectRevision)]
  private var keyRevisions = Map.empty[(IndexRef, Key), Option[ObjectRevision]]
  private var emptyTreeRevisions = Map.empty[ObjectId, (KeyValueObjectPointer, ObjectRevision)]

  def objects: Map[ObjectId, (ObjectPointer, ObjectRevision)] = synchronized(objectRevisions)

  def keys: Map[(IndexRef, Key), Option[ObjectRevision]] = synchronized(keyRevisions)

  /** The property trees read empty: each one's host, and the revision of the host's root key as read */
  def emptyTrees: Map[ObjectId, (KeyValueObjectPointer, ObjectRevision)] = synchronized(emptyTreeRevisions)

  /** Whether nothing was read */
  def isEmpty: Boolean = synchronized(objectRevisions.isEmpty && keyRevisions.isEmpty && emptyTreeRevisions.isEmpty)

  def recordObject(pointer: ObjectPointer, revision: ObjectRevision): Unit = synchronized:
    if !objectRevisions.contains(pointer.id) then
      objectRevisions += pointer.id -> (pointer, revision)

  def recordKey(tree: IndexRef, key: Key, revision: Option[ObjectRevision]): Unit = synchronized:
    if !keyRevisions.contains((tree, key)) then
      keyRevisions += (tree, key) -> revision

  def recordEmptyTree(host: KeyValueObjectPointer, rootRevision: ObjectRevision): Unit = synchronized:
    if !emptyTreeRevisions.contains(host.id) then
      emptyTreeRevisions += host.id -> (host, rootRevision)


/** How a commit attempt validates a transaction's read set.
  *
  * Index keys are checked in the `prepareUpdates` batch of their tree, with the batch's own writes: a key the batch
  * does not write gets `guardAtRevision` or `guardAbsent`, a shared guard, so transactions that read one key do not
  * collide over it; a key it deletes, `deletesAtRevision`; a key read absent that it deletes, `requireAbsent`, since a
  * guard may not name a key its batch writes; a key it writes at the revision the attempt read, or under
  * `requireDoesNotExist`, is held by that requirement, once the attempt's read is found to equal the caller's.
  *
  * Objects are checked after staging (`validateObjects`): every object read is read again, for its metadata. Revisions
  * never repeat, so an object found at the revision the caller read held it throughout, at the attempt's own read of
  * it as well. Those the transaction does not update get a shared lock at that revision; those it updates are already
  * held by the update, made at the attempt's read's revision, which is the caller's.
  *
  * @param tolerateWritten whether an earlier attempt may have committed. A key the attempt writes, or an object it
  *                        updates, may then have changed by that attempt's own commit, which this attempt replays: the
  *                        change is not a conflict, and the attempt's own requirement on it stands
  * @param applied the keys of the vertices and edges whose removal an earlier attempt is taken to have committed
  *                (`Recognition`): not checked
  */
private[commit] final class ReadValidation(db: GraphDatabase, readSet: ReadSet, tolerateWritten: Boolean,
                                           applied: Set[(IndexRef, Key)] = Set()):

  private given ExecutionContext = db.client.clientContext

  /** The keys read in each tree, with their revisions as read */
  private val keys: Map[IndexRef, Map[Key, Option[ObjectRevision]]] =
    readSet.keys.filterNot((k, _) => applied.contains(k)).toVector
      .groupMap(_._1._1)(e => e._1._2 -> e._2).map((tree, ks) => tree -> ks.toMap)

  /** The trees whose keys were read */
  def trees: Set[IndexRef] = keys.keySet

  /** Whether the object is checked by `validateObjects`, which locks it there unless the transaction updates it */
  def checksObject(pointer: ObjectPointer): Boolean = readSet.objects.contains(pointer.id)

  /** Whether the property tree read empty is checked by `validateObjects`, which guards its root key there */
  def checksEmptyTree(host: KeyValueObjectPointer): Boolean = readSet.emptyTrees.contains(host.id)

  /** Stages a tree's batch of writes, with the keys read in the tree checked alongside them (see above), each check
    * counted in `bytes`. A key read that changed since fails `ReadConflict`; other failures of the batch are left to
    * the caller
    *
    * @param guardAtRevision keys the caller guards at a revision, shared, alongside those the read set adds; one the
    *                        read set or the batch's writes already cover is left to them. A `KeyNotAtRevision` on
    *                        such a key is left to the caller
    */
  def stageBatch(ref: IndexRef, tree: TieredKeyValueList, inserts: List[TKVLInsert], deletes: List[Key],
                 bytes: StagedBytes, guardAtRevision: List[(Key, ObjectRevision)] = Nil)
                (using Transaction): Future[Unit] =
    val read = keys.getOrElse(ref, Map())
    def mismatch = throw ReadConflict()
    val checkedInserts = inserts.map: i =>
      read.get(i.key) match
        case None => i
        case Some(seen) if i.requireDoesNotExist =>
          if seen.isDefined && !tolerateWritten then mismatch
          i
        case Some(seen) if i.requiredRevision.isDefined =>
          if seen != i.requiredRevision && !tolerateWritten then mismatch
          i
        case Some(_) if tolerateWritten => i
        case Some(seen) =>
          // A write that required nothing now requires what the caller read
          seen.fold(i.copy(requireDoesNotExist = true))(rev => i.copy(requiredRevision = Some(rev)))
    val written = inserts.map(_.key).toSet
    val (deletesAtRevision, plainDeletes) = deletes.partitionMap: k =>
      read.get(k) match
        case Some(Some(rev)) => Left(k -> rev)
        case _ => Right(k)
    // Deleting a key read absent is a requirement that it stays absent: there is nothing to delete
    val absentDeletes = plainDeletes.filter(k => read.get(k).contains(None)).toSet
    // A guard may not name a key the batch writes or requires: each key read and unwritten is guarded, and the
    // caller's keys only where the read set and the writes do not cover them already
    val unwritten = read.filter((k, _) => !written.contains(k) && !deletes.contains(k))
    val requireAbsent = absentDeletes.toList
    val guarded = guardAtRevision.filter((k, _) => !read.contains(k) && !written.contains(k) && !deletes.contains(k))
    val guardAt = unwritten.collect { case (k, Some(rev)) => k -> rev }.toList ++ guarded
    val guardAbsent = unwritten.collect { case (k, None) => k }.toList
    if checkedInserts.isEmpty && deletes.isEmpty && guardAt.isEmpty && guardAbsent.isEmpty then
      Future.unit
    else
      bytes.add(guardAt.map(_._1.bytes.length.toLong).sum +
        (requireAbsent ++ guardAbsent).map(_.bytes.length.toLong).sum)
      tree.prepareUpdates(checkedInserts, plainDeletes.filterNot(absentDeletes.contains), deletesAtRevision,
        requireAbsent = requireAbsent, guardAtRevision = guardAt, guardAbsent = guardAbsent)
      .recoverWith:
        case _: KeyNotAbsent => Future.failed(ReadConflict())
        case e: KeyNotAtRevision if read.contains(e.key) => Future.failed(ReadConflict())
        case e: KeyAlreadyExists if read.contains(e.key) => Future.failed(ReadConflict())

  /** Checks each object read, after everything else is staged: an object at a revision other than the one read fails
    * `ReadConflict`, as does one deleted since; one the transaction does not update gets a shared lock at its revision.
    * The root key of each property tree read empty is checked alike, with a shared guard on its host's root key at
    * the revision read, so transactions that read one empty tree do not collide over it. A host the transaction
    * updates needs none: every update of a host requires its root key at the revision the
    * attempt read (a root manager's root change, `Allocation.deleteTreeHost`), which equals the caller's.
    *
    * @param writtenTrees the hosts of the property trees the attempt writes into. After an unknown outcome, a tree
    *                     read empty that one of them has since filled may be the earlier attempt's own write
    */
  def validateObjects(writtenTrees: Set[ObjectId] = Set())(using tx: Transaction): Future[Unit] =
    val objects = readSet.objects.values.toVector
    val trees = readSet.emptyTrees.values.toVector
    for
      objectsNow <- Future.sequence(objects.map((ptr, rev) => ReadValidation.currentRevision(db, ptr)))
      treesNow <- Future.sequence(trees.map((host, _) => ReadValidation.rootRevision(db, host)))
    yield
      def check(ptr: ObjectPointer, rev: ObjectRevision, now: Option[ObjectRevision], written: Boolean)
               (lock: => Unit): Unit =
        if now.contains(rev) then
          if !tx.updates(ptr) then lock
        else if !(tolerateWritten && written) then
          throw ReadConflict()
      objects.zip(objectsNow).foreach:
        case ((ptr, rev), now) => check(ptr, rev, now, tx.updates(ptr))(tx.sharedLockRevision(ptr, rev))
      trees.zip(treesNow).foreach:
        case ((host, rev), now) =>
          check(host, rev, now, tx.updates(host) || writtenTrees.contains(host.id)):
            // Aborts if refused (another guard of the host by this transaction contradicts it), as Aspen's
            // `KVObjectRootManager.prepareGuardEmpty` does
            try tx.guardKeys(host, None, List(SharedKeyGuard.Item.Present(Indexes.RootKey, rev)))
            catch case err: ConflictingRequirements => tx.abortAndThrow(err)

private[commit] object ReadValidation:

  /** The revision of the object now, None if it was deleted */
  def currentRevision(db: GraphDatabase, ptr: ObjectPointer)(using ExecutionContext): Future[Option[ObjectRevision]] =
    db.client.readMetadata(ptr).map(m => Some(m.revision)).recover:
      case e: InvalidObject if e.provesDeletion => None

  /** The revision of a property tree host's root key now, None if the host was deleted */
  def rootRevision(db: GraphDatabase, host: KeyValueObjectPointer)
                  (using ExecutionContext): Future[Option[ObjectRevision]] =
    db.client.read(host).map(kvos => Some(kvos.contents(Indexes.RootKey).revision)).recover:
      case e: InvalidObject if e.provesDeletion => None

  /** Whether anything in the read set has changed since it was read: read afresh, outside any transaction */
  def changed(db: GraphDatabase, readSet: ReadSet)(using ExecutionContext): Future[Boolean] =
    val objects = readSet.objects.values.toVector.map: (ptr, rev) =>
      currentRevision(db, ptr).map(!_.contains(rev))
    val keys = readSet.keys.toVector.map:
      case ((ref, key), rev) =>
        tree(db, ref).flatMap(_.get(key)).map(now => now.map(_.revision) != rev)
    val trees = readSet.emptyTrees.values.toVector.map: (host, rev) =>
      rootRevision(db, host).map(!_.contains(rev))
    Future.sequence(objects ++ keys ++ trees).map(_.exists(identity))

  def tree(db: GraphDatabase, ref: IndexRef): Future[TieredKeyValueList] = ref match
    case IndexRef.Index(kind) => db.indexes.tree(kind)
    case IndexRef.LabelTree(host) => db.indexes.labelTree(host)
