package io.github.aspen_ddp.amoebagraph.impl.commit

import io.github.aspen_ddp.amoebagraph.{GraphDatabase, GraphId, IndexedElement}
import io.github.aspen_ddp.amoebagraph.impl.{Indexes, Limits, RemovalRegister}
import io.github.aspen_ddp.amoebagraph.impl.index.{HeldEntry, IndexCatalog, IndexKeys, IndexTrees}
import io.github.aspen_ddp.amoebagraph.error.UniqueValueInUse
import io.github.aspen_ddp.amoebagraph.impl.records.{EdgeIndexEntry, LabelEntry, RecordCodec, UniqueEntry}
import io.github.aspen_ddp.aspen.client.{ConflictingRequirements, Transaction}
import io.github.aspen_ddp.aspen.client.tkvl.{KeyNotAbsent, KeyNotAtRevision, TKVLInsert}
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, Key, KeyAlreadyExists, KeyValueObjectPointer,
  ObjectRevision, Value}
import io.github.aspen_ddp.aspen.common.transaction.SharedKeyGuard

import java.util.UUID
import scala.concurrent.{ExecutionContext, Future}

/** Stages a commit's changes to its vertices' and edges' property indexes (`AttemptPlan.indexChanges`), and guards the
  * catalog key of each label the plan read (`AttemptPlan.catalog`), vertex and edge labels alike. Used for one staging
  * pass.
  *
  * The guard is a standalone shared guard, at the key's revision as read or absent (`IndexCatalog.guard`): any number
  * of commits of one label proceed together, while a declaration, a drop or a build's change of state, which write
  * the key, collides with each of them. Commits never write the catalog. A guard that fails is a collision, not a
  * `ReadConflict`, as the catalog is no part of what the caller read: the next attempt reads the key again, and
  * maintains the indexes it then finds.
  *
  * Each index tree gets one batch. A non-unique index deletes the key of the old value and inserts that of the new
  * value, its entry the vertex's pointer and creating token (`LabelEntry`), or the edge's id, its ends' ids and
  * pointers, and its creating token (`EdgeIndexEntry`). Every old value's key is bound as the planner read it,
  * in the batch: deleted at its revision as read, or guarded absent when it was read absent. The vertex's property
  * changes are serialised by the object holding the property, written at its revision as read, but a build step only
  * shared-locks that object and writes no revision of it: a step that read the vertex before the commit and enters
  * the old value after the planner read its key would otherwise commit inside the commit's window, its entry left
  * behind by a commit that had nothing to delete. Bound, the key collides with that step whichever order they
  * commit in: a step committing first fails the commit's requirement, a collision whose retry finds the entry and
  * deletes it; a commit committing first fails the step's lock. A durable removal writes neither the vertex nor its
  * tree: it shared-locks what holds its indexed values instead (`AttemptPlan.indexLocks`), and a property change
  * guards the vertex's key in the vertex index (`AttemptPlan.vertexIndexGuards`), so the two collide whichever
  * commits first. An edge's values are serialised the same way, by its copies or its property tree, and a change of
  * them guards the edge's key in the edge index (`AttemptPlan.edgeIndexGuards`, staged with the edge index's batch),
  * which its removal and its durable cleanup tombstone. A vertex or edge removed and created again under one label
  * with one value deletes nothing: the insert
  * overwrites its entry, and that key carries no other requirement. An index tree is created with its first node, so
  * a batch never rewrites the tree's host.
  *
  * A unique index keys each value alone, so its writes are those of `uniqueWrites`, from the keys the planner read: the
  * old value's key is deleted at its revision as read only when its entry names this vertex or edge, and guarded as
  * read otherwise, absent or at its revision, for the same reason as a non-unique key; the new value's key is inserted
  * absent, or at its revision when the entry there is this vertex's or edge's own, one this commit deletes, or an
  * edge's that dangles in the register the plan read (its value is free: the edge is absent to every read, and may
  * stay so for as long as its vertex's cleanup takes). That requirement and the new key's `DoesNotExist` serialise
  * the writers of one value; the overwrite of a dangling edge's entry makes its cleanup's delete of the key, at the
  * revision it read, fail. A new key found held at staging is read again: another live vertex's or edge's entry fails
  * `UniqueValueInUse`; anything else, an edge's that dangles in the register read afresh included, is a collision,
  * whose retry claims it.
  *
  * Each key gets one requirement: a key the batch writes (a value moved between vertices, a vertex removed and
  * created again with its value) is bound by that write, and is not guarded too.
  */
private[commit] class PropertyIndexStaging(db: GraphDatabase, validation: ReadValidation, bytes: StagedBytes):

  import CommitAttempt.sequentially

  private given ExecutionContext = db.client.clientContext

  /** @param pointers the pointer of each vertex the plan creates, or changes and does not remove
    * @param token the commit's token: the creating token of the vertices and edges it creates
    */
  def stage(plan: AttemptPlan, pointers: Map[GraphId, DataObjectPointer], token: UUID)
           (using tx: Transaction): Future[Unit] =
    val entries = Entries(plan, pointers, token)
    plan.catalog.values.foreach: read =>
      bytes.add(IndexCatalog.labelKey(read.element, read.label).bytes.length + Limits.PairOverhead)
      IndexCatalog.guard(db.indexCatalog, read)
    // A transaction holds one requirement per object: an object it updates (a durably removed vertex losing copies),
    // or that the read set's checks lock or guard, is held by that already, at the revision the plan read, or the
    // commit fails
    plan.indexLocks.distinct.foreach:
      case IndexLock.Object(pointer, revision) =>
        if !tx.updates(pointer) && !validation.checksObject(pointer) then
          bytes.add(StagedBytes.DeletionAllowance)
          tx.sharedLockRevision(pointer, revision)
      case IndexLock.EmptyTree(host, revision) =>
        if !tx.updates(host) && !validation.checksEmptyTree(host) then
          bytes.add(StagedBytes.DeletionAllowance)
          try tx.guardKeys(host, None, List(SharedKeyGuard.Item.Present(Indexes.RootKey, revision)))
          catch case err: ConflictingRequirements => tx.abortAndThrow(err)
    val byTree = plan.indexChanges.groupBy(_.definition.host)
    sequentially(byTree.toVector.sortBy(_._1.id.toString)): (host, changes) =>
      if changes.head.definition.unique then stageUnique(host, changes, plan.register, entries, token)
      else stageNonUnique(host, changes, entries)
    .map(_ => ())
    .recoverWith:
      // A key read at a revision, or absent, and changed since: a build step entering an old value after the plan
      // read it, or another commit. One changed after staging fails the commit as `TransactionAborted`, as does a
      // catalog guard, already a collision
      case e @ (_: KeyNotAtRevision | _: KeyNotAbsent) =>
        Future.failed(Collided(s"a property index changed under the commit: $e"))

  /** The entry an index holds for a change's new value. An edge's ends' pointers are the plan's, for a vertex it
    * creates or changes, or else those of the edge as read: its outgoing vertex, and its copy's other end
    */
  private final case class Entries(plan: AttemptPlan, pointers: Map[GraphId, DataObjectPointer], token: UUID):
    private val edgesRead = plan.edges.flatMap(e => e.found.map(e.change.id -> _)).toMap

    def apply(c: IndexChange): Value = c.element match
      case IndexedElement.Vertex =>
        if c.definition.unique then Value(RecordCodec.encode(UniqueEntry(c.id, pointers(c.id), c.entryToken(token))))
        else Value(RecordCodec.encode(LabelEntry(pointers(c.id), c.entryToken(token))))
      case IndexedElement.Edge =>
        val (outId, inId) = c.ends.get
        val read = edgesRead.get(c.id)
        val out = pointers.get(outId).orElse(read.map(_.outVertex.pointer)).get
        val in = pointers.get(inId).orElse(read.map(_.copy.other)).get
        Value(RecordCodec.encode(EdgeIndexEntry(c.id, outId, out, inId, in, c.entryToken(token))))

  private def stageNonUnique(host: KeyValueObjectPointer, changes: Vector[IndexChange], entries: Entries)
                            (using Transaction): Future[Unit] =
    val inserts = changes.flatMap: c =>
      c.newValue.map(value => TKVLInsert(IndexKeys.entryKey(value, c.id), entries(c)))
    val inserted = inserts.map(_.key).toSet
    val old = changes.flatMap(c => c.oldKey.map(_ -> c.oldRevision)).filterNot((k, _) => inserted(k)).distinct
    val deletes = old.collect { case (k, Some(revision)) => k -> revision }
    val absent = old.collect { case (k, None) => k }
    inserts.foreach(i => bytes.add(i.key.bytes.length.toLong + i.value.bytes.length + Limits.PairOverhead))
    deletes.foreach((k, _) => bytes.add(k.bytes.length.toLong + Limits.PairOverhead))
    absent.foreach(k => bytes.add(k.bytes.length.toLong + Limits.PairOverhead))
    IndexTrees.tree(db.client, host).flatMap(_.prepareUpdates(inserts.toList, Nil, deletesAtRevision = deletes.toList,
      guardAbsent = absent.toList))

  private def stageUnique(host: KeyValueObjectPointer, changes: Vector[IndexChange],
                          register: Option[RemovalRegister], entries: Entries, token: UUID)
                         (using Transaction): Future[Unit] =
    // The planner refused the conflicts already
    val element = changes.head.element
    PropertyIndexStaging.uniqueWrites(changes, token, PropertyIndexStaging.dangling(element, register)) match
      case Left(err) => Future.failed(err)
      case Right(writes) => stageUniqueWrites(host, element, writes, entries, token)

  private def stageUniqueWrites(host: KeyValueObjectPointer, element: IndexedElement,
                                writes: PropertyIndexStaging.UniqueWrites, entries: Entries, token: UUID)
                               (using Transaction): Future[Unit] =
    val inserts = writes.claims.map: (c, key, revision) =>
      TKVLInsert(key, entries(c), requireDoesNotExist = revision.isEmpty, requiredRevision = revision)
    inserts.foreach(i => bytes.add(i.key.bytes.length.toLong + i.value.bytes.length + Limits.PairOverhead))
    writes.deletes.foreach((k, _) => bytes.add(k.bytes.length.toLong + Limits.PairOverhead))
    writes.guards.foreach((k, _) => bytes.add(k.bytes.length.toLong + Limits.PairOverhead))
    val guardAt = writes.guards.collect { case (k, Some(revision)) => k -> revision }
    val guardAbsent = writes.guards.collect { case (k, None) => k }
    IndexTrees.tree(db.client, host).flatMap: tree =>
      tree.prepareUpdates(inserts.toList, Nil, writes.deletes.toList, guardAtRevision = guardAt.toList,
          guardAbsent = guardAbsent.toList).recoverWith:
        case e: KeyAlreadyExists =>
          // A new value's key, absent when read, taken since
          def collided = Future.failed(Collided("a unique index key changed after it was read"))
          tree.get(e.key).flatMap: now =>
            val held = now.map(vs => HeldEntry.of(element, true, e.key, vs.value.bytes))
            writes.claims.find(_._2 == e.key).map(_._1) match
              case Some(c) =>
                held.filter(h => h.id != c.id || h.token != c.entryToken(token)) match
                  case Some(other) => freeNow(element, other).flatMap: free =>
                    if free then collided else Future.failed(UniqueValueInUse(c.label, c.definition.propertyKey))
                  case None => collided
              case None => collided

  /** Whether another's entry, found on a key the commit claims, is free to claim now: an edge's whose end the register,
    * read afresh, names. A retry, reading the register again, claims it
    */
  private def freeNow(element: IndexedElement, held: HeldEntry): Future[Boolean] = element match
    case IndexedElement.Vertex => Future.successful(false)
    case IndexedElement.Edge => db.reads.removals().map(r => PropertyIndexStaging.dangling(element, Some(r))(held))

private[commit] object PropertyIndexStaging:

  /** A unique index tree's writes for a commit: each new value's key, with the change claiming it and the revision to
    * insert it at (None: `DoesNotExist`), each old value's key to delete, at its revision as read, and each other old
    * value's key to guard as read, at its revision or absent (None)
    */
  final case class UniqueWrites(claims: Vector[(IndexChange, Key, Option[ObjectRevision])],
                                deletes: Vector[(Key, ObjectRevision)],
                                guards: Vector[(Key, Option[ObjectRevision])] = Vector())

  /** Whether an entry of an index of `element`s is free to claim as `register` (as read) has it: an edge's whose out or
    * in vertex it names. A vertex's never is: a vertex removed durably has its entries deleted in its removal's commit
    */
  def dangling(element: IndexedElement, register: Option[RemovalRegister]): HeldEntry => Boolean = element match
    case IndexedElement.Vertex => _ => false
    case IndexedElement.Edge => held => register.exists(r => held.pointers.exists(r.names))

  /** The writes of one unique index's changes (`IndexChange.oldEntry` and `newEntry` read), or the conflict that no
    * retry can fix.
    *
    * An old key is deleted only when its entry names the vertex or edge (`IndexChange.ownedOldKey`): during a build,
    * one not yet indexed may share its value with an indexed one, whose entry must stay. A new key read absent is
    * inserted under `DoesNotExist`. One read held is inserted at its revision, when its entry is
    *  - this vertex's or edge's own (its id and the entry's creating token): an earlier attempt of unknown outcome
    *    wrote it;
    *  - one another change of this commit deletes: the value moves between vertices or edges, and the delete and the
    *    insert are one insert;
    *  - a `dangling` holder's: an edge with an end being removed durably, absent to every read, whose value is free.
    * Any other holder, or two changes claiming one value, fails `UniqueValueInUse`. An old key the commit neither
    * deletes nor claims is guarded as read: absent, or at its revision when another's entry holds it
    *
    * @param token the commit's token: the creating token of the vertices and edges it creates
    * @param dangling whether an entry read is a dangling holder's (`dangling(element, register)`)
    */
  def uniqueWrites(changes: Vector[IndexChange], token: UUID,
                   dangling: HeldEntry => Boolean): Either[UniqueValueInUse, UniqueWrites] =
    val deleted = changes.flatMap(_.ownedOldKey).toMap
    val claims = changes.flatMap(c => c.newValue.map(v => c -> IndexKeys.uniqueKey(v)))
    def inUse(c: IndexChange) = UniqueValueInUse(c.label, c.definition.propertyKey)
    val twice = claims.groupBy(_._2).values.find(_.size > 1).map(cs => inUse(cs.head._1))
    val resolved = claims.map: (c, key) =>
      c.newEntry match
        case None => Right((c, key, None))
        case Some((entry, revision)) if entry.id == c.id && entry.token == c.entryToken(token) =>
          Right((c, key, Some(revision)))
        case Some((entry, revision)) if deleted.contains(key) || dangling(entry) => Right((c, key, Some(revision)))
        case Some(_) => Left(inUse(c))
    twice.orElse(resolved.collectFirst { case Left(err) => err }) match
      case Some(err) => Left(err)
      case None =>
        val claimed = claims.map(_._2).toSet
        val guards = changes.filter(_.ownedOldKey.isEmpty)
          .flatMap(c => c.oldKey.map(_ -> c.oldEntry.map(_._2)))
          .filterNot((k, _) => claimed(k) || deleted.contains(k)).distinct
        Right(UniqueWrites(resolved.collect { case Right(w) => w },
          deleted.toVector.filterNot((k, _) => claimed(k)), guards))
