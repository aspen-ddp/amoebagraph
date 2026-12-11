package io.github.aspen_ddp.amoebagraph.impl.commit

import io.github.aspen_ddp.amoebagraph.{GraphDatabase, GraphId}
import io.github.aspen_ddp.amoebagraph.impl.{Indexes, Limits}
import io.github.aspen_ddp.amoebagraph.impl.index.{IndexCatalog, IndexKeys, IndexTrees}
import io.github.aspen_ddp.amoebagraph.impl.records.{LabelEntry, RecordCodec}
import io.github.aspen_ddp.aspen.client.{ConflictingRequirements, Transaction}
import io.github.aspen_ddp.aspen.client.tkvl.{KeyNotAbsent, KeyNotAtRevision, TKVLInsert}
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, Value}
import io.github.aspen_ddp.aspen.common.transaction.SharedKeyGuard

import java.util.UUID
import scala.concurrent.{ExecutionContext, Future}

/** Stages a commit's changes to its vertices' property indexes (`AttemptPlan.indexChanges`), and guards the catalog key
  * of each label the plan read (`AttemptPlan.catalog`). Used for one staging pass.
  *
  * The guard is a standalone shared guard, at the key's revision as read or absent (`IndexCatalog.guard`): any number
  * of commits of one label proceed together, while a declaration, a drop or a build's change of state, which write
  * the key, collides with each of them. Commits never write the catalog. A guard that fails is a collision, not a
  * `ReadConflict`, as the catalog is no part of what the caller read: the next attempt reads the key again, and
  * maintains the indexes it then finds.
  *
  * Each index tree gets one batch. A non-unique index deletes the key of the old value and inserts that of the new
  * value, its entry the vertex's pointer and creating token. The delete needs no requirement: the key holds the
  * vertex's id, and the vertex's property changes are serialised by the object holding the property, written at its
  * revision as read. A durable removal writes neither the vertex nor its tree: it shared-locks what holds its indexed
  * values instead (`AttemptPlan.indexLocks`), and a property change guards the vertex's key in the vertex index
  * (`AttemptPlan.vertexIndexGuards`), so the two collide whichever commits first. A vertex removed and created again
  * under one label with one value deletes nothing: the insert overwrites its entry. Unique indexes are staged as
  * non-unique ones for now. An index tree is created with its first node, so a batch never rewrites the tree's host.
  */
private[commit] class PropertyIndexStaging(db: GraphDatabase, validation: ReadValidation, bytes: StagedBytes):

  import CommitAttempt.sequentially

  private given ExecutionContext = db.client.clientContext

  /** @param pointers the pointer of each vertex the plan creates, or changes and does not remove
    * @param token the commit's token: the creating token of the vertices it creates
    */
  def stage(plan: AttemptPlan, pointers: Map[GraphId, DataObjectPointer], token: UUID)
           (using tx: Transaction): Future[Unit] =
    plan.catalog.values.foreach: read =>
      bytes.add(IndexCatalog.labelKey(read.label).bytes.length + Limits.PairOverhead)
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
      val inserts = changes.flatMap: c =>
        c.newValue.map: value =>
          val entry = LabelEntry(pointers(c.id), c.token.getOrElse(token))
          TKVLInsert(IndexKeys.entryKey(value, c.id), Value(RecordCodec.encode(entry)))
      val inserted = inserts.map(_.key).toSet
      val deletes = changes.flatMap(c => c.oldValue.map(IndexKeys.entryKey(_, c.id))).filterNot(inserted).distinct
      inserts.foreach(i => bytes.add(i.key.bytes.length.toLong + i.value.bytes.length + Limits.PairOverhead))
      deletes.foreach(k => bytes.add(k.bytes.length))
      IndexTrees.tree(db.client, host).flatMap(_.prepareUpdates(inserts.toList, deletes.toList))
    .map(_ => ())
    .recoverWith:
      // Defensive: these batches carry no requirement, and a catalog guard that fails does so at commit, as
      // `TransactionAborted`, already a collision
      case e @ (_: KeyNotAtRevision | _: KeyNotAbsent) =>
        Future.failed(Collided(s"a property index changed under the commit: $e"))
