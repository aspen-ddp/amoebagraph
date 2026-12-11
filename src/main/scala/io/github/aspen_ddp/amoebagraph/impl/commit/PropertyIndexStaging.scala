package io.github.aspen_ddp.amoebagraph.impl.commit

import io.github.aspen_ddp.amoebagraph.{GraphDatabase, GraphId}
import io.github.aspen_ddp.amoebagraph.impl.Limits
import io.github.aspen_ddp.amoebagraph.impl.index.{IndexCatalog, IndexKeys, IndexTrees}
import io.github.aspen_ddp.amoebagraph.impl.records.{LabelEntry, RecordCodec}
import io.github.aspen_ddp.aspen.client.Transaction
import io.github.aspen_ddp.aspen.client.tkvl.{KeyNotAbsent, KeyNotAtRevision, TKVLInsert}
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, Value}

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
  * Each index tree gets one batch. A non-unique index deletes the key of the old value (no requirement: the key holds
  * the vertex's id, and the vertex's property changes are serialised by the object holding the property, written at
  * its revision as read; a durable removal, which writes neither, is met by the shared guard of the vertex's key in
  * the vertex index, `AttemptPlan.vertexIndexGuards`) and inserts that of the new value, its entry the vertex's
  * pointer and creating token. A vertex removed and created again under one label with one value deletes nothing:
  * the insert overwrites its entry. Unique indexes are staged as non-unique ones for now. An index tree is created with its first node, so a batch
  * never rewrites the tree's host.
  */
private[commit] class PropertyIndexStaging(db: GraphDatabase, bytes: StagedBytes):

  import CommitAttempt.sequentially

  private given ExecutionContext = db.client.clientContext

  /** @param pointers the pointer of each vertex the plan creates, or changes and does not remove */
  def stage(plan: AttemptPlan, pointers: Map[GraphId, DataObjectPointer], token: UUID)
           (using Transaction): Future[Unit] =
    plan.catalog.values.foreach: read =>
      bytes.add(IndexCatalog.labelKey(read.label).bytes.length + Limits.PairOverhead)
      IndexCatalog.guard(db.indexCatalog, read)
    val byTree = plan.indexChanges.groupBy(_.definition.host)
    sequentially(byTree.toVector.sortBy(_._1.id.toString)): (host, changes) =>
      val inserts = changes.flatMap: c =>
        c.newValue.map: value =>
          TKVLInsert(IndexKeys.entryKey(value, c.id), Value(RecordCodec.encode(LabelEntry(pointers(c.id), token))))
      val inserted = inserts.map(_.key).toSet
      val deletes = changes.flatMap(c => c.oldValue.map(IndexKeys.entryKey(_, c.id))).filterNot(inserted).distinct
      inserts.foreach(i => bytes.add(i.key.bytes.length.toLong + i.value.bytes.length + Limits.PairOverhead))
      deletes.foreach(k => bytes.add(k.bytes.length))
      IndexTrees.tree(db.client, host).flatMap(_.prepareUpdates(inserts.toList, deletes.toList))
    .map(_ => ())
    .recoverWith:
      case e @ (_: KeyNotAtRevision | _: KeyNotAbsent) =>
        Future.failed(Collided(s"a property index changed under the commit: $e"))
