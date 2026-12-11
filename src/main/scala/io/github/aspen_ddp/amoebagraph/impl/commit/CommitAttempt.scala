package io.github.aspen_ddp.amoebagraph.impl.commit

import io.github.aspen_ddp.amoebagraph.{EdgeEnd, GraphDatabase, GraphId}
import io.github.aspen_ddp.amoebagraph.error.{CommitOutcomeUnknown, EdgeNotFound, IdAlreadyInUse, IndexedValueTooLarge,
  ReadConflict, TooManyRemovalsInProgress, TransactionTooLarge, UniqueValueInUse, VertexNotFound}
import io.github.aspen_ddp.amoebagraph.impl.{Allocation, IndexKind, Limits, ObjectReads, PropertyTree, ReadIndexEntry, ReadNode, RemovalEntry, RemovalRegister}
import io.github.aspen_ddp.amoebagraph.impl.plan.{EdgeChanges, EdgeListPlanner, EmbeddedPlan, ValueDecision}
import io.github.aspen_ddp.amoebagraph.impl.records.{EdgeCopy, EdgeSet, IndexEntry, LabelEntry, OverflowNode, PropertySet, RecordCodec, StoredValue, VertexRecord}
import io.github.aspen_ddp.amoebagraph.impl.removal.VertexCleanupTask
import io.github.aspen_ddp.aspen.client.{InvalidObject, StopRetrying, Transaction, TransactionAborted, TransactionOutcomeUnknown}
import io.github.aspen_ddp.aspen.client.tkvl.{InitialNodeAlreadyExists, TKVLInsert}
import io.github.aspen_ddp.aspen.common.DataBuffer
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, Key, KeyValueObjectPointer, ObjectRevision}

import java.util.UUID
import scala.concurrent.{ExecutionContext, Future}

/** One attempt to commit a transaction's operations as a single Aspen transaction.
  *
  * `AttemptPlanner` reads every object the operations touch afresh, applies the operations per object
  * (`VertexChange`, `EdgeChange`) and plans each object's new state with the pure planners. Only then is the Aspen
  * transaction staged: new objects allocated pointer first, one update per object, one `prepareUpdates` batch per tree.
  * The vertices removed durably (`DurableRemoval`) are added to the removal register, and one cleanup task enrolled
  * for them, in the same transaction, as are the vertices' and edges' property index entries (`PropertyIndexStaging`),
  * with a guard of each label's index catalog key the plan read. Last, the transaction's read set is validated
  * (`ReadValidation`): a change to what the caller read fails `ReadConflict`, while a change to what the attempt only
  * writes is a collision, replayed by the next attempt.
  *
  * @param token the graph transaction's token, stored in the vertices and edge copies it creates
  * @param mayHaveCommitted whether an earlier attempt of the same transaction may have committed. Its work is then
  *                         recognised first (`Recognition`), and only what is left is applied
  * @param afterPlan run between planning and staging; tests use it to commit a racing transaction there
  * @param afterEdgeReads run inside planning, once the edges are read (`AttemptPlanner`); for tests too
  * @param maxObjectsPerRemoval the most objects the inline removal of one vertex may touch; above it the vertex is
  *                             removed durably (`AttemptPlanner.removalSize`). Tests lower it
  * @param readSet what the graph transaction's own reads saw
  * @param beforeCommit run once the attempt is staged and validated, just before it commits; for tests
  * @param maxTransactionBytes the byte budget of the Aspen transaction: an attempt whose staged bytes (`StagedBytes`)
  *                            exceed it fails `TransactionTooLarge`. By default the database's setting
  *                            (`DatabaseConfig.maxTransactionBytes`); tests lower it below what the setting allows
  * @param removalCapacity the bytes the removal register's entries may take: a durable removal that would take more
  *                        fails `TooManyRemovalsInProgress`. By default the database's index node size, which the
  *                        register's object fits; tests lower it
  * @param enrolTask stages the enrolment of a durable removal's task (its type, initial state and task id) in the
  *                  transaction. By default the client's `prepareSystemDurableTask`; tests make it fail
  * @param deadline once an earlier attempt ended `Unknown`, the instant from which this attempt must not commit its
  *                 Aspen transaction (`CommitLoop.Deadline`): reaching its commit past it, the attempt aborts and
  *                 fails `CommitOutcomeUnknown`
  * @param firstUnknownReads when `mayHaveCommitted`, what the first attempt that ended `Unknown` read of the index
  *                          key of each id the operations add (`addedIndexReads`). An add finding a tombstone of
  *                          another transaction at a revision other than that one fails `CommitOutcomeUnknown`; see
  *                          `Recognition`. None, as when no such attempt staged, is taken as knowing no revision
  */
class CommitAttempt(db: GraphDatabase, ops: Vector[Operation], token: UUID, mayHaveCommitted: Boolean,
                    afterPlan: () => Future[Unit] = () => Future.unit,
                    afterEdgeReads: () => Future[Unit] = () => Future.unit,
                    maxObjectsPerRemoval: Int = CommitAttempt.MaxObjectsPerRemoval,
                    readSet: ReadSet = ReadSet(),
                    beforeCommit: () => Future[Unit] = () => Future.unit,
                    maxTransactionBytes: Long = CommitAttempt.DatabaseBudget,
                    removalCapacity: Int = CommitAttempt.RegisterCapacity,
                    enrolTask: Option[CommitAttempt.EnrolTask] = None,
                    deadline: Option[CommitLoop.Deadline] = None,
                    firstUnknownReads: Option[CommitAttempt.IndexReads] = None):

  private val client = db.client
  private val reads = db.reads
  private val budget =
    if maxTransactionBytes == CommitAttempt.DatabaseBudget then db.limits.config.maxTransactionBytes.toLong
    else maxTransactionBytes
  private val capacity =
    if removalCapacity == CommitAttempt.RegisterCapacity then db.limits.indexNodeSize else removalCapacity
  private val enrol: CommitAttempt.EnrolTask = enrolTask.getOrElse: (tx, taskType, state, taskId) =>
    client.prepareSystemDurableTask(taskType, state, pinned = false, taskId = Some(taskId))(using tx)
  private given ExecutionContext = client.clientContext

  import CommitAttempt.sequentially

  /** Whether an earlier attempt may have written anything. One with no operations is the read set's checks alone and
    * writes nothing: its reads changing is a conflict, never its own commit, and its unknown outcome is no outcome
    */
  private val mayHaveWritten = mayHaveCommitted && ops.nonEmpty

  @volatile private var staged: Option[AttemptPlan] = None

  /** The ids this attempt wrote as tombstones (`IndexEntry.Removed(token)`) in the vertex and edge indexes, as staged
    * for its commit. Empty for an attempt that staged nothing. Read once `run` has completed
    */
  def tombstoned: Vector[(IndexKind, GraphId)] =
    staged.fold(Vector.empty): plan =>
      plan.vertices.filter(v => v.writesIndex && v.change.created.isEmpty).map(v => (IndexKind.Vertex, v.change.id)) ++
        plan.edges.filter(e => e.writesIndex && e.change.created.isEmpty).map(e => (IndexKind.Edge, e.change.id))

  /** The revision this attempt read of the vertex or edge index key of each id its operations add, None where the
    * index did not hold it, as staged for its commit. Empty for an attempt that staged nothing. Read once `run` has
    * completed: the commit loop carries the first unknown attempt's to the attempts after it (`firstUnknownReads`)
    */
  def addedIndexReads: CommitAttempt.IndexReads =
    staged.fold(Map.empty): plan =>
      plan.vertices.filter(_.change.created.isDefined)
        .map(v => (IndexKind.Vertex, v.change.id) -> v.index.map(_.revision)).toMap ++
        plan.edges.filter(_.change.created.isDefined)
          .map(e => (IndexKind.Edge, e.change.id) -> e.index.map(_.revision)).toMap

  /** Whether this attempt staged the durable removal of a vertex. Read once `run` has completed */
  def removedDurably: Boolean = staged.exists(_.vertices.exists(_.durable.isDefined))

  /** Commits, or reports why it did not. Fails with errors no retry can fix, such as `IdAlreadyInUse`, and with
    * `ReadConflict`; with `CommitOutcomeUnknown` instead of those when `mayHaveCommitted` and there are operations.
    * Fails `TooManyRemovalsInProgress` and `TransactionTooLarge` in either case. An attempt with none, a transaction
    * that only read, checks its reads whatever came before, and reports an unknown outcome as a collision: it wrote
    * nothing
    */
  def run(): Future[AttemptOutcome] =
    val recognised =
      if mayHaveWritten then Recognition.recognise(db, ops, token)
      else Future.successful(Recognition.Result.Remaining(ops, Set()))
    val attempt = recognised.flatMap:
      case Recognition.Result.Committed => Future.unit
      // Every removal taken as applied: the earlier attempt's own commit may have changed what was read
      case Recognition.Result.Remaining(left, _) if left.isEmpty && mayHaveWritten => Future.unit
      // Nothing to write, nothing read: nothing to check either
      case Recognition.Result.Remaining(left, _) if left.isEmpty && readSet.isEmpty => Future.unit
      case Recognition.Result.Remaining(left, applied) =>
        val validation = new ReadValidation(db, readSet, mayHaveWritten, applied)
        for
          planned <- plan(left, Set(), afterEdgeReads)
          _ <- afterPlan()
          _ <- commit(left, planned, validation)
        yield ()
    // After an attempt of unknown outcome, a change to what the caller read may be that attempt's own commit, which
    // no token proves (`Recognition`): the transaction may have committed, and rerunning its logic could apply it
    // twice. So may a stored state at odds with the operations: that attempt may have removed the vertex or edge, or
    // created the id. A value refused by an index declared since may be one that attempt already stored, and a unique
    // value found in use one that attempt gave up, another transaction taking it since
    val checked =
      if !mayHaveWritten then Future.delegate(attempt)
      else Future.delegate(attempt).recoverWith:
        case _: ReadConflict => Future.failed(CommitOutcomeUnknown())
        case e @ (_: IdAlreadyInUse | _: VertexNotFound | _: EdgeNotFound | _: IndexedValueTooLarge |
                  _: UniqueValueInUse) =>
          Future.failed(CommitOutcomeUnknown(s"an attempt's outcome was unknown, then: ${e.getMessage}"))
    checked.map(_ => AttemptOutcome.Committed).recover:
      case _: TransactionAborted => AttemptOutcome.Collision
      case _: TransactionOutcomeUnknown if ops.isEmpty => AttemptOutcome.Collision
      case _: TransactionOutcomeUnknown => AttemptOutcome.Unknown
      case _: Collided => AttemptOutcome.Collision
      // A tree read empty had its first node created by another transaction before this one's staging created it
      case _: InitialNodeAlreadyExists => AttemptOutcome.Collision
      // An object read through an index or a list was deleted since: a removal raced the reads. Any other failure to
      // find an object is not a race, and is reported as it is
      case e: InvalidObject if e.provesDeletion => AttemptOutcome.Collision

  /** Plans the operations. A failure that depends on what is stored (an id or unique value in use, a missing vertex or
    * edge) is a `ReadConflict` instead when the caller's reads are no longer current: the caller decided on a state
    * that is gone
    */
  private def plan(left: Vector[Operation], durable: Set[GraphId],
                   afterEdgeReads: () => Future[Unit]): Future[AttemptPlan] =
    new AttemptPlanner(db, left, token, maxObjectsPerRemoval, durable, afterEdgeReads).plan().recoverWith:
      case e @ (_: IdAlreadyInUse | _: VertexNotFound | _: EdgeNotFound | _: UniqueValueInUse) if !mayHaveWritten =>
        ReadValidation.changed(db, readSet).recover(_ => false).flatMap: changed =>
          Future.failed(if changed then ReadConflict() else e)
    .flatMap: planned =>
      overRemoval(planned) match
        case Some(err) if mayHaveWritten => Future.failed(err)
        case _ => Future.successful(planned)

  /** After an attempt of unknown outcome, an add over a tombstone of another transaction that the first such attempt
    * did not read: that attempt may have created the id, and another transaction removed it since (`Recognition`)
    */
  private def overRemoval(planned: AttemptPlan): Option[CommitOutcomeUnknown] =
    val known = firstUnknownReads.getOrElse(Map.empty)
    def removedSince(kind: IndexKind, id: GraphId, index: Option[ReadIndexEntry]) = index.exists: read =>
      read.entry match
        case IndexEntry.Removed(other) if other != token => !known.get((kind, id)).contains(Some(read.revision))
        case _ => false
    val vertices = planned.vertices.filter(v => v.change.created.isDefined &&
      removedSince(IndexKind.Vertex, v.change.id, v.index)).map(_.change.id)
    val edges = planned.edges.filter(e => e.change.created.isDefined &&
      removedSince(IndexKind.Edge, e.change.id, e.index)).map(_.change.id)
    (vertices ++ edges).headOption.map: id =>
      CommitOutcomeUnknown(s"an attempt's outcome was unknown, then $id was removed by another transaction")

  private def commit(left: Vector[Operation], planned: AttemptPlan, validation: ReadValidation): Future[Unit] =
    val staged = stageWithinBudget(left, planned, validation).flatMap: (tx, plan) =>
      this.staged = Some(plan)
      val writtenTrees = plan.treeWrites.flatMap(_.existing).collect { case PropertySet.Tree(h) => h.id }.toSet
      // Operations that change nothing (removing an absent key), or none at all, still check what was read: the
      // transaction then holds the checks alone. With nothing read either, there is nothing to commit
      validation.validateObjects(writtenTrees)(using tx).map(_ => (tx, plan, !tx.isEmpty)).recoverWith: err =>
        // As AspenClient.transact: only a failure while staging aborts
        tx.abort(err)
        Future.failed(err)
    staged.flatMap: (tx, plan, nonEmpty) =>
      if !nonEmpty then
        Future.unit
      else
        // Writes to existing objects pin the transaction, and so do removals: each deletion bumps its object's version
        // at the revision read, and each index entry is overwritten at its key's revision. One that only creates
        // vertices, and edges between them, has no pin, as Aspen counts neither allocations nor DoesNotExist inserts.
        // Its replay is still refused: it inserts each id into the vertex or edge index under DoesNotExist, and a key
        // once in those indexes never leaves them. Removing a vertex or edge overwrites its entry with a tombstone
        // rather than deleting the key, so a delayed replay of a create finds the key held, live or tombstone, and
        // aborts, even after what it created was removed. The property index entries of the vertices it creates are
        // inserted in the same transaction, so they are refused with it; its guards of the index catalog write nothing.
        // A create over a tombstone is not such a transaction: it overwrites the tombstone at the key's revision as
        // read, which pins it. (The allocation of each new vertex is no argument once objects are deleted.) Nor is a
        // retry of the commit, which may run after an attempt of unknown outcome committed the create and another
        // transaction removed it: it fails `CommitOutcomeUnknown` when it finds the key a tombstone of another
        // transaction at a revision other than the one the first attempt of unknown outcome read (`Recognition`,
        // `firstUnknownReads`). Tombstones are deleted only past the floor (`TombstoneCleanupSettings.floor`: the
        // commit retry deadline plus the transaction horizon, which no replay or retry of a create outlives): see
        // `impl/tombstones`. The checks of the read set (shared locks, key guards and requirements) are no pin, and
        // write nothing: one whose operations write nothing, a transaction that only read included, replays harmlessly
        if ops.isEmpty then
          tx.replaySafe("a transaction that only read: the checks of its reads alone, which write nothing")
        else if !plan.writesExisting then
          tx.replaySafe("only creates vertices and edges between them, each id inserted into the vertex or edge " +
            "index under DoesNotExist; a removal leaves a tombstone, so such a key is never absent again. Their " +
            "property index entries ride the same transaction. Read checks and catalog guards write nothing")
        // Aspen starts the transaction at its commit: none of a commit's attempts may start one past the deadline,
        // however long its reads and staging took after the loop let it begin (`CommitLoop.run`)
        beforeCommit().flatMap: _ =>
          if deadline.exists(_.passed) then
            val err = CommitOutcomeUnknown("no attempt settled an unknown outcome within the commit deadline")
            tx.abort(err)
            Future.failed(err)
          else
            tx.commit().map(_ => ())

  // ---- Staging: everything was read; each step adds to the transaction, one at a time ----

  /** Stages the plan in a new Aspen transaction and returns it with the plan staged, or fails `TransactionTooLarge` if
    * it staged more than the byte budget. This is the one place the budget is enforced. Over budget, each fallback
    * restages in a new transaction, the one before aborted: first the plan without unlinking the nodes the removals
    * empty, when staging unlinked any; then, when a vertex was removed inline, the operations planned again with every
    * removed vertex removed durably, without unlinking
    */
  private def stageWithinBudget(left: Vector[Operation], planned: AttemptPlan,
                                validation: ReadValidation): Future[(Transaction, AttemptPlan)] =
    def durably(over: Staged): Future[(Transaction, AttemptPlan)] =
      if !planned.vertices.exists(_.removal.isDefined) then
        withinBudget(over).map(_ -> planned)
      else
        over.tx.abort(TransactionTooLarge(over.bytes.total, budget))
        val removed = planned.vertices.flatMap(v => v.removal.map(_.id) ++ v.durable.map(_.id)).toSet
        for
          replanned <- plan(left, removed, () => Future.unit)
          pass <- stagePass(replanned, validation, unlink = false)
          tx <- withinBudget(pass)
        yield
          (tx, replanned)
    stagePass(planned, validation, unlink = true).flatMap: first =>
      if first.bytes.total <= budget then
        Future.successful((first.tx, planned))
      else if first.bytes.unlinkedAny then
        first.tx.abort(TransactionTooLarge(first.bytes.total, budget))
        stagePass(planned, validation, unlink = false).flatMap: second =>
          if second.bytes.total <= budget then Future.successful((second.tx, planned)) else durably(second)
      else
        durably(first)

  /** The transaction of a staging pass and what it counted */
  private case class Staged(tx: Transaction, bytes: StagedBytes)

  /** The pass's transaction when it is within budget; otherwise it is aborted and the staging fails */
  private def withinBudget(pass: Staged): Future[Transaction] =
    if pass.bytes.total <= budget then
      Future.successful(pass.tx)
    else
      val err = TransactionTooLarge(pass.bytes.total, budget)
      pass.tx.abort(err)
      Future.failed(err)

  /** Stages the plan in a new transaction, which is aborted if staging fails */
  private def stagePass(plan: AttemptPlan, validation: ReadValidation, unlink: Boolean): Future[Staged] =
    val tx = client.newTransaction()
    val bytes = StagedBytes()
    val staged = Future.delegate(stage(plan, IndexStaging(db, validation, bytes), unlink)(using tx, bytes))
    staged.failed.foreach(err => tx.abort(err))
    staged.map(_ => Staged(tx, bytes))

  /** Counts the deletion of one object, or a change of its refcount */
  private def deleted(n: Int = 1)(using bytes: StagedBytes): Unit =
    bytes.add(n.toLong * StagedBytes.DeletionAllowance)

  private def stage(plan: AttemptPlan, indexes: IndexStaging, unlink: Boolean)
                   (using Transaction, StagedBytes): Future[Unit] =
    val created = plan.vertices.filter(_.change.created.isDefined).map(_.change.id)
    val newEdges = plan.edges.flatMap(_.change.created)
    val removedVertices = plan.vertices.flatMap(_.removal)
    val durableVertices = plan.vertices.flatMap(_.durable)
    val removedEdges = plan.edges.flatMap(_.removal)
    def indexWrite(id: GraphId, index: Option[ReadIndexEntry], entry: IndexEntry) =
      IndexStaging.IndexWrite(id, entry, index.map(_.revision))
    for
      // Pointers first, so that every object written below can hold any new vertex's pointer
      newPointers <- sequentially(created)(id => Allocation.allocateFirst(db.nodeAllocator).map(id -> _))
      pointers = plan.vertices.flatMap(v => v.existing.map(v.change.id -> _.pointer)).toMap ++ newPointers
      // Each edge's properties are stored once; both copies refer to the same large values or tree
      edgeProps <- sequentially(plan.edges)(e => stageProperties(e.props).map(e.change.id -> _))
      copyProps = edgeProps.filter((id, _) => plan.edges.exists(e => e.change.id == id && e.writesCopies)).toMap
      // What removed vertices and edges own goes with them; an edge's, shared by its copies, once
      _ = removedVertices.foreach(deleteVertex)
      _ = removedEdges.foreach(r => deleteOwned(r.props))
      _ <- sequentially(plan.vertices)(v => stageVertex(v, pointers, copyProps, plan.dangling, unlink))
      // A vertex removed durably keeps its objects, but loses its copies of the edges removed inline
      _ <- sequentially(durableVertices)(d => stageDurableCopies(d, removedEdges, plan.dangling, unlink))
      // A created id's entry holds its pointer; a removed id's that is not created again, a tombstone
      _ <- indexes.stageIdIndex(IndexKind.Vertex, plan.vertices.filter(_.writesIndex).map: v =>
        indexWrite(v.change.id, v.index,
          if v.change.created.isDefined then IndexEntry.Live(pointers(v.change.id), token)
          else IndexEntry.Removed(token)),
        plan.vertexIndexGuards.toList.map((id, revision) => ObjectReads.idKey(id) -> revision))
      _ <- indexes.stageIdIndex(IndexKind.Edge, plan.edges.filter(_.writesIndex).map: e =>
        indexWrite(e.change.id, e.index,
          e.change.created.fold(IndexEntry.Removed(token))(ed => IndexEntry.Live(pointers(ed.outId), token))),
        plan.edgeIndexGuards.toList.map((id, revision) => ObjectReads.idKey(id) -> revision))
      _ <- indexes.stageLabels(IndexKind.VertexLabel, plan.vertexLabelHosts,
        plan.vertices.flatMap(v =>
          v.change.created.map(l => (l, v.change.id, LabelEntry(pointers(v.change.id), token)))),
        removedVertices.map(r => (r.read.record.label, r.id)) ++ durableVertices.map(d => (d.read.record.label, d.id)))
      // An edge's label tree entry holds its outgoing vertex's pointer
      _ <- indexes.stageLabels(IndexKind.EdgeLabel, plan.edgeLabelHosts,
        newEdges.map(e => (e.label, e.id, LabelEntry(pointers(e.outId), token))),
        removedEdges.map(r => (r.edge.label, r.edge.id)))
      // The vertices' and edges' property index entries, in the transaction that changes their values
      _ <- PropertyIndexStaging(db, indexes.validation, summon[StagedBytes]).stage(plan, pointers, token)
      _ <- stageDurableRemovals(plan.register, durableVertices)
      _ <- indexes.stageReadsElsewhere()
      _ <- confirmTreeReads(plan.treeWrites)
    yield ()

  /** Adds the vertices removed durably to the removal register, in one update, and enrols one cleanup task for all of
    * them (`VertexCleanupTask`) under its fixed task id: Aspen updates the system task tree once per enrolment, and a
    * transaction updates an object once. Fails `TooManyRemovalsInProgress` when the register's entries would take
    * more than its capacity
    */
  private def stageDurableRemovals(register: Option[RemovalRegister], durables: Vector[DurableRemoval])
                                  (using tx: Transaction, bytes: StagedBytes): Future[Unit] =
    if durables.isEmpty then
      Future.unit
    else
      val r = register.getOrElse(throw IllegalStateException("a durable removal was planned without the register"))
      val entries = durables.map(d => RemovalEntry(d.read.pointer, token))
      val adding = entries.map(e => RemovalRegister.entrySize(e.vertex)).sum
      if r.contentSize + adding > capacity then
        Future.failed(TooManyRemovalsInProgress(capacity))
      else
        RemovalRegister.stageAdd(r, entries*)
        bytes.add(adding + StagedBytes.DeletionAllowance)
        val vertices = durables.map(_.read.pointer)
        val state = VertexCleanupTask.initialState(db.uuid, vertices, token)
        // The task's state object, allocated, and its entry in the system task tree
        bytes.add(state.values.map(_.length.toLong + Limits.PairOverhead).sum + 2 * StagedBytes.DeletionAllowance)
        // Aspen wraps its refusal (a client without the task's type, say) for its own retry loops: the commit reports
        // the reason
        enrol(tx, VertexCleanupTask.typeUUID, state, VertexCleanupTask.taskId(token, vertices)).recoverWith:
          case StopRetrying(reason) => Future.failed(reason)

  /** Removes a vertex removed durably's copies of the edges removed inline (`removed`): from the vertex, or from the
    * nodes of its lists holding them, as `stageVertex` removes copies
    */
  private def stageDurableCopies(d: DurableRemoval, removed: Vector[EdgeRemoval], dangling: EdgeCopy => Boolean,
                                 unlink: Boolean)
                                (using tx: Transaction, bytes: StagedBytes): Future[Unit] =
    val removeOut = removed.filter(_.edge.outId == d.id).map(_.edge.id).toSet
    val removeIn = removed.filter(_.edge.inId == d.id).map(_.edge.id).toSet
    def write(edges: EdgeSet): Unit =
      val content = RecordCodec.encode(d.read.record.copy(edges = edges))
      bytes.add(content.length)
      tx.overwrite(d.read.pointer, d.read.state.revision, DataBuffer(content))
    def removing(ids: Set[GraphId])(c: EdgeCopy) = ids.contains(c.edgeId) && !dangling(c)
    def listChange(head: Option[DataObjectPointer], nodes: Vector[ReadNode], remove: Set[GraphId]) =
      if remove.isEmpty then Future.successful(None)
      else stageList(head, nodes, Vector(), _ => None, removing(remove), unlink)
    if removeOut.isEmpty && removeIn.isEmpty then
      Future.unit
    else
      (d.out, d.in) match
        case (CopiesRead.Listed(outHead, outNodes), CopiesRead.Listed(inHead, inNodes)) =>
          for
            newOut <- listChange(outHead, outNodes, removeOut)
            newIn <- listChange(inHead, inNodes, removeIn)
          yield
            if newOut.isDefined || newIn.isDefined then
              val (out, in) = (newOut.getOrElse(outHead), newIn.getOrElse(inHead))
              write(if out.isEmpty && in.isEmpty then EdgeSet.Embedded(Vector(), Vector())
                    else EdgeSet.Overflow(out, in))
        case (out, in) =>
          write(EdgeSet.Embedded(out.copies.filterNot(removing(removeOut)),
            in.copies.filterNot(removing(removeIn))))
          Future.unit

  /** Deletes a removed vertex, its overflow nodes and what its properties hold, each at its revision as read */
  private def deleteVertex(r: VertexRemoval)(using Transaction, StagedBytes): Unit =
    deleted(1 + r.nodes.size)
    Allocation.deleteAt(r.read.pointer, r.read.state.revision, r.read.state.refcount)
    r.nodes.foreach(n => Allocation.deleteAt(n.pointer, n.state.revision, n.state.refcount))
    deleteOwned(r.props)

  /** Deletes a property tree's host and nodes at their revisions as read, and the large values */
  private def deleteOwned(owned: OwnedObjects)(using Transaction, StagedBytes): Unit =
    deleted(owned.tree.size + owned.tree.map(_.nodes.size).sum + owned.large.size)
    owned.tree.foreach: t =>
      t.host.pointer match
        case host: KeyValueObjectPointer =>
          Allocation.deleteTreeHost(host, t.host.revision, t.rootRevision, t.host.refcount)
        case other => throw IllegalStateException(s"a property tree's host is not a KeyValue object: $other")
      t.nodes.foreach(o => Allocation.deleteAt(o.pointer, o.revision, o.refcount))
    owned.large.foreach((ptr, refcount) => Allocation.delete(ptr, refcount))

  /** Writes the vertex once with every change of the transaction to it: its properties, the copies of edges added to
    * it, the copies removed from it, and its copies of edges whose embedded properties change. Copies in overflow
    * lists are written into the list nodes instead, each node once, and the vertex is written only when a list gets a
    * new head or loses all of its nodes, or its properties change outside a tree. A vertex the transaction removes
    * (`deleteVertex`), and does not create again, is not written.
    *
    * @param copyProps the property set of each edge whose copies are written
    */
  private def stageVertex(v: VertexPlan, pointers: Map[GraphId, DataObjectPointer],
                          copyProps: Map[GraphId, PropertySet], dangling: EdgeCopy => Boolean, unlink: Boolean)
                         (using tx: Transaction, bytes: StagedBytes): Future[Unit] =
    def newCopy(e: EdgeEnd) = EdgeCopy(e.edgeId, e.label, pointers(e.otherId), e.otherId, copyProps(e.edgeId), token)
    // A dangling copy sharing its id with an edge the commit changes is the removal task's: neither removed nor
    // rewritten
    def rewritten(c: EdgeCopy) = if dangling(c) then None else copyProps.get(c.edgeId).map(p => c.copy(properties = p))
    def removing(ids: Set[GraphId])(c: EdgeCopy) = ids.contains(c.edgeId) && !dangling(c)
    def rewrite(c: EdgeCopy) = rewritten(c).getOrElse(c)
    val addOut = v.change.addOut.map(newCopy)
    val addIn = v.change.addIn.map(newCopy)
    // A change made in an existing property tree leaves the vertex as it is. Any other change rewrites it, even one to
    // the values it holds, so that the transaction is pinned whenever `writesExisting`
    val propsInVertex = v.props.changesProperties && !v.props.inTree
    def write(record: VertexRecord): Unit =
      val content = RecordCodec.encode(record)
      bytes.add(content.length)
      v.existing match
        case None => Allocation.writeAllocated(pointers(v.change.id), content)
        case Some(rv) => tx.overwrite(rv.pointer, rv.state.revision, DataBuffer(content))
    if v.existing.isEmpty && v.change.created.isEmpty then
      Future.unit
    else
      for
        properties <- stageProperties(v.props)
        _ <- (v.out, v.in) match
          case (CopiesRead.Listed(outHead, outNodes), CopiesRead.Listed(inHead, inNodes)) =>
            val rv = v.existing.get
            for
              newOut <- stageList(outHead, outNodes, addOut, rewritten, removing(v.change.removeOut), unlink)
              newIn <- stageList(inHead, inNodes, addIn, rewritten, removing(v.change.removeIn), unlink)
            yield
              if propsInVertex || newOut.isDefined || newIn.isDefined then
                val (out, in) = (newOut.getOrElse(outHead), newIn.getOrElse(inHead))
                // A vertex left with no list at all goes back to (empty) embedded edges
                val edges = if out.isEmpty && in.isEmpty then EdgeSet.Embedded(Vector(), Vector())
                            else EdgeSet.Overflow(out, in)
                write(rv.record.copy(properties = properties, edges = edges))
          case (out, in) =>
            val rewritesCopies = (out.copies ++ in.copies).exists(c => rewritten(c).isDefined)
            if v.existing.isDefined && !rewritesCopies && !v.change.addsEdges && !v.change.removesCopies &&
              !propsInVertex then
              Future.unit
            else
              val base = v.existing match
                case Some(rv) => rv.record.copy(properties = properties)
                case None => VertexRecord(v.change.id, v.change.created.get, properties,
                  EdgeSet.Embedded(Vector(), Vector()), token)
              val changes = EdgeChanges(addOut, addIn, removing(v.change.removeOut), removing(v.change.removeIn))
              EdgeListPlanner.planEmbedded(base, out.copies.map(rewrite), in.copies.map(rewrite), changes,
                db.limits.objectLimit) match
                case EmbeddedPlan.StayEmbedded(newOut, newIn) =>
                  write(base.copy(edges = EdgeSet.Embedded(newOut, newIn)))
                  Future.unit
                case EmbeddedPlan.MoveToOverflow(outNodes, inNodes) =>
                  // Every node is new; the vertex holds the heads, and each node the pointer of the next
                  for
                    outHead <- newNodes(outNodes, None)
                    inHead <- newNodes(inNodes, None)
                  yield
                    write(base.copy(edges = EdgeSet.Overflow(outHead, inHead)))
      yield ()

  /** Stages one overflow list's change: the copies `remove` selects removed, others rewritten, and `adds` inserted
    * at the head (`EdgeListPlanner.planListChange`). Each node read is written or deleted at most once, at the
    * revision read, and new nodes are linked in the same transaction. A node left empty is deleted and its predecessor
    * links past it, unless `unlink` is false: it is then rewritten empty and stays. Returns the head the vertex must
    * now hold, when it changes: the first of the new heads pushed in front of `head`, or None when the list is left
    * with no edge and every node of it is deleted
    *
    * @param nodes the list's nodes as read, head first
    */
  private def stageList(head: Option[DataObjectPointer], nodes: Vector[ReadNode], adds: Vector[EdgeCopy],
                        rewrite: EdgeCopy => Option[EdgeCopy], remove: EdgeCopy => Boolean, unlink: Boolean)
                       (using tx: Transaction, bytes: StagedBytes): Future[Option[Option[DataObjectPointer]]] =
    def delete(rn: ReadNode) =
      deleted()
      Allocation.deleteAt(rn.pointer, rn.state.revision, rn.state.refcount)
    val change = EdgeListPlanner.planListChange(nodes.map(_.node), rewrite, remove, adds, db.limits.objectLimit, unlink)
    if change.emptied then
      nodes.foreach(delete)
      Future.successful(Some(None))
    else
      // The node a rewritten node links to: the next node read that stays, or where the nodes read end
      def successor(index: Int): Option[DataObjectPointer] =
        nodes.indices.find(j => j > index && !change.unlinked.contains(j)).map(nodes(_).pointer)
          .orElse(nodes.last.node.next)
      for
        _ <- sequentially(change.rewrites.toVector.sortBy(_._1)): (index, r) =>
          val rn = nodes(index)
          // A node that no longer holds its contents links to the new nodes holding the rest, which link on
          newNodes(r.inserted, successor(index)).map: next =>
            val content = RecordCodec.encode(OverflowNode(r.edges, next))
            bytes.add(content.length)
            tx.overwrite(rn.pointer, rn.state.revision, DataBuffer(content))
        _ = change.unlinked.foreach(i => delete(nodes(i)))
        _ = if change.unlinked.nonEmpty then bytes.noteUnlinked()
        newHead <- newNodes(change.newHeads, head)
      yield
        if change.newHeads.isEmpty then None else Some(newHead)

  /** Allocates a chain of new nodes holding `contents` in order, the last linking to `last`. Returns the first's
    * pointer, or `last` when there are none: the caller stores it in the same transaction
    */
  private def newNodes(contents: Vector[Vector[EdgeCopy]], last: Option[DataObjectPointer])
                      (using Transaction, StagedBytes): Future[Option[DataObjectPointer]] =
    sequentially(contents)(_ => Allocation.allocateFirst(db.nodeAllocator)).map: ptrs =>
      val links = ptrs.drop(1).map(Some(_)) :+ last
      contents.indices.foreach: i =>
        val content = RecordCodec.encode(OverflowNode(contents(i), links(i)))
        summon[StagedBytes].add(content.length)
        Allocation.writeAllocated(ptrs(i), content)
      ptrs.headOption.orElse(last)

  /** Stages a property change, returning the new property set, and deletes the large values it frees */
  private def stageProperties(p: PropertiesPlan)(using Transaction, StagedBytes): Future[PropertySet] =
    val bytes = summon[StagedBytes]
    val nodeSize = db.limits.config.propertyTreeNodeSize
    val staged = (p.changesProperties, p.plan.toTree, p.existing) match
      case (false, _, existing) => Future.successful(existing.getOrElse(PropertySet.Embedded(Map())))
      case (true, true, Some(PropertySet.Tree(host))) =>
        val changed = p.plan.entries.filter((_, d) => !d.isInstanceOf[ValueDecision.Keep])
        for
          values <- storeValues(changed)
          tree <- reads.propertyTree(host)
          inserts = values.toList.map((k, sv) => TKVLInsert(PropertyTree.key(k), PropertyTree.value(sv)))
          _ = bytes.add(nodeSize.toLong * (inserts.size + p.plan.removed.size))
          _ <- tree.prepareUpdates(inserts, p.plan.removed.toList.map(PropertyTree.key))
        yield
          PropertySet.Tree(host)
      case (true, true, _) =>
        for
          values <- storeValues(p.plan.entries)
          host <- PropertyTree.newHost(client, db.nodeAllocator, nodeSize, values)
        yield
          // The entries fill the new tree's nodes, and the host holds its root
          bytes.add(values.map((k, sv) =>
            k.getBytes(java.nio.charset.StandardCharsets.UTF_8).length.toLong + PropertyTree.value(sv).bytes.length +
              Limits.PairOverhead).sum)
          PropertySet.Tree(host)
      case (true, false, _) =>
        storeValues(p.plan.entries).map(PropertySet.Embedded(_))
    staged.map: props =>
      deleted(p.freed.size)
      p.freed.foreach((ptr, refcount) => Allocation.delete(ptr, refcount))
      props

  /** The stored form of each decided value, allocating the objects of new large values */
  private def storeValues(entries: Map[String, ValueDecision])
                         (using Transaction, StagedBytes): Future[Map[String, StoredValue]] =
    sequentially(entries.toVector):
      case (k, ValueDecision.Keep(v)) => Future.successful(k -> v)
      case (k, ValueDecision.Inline(b)) => Future.successful(k -> StoredValue.Inline(b))
      case (k, ValueDecision.NewLarge(b)) =>
        summon[StagedBytes].add(b.size)
        db.nodeAllocator.allocateDataObject(DataBuffer(b.toByteArray)).map(p => k -> StoredValue.Large(p, b.size))
    .map(_.toMap)

  /** Binds each property tree write, of a vertex's tree or an edge's shared tree, to the values its plan read.
    *
    * `prepareUpdates` writes each tree node at the revision it reads itself, after the plan's reads. So the changed keys
    * are read again now, after staging. If they hold what the plan read, either the node is still at the revision the
    * staged write requires, which then held the planned values too, or it moved on and the commit aborts: revisions
    * never repeat. If they differ, a racing commit changed them, and the plan (which large values to free, above all)
    * is stale: a collision. DataObject trees offer no per-key check on deletes, so this one check covers puts and
    * removes alike.
    */
  private def confirmTreeReads(treeWrites: Vector[PropertiesPlan]): Future[Unit] =
    Future.sequence(treeWrites.map: p =>
      reads.storedValues(p.existing.get, p.changes.keySet).map: now =>
        if now != p.current then
          throw Collided("a property tree changed after the plan read it"))
    .map(_ => ())

object CommitAttempt:

  /** The revision read of the vertex or edge index key of each id added, None where the index did not hold it */
  type IndexReads = Map[(IndexKind, GraphId), Option[ObjectRevision]]

  /** `maxTransactionBytes` meaning the database's setting */
  val DatabaseBudget: Long = -1L

  /** `removalCapacity` meaning the database's index node size */
  val RegisterCapacity: Int = -1

  /** Stages a task's enrolment in the transaction: its type, initial state and task id */
  type EnrolTask = (Transaction, UUID, Map[Key, Array[Byte]], UUID) => Future[Unit]

  /** The most objects the inline removal of one vertex may touch (`AttemptPlanner.removalSize`): the vertex's objects,
    * its edges' objects and index entries, and each neighbour's object holding a copy. A vertex with more is removed
    * durably rather than in a transaction too large to commit
    */
  val MaxObjectsPerRemoval: Int = 1000

  /** Runs `f` on each element in turn: a transaction is built by one caller at a time */
  private[commit] def sequentially[A, B](as: Vector[A])(f: A => Future[B])(using ExecutionContext): Future[Vector[B]] =
    as.foldLeft(Future.successful(Vector.empty[B])): (acc, a) =>
      acc.flatMap(bs => f(a).map(bs :+ _))
