package io.github.aspen_ddp.amoebagraph.impl.commit

import com.google.protobuf.ByteString
import io.github.aspen_ddp.amoebagraph.{GraphDatabase, GraphId}
import io.github.aspen_ddp.amoebagraph.error.IdAlreadyInUse
import io.github.aspen_ddp.amoebagraph.impl.{Allocation, IndexKind, ObjectReads, PropertyTree, ReadVertex}
import io.github.aspen_ddp.amoebagraph.impl.plan.{PropertyPlan, PropertyPlanner, ValueDecision}
import io.github.aspen_ddp.amoebagraph.impl.records.{EdgeSet, PropertySet, RecordCodec, StoredValue, VertexRecord}
import io.github.aspen_ddp.aspen.client.{Transaction, TransactionAborted, TransactionOutcomeUnknown}
import io.github.aspen_ddp.aspen.client.tkvl.TKVLInsert
import io.github.aspen_ddp.aspen.common.DataBuffer
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, KeyAlreadyExists, KeyValueObjectPointer, ObjectRefcount, Value}

import java.util.UUID
import scala.concurrent.{ExecutionContext, Future}
import scala.util.control.NoStackTrace

/** One attempt to commit a transaction's operations as a single Aspen transaction.
  *
  * It reads every object the operations touch afresh, applies the operations per object (`VertexChange`), plans each
  * object's new state with the pure planners, and only then stages the Aspen transaction: new objects allocated
  * pointer first, one update per object, one `prepareUpdates` batch per tree.
  *
  * @param token the graph transaction's token, stored in the vertices it creates
  * @param mayHaveCommitted whether an earlier attempt of the same transaction may have committed. Not acted on yet:
  *                         after such an attempt an add finds its own vertex and fails `IdAlreadyInUse`
  * @param afterPlan run between planning and staging; tests use it to commit a racing transaction there
  */
class CommitAttempt(db: GraphDatabase, ops: Vector[Operation], token: UUID, mayHaveCommitted: Boolean,
                    afterPlan: () => Future[Unit] = () => Future.unit):
  import CommitAttempt.*

  private val client = db.client
  private val reads = db.reads
  private given ExecutionContext = client.clientContext

  /** Commits, or reports why it did not. Fails with errors no retry can fix, such as `IdAlreadyInUse` */
  def run(): Future[AttemptOutcome] =
    val attempt =
      for
        planned <- plan()
        _ <- afterPlan()
        _ <- commit(planned)
      yield ()
    Future.delegate(attempt).map(_ => AttemptOutcome.Committed).recover:
      case _: TransactionAborted => AttemptOutcome.Collision
      case _: TransactionOutcomeUnknown => AttemptOutcome.Unknown
      case _: Collided => AttemptOutcome.Collision

  // ---- Reading and planning: nothing here touches the transaction ----

  private def plan(): Future[AttemptPlan] =
    val byVertex = ops.groupBy(_.vertexId)
    val vertexIds = ops.map(_.vertexId).distinct
    for
      vertices <- Future.sequence(vertexIds.map(id => planVertex(id, byVertex(id))))
      labels = vertices.flatMap(_.change.created).distinct
      hosts <- Future.sequence(labels.map(l => reads.vertexLabelHost(l).map(l -> _)))
    yield
      AttemptPlan(vertices, hosts.toMap)

  private def planVertex(id: GraphId, vertexOps: Vector[Operation]): Future[VertexPlan] =
    for
      read <- reads.vertex(id)
      change <- Future.fromTry(VertexChange(id, read.isDefined, vertexOps).toTry)
      // A created vertex starts with no properties
      base = if change.created.isDefined then None else read
      inTree = base.exists(_.record.properties.isInstanceOf[PropertySet.Tree])
      // The planner takes every embedded entry, but of a tree only the changed keys
      current <- base match
        case None => Future.successful(Map.empty[String, StoredValue])
        case Some(rv) if inTree => reads.storedValues(rv.record.properties, change.properties.keySet)
        case Some(rv) => reads.allStoredValues(rv.record.properties)
      plan <- Future.fromTry(PropertyPlanner.plan(current, inTree, change.properties,
        db.limits.config.vertexEmbeddedPropertiesLimit, db.limits).toTry)
      freed <- Future.sequence(plan.freedLarge.map(p => reads.refcount(p).map(p -> _)))
    yield
      VertexPlan(change, read, current, plan, freed)

  // ---- Staging: everything was read; each step adds to the transaction, one at a time ----

  private def commit(plan: AttemptPlan): Future[Unit] =
    val tx = client.newTransaction()
    val staged = Future.delegate(stage(plan)(using tx))
    // As AspenClient.transact: only a failure while staging aborts
    staged.failed.foreach(err => tx.abort(err))
    staged.flatMap: _ =>
      if tx.isEmpty then
        // Operations that change nothing (removing an absent key) stage nothing, and there is nothing to commit
        Future.unit
      else
        // Writes to existing objects pin the transaction. One that only creates vertices has no pin, as Aspen counts
        // neither allocations nor DoesNotExist inserts. Its replay is still refused, twice over: it allocates every
        // vertex it creates, and a replayed allocation over an object that exists fails ObjectExists (Aspen's
        // Tx.objectLoaded, transaction-requirements 9.4); and it inserts each id into the vertex index under
        // DoesNotExist. Both arguments lapse once vertices can be deleted: vertex removal must revisit this
        if !plan.vertices.exists(_.writesExisting) then
          tx.replaySafe("only creates vertices: a replayed allocation of each new vertex fails ObjectExists, and " +
            "each id is inserted into the vertex index under DoesNotExist")
        tx.commit().map(_ => ())

  private def stage(plan: AttemptPlan)(using Transaction): Future[Unit] =
    val created = plan.vertices.filter(_.change.created.isDefined).map(_.change.id)
    for
      // Pointers first, so that every object written below can hold any new vertex's pointer
      newPointers <- sequentially(created)(id => Allocation.allocateFirst(db.nodeAllocator).map(id -> _))
      pointers = plan.vertices.flatMap(v => v.existing.map(v.change.id -> _.pointer)).toMap ++ newPointers
      _ <- sequentially(plan.vertices)(v => stageVertex(v, pointers(v.change.id)))
      _ <- stageVertexIndex(newPointers)
      _ <- stageLabels(plan, pointers)
      _ <- confirmTreeReads(plan)
    yield ()

  private def stageVertex(v: VertexPlan, pointer: DataObjectPointer)(using tx: Transaction): Future[Unit] =
    v.existing match
      case None =>
        stageProperties(v).map: properties =>
          val record = VertexRecord(v.change.id, v.change.created.get, properties, EdgeSet.Embedded(Vector(), Vector()),
            token)
          Allocation.writeAllocated(pointer, RecordCodec.encode(record))
      case Some(_) if !v.changesProperties => Future.unit
      case Some(rv) =>
        stageProperties(v).map: properties =>
          // A change made in an existing property tree leaves the vertex as it is. Any other change rewrites it, even
          // one to the values it holds, so that the transaction is pinned whenever `writesExisting`
          if !rv.record.properties.isInstanceOf[PropertySet.Tree] then
            val record = rv.record.copy(properties = properties)
            tx.overwrite(pointer, rv.state.revision, DataBuffer(RecordCodec.encode(record)))
          v.freed.foreach((p, refcount) => Allocation.delete(p, refcount))

  /** Stages the vertex's property changes, returning its new property set */
  private def stageProperties(v: VertexPlan)(using Transaction): Future[PropertySet] =
    (v.plan.toTree, v.existing.map(_.record.properties)) match
      case (true, Some(tree @ PropertySet.Tree(host))) =>
        val changed = v.plan.entries.filter((_, d) => !d.isInstanceOf[ValueDecision.Keep])
        if changed.isEmpty && v.plan.removed.isEmpty then
          Future.successful(tree)
        else
          for
            values <- storeValues(changed)
            tree <- reads.propertyTree(host)
            inserts = values.toList.map((k, sv) => TKVLInsert(PropertyTree.key(k), PropertyTree.value(sv)))
            _ <- tree.prepareUpdates(inserts, v.plan.removed.toList.map(PropertyTree.key))
          yield
            PropertySet.Tree(host)
      case (true, _) =>
        for
          values <- storeValues(v.plan.entries)
          host <- PropertyTree.newHost(client, db.nodeAllocator, db.limits.config.propertyTreeNodeSize, values)
        yield
          PropertySet.Tree(host)
      case (false, _) =>
        storeValues(v.plan.entries).map(PropertySet.Embedded(_))

  /** The stored form of each decided value, allocating the objects of new large values */
  private def storeValues(entries: Map[String, ValueDecision])(using Transaction): Future[Map[String, StoredValue]] =
    sequentially(entries.toVector):
      case (k, ValueDecision.Keep(v)) => Future.successful(k -> v)
      case (k, ValueDecision.Inline(b)) => Future.successful(k -> StoredValue.Inline(b))
      case (k, ValueDecision.NewLarge(b)) =>
        db.nodeAllocator.allocateDataObject(DataBuffer(b.toByteArray)).map(p => k -> StoredValue.Large(p, b.size))
    .map(_.toMap)

  /** Inserts each new vertex into the vertex index. An id taken since it was read fails `IdAlreadyInUse` */
  private def stageVertexIndex(newPointers: Vector[(GraphId, DataObjectPointer)])(using Transaction): Future[Unit] =
    if newPointers.isEmpty then
      Future.unit
    else
      val inserts = newPointers.toList.map: (id, p) =>
        TKVLInsert(ObjectReads.idKey(id), Value(p.toArray), requireDoesNotExist = true)
      db.indexes.tree(IndexKind.Vertex).flatMap(_.prepareUpdates(inserts, Nil)).recoverWith:
        case e: KeyAlreadyExists => Future.failed(IdAlreadyInUse(GraphId(ByteString.copyFrom(e.key.bytes))))

  /** Inserts each new vertex into its label's tree, creating the tree of a label used for the first time. A label
    * another transaction used first since it was read is a collision: the next attempt finds its tree
    */
  private def stageLabels(plan: AttemptPlan, pointers: Map[GraphId, DataObjectPointer])
                         (using Transaction): Future[Unit] =
    val byLabel = plan.vertices.flatMap(v => v.change.created.map(_ -> v.change.id)).groupMap(_._1)(_._2)
    def entries(ids: Vector[GraphId]) = ids.map(id => ObjectReads.idKey(id) -> Value(pointers(id).toArray))

    sequentially(byLabel.toVector): (label, ids) =>
      plan.labelHosts(label) match
        case Some(host) =>
          val inserts = entries(ids).toList.map((k, v) => TKVLInsert(k, v))
          db.indexes.labelTree(host).flatMap(_.prepareUpdates(inserts, Nil)).map(_ => None)
        case None =>
          db.indexes.newLabelHost(entries(ids).toMap).map: host =>
            Some(TKVLInsert(ObjectReads.labelKey(label), Value(host.toArray), requireDoesNotExist = true))
    .flatMap: newLabels =>
      if newLabels.flatten.isEmpty then
        Future.unit
      else
        db.indexes.tree(IndexKind.VertexLabel).flatMap(_.prepareUpdates(newLabels.flatten.toList, Nil)).recoverWith:
          case _: KeyAlreadyExists => Future.failed(Collided("a label's first use lost to another transaction's"))

  /** Binds each property tree write to the values its plan read.
    *
    * `prepareUpdates` writes each tree node at the revision it reads itself, after the plan's reads. So the changed keys
    * are read again now, after staging. If they hold what the plan read, either the node is still at the revision the
    * staged write requires, which then held the planned values too, or it moved on and the commit aborts: revisions
    * never repeat. If they differ, a racing commit changed them, and the plan (which large values to free, above all)
    * is stale: a collision. DataObject trees offer no per-key check on deletes, so this one check covers puts and
    * removes alike.
    */
  private def confirmTreeReads(plan: AttemptPlan): Future[Unit] =
    val treeWrites = plan.vertices.filter(v => v.writesExisting && v.inTree)
    Future.sequence(treeWrites.map: v =>
      reads.storedValues(v.existing.get.record.properties, v.change.properties.keySet).map: now =>
        if now != v.current then
          throw Collided("a property tree changed after the plan read it"))
    .map(_ => ())

  /** Runs `f` on each element in turn: a transaction is built by one caller at a time */
  private def sequentially[A, B](as: Vector[A])(f: A => Future[B]): Future[Vector[B]] =
    as.foldLeft(Future.successful(Vector.empty[B])): (acc, a) =>
      acc.flatMap(bs => f(a).map(bs :+ _))

object CommitAttempt:

  /** The attempt's reads and plans */
  private final case class AttemptPlan(vertices: Vector[VertexPlan],
                                       labelHosts: Map[String, Option[KeyValueObjectPointer]])

  /** One vertex's change as planned.
    *
    * @param read the vertex as read, None if it did not exist
    * @param current the stored values the planner was given
    * @param freed the large-value objects the change frees, with their refcounts as read
    */
  private final case class VertexPlan(change: VertexChange, read: Option[ReadVertex],
                                      current: Map[String, StoredValue], plan: PropertyPlan,
                                      freed: List[(DataObjectPointer, ObjectRefcount)]):
    /** The vertex as read, unless the transaction creates it */
    def existing: Option[ReadVertex] = if change.created.isDefined then None else read

    /** Whether any property is set or removed. Setting a key to the value it has still counts */
    def changesProperties: Boolean =
      plan.removed.nonEmpty || plan.entries.exists((_, d) => !d.isInstanceOf[ValueDecision.Keep])

    /** Whether the vertex's properties were already in a tree */
    def inTree: Boolean = existing.exists(_.record.properties.isInstanceOf[PropertySet.Tree])

    /** Whether the change writes objects that exist (the vertex or its property tree), at their revisions as read */
    def writesExisting: Boolean = existing.isDefined && changesProperties

  /** The attempt found it raced another transaction: a fresh attempt may commit */
  private final class Collided(reason: String) extends Exception(reason) with NoStackTrace
