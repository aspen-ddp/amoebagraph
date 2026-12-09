package io.github.aspen_ddp.amoebagraph.impl.commit

import com.google.protobuf.ByteString
import io.github.aspen_ddp.amoebagraph.{EdgeEnd, GraphDatabase, GraphId}
import io.github.aspen_ddp.amoebagraph.error.IdAlreadyInUse
import io.github.aspen_ddp.amoebagraph.impl.{Allocation, IndexKind, ObjectReads, PropertyTree, ReadNode}
import io.github.aspen_ddp.amoebagraph.impl.plan.{EdgeChanges, EdgeListPlanner, EmbeddedPlan, ValueDecision}
import io.github.aspen_ddp.amoebagraph.impl.records.{EdgeCopy, EdgeSet, OverflowNode, PropertySet, RecordCodec, StoredValue, VertexRecord}
import io.github.aspen_ddp.aspen.client.{Transaction, TransactionAborted, TransactionOutcomeUnknown}
import io.github.aspen_ddp.aspen.client.tkvl.TKVLInsert
import io.github.aspen_ddp.aspen.common.DataBuffer
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, KeyAlreadyExists, KeyValueObjectPointer, Value}

import java.util.UUID
import scala.concurrent.{ExecutionContext, Future}

/** One attempt to commit a transaction's operations as a single Aspen transaction.
  *
  * `AttemptPlanner` reads every object the operations touch afresh, applies the operations per object
  * (`VertexChange`, `EdgeChange`) and plans each object's new state with the pure planners. Only then is the Aspen
  * transaction staged: new objects allocated pointer first, one update per object, one `prepareUpdates` batch per tree.
  *
  * @param token the graph transaction's token, stored in the vertices and edge copies it creates
  * @param mayHaveCommitted whether an earlier attempt of the same transaction may have committed. Not acted on yet:
  *                         after such an attempt an add finds its own vertex or edge and fails `IdAlreadyInUse`
  * @param afterPlan run between planning and staging; tests use it to commit a racing transaction there
  * @param afterEdgeReads run inside planning, once the edges are read (`AttemptPlanner`); for tests too
  */
class CommitAttempt(db: GraphDatabase, ops: Vector[Operation], token: UUID, mayHaveCommitted: Boolean,
                    afterPlan: () => Future[Unit] = () => Future.unit,
                    afterEdgeReads: () => Future[Unit] = () => Future.unit):

  private val client = db.client
  private val reads = db.reads
  private given ExecutionContext = client.clientContext

  /** Commits, or reports why it did not. Fails with errors no retry can fix, such as `IdAlreadyInUse` */
  def run(): Future[AttemptOutcome] =
    val attempt =
      for
        planned <- new AttemptPlanner(db, ops, afterEdgeReads).plan()
        _ <- afterPlan()
        _ <- commit(planned)
      yield ()
    Future.delegate(attempt).map(_ => AttemptOutcome.Committed).recover:
      case _: TransactionAborted => AttemptOutcome.Collision
      case _: TransactionOutcomeUnknown => AttemptOutcome.Unknown
      case _: Collided => AttemptOutcome.Collision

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
        // Writes to existing objects pin the transaction. One that only creates vertices, and edges between them, has
        // no pin, as Aspen counts neither allocations nor DoesNotExist inserts. Its replay is still refused, twice
        // over: it allocates every vertex it creates, and a replayed allocation over an object that exists fails
        // ObjectExists (Aspen's Tx.objectLoaded, transaction-requirements 9.4); and it inserts each id into the vertex
        // or edge index under DoesNotExist. Both arguments lapse once vertices can be deleted: vertex removal must
        // revisit this
        if !plan.writesExisting then
          tx.replaySafe("only creates vertices and edges between them: a replayed allocation of each new vertex " +
            "fails ObjectExists, and each id is inserted into the vertex or edge index under DoesNotExist")
        tx.commit().map(_ => ())

  // ---- Staging: everything was read; each step adds to the transaction, one at a time ----

  private def stage(plan: AttemptPlan)(using Transaction): Future[Unit] =
    val created = plan.vertices.filter(_.change.created.isDefined).map(_.change.id)
    val newEdges = plan.edges.flatMap(_.change.created)
    for
      // Pointers first, so that every object written below can hold any new vertex's pointer
      newPointers <- sequentially(created)(id => Allocation.allocateFirst(db.nodeAllocator).map(id -> _))
      pointers = plan.vertices.flatMap(v => v.existing.map(v.change.id -> _.pointer)).toMap ++ newPointers
      // Each edge's properties are stored once; both copies refer to the same large values or tree
      edgeProps <- sequentially(plan.edges)(e => stageProperties(e.props).map(e.change.id -> _))
      copyProps = edgeProps.filter((id, _) => plan.edges.exists(e => e.change.id == id && e.writesCopies)).toMap
      _ <- sequentially(plan.vertices)(v => stageVertex(v, pointers, copyProps))
      _ <- stageIdIndex(IndexKind.Vertex, newPointers)
      _ <- stageIdIndex(IndexKind.Edge, newEdges.map(e => e.id -> pointers(e.outId)))
      _ <- stageLabels(IndexKind.VertexLabel, plan.vertexLabelHosts,
        plan.vertices.flatMap(v => v.change.created.map(l => (l, v.change.id, pointers(v.change.id)))))
      // An edge's label tree entry holds its outgoing vertex's pointer
      _ <- stageLabels(IndexKind.EdgeLabel, plan.edgeLabelHosts, newEdges.map(e => (e.label, e.id, pointers(e.outId))))
      _ <- confirmTreeReads(plan.treeWrites)
    yield ()

  /** Writes the vertex once with every change of the transaction to it: its properties, the copies of edges added to
    * it, and its copies of edges whose embedded properties change. Copies in overflow lists are written into the list
    * nodes instead, each node once, and the vertex is written only when a list gets a new head or its properties change
    * outside a tree.
    *
    * @param copyProps the property set of each edge whose copies are written
    */
  private def stageVertex(v: VertexPlan, pointers: Map[GraphId, DataObjectPointer],
                          copyProps: Map[GraphId, PropertySet])(using tx: Transaction): Future[Unit] =
    def newCopy(e: EdgeEnd) = EdgeCopy(e.edgeId, e.label, pointers(e.otherId), e.otherId, copyProps(e.edgeId), token)
    def rewritten(c: EdgeCopy) = copyProps.get(c.edgeId).map(p => c.copy(properties = p))
    def rewrite(c: EdgeCopy) = rewritten(c).getOrElse(c)
    val addOut = v.change.addOut.map(newCopy)
    val addIn = v.change.addIn.map(newCopy)
    // A change made in an existing property tree leaves the vertex as it is. Any other change rewrites it, even one to
    // the values it holds, so that the transaction is pinned whenever `writesExisting`
    val propsInVertex = v.props.changesProperties && !v.props.inTree
    def write(record: VertexRecord): Unit =
      val content = RecordCodec.encode(record)
      v.existing match
        case None => Allocation.writeAllocated(pointers(v.change.id), content)
        case Some(rv) => tx.overwrite(rv.pointer, rv.state.revision, DataBuffer(content))
    for
      properties <- stageProperties(v.props)
      _ <- (v.out, v.in) match
        case (CopiesRead.Listed(outHead, outNodes), CopiesRead.Listed(inHead, inNodes)) =>
          val rv = v.existing.get
          for
            newOut <- stageList(outHead, outNodes, addOut, rewritten)
            newIn <- stageList(inHead, inNodes, addIn, rewritten)
          yield
            if propsInVertex || newOut.isDefined || newIn.isDefined then
              val edges = EdgeSet.Overflow(newOut.orElse(outHead), newIn.orElse(inHead))
              write(rv.record.copy(properties = properties, edges = edges))
        case (out, in) =>
          val rewritesCopies = (out.copies ++ in.copies).exists(c => copyProps.contains(c.edgeId))
          if v.existing.isDefined && !rewritesCopies && !v.change.addsEdges && !propsInVertex then
            Future.unit
          else
            val base = v.existing match
              case Some(rv) => rv.record.copy(properties = properties)
              case None => VertexRecord(v.change.id, v.change.created.get, properties,
                EdgeSet.Embedded(Vector(), Vector()), token)
            val adds = EdgeChanges(addOut, addIn, Set(), Set())
            EdgeListPlanner.planEmbedded(base, out.copies.map(rewrite), in.copies.map(rewrite), adds,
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

  /** Stages one overflow list's change: its copies rewritten and `adds` inserted at the head. Each node read is
    * written at most once, at the revision read, and new nodes are linked in the same transaction. Returns the new head
    * when new heads were pushed in front of `head`, for the vertex to hold
    *
    * @param nodes the list's nodes as read, head first
    */
  private def stageList(head: Option[DataObjectPointer], nodes: Vector[ReadNode], adds: Vector[EdgeCopy],
                        rewrite: EdgeCopy => Option[EdgeCopy])
                       (using tx: Transaction): Future[Option[DataObjectPointer]] =
    val change = EdgeListPlanner.planListChange(nodes.map(_.node), rewrite, adds, db.limits.objectLimit)
    for
      _ <- sequentially(change.rewrites.toVector.sortBy(_._1)): (index, r) =>
        val rn = nodes(index)
        // A node that no longer holds its contents links to the new nodes holding the rest, which link to its old next
        newNodes(r.inserted, rn.node.next).map: next =>
          tx.overwrite(rn.pointer, rn.state.revision, DataBuffer(RecordCodec.encode(OverflowNode(r.edges, next))))
      newHead <- newNodes(change.newHeads, head)
    yield
      if change.newHeads.isEmpty then None else newHead

  /** Allocates a chain of new nodes holding `contents` in order, the last linking to `last`. Returns the first's
    * pointer, or `last` when there are none: the caller stores it in the same transaction
    */
  private def newNodes(contents: Vector[Vector[EdgeCopy]], last: Option[DataObjectPointer])
                      (using Transaction): Future[Option[DataObjectPointer]] =
    sequentially(contents)(_ => Allocation.allocateFirst(db.nodeAllocator)).map: ptrs =>
      val links = ptrs.drop(1).map(Some(_)) :+ last
      contents.indices.foreach: i =>
        Allocation.writeAllocated(ptrs(i), RecordCodec.encode(OverflowNode(contents(i), links(i))))
      ptrs.headOption.orElse(last)

  /** Stages a property change, returning the new property set, and deletes the large values it frees */
  private def stageProperties(p: PropertiesPlan)(using Transaction): Future[PropertySet] =
    val staged = (p.changesProperties, p.plan.toTree, p.existing) match
      case (false, _, existing) => Future.successful(existing.getOrElse(PropertySet.Embedded(Map())))
      case (true, true, Some(PropertySet.Tree(host))) =>
        val changed = p.plan.entries.filter((_, d) => !d.isInstanceOf[ValueDecision.Keep])
        for
          values <- storeValues(changed)
          tree <- reads.propertyTree(host)
          inserts = values.toList.map((k, sv) => TKVLInsert(PropertyTree.key(k), PropertyTree.value(sv)))
          _ <- tree.prepareUpdates(inserts, p.plan.removed.toList.map(PropertyTree.key))
        yield
          PropertySet.Tree(host)
      case (true, true, _) =>
        for
          values <- storeValues(p.plan.entries)
          host <- PropertyTree.newHost(client, db.nodeAllocator, db.limits.config.propertyTreeNodeSize, values)
        yield
          PropertySet.Tree(host)
      case (true, false, _) =>
        storeValues(p.plan.entries).map(PropertySet.Embedded(_))
    staged.map: props =>
      p.freed.foreach((ptr, refcount) => Allocation.delete(ptr, refcount))
      props

  /** The stored form of each decided value, allocating the objects of new large values */
  private def storeValues(entries: Map[String, ValueDecision])(using Transaction): Future[Map[String, StoredValue]] =
    sequentially(entries.toVector):
      case (k, ValueDecision.Keep(v)) => Future.successful(k -> v)
      case (k, ValueDecision.Inline(b)) => Future.successful(k -> StoredValue.Inline(b))
      case (k, ValueDecision.NewLarge(b)) =>
        db.nodeAllocator.allocateDataObject(DataBuffer(b.toByteArray)).map(p => k -> StoredValue.Large(p, b.size))
    .map(_.toMap)

  /** Inserts new ids into the vertex or edge index. An id taken since it was read fails `IdAlreadyInUse` */
  private def stageIdIndex(kind: IndexKind, entries: Vector[(GraphId, DataObjectPointer)])
                          (using Transaction): Future[Unit] =
    if entries.isEmpty then
      Future.unit
    else
      val inserts = entries.toList.map: (id, p) =>
        TKVLInsert(ObjectReads.idKey(id), Value(p.toArray), requireDoesNotExist = true)
      db.indexes.tree(kind).flatMap(_.prepareUpdates(inserts, Nil)).recoverWith:
        case e: KeyAlreadyExists => Future.failed(IdAlreadyInUse(GraphId(ByteString.copyFrom(e.key.bytes))))

  /** Inserts each new id into its label's tree, creating the tree of a label used for the first time. A label
    * another transaction used first since it was read is a collision: the next attempt finds its tree
    *
    * @param kind the vertex or edge label index
    * @param entries the label, id and pointer of each new vertex or edge
    */
  private def stageLabels(kind: IndexKind, hosts: Map[String, Option[KeyValueObjectPointer]],
                          entries: Vector[(String, GraphId, DataObjectPointer)])(using Transaction): Future[Unit] =
    val byLabel = entries.groupMap(_._1)(e => ObjectReads.idKey(e._2) -> Value(e._3.toArray))

    sequentially(byLabel.toVector): (label, labelEntries) =>
      hosts(label) match
        case Some(host) =>
          val inserts = labelEntries.toList.map((k, v) => TKVLInsert(k, v))
          db.indexes.labelTree(host).flatMap(_.prepareUpdates(inserts, Nil)).map(_ => None)
        case None =>
          db.indexes.newLabelHost(labelEntries.toMap).map: host =>
            Some(TKVLInsert(ObjectReads.labelKey(label), Value(host.toArray), requireDoesNotExist = true))
    .flatMap: newLabels =>
      if newLabels.flatten.isEmpty then
        Future.unit
      else
        db.indexes.tree(kind).flatMap(_.prepareUpdates(newLabels.flatten.toList, Nil)).recoverWith:
          case _: KeyAlreadyExists => Future.failed(Collided("a label's first use lost to another transaction's"))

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

  /** Runs `f` on each element in turn: a transaction is built by one caller at a time */
  private def sequentially[A, B](as: Vector[A])(f: A => Future[B]): Future[Vector[B]] =
    as.foldLeft(Future.successful(Vector.empty[B])): (acc, a) =>
      acc.flatMap(bs => f(a).map(bs :+ _))
