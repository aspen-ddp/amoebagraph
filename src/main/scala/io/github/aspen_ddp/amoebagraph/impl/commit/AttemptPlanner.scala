package io.github.aspen_ddp.amoebagraph.impl.commit

import com.google.protobuf.ByteString
import io.github.aspen_ddp.amoebagraph.{Direction, Edge, GraphDatabase, GraphId, IndexedElement}
import io.github.aspen_ddp.amoebagraph.impl.{IndexKind, LabelHost, PropertyTree, ReadEdge, ReadIndexEntry, ReadNode, ReadVertex, RemovalRegister}
import io.github.aspen_ddp.amoebagraph.impl.index.{HeldEntry, IndexCatalog, IndexDefinition, IndexKeys, IndexTrees,
  LabelIndexes}
import io.github.aspen_ddp.amoebagraph.impl.plan.PropertyPlanner
import io.github.aspen_ddp.amoebagraph.impl.records.{EdgeCopy, EdgeSet, PropertySet, StoredValue, VertexRecord}
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, Key, ObjectRevision}

import java.util.UUID
import scala.concurrent.{ExecutionContext, Future}
import scala.util.Try

/** Reads every object a transaction's operations touch and plans each one's new state with the pure planners.
  * Nothing here touches an Aspen transaction.
  *
  * Each object is read once, and every plan that involves it plans from that one read: an object read twice could be
  * read at two revisions, and a plan made from the older one would be written under the newer one's revision. A list
  * read in part and needed further is read on from where the first read stopped.
  *
  * An edge with an end whose durable removal runs (the removal register names it) does not exist for the plans: its
  * copies left in the other end are neither found, removed nor counted, and its entries, in the edge and label
  * indexes and in property indexes, are left to the removal. The register is read once, only when an operation names
  * an edge or removes a vertex, and nothing is required of it: the transaction's own reads of it are in its read set
  *
  * A removed vertex is removed inline, with its objects and every edge, or durably (`DurableRemoval`): only its index
  * and label entries change, and a task removes the rest. It is removed durably when it is in `durable`, or when its
  * removal would touch more than `maxObjectsPerRemoval` objects (`removalSize`). Then its lists are not read further
  * than the edges the operations name, which are removed inline, its copies of them included. Its other edges are
  * left to its task, those to a vertex removed inline in the same transaction too: that vertex's copies of them go
  * with its objects, as when it is removed during the task. The register names the vertex removed durably from the
  * same commit on, so no read sees them
  *
  * The index catalog's key of each label of a vertex or edge the operations add, remove (an edge directly, or with
  * a vertex removed inline) or whose properties they change is read once per attempt, in one read of the catalog,
  * and each such vertex's or edge's change in every index of its label that commits maintain is planned
  * (`IndexChange`). Operations of none of these kinds read no catalog key. A vertex removed durably plans no change of
  * its dangling edges, left to its cleanup; the edges the operations name, which the commit removes inline, plan
  * theirs. The key of each old value is read too, for the commit to bind as read, and for a unique index that of each
  * new value, a value another vertex or edge holds failing `UniqueValueInUse` here, before anything is staged; a value
  * held by a dangling edge is free to claim.
  *
  * @param token the commit's token: the creating token of the vertices it creates
  * @param maxObjectsPerRemoval the most objects the inline removal of one vertex may touch (`removalSize`)
  * @param durable the vertices to remove durably whatever their size
  * @param afterEdgeReads run once the edges are read, before the vertices; tests use it to commit a racing transaction
  */
class AttemptPlanner(db: GraphDatabase, ops: Vector[Operation], token: UUID, maxObjectsPerRemoval: Int,
                     durable: Set[GraphId], afterEdgeReads: () => Future[Unit] = () => Future.unit):

  private val reads = db.reads
  private given ExecutionContext = db.client.clientContext

  /** An edge an operation names: its index entry as read, and the edge as read, if it exists */
  private final case class NamedEdge(index: Option[ReadIndexEntry], found: Option[ReadEdge])

  /** The removal register as the attempt read it, None when no operation names an edge or removes a vertex */
  private final case class Removals(register: Option[RemovalRegister]):
    def names(vertex: DataObjectPointer): Boolean = register.exists(_.names(vertex))
    def dangling(copy: EdgeCopy): Boolean = register.exists(_.dangling(copy))

  /** A vertex an operation removes: its index entry, the vertex and, when it is removed inline, both lists of copies
    * (out, in) read whole, every node. None for a vertex removed durably
    */
  private final case class RemovedRead(index: ReadIndexEntry, read: ReadVertex, lists: Option[(CopiesRead, CopiesRead)],
                                       removals: Removals):
    def durable: Boolean = lists.isEmpty

    /** Its copies but the dangling ones, out and in: those of its edges. Empty when it is removed durably */
    def outCopies: Vector[EdgeCopy] = lists.fold(Vector())(_._1.copies.filterNot(removals.dangling))
    def inCopies: Vector[EdgeCopy] = lists.fold(Vector())(_._2.copies.filterNot(removals.dangling))

    /** The ends (out, in) of each of its edges */
    def ends: Map[GraphId, (GraphId, GraphId)] =
      val id = read.record.id
      (outCopies.map(c => c.edgeId -> (id, c.otherId)) ++ inCopies.map(c => c.edgeId -> (c.otherId, id))).toMap

  def plan(): Future[AttemptPlan] = planWith(durable, afterEdgeReads)

  /** Plans with the vertices in `durable` removed durably. A vertex whose inline removal turns out too large once
    * planned is added to them, and everything planned again
    */
  private def planWith(durable: Set[GraphId], afterEdgeReads: () => Future[Unit]): Future[AttemptPlan] =
    val removedIds = ops.collect { case Operation.RemoveVertex(id) => id }.distinct
    val edgeIds = ops.flatMap(_.edgeId).distinct
    for
      removals <- if edgeIds.isEmpty && removedIds.isEmpty then Future.successful(Removals(None))
                  else reads.removals().map(r => Removals(Some(r)))
      (named, preloaded) <- readEdges(edgeIds, removals)
      _ <- afterEdgeReads()
      removed <- Future.sequence(removedIds.map(id =>
        readRemoved(id, preloaded.get(id), removals, durable.contains(id)).map(_.map(id -> _))))
        .map(_.flatten.toMap)
      // An edge between a vertex removed durably and one removed inline is left to the durable removal, unless an
      // operation names it: the inline vertex's copy goes with its objects
      durableIds = removed.filter(_._2.durable).keySet
      existingEdges = named.collect { case (id, NamedEdge(_, Some(re))) => id -> (re.edge.outId, re.edge.inId) } ++
        removed.values.flatMap(_.ends).filterNot((_, ends) => durableIds(ends._1) || durableIds(ends._2))
      expanded <- Future.fromTry(Operation.expand(ops, existingEdges).toTry)
      edgeOps = expanded.flatMap(op => op.edgeId.map(_ -> op)).groupMap(_._1)(_._2)
      vertexOps = expanded.flatMap(op => op.vertexIds.map(_ -> op)).groupMap(_._1)(_._2)
      changes <- Future.fromTry(Try(expanded.flatMap(_.edgeId).distinct.map: id =>
        EdgeChange(id, existingEdges.contains(id), edgeOps(id)).fold(err => throw err, identity)))
      // Existing edges whose embedded properties change: both copies are rewritten
      rewritten = changes.flatMap: c =>
        named.get(c.id).flatMap(_.found).filter: re =>
          !c.removesExisting && re.copy.properties.isInstanceOf[PropertySet.Embedded]
        .map(_.edge)
      vertexIds = (expanded.flatMap(_.vertexIds) ++ rewritten.flatMap(e => Seq(e.outId, e.inId))).distinct
      // The edges the operations name that a vertex removed durably has: removed inline, its copies included
      namedOf = (end: Edge => GraphId, id: GraphId) =>
        named.values.flatMap(_.found).map(_.edge).filter(end(_) == id).map(_.id).toSet
      vertices <- Future.sequence(vertexIds.map: id =>
        planVertex(id, vertexOps.getOrElse(id, Vector()), preloaded.get(id), removed.get(id),
          rewritten.filter(_.outId == id).map(_.id).toSet, rewritten.filter(_.inId == id).map(_.id).toSet,
          (namedOf(_.outId, id), namedOf(_.inId, id)), removals))
      byId = vertices.map(v => v.change.id -> v).toMap
      _ <- confirmEndpoints(rewritten, byId, removals)
      removedCopies = removed.values.flatMap(r => r.outCopies ++ r.inCopies).map(c => c.edgeId -> c).toMap
      edgePlans <- Future.sequence(changes.map(c => planEdge(c, named.get(c.id), removedCopies.get(c.id),
        existingEdges.get(c.id))))
      _ <- confirmRemovedCopies(edgePlans, byId, removals)
      // Before the size check, which counts the property index entries of the edges an inline removal removes
      catalog <- IndexCatalog.readLabels(db.client, db.indexCatalog,
        vertices.flatMap(indexedLabels).map(IndexedElement.Vertex -> _) ++
          edgePlans.flatMap(indexedLabels).map(IndexedElement.Edge -> _))
      tooLarge = oversized(vertices, edgePlans, catalog)
      plan <-
        if tooLarge.nonEmpty then
          planWith(durable ++ tooLarge, () => Future.unit)
        else
          for
            vertexHosts <- labelHosts(IndexKind.VertexLabel, vertices.flatMap(v => v.change.created.toVector ++
              v.removal.map(_.read.record.label) ++ v.durable.map(_.read.record.label)))
            edgeHosts <- labelHosts(IndexKind.EdgeLabel,
              edgePlans.flatMap(e => e.change.created.map(_.label).toVector ++ e.removal.map(_.edge.label)))
            planned <- Future.sequence(vertices.map(v => indexChanges(v, catalog)))
            edgeChanges = edgePlans.flatMap(e => indexChanges(e, catalog))
            _ <- Future.fromTry(Try(checkIndexedValues(planned.flatMap(_._1) ++ edgeChanges)))
            indexChanges <- indexEntries(planned.flatMap(_._1) ++ edgeChanges)
            _ <- Future.fromTry(Try(checkUnique(indexChanges, removals.register)))
            vertexIndexGuards <- vertexIndexGuards(vertices, indexChanges)
          yield
            AttemptPlan(vertices, edgePlans, vertexHosts, edgeHosts, removals.register, catalog, indexChanges,
              vertexIndexGuards, planned.flatMap(_._2), edgeIndexGuards(edgePlans, indexChanges))
    yield
      plan

  /** Each edge's index entry, and the edge as read if it exists. Each outgoing vertex is read once, and every edge out
    * of it is found in that one read, its overflow list read as far as the last of them. That read of each outgoing
    * vertex and of its outgoing copies is also returned, by vertex id, for the vertex's own plan. An edge whose
    * outgoing vertex the register names, or whose outgoing copy is dangling, does not exist; a vertex the register
    * names is not read
    */
  private def readEdges(ids: Vector[GraphId], removals: Removals)
      : Future[(Map[GraphId, NamedEdge], Map[GraphId, (ReadVertex, CopiesRead)])] =
    for
      indexed <- Future.sequence(ids.map(id => reads.indexEntry(IndexKind.Edge, id).map(id -> _)))
      wanted = indexed.flatMap((id, index) => index.flatMap(_.entry.live).filterNot(removals.names).map(_ -> id))
        .groupMap(_._1)(_._2)
      outVertices <- Future.sequence(wanted.toVector.map: (ptr, edgeIds) =>
        reads.readVertex(ptr).flatMap: rv =>
          readCopies(rv.record, Direction.Out, edgeIds.toSet, false, removals).map(ptr -> (rv, _)))
    yield
      val byPointer = outVertices.toMap
      val named = indexed.map: (id, index) =>
        val found = index.flatMap(_.entry.live).filterNot(removals.names).flatMap: ptr =>
          val (rv, out) = byPointer(ptr)
          out.copies.filter(_.edgeId == id).partition(removals.dangling) match
            case (_, copy +: _) => Some(ReadEdge(rv, copy))
            case (_ +: _, _) => None
            case _ => throw Collided("the edge index holds an edge its outgoing vertex does not")
        id -> NamedEdge(index, found)
      // Plans are made per vertex id: two objects read for one id (one removed, the other created since) would plan
      // from both
      val byId = outVertices.map(_._2).groupBy(_._1.record.id)
      if byId.exists(_._2.size > 1) then
        throw Collided("two vertices with one id were read")
      (named.toMap, byId.map((id, read) => id -> read.head))

  /** Reads one direction of a vertex's copies. Of an overflow list, as far as the last copy in `wanted` (a dangling
    * copy of a wanted id is not it), and at least the head when `adding`, going on from `from`, the copies already read
    * of that direction, if any
    */
  private def readCopies(record: VertexRecord, direction: Direction, wanted: Set[GraphId], adding: Boolean,
                         removals: Removals, from: Option[CopiesRead] = None): Future[CopiesRead] =
    (record.edges, from) match
      case (_, Some(embedded: CopiesRead.Embedded)) => Future.successful(embedded)
      case (EdgeSet.Embedded(out, in), _) =>
        Future.successful(CopiesRead.Embedded(if direction == Direction.Out then out else in))
      case (EdgeSet.Overflow(outHead, inHead), _) =>
        val head = if direction == Direction.Out then outHead else inHead
        val already = from.fold(Vector.empty[ReadNode]) { case CopiesRead.Listed(_, nodes) => nodes; case _ => Vector() }
        def enough(nodes: Vector[ReadNode]) =
          wanted.subsetOf(nodes.flatMap(_.node.edges.filterNot(removals.dangling).map(_.edgeId)).toSet) &&
            (!adding || nodes.nonEmpty)
        if enough(already) then
          Future.successful(CopiesRead.Listed(head, already))
        else
          readOn(head, already, enough).map(CopiesRead.Listed(head, _))

  /** The nodes of the list starting at `head`, `already` read and the rest read on from there until `enough` holds
    * or the list ends
    */
  private def readOn(head: Option[DataObjectPointer], already: Vector[ReadNode],
                     enough: Vector[ReadNode] => Boolean): Future[Vector[ReadNode]] =
    val start = already.lastOption.fold(head)(_.node.next)
    if already.nonEmpty && start.isEmpty then Future.successful(already)
    else reads.listNodes(start, more => enough(already ++ more)).map(already ++ _)

  /** Reads a vertex an operation removes, unless it does not exist: whole when it is removed inline. Not its lists when
    * `durable`, and it stops reading them, the vertex then removed durably, as soon as what it read already makes the
    * inline removal too large (`removalSize`). Its dangling copies count only through the nodes holding them
    *
    * @param preloaded the vertex and its outgoing copies, when `readEdges` read them
    */
  private def readRemoved(id: GraphId, preloaded: Option[(ReadVertex, CopiesRead)], removals: Removals,
                          durable: Boolean): Future[Option[RemovedRead]] =
    reads.indexEntry(IndexKind.Vertex, id).flatMap: index =>
      val read = (index.flatMap(_.entry.live), preloaded) match
        case (Some(ptr), Some((rv, _))) if ptr.id == rv.pointer.id => Future.successful(Some(rv))
        case (_, Some(_)) => Future.failed(Collided("the vertex index changed after the vertex was read"))
        case (Some(ptr), None) => reads.readVertex(ptr).map(Some(_))
        case (None, None) => Future.successful(None)
      read.flatMap:
        case None => Future.successful(None)
        case Some(rv) if durable => Future.successful(Some(RemovedRead(index.get, rv, None, removals)))
        case Some(rv) =>
          // A lower bound of `removalSize`: a copy stands for its edge's two index entries and the neighbour holding
          // its other copy; a self-loop's two copies for its two index entries
          def bound(nodes: Int, copies: Vector[EdgeCopy]) =
            nodes + copies.filterNot(removals.dangling).map(c => if c.otherId == id then 1 else 3).sum
          def size(copies: CopiesRead) = copies match
            case CopiesRead.Listed(_, nodes) => bound(nodes.size, copies.copies)
            case CopiesRead.Embedded(edges) => bound(0, edges)
          def whole(direction: Direction, from: Option[CopiesRead], budget: Int): Future[CopiesRead] =
            rv.record.edges match
              case EdgeSet.Overflow(outHead, inHead) =>
                val head = if direction == Direction.Out then outHead else inHead
                val already = from.fold(Vector.empty[ReadNode]) { case CopiesRead.Listed(_, n) => n; case _ => Vector() }
                readOn(head, already, ns => bound(ns.size, ns.flatMap(_.node.edges)) > budget)
                  .map(CopiesRead.Listed(head, _))
              case EdgeSet.Embedded(_, _) => readCopies(rv.record, direction, Set(), false, removals, from)
          for
            out <- whole(Direction.Out, preloaded.map(_._2), maxObjectsPerRemoval - 1)
            lists <-
              if 1 + size(out) > maxObjectsPerRemoval then
                Future.successful(None)
              else
                whole(Direction.In, None, maxObjectsPerRemoval - 1 - size(out)).map: in =>
                  if 1 + size(out) + size(in) > maxObjectsPerRemoval then None else Some((out, in))
          yield
            Some(RemovedRead(index.get, rv, lists, removals))

  /** Plans a vertex's change.
    *
    * @param preloaded the vertex and its outgoing copies, when `readEdges` read them
    * @param removed the vertex as read, when an operation removes it
    * @param wantedOut the edges out of the vertex whose copies are rewritten; `wantedIn` likewise into it
    * @param named the edges the operations name, out of the vertex and into it, that exist: the vertex's copies of
    *              them are read when it is removed durably
    */
  private def planVertex(id: GraphId, vertexOps: Vector[Operation], preloaded: Option[(ReadVertex, CopiesRead)],
                         removed: Option[RemovedRead], wantedOut: Set[GraphId], wantedIn: Set[GraphId],
                         named: (Set[GraphId], Set[GraphId]), removals: Removals): Future[VertexPlan] =
    val none = Future.successful(CopiesRead.Embedded(Vector()))
    // The index entry is needed only to create or remove the vertex. A vertex `readEdges` read is not created (it
    // exists), and not removed unless `removed` read it
    val readFirst: Future[(Option[ReadVertex], Option[ReadIndexEntry])] = (removed, preloaded) match
      case (Some(r), _) => Future.successful((Some(r.read), Some(r.index)))
      case (None, Some((rv, _))) => Future.successful((Some(rv), None))
      case (None, None) =>
        reads.indexEntry(IndexKind.Vertex, id).flatMap: index =>
          index.flatMap(_.entry.live) match
            case Some(ptr) => reads.readVertex(ptr).map(rv => (Some(rv), index))
            case None => Future.successful((None, index))
    for
      (read, index) <- readFirst
      change <- Future.fromTry(VertexChange(id, read.isDefined, vertexOps).toTry)
      // A created vertex, one removed earlier included, starts with no properties and no edges
      existing = if change.created.isDefined || change.removesExisting then None else read.map(_.record)
      props <- planProperties(existing.map(_.properties), change.properties,
        db.limits.config.vertexEmbeddedPropertiesLimit)
      out <- existing.fold(none): r =>
        readCopies(r, Direction.Out, wantedOut ++ change.removeOut, change.addOut.nonEmpty, removals,
          preloaded.map(_._2))
      in <- existing.fold(none): r =>
        readCopies(r, Direction.In, wantedIn ++ change.removeIn, change.addIn.nonEmpty, removals)
      removal <- removed.filter(_ => change.removesExisting).flatMap(r => r.lists.map(r -> _)) match
        case None => Future.successful(None)
        case Some((r, (rOut, rIn))) =>
          ownedObjects(r.read.record.properties).map: owned =>
            def nodes(c: CopiesRead) = c match
              case CopiesRead.Listed(_, ns) => ns
              case CopiesRead.Embedded(_) => Vector()
            Some(VertexRemoval(r.read, r.index, nodes(rOut) ++ nodes(rIn), r.outCopies, r.inCopies, owned))
      durableRemoval <- removed.filter(r => r.durable && change.removesExisting) match
        case None => Future.successful(None)
        case Some(r) =>
          for
            dOut <- readCopies(r.read.record, Direction.Out, named._1, false, removals, preloaded.map(_._2))
            dIn <- readCopies(r.read.record, Direction.In, named._2, false, removals)
          yield
            Some(DurableRemoval(r.read, r.index, dOut, dIn))
    yield
      VertexPlan(change, read, index, props, out, in, removal, durableRemoval)

  /** Plans an edge's change.
    *
    * @param named the edge as `readEdges` read it, when an operation names it
    * @param removedCopy the edge's copy in a vertex an operation removes, if any
    * @param ends the edge's ends (out, in), if it exists
    */
  private def planEdge(change: EdgeChange, named: Option[NamedEdge], removedCopy: Option[EdgeCopy],
                       ends: Option[(GraphId, GraphId)]): Future[EdgePlan] =
    val found = named.flatMap(_.found)
    val writesIndex = change.created.isDefined || change.removesExisting
    for
      index <- named match
        case Some(n) => Future.successful(n.index)
        case None if writesIndex => reads.indexEntry(IndexKind.Edge, change.id)
        case None => Future.successful(None)
      // A created edge, one removed earlier included, starts with no properties
      existing = if writesIndex then None else found.map(_.copy.properties)
      props <- planProperties(existing, change.properties, db.limits.config.edgeEmbeddedPropertiesLimit)
      removal <- if !change.removesExisting then Future.successful(None) else
        val copy = found.map(_.copy).orElse(removedCopy).get
        val (outId, inId) = ends.get
        index.filter(_.entry.live.isDefined) match
          case None => Future.failed(Collided("a removed edge's index entry changed"))
          case Some(live) =>
            ownedObjects(copy.properties).map: o =>
              Some(EdgeRemoval(Edge(change.id, copy.label, outId, inId), live, o, copy))
    yield
      EdgePlan(change, found, index, props, removal)

  /** Reads what the property planner needs and plans the change */
  private def planProperties(existing: Option[PropertySet], changes: Map[String, Option[ByteString]],
                             embeddedLimit: Int): Future[PropertiesPlan] =
    val inTree = existing.exists(_.isInstanceOf[PropertySet.Tree])
    for
      // The planner takes every embedded entry, but of a tree only the changed keys
      current <- existing match
        case None => Future.successful(Map.empty[String, StoredValue])
        case Some(ps) if inTree => reads.storedValues(ps, changes.keySet)
        case Some(ps) => reads.allStoredValues(ps)
      plan <- Future.fromTry(PropertyPlanner.plan(current, inTree, changes, embeddedLimit, db.limits).toTry)
      freed <- Future.sequence(plan.freedLarge.map(p => reads.refcount(p).map(p -> _)))
    yield
      PropertiesPlan(existing, changes, current, plan, freed)

  /** What a removed vertex's or edge's property set holds: its tree, read whole, and its large values */
  private def ownedObjects(props: PropertySet): Future[OwnedObjects] =
    def large(values: Map[String, StoredValue]) =
      Future.sequence(values.values.collect { case StoredValue.Large(p, _) => p }.toVector
        .map(p => reads.refcount(p).map(p -> _)))
    props match
      case PropertySet.Embedded(entries) => large(entries).map(OwnedObjects(None, _))
      case PropertySet.Tree(host) =>
        reads.readTree(host).flatMap(tree => large(tree.values).map(OwnedObjects(Some(tree), _)))

  /** Both endpoints of each edge whose copies are rewritten were read and hold their copy. Otherwise the edge was
    * changed under the read (only a removal can do that): a collision
    */
  private def confirmEndpoints(edges: Vector[Edge], vertices: Map[GraphId, VertexPlan],
                               removals: Removals): Future[Unit] =
    val missing = edges.find: e =>
      val in = vertices(e.inId)
      vertices(e.outId).existing.isEmpty || in.existing.isEmpty ||
        !in.in.copies.exists(c => c.edgeId == e.id && !removals.dangling(c))
    missing.fold(Future.unit)(_ => Future.failed(Collided("an endpoint of an edge was not found, or lacks its copy")))

  /** Both endpoints of each removed edge were read, and hold their copy: as a vertex removed with it, or as one
    * losing the copy. Otherwise the edge was changed under the read: a collision
    */
  private def confirmRemovedCopies(edges: Vector[EdgePlan], vertices: Map[GraphId, VertexPlan],
                                   removals: Removals): Future[Unit] =
    def holds(vertex: GraphId, edge: GraphId, out: Boolean) =
      vertices.get(vertex).exists: v =>
        (v.removal, v.durable) match
          case (Some(r), _) => (if out then r.out else r.in).exists(_.edgeId == edge)
          case (None, Some(d)) =>
            (if out then d.out else d.in).copies.exists(c => c.edgeId == edge && !removals.dangling(c))
          case (None, None) => v.existing.isDefined &&
            (if out then v.out else v.in).copies.exists(c => c.edgeId == edge && !removals.dangling(c))
    val missing = edges.flatMap(_.removal).find(r => !holds(r.edge.outId, r.edge.id, true) ||
      !holds(r.edge.inId, r.edge.id, false))
    missing.fold(Future.unit)(_ => Future.failed(Collided("an endpoint of a removed edge lacks its copy")))

  /** The vertices whose inline removal touches more than `maxObjectsPerRemoval` objects: they are removed durably. A
    * removed edge's property index entries are those of the indexes of its label in `catalog` that commits maintain
    * whose key it holds
    */
  private def oversized(vertices: Vector[VertexPlan], edges: Vector[EdgePlan],
                        catalog: Map[(IndexedElement, String), LabelIndexes]): Set[GraphId] =
    val edgeRemovals = edges.flatMap(e => e.removal.map(e.change.id -> _)).toMap
    val limit = db.config.indexedValueLimit
    def indexEntries(edge: GraphId) = edgeRemovals.get(edge).fold(0): r =>
      val held = r.held
      catalog.get((IndexedElement.Edge, r.edge.label)).fold(0)(_.maintained.count(d =>
        held.get(d.propertyKey).flatMap(IndexKeys.indexable(_, limit)).isDefined))
    vertices.flatMap(_.removal)
      .filter(r => AttemptPlanner.removalSize(r, edgeRemovals, indexEntries) > maxObjectsPerRemoval)
      .map(_.id).toSet

  private def labelHosts(kind: IndexKind, labels: Vector[String]): Future[Map[String, Option[LabelHost]]] =
    Future.sequence(labels.distinct.map(l => reads.labelHostRead(kind, l).map(l -> _))).map(_.toMap)

  /** The labels whose indexes a vertex's change may touch: the label it is created with, and the label read when it
    * is removed or its properties change. None when only its edges change
    */
  private def indexedLabels(v: VertexPlan): Vector[String] =
    v.change.created.toVector ++
      v.read.filter(_ => v.change.removesExisting || (v.existing.isDefined && v.props.changesProperties))
        .map(_.record.label)

  /** A vertex's changes in the maintained indexes of its labels, as read in `catalog`, those whose value changes:
    *  - removed, inline or durably: each indexed value it held goes, under the label read;
    *  - created, a vertex removed in the same transaction included: each value it is created with comes;
    *  - its properties changed: each changed indexed key goes from the value read to the new one.
    *
    * The old value comes from the vertex as read, and from its property tree as read when its properties are in one:
    * whole for an inline removal (`OwnedObjects`), the changed keys for a property change (`PropertiesPlan.current`).
    * Each of those reads is bound by the commit's write of the object holding the value. A durable removal writes
    * neither, so it reads each indexed key from the node holding it and returns what to lock (`durableHeld`). A large
    * value, or one over `indexedValueLimit`, is never in an index, so it counts as no value
    */
  private def indexChanges(v: VertexPlan, catalog: Map[(IndexedElement, String), LabelIndexes])
      : Future[(Vector[IndexChange], Vector[IndexLock])] =
    val id = v.change.id
    val limit = db.config.indexedValueLimit
    def maintained(label: String) = catalog.get((IndexedElement.Vertex, label)).fold(Vector())(_.maintained)
    def indexable(sv: StoredValue) = IndexKeys.indexable(sv, limit)
    def held(rv: ReadVertex, keys: Set[String]): Future[(Map[String, StoredValue], Vector[IndexLock])] =
      (v.removal, rv.record.properties) match
        case (Some(r), PropertySet.Tree(_)) => Future.successful((r.props.tree.fold(Map())(_.values), Vector()))
        case (Some(_), PropertySet.Embedded(entries)) => Future.successful((entries, Vector()))
        case (None, _) => durableHeld(rv, keys)
    val removed = v.read.filter(_ => v.change.removesExisting) match
      case None => Future.successful((Vector(), Vector()))
      case Some(rv) =>
        val label = rv.record.label
        val defs = maintained(label)
        if defs.isEmpty then Future.successful((Vector(), Vector()))
        else
          held(rv, defs.map(_.propertyKey).toSet).map: (old, locks) =>
            (defs.flatMap(d => old.get(d.propertyKey).flatMap(indexable)
              .map(value => IndexChange(d, label, id, Some(value), None, Some(rv.record.token)))), locks)
    val created = v.change.created.toVector.flatMap: label =>
      maintained(label).flatMap(d => v.change.properties.get(d.propertyKey).flatten
        .map(value => IndexChange(d, label, id, None, Some(value))))
    val changed = v.existing.filter(_ => v.props.changesProperties).toVector.flatMap: rv =>
      val label = rv.record.label
      maintained(label).filter(d => v.change.properties.contains(d.propertyKey)).flatMap: d =>
        val old = v.props.current.get(d.propertyKey).flatMap(indexable)
        val now = v.change.properties(d.propertyKey)
        Option.when(old != now)(IndexChange(d, label, id, old, now, Some(rv.record.token)))
    removed.map((changes, locks) => (changes ++ created ++ changed, locks))

  /** The labels whose indexes an edge's change may touch: the label it is created with, the label read when it is
    * removed, and the label read when its properties change
    */
  private def indexedLabels(e: EdgePlan): Vector[String] =
    e.change.created.map(_.label).toVector ++ e.removal.map(_.edge.label) ++
      e.found.filter(_ => !e.writesIndex && e.props.changesProperties).map(_.copy.label)

  /** An edge's changes in the maintained indexes of its labels, as read in `catalog`, those whose value
    * changes, as for a vertex (`indexChanges`):
    *  - removed, directly or with a vertex removed inline: each indexed value it held goes, under the label read;
    *  - created, an edge removed in the same transaction included: each value it is created with comes;
    *  - its properties changed: each changed indexed key goes from the value read to the new one.
    *
    * The old value comes from the edge's copy as read, or from its property tree as read: whole for a removal
    * (`EdgeRemoval.held`), the changed keys for a property change (`PropertiesPlan.current`). Each of those reads is
    * bound by the commit's write of the object holding the value: both copies, or the tree
    */
  private def indexChanges(e: EdgePlan, catalog: Map[(IndexedElement, String), LabelIndexes]): Vector[IndexChange] =
    val id = e.change.id
    val limit = db.config.indexedValueLimit
    def maintained(label: String) =
      catalog.get((IndexedElement.Edge, label)).fold(Vector())(_.maintained)
    def change(d: IndexDefinition, label: String, old: Option[ByteString], now: Option[ByteString],
               token: Option[UUID], ends: (GraphId, GraphId)) =
      IndexChange(d, label, id, old, now, token, element = IndexedElement.Edge, ends = Some(ends))
    val removed = e.removal.toVector.flatMap: r =>
      val held = r.held
      maintained(r.edge.label).flatMap(d => held.get(d.propertyKey).flatMap(IndexKeys.indexable(_, limit))
        .map(value => change(d, r.edge.label, Some(value), None, Some(r.copy.token), (r.edge.outId, r.edge.inId))))
    val created = e.change.created.toVector.flatMap: edge =>
      maintained(edge.label).flatMap(d => e.change.properties.get(d.propertyKey).flatten
        .map(value => change(d, edge.label, None, Some(value), None, (edge.outId, edge.inId))))
    val changed = e.found.filter(_ => !e.writesIndex && e.props.changesProperties).toVector.flatMap: re =>
      val label = re.copy.label
      maintained(label).filter(d => e.change.properties.contains(d.propertyKey)).flatMap: d =>
        val old = e.props.current.get(d.propertyKey).flatMap(IndexKeys.indexable(_, limit))
        val now = e.change.properties(d.propertyKey)
        Option.when(old != now)(change(d, label, old, now, Some(re.copy.token), (re.edge.outId, re.edge.inId)))
    removed ++ created ++ changed

  /** The edge index key's revision as read of each edge that exists, is not removed, and has index changes
    * (`AttemptPlan.edgeIndexGuards`): such an edge is one an operation names, read through the edge index
    */
  private def edgeIndexGuards(edges: Vector[EdgePlan], changes: Vector[IndexChange]): Map[GraphId, ObjectRevision] =
    val changed = changes.filter(_.element == IndexedElement.Edge).map(_.id).toSet
    edges.filter(e => changed(e.change.id) && !e.writesIndex)
      .flatMap(e => e.index.map(e.change.id -> _.revision)).toMap

  /** The values of `keys` a vertex removed durably holds, and the objects holding them as read (`IndexLock`): the
    * vertex, and when its properties are in a tree, each node holding a key or where it would go, read as the build
    * reads it (`IndexBuild`), so a lock covers the value as read; or, for a tree with no node, its root key
    */
  private def durableHeld(rv: ReadVertex, keys: Set[String]): Future[(Map[String, StoredValue], Vector[IndexLock])] =
    val vertex = IndexLock.Object(rv.pointer, rv.state.revision)
    rv.record.properties match
      case PropertySet.Embedded(entries) =>
        Future.successful((entries.filter((k, _) => keys.contains(k)), Vector(vertex)))
      case PropertySet.Tree(host) =>
        for
          // Before the nodes: a first node created since is then found, or fails the guard
          root <- ReadValidation.rootRevision(db, host)
          tree <- reads.propertyTree(host)
          found <- Future.sequence(keys.toVector.map(k => tree.getContainingNode(PropertyTree.key(k)).map(k -> _)))
        yield
          val values = found.flatMap((k, node) => node.flatMap(_.get(PropertyTree.key(k)))
            .map(sv => k -> PropertyTree.storedValue(sv))).toMap
          val nodes = found.flatMap(_._2).map(n => IndexLock.Object(n.pointer, n.revision)).distinct
          val empty = if nodes.nonEmpty then None else root.map(IndexLock.EmptyTree(host, _))
          (values, vertex +: (nodes ++ empty))

  /** The vertex index key's revision as read of each vertex that exists, is not removed, and has index changes
    * (`AttemptPlan.vertexIndexGuards`). A vertex read through the vertex index has it already; one `readEdges` read
    * through an edge has its key read now, and a key that no longer holds the vertex as read is a collision
    */
  private def vertexIndexGuards(vertices: Vector[VertexPlan],
                                changes: Vector[IndexChange]): Future[Map[GraphId, ObjectRevision]] =
    val changed = changes.map(_.id).toSet
    Future.sequence(vertices.filter(v => changed(v.change.id)).flatMap(v => v.existing.map(v -> _)).map: (v, rv) =>
      val id = v.change.id
      v.index match
        case Some(read) => Future.successful(id -> read.revision)
        case None =>
          reads.indexEntry(IndexKind.Vertex, id).flatMap:
            case Some(read) if read.entry.live.exists(_.id == rv.pointer.id) => Future.successful(id -> read.revision)
            case _ => Future.failed(Collided("the vertex index changed after the vertex was read"))
    ).map(_.toMap)

  /** The changes with their old values' keys as read, and for a unique index their new values' keys too
    * (`IndexChange.oldRevision` for a non-unique index; `oldEntry` and `newEntry` for a unique one); each key is read
    * once. The commit binds every old value's key as read here, whatever it does with it (`PropertyIndexStaging`): a
    * build step may enter the old value after this read, and must then collide with the commit
    */
  private def indexEntries(changes: Vector[IndexChange]): Future[Vector[IndexChange]] =
    val keys = changes.flatMap: c =>
      (c.oldKey.toVector ++ c.newKey.filter(_ => c.definition.unique)).map(c.definition.host -> _)
    .distinct
    if keys.isEmpty then
      Future.successful(changes)
    else
      Future.sequence(keys.map: (host, key) =>
        IndexTrees.tree(db.client, host).flatMap(_.get(key)).map(held => (host, key) -> held))
      .map: read =>
        val held = read.toMap
        changes.map: c =>
          def at(key: Option[Key]) = key.flatMap(k => held((c.definition.host, k)))
          def entry(key: Option[Key]) = key.flatMap: k =>
            held((c.definition.host, k)).map(vs => (HeldEntry.of(c.element, true, k, vs.value.bytes), vs.revision))
          if c.definition.unique then c.copy(oldEntry = entry(c.oldKey), newEntry = entry(c.newKey))
          else c.copy(oldRevision = at(c.oldKey).map(_.revision))

  /** Refuses a unique value another vertex or edge holds, or two of the changes claim
    * (`PropertyIndexStaging.uniqueWrites`): no retry can commit it. A value an edge dangling in `register` holds is free
    */
  private def checkUnique(changes: Vector[IndexChange], register: Option[RemovalRegister]): Unit =
    changes.filter(_.definition.unique).groupBy(_.definition.host).values.foreach: cs =>
      PropertyIndexStaging.uniqueWrites(cs, token, PropertyIndexStaging.dangling(cs.head.element, register))
        .left.foreach(err => throw err)

  /** Refuses a new indexed value over `indexedValueLimit`: no retry can commit it */
  private def checkIndexedValues(changes: Vector[IndexChange]): Unit =
    val limit = db.config.indexedValueLimit
    changes.foreach(c => c.newValue.foreach(IndexKeys.checkIndexed(c.label, c.definition.propertyKey, _, limit)))

object AttemptPlanner:

  /** The objects the removal of a vertex touches, at most: the vertex, its overflow nodes, its property tree's host
    * and nodes, its large values, its vertex and vertex label index entries; and for each of its edges, the edge's
    * index and label index entries, its property tree's host and nodes, its large values, and, but for a self-loop,
    * the neighbour's vertex or overflow node holding the other copy, and each of its property index entries. Each
    * index entry counts as one object, the index tree node holding it, though entries often share a node
    *
    * @param edges the removal of each edge, by id
    * @param indexEntries the number of property index entries of each edge, by id: one per index of its label that
    *                     commits maintain whose key it holds
    */
  def removalSize(r: VertexRemoval, edges: Map[GraphId, EdgeRemoval], indexEntries: GraphId => Int): Int =
    val perEdge = (r.out ++ r.in).map(_.edgeId).distinct.map: e =>
      val selfLoop = r.out.exists(c => c.edgeId == e && c.otherId == r.id)
      2 + edges.get(e).fold(0)(_.props.count) + (if selfLoop then 0 else 1) + indexEntries(e)
    1 + r.nodes.size + r.props.count + 2 + perEdge.sum
