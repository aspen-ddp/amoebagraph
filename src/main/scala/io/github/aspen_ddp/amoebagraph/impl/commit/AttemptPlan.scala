package io.github.aspen_ddp.amoebagraph.impl.commit

import com.google.protobuf.ByteString
import io.github.aspen_ddp.amoebagraph.{Direction, Edge, GraphDatabase, GraphId}
import io.github.aspen_ddp.amoebagraph.impl.{IndexKind, ReadEdge, ReadNode, ReadVertex}
import io.github.aspen_ddp.amoebagraph.impl.plan.{PropertyPlan, PropertyPlanner, ValueDecision}
import io.github.aspen_ddp.amoebagraph.impl.records.{EdgeCopy, EdgeSet, PropertySet, StoredValue, VertexRecord}
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, KeyValueObjectPointer, ObjectRefcount}

import scala.concurrent.{ExecutionContext, Future}
import scala.util.control.NoStackTrace

/** One vertex's or edge's property change as planned.
  *
  * @param existing the property set as read, None for a vertex or edge the transaction creates
  * @param changes the new value of each changed key; None removes the key
  * @param current the stored values the planner was given
  * @param freed the large-value objects the change frees, with their refcounts as read
  */
final case class PropertiesPlan(existing: Option[PropertySet], changes: Map[String, Option[ByteString]],
                                current: Map[String, StoredValue], plan: PropertyPlan,
                                freed: List[(DataObjectPointer, ObjectRefcount)]):
  /** Whether any property is set or removed. Setting a key to the value it has still counts */
  def changesProperties: Boolean =
    plan.removed.nonEmpty || plan.entries.exists((_, d) => !d.isInstanceOf[ValueDecision.Keep])

  /** Whether the properties were already in a tree */
  def inTree: Boolean = existing.exists(_.isInstanceOf[PropertySet.Tree])

  /** Whether the change is written into an existing property tree */
  def writesTree: Boolean = inTree && changesProperties

/** A vertex's edge copies in one direction, as an attempt read them */
enum CopiesRead:
  /** Embedded in the vertex record; none for a vertex the transaction creates */
  case Embedded(edges: Vector[EdgeCopy])
  /** In the overflow list starting at `head`. `nodes` are the nodes read, head first: as far as the node holding the
    * last copy the plan looks for, at least the head when edges are added to the list, and none when the plan needs
    * nothing from it
    */
  case Listed(head: Option[DataObjectPointer], nodes: Vector[ReadNode])

  def copies: Vector[EdgeCopy] = this match
    case Embedded(edges) => edges
    case Listed(_, nodes) => nodes.flatMap(_.node.edges)

/** One vertex's change as planned.
  *
  * @param read the vertex as read, None if it did not exist
  * @param out its outgoing copies as read; the same form as `in`
  */
final case class VertexPlan(change: VertexChange, read: Option[ReadVertex], props: PropertiesPlan, out: CopiesRead,
                            in: CopiesRead):
  /** The vertex as read, unless the transaction creates it */
  def existing: Option[ReadVertex] = if change.created.isDefined then None else read

  /** Whether the change writes objects that exist (the vertex, its property tree, or the head of an overflow list
    * receiving edges), at their revisions as read. An existing vertex, or overflow node, whose edge copies are
    * rewritten is counted by that edge's `writesExisting`
    */
  def writesExisting: Boolean = existing.isDefined && (props.changesProperties || change.addsEdges)

/** One edge's change as planned.
  *
  * @param found the edge as read, None if the transaction creates it
  */
final case class EdgePlan(change: EdgeChange, found: Option[ReadEdge], props: PropertiesPlan):
  def edge: Edge = change.created.getOrElse(found.get.edge)

  /** Whether both copies are written with the edge's properties: a new edge's, and an existing edge's whose embedded
    * properties change. A change inside an existing shared tree writes only the tree
    */
  def writesCopies: Boolean = change.created.isDefined || (props.changesProperties && !props.inTree)

  /** Whether the change writes objects that exist: both endpoint vertices or the overflow nodes holding the copies,
    * or the edge's property tree
    */
  def writesExisting: Boolean = change.created.isEmpty && props.changesProperties

/** An attempt's reads and plans.
  *
  * @param vertexLabelHosts the host of each label of a new vertex, None for a label not used yet
  * @param edgeLabelHosts the same for each label of a new edge
  */
final case class AttemptPlan(vertices: Vector[VertexPlan], edges: Vector[EdgePlan],
                             vertexLabelHosts: Map[String, Option[KeyValueObjectPointer]],
                             edgeLabelHosts: Map[String, Option[KeyValueObjectPointer]]):
  /** Whether any object that exists is written. Exact: the commit's pin depends on it */
  def writesExisting: Boolean = vertices.exists(_.writesExisting) || edges.exists(_.writesExisting)

  /** The property changes written into existing trees */
  def treeWrites: Vector[PropertiesPlan] = (vertices.map(_.props) ++ edges.map(_.props)).filter(_.writesTree)

/** The attempt found it raced another transaction: a fresh attempt may commit */
private[commit] final class Collided(reason: String) extends Exception(reason) with NoStackTrace

/** Reads every object a transaction's operations touch and plans each one's new state with the pure planners.
  * Nothing here touches an Aspen transaction.
  *
  * Each object is read once, and every plan that involves it plans from that one read: an object read twice could be
  * read at two revisions, and a plan made from the older one would be written under the newer one's revision.
  *
  * @param afterEdgeReads run once the edges are read, before the vertices; tests use it to commit a racing transaction
  */
class AttemptPlanner(db: GraphDatabase, ops: Vector[Operation], afterEdgeReads: () => Future[Unit] = () => Future.unit):

  private val reads = db.reads
  private given ExecutionContext = db.client.clientContext

  def plan(): Future[AttemptPlan] =
    val edgeOps = ops.flatMap(op => op.edgeId.map(_ -> op)).groupMap(_._1)(_._2)
    val vertexOps = ops.flatMap(op => op.vertexIds.map(_ -> op)).groupMap(_._1)(_._2)
    for
      (edges, preloaded) <- readEdges(ops.flatMap(_.edgeId).distinct, edgeOps)
      _ <- afterEdgeReads()
      rewritten = edges.collect:
        case (_, Some(re)) if re.copy.properties.isInstanceOf[PropertySet.Embedded] => re.edge
      vertexIds = (ops.flatMap(_.vertexIds) ++ rewritten.flatMap(e => Seq(e.outId, e.inId))).distinct
      vertices <- Future.sequence(vertexIds.map: id =>
        planVertex(id, vertexOps.getOrElse(id, Vector()), preloaded.get(id),
          rewritten.filter(_.outId == id).map(_.id).toSet, rewritten.filter(_.inId == id).map(_.id).toSet))
      _ <- confirmEndpoints(rewritten, vertices.map(v => v.change.id -> v).toMap)
      edgePlans <- Future.sequence(edges.map(planEdge))
      vertexHosts <- labelHosts(IndexKind.VertexLabel, vertices.flatMap(_.change.created))
      edgeHosts <- labelHosts(IndexKind.EdgeLabel, edgePlans.flatMap(_.change.created.map(_.label)))
    yield
      AttemptPlan(vertices, edgePlans, vertexHosts, edgeHosts)

  /** Each edge's change, and the edge as read unless the change creates it. Each outgoing vertex is read once, and
    * every edge out of it is found in that one read, its overflow list read as far as the last of them. That read of
    * each outgoing vertex and of its outgoing copies is also returned, by vertex id, for the vertex's own plan
    */
  private def readEdges(ids: Vector[GraphId], edgeOps: Map[GraphId, Vector[Operation]])
      : Future[(Vector[(EdgeChange, Option[ReadEdge])], Map[GraphId, (ReadVertex, CopiesRead)])] =
    for
      changes <- Future.sequence(ids.map: id =>
        reads.edgeOutPointer(id).flatMap: outPointer =>
          Future.fromTry(EdgeChange(id, outPointer.isDefined, edgeOps(id)).toTry)
            .map(change => change -> (if change.created.isDefined then None else outPointer)))
      wanted = changes.collect { case (change, Some(ptr)) => ptr -> change.id }.groupMap(_._1)(_._2)
      outVertices <- Future.sequence(wanted.toVector.map: (ptr, edgeIds) =>
        reads.readVertex(ptr).flatMap: rv =>
          readCopies(rv.record, Direction.Out, edgeIds.toSet, false).map(ptr -> (rv, _)))
    yield
      val byPointer = outVertices.toMap
      val found = changes.map:
        case (change, None) => change -> None
        case (change, Some(ptr)) =>
          val (rv, out) = byPointer(ptr)
          out.copies.find(_.edgeId == change.id) match
            case Some(copy) => change -> Some(ReadEdge(rv, copy))
            case None => throw Collided("the edge index holds an edge its outgoing vertex does not")
      (found, outVertices.map((_, read) => read._1.record.id -> read).toMap)

  /** Reads one direction of a vertex's copies. Of an overflow list, as far as the last copy in `wanted`, and at least
    * the head when `adding`
    */
  private def readCopies(record: VertexRecord, direction: Direction, wanted: Set[GraphId],
                         adding: Boolean): Future[CopiesRead] =
    record.edges match
      case EdgeSet.Embedded(out, in) =>
        Future.successful(CopiesRead.Embedded(if direction == Direction.Out then out else in))
      case EdgeSet.Overflow(outHead, inHead) =>
        val head = if direction == Direction.Out then outHead else inHead
        if wanted.isEmpty && !adding then
          Future.successful(CopiesRead.Listed(head, Vector()))
        else
          def enough(nodes: Vector[ReadNode]) = wanted.subsetOf(nodes.flatMap(_.node.edges.map(_.edgeId)).toSet)
          reads.listNodes(head, enough).map(CopiesRead.Listed(head, _))

  /** Plans a vertex's change.
    *
    * @param preloaded the vertex and its outgoing copies, when `readEdges` read them
    * @param wantedOut the edges out of the vertex whose copies are rewritten; `wantedIn` likewise into it
    */
  private def planVertex(id: GraphId, vertexOps: Vector[Operation], preloaded: Option[(ReadVertex, CopiesRead)],
                         wantedOut: Set[GraphId], wantedIn: Set[GraphId]): Future[VertexPlan] =
    val none = Future.successful(CopiesRead.Embedded(Vector()))
    for
      read <- preloaded.fold(reads.vertex(id))(p => Future.successful(Some(p._1)))
      change <- Future.fromTry(VertexChange(id, read.isDefined, vertexOps).toTry)
      // A created vertex starts with no properties and no edges
      existing = if change.created.isDefined then None else read.map(_.record)
      props <- planProperties(existing.map(_.properties), change.properties,
        db.limits.config.vertexEmbeddedPropertiesLimit)
      out <- preloaded.map(p => Future.successful(p._2)).getOrElse:
        existing.fold(none)(r => readCopies(r, Direction.Out, wantedOut, change.addOut.nonEmpty))
      in <- existing.fold(none)(r => readCopies(r, Direction.In, wantedIn, change.addIn.nonEmpty))
    yield
      VertexPlan(change, read, props, out, in)

  private def planEdge(read: (EdgeChange, Option[ReadEdge])): Future[EdgePlan] =
    val (change, found) = read
    planProperties(found.map(_.copy.properties), change.properties, db.limits.config.edgeEmbeddedPropertiesLimit)
      .map(EdgePlan(change, found, _))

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

  /** Both endpoints of each edge whose copies are rewritten were read and hold their copy. Otherwise the edge was
    * changed under the read (only a removal can do that): a collision
    */
  private def confirmEndpoints(edges: Vector[Edge], vertices: Map[GraphId, VertexPlan]): Future[Unit] =
    val missing = edges.find: e =>
      val in = vertices(e.inId)
      vertices(e.outId).existing.isEmpty || in.existing.isEmpty || !in.in.copies.exists(_.edgeId == e.id)
    missing.fold(Future.unit)(_ => Future.failed(Collided("an endpoint of an edge was not found, or lacks its copy")))

  private def labelHosts(kind: IndexKind, labels: Vector[String]): Future[Map[String, Option[KeyValueObjectPointer]]] =
    Future.sequence(labels.distinct.map(l => reads.labelHost(kind, l).map(l -> _))).map(_.toMap)
