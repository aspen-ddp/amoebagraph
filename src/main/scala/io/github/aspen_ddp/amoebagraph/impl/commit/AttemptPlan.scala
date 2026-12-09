package io.github.aspen_ddp.amoebagraph.impl.commit

import com.google.protobuf.ByteString
import io.github.aspen_ddp.amoebagraph.{Edge, GraphDatabase, GraphId}
import io.github.aspen_ddp.amoebagraph.impl.{IndexKind, ReadEdge, ReadVertex}
import io.github.aspen_ddp.amoebagraph.impl.plan.{PropertyPlan, PropertyPlanner, ValueDecision}
import io.github.aspen_ddp.amoebagraph.impl.records.{PropertySet, StoredValue}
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

/** One vertex's change as planned.
  *
  * @param read the vertex as read, None if it did not exist
  */
final case class VertexPlan(change: VertexChange, read: Option[ReadVertex], props: PropertiesPlan):
  /** The vertex as read, unless the transaction creates it */
  def existing: Option[ReadVertex] = if change.created.isDefined then None else read

  /** Whether the change writes objects that exist (the vertex or its property tree), at their revisions as read. An
    * existing vertex whose edge copies are rewritten is counted by that edge's `writesExisting`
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

  /** Whether the change writes objects that exist: both endpoint vertices, or the edge's property tree */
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
      edges <- readEdges(ops.flatMap(_.edgeId).distinct, edgeOps)
      _ <- afterEdgeReads()
      // An existing edge's outgoing vertex was read, once, to find the edge; the plan uses that one read of it
      preloaded = edges.flatMap(_._2).map(re => re.outVertex.record.id -> re.outVertex).toMap
      rewritten = edges.collect:
        case (_, Some(re)) if re.copy.properties.isInstanceOf[PropertySet.Embedded] => re.edge
      vertexIds = (ops.flatMap(_.vertexIds) ++ rewritten.flatMap(e => Seq(e.outId, e.inId))).distinct
      vertices <- Future.sequence(vertexIds.map(id => planVertex(id, vertexOps.getOrElse(id, Vector()), preloaded.get(id))))
      _ <- confirmEndpoints(rewritten, vertices.map(v => v.change.id -> v).toMap)
      edgePlans <- Future.sequence(edges.map(planEdge))
      vertexHosts <- labelHosts(IndexKind.VertexLabel, vertices.flatMap(_.change.created))
      edgeHosts <- labelHosts(IndexKind.EdgeLabel, edgePlans.flatMap(_.change.created.map(_.label)))
    yield
      AttemptPlan(vertices, edgePlans, vertexHosts, edgeHosts)

  /** Each edge's change, and the edge as read unless the change creates it. Each outgoing vertex is read once, and
    * every edge out of it is found in that one read
    */
  private def readEdges(ids: Vector[GraphId], edgeOps: Map[GraphId, Vector[Operation]])
      : Future[Vector[(EdgeChange, Option[ReadEdge])]] =
    for
      changes <- Future.sequence(ids.map: id =>
        reads.edgeOutPointer(id).flatMap: outPointer =>
          Future.fromTry(EdgeChange(id, outPointer.isDefined, edgeOps(id)).toTry)
            .map(change => change -> (if change.created.isDefined then None else outPointer)))
      outVertices <- Future.sequence(changes.flatMap(_._2).distinct.map: ptr =>
        reads.readVertex(ptr).flatMap(rv => reads.edgeCopies(rv.record).map((out, _) => ptr -> (rv, out))))
    yield
      val byPointer = outVertices.toMap
      changes.map:
        case (change, None) => change -> None
        case (change, Some(ptr)) =>
          val (rv, out) = byPointer(ptr)
          out.find(_.edgeId == change.id) match
            case Some(copy) => change -> Some(ReadEdge(rv, copy))
            case None => throw Collided("the edge index holds an edge its outgoing vertex does not")

  private def planVertex(id: GraphId, vertexOps: Vector[Operation], preloaded: Option[ReadVertex]): Future[VertexPlan] =
    for
      read <- preloaded.fold(reads.vertex(id))(rv => Future.successful(Some(rv)))
      change <- Future.fromTry(VertexChange(id, read.isDefined, vertexOps).toTry)
      // A created vertex starts with no properties
      existing = if change.created.isDefined then None else read.map(_.record.properties)
      props <- planProperties(existing, change.properties, db.limits.config.vertexEmbeddedPropertiesLimit)
    yield
      VertexPlan(change, read, props)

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
    Future.sequence(edges.map: e =>
      (vertices(e.outId).existing, vertices(e.inId).existing) match
        case (Some(_), Some(in)) =>
          reads.edgeCopies(in.record).map: (_, inCopies) =>
            if !inCopies.exists(_.edgeId == e.id) then
              throw Collided("an edge's incoming vertex does not hold its copy")
        case _ => Future.failed(Collided("an endpoint of an edge was not found")))
    .map(_ => ())

  private def labelHosts(kind: IndexKind, labels: Vector[String]): Future[Map[String, Option[KeyValueObjectPointer]]] =
    Future.sequence(labels.distinct.map(l => reads.labelHost(kind, l).map(l -> _))).map(_.toMap)
