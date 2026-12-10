package io.github.aspen_ddp.amoebagraph.impl.commit

import com.google.protobuf.ByteString
import io.github.aspen_ddp.amoebagraph.{Edge, EdgeEnd, GraphId}
import io.github.aspen_ddp.amoebagraph.error.{EdgeNotFound, IdAlreadyInUse, VertexNotFound}

import scala.collection.immutable.VectorMap

/** One buffered write of a graph transaction */
enum Operation:
  case AddVertex(id: GraphId, label: String, properties: Map[String, ByteString])
  case SetVertexProperty(id: GraphId, key: String, value: ByteString)
  case RemoveVertexProperty(id: GraphId, key: String)
  /** Removes the vertex and every edge it has at that point */
  case RemoveVertex(id: GraphId)
  case AddEdge(id: GraphId, label: String, outId: GraphId, inId: GraphId, properties: Map[String, ByteString])
  case SetEdgeProperty(id: GraphId, key: String, value: ByteString)
  case RemoveEdgeProperty(id: GraphId, key: String)
  case RemoveEdge(id: GraphId)
  /** The removal of an edge, with its ends, as `Operation.expand` resolves a `RemoveEdge` or the removal of one of the
    * edge's vertices. Only `expand` makes it
    */
  case EdgeRemoved(id: GraphId, outId: GraphId, inId: GraphId)

  /** The vertices whose own state the operation changes: an added edge's endpoints get its copies. A change to an
    * edge's properties is the edge's own; which vertices it writes depends on where the properties are stored
    */
  def vertexIds: Seq[GraphId] = this match
    case AddVertex(id, _, _) => Seq(id)
    case SetVertexProperty(id, _, _) => Seq(id)
    case RemoveVertexProperty(id, _) => Seq(id)
    case RemoveVertex(id) => Seq(id)
    case AddEdge(_, _, outId, inId, _) => Seq(outId, inId).distinct
    case SetEdgeProperty(_, _, _) => Seq()
    case RemoveEdgeProperty(_, _) => Seq()
    // Its ends are known once it is expanded
    case RemoveEdge(_) => Seq()
    case EdgeRemoved(_, outId, inId) => Seq(outId, inId).distinct

  /** The edge the operation writes, if any */
  def edgeId: Option[GraphId] = this match
    case AddEdge(id, _, _, _, _) => Some(id)
    case SetEdgeProperty(id, _, _) => Some(id)
    case RemoveEdgeProperty(id, _) => Some(id)
    case RemoveEdge(id) => Some(id)
    case EdgeRemoved(id, _, _) => Some(id)
    case _ => None

object Operation:

  /** Resolves removals to the edges they remove: each `RemoveEdge` becomes an `EdgeRemoved` with the edge's ends, and
    * each `RemoveVertex` is preceded by an `EdgeRemoved` for every edge the vertex has at that point, those read and
    * those the transaction added before it. Then every vertex's and edge's own operations say what becomes of it, as
    * `VertexChange` and `EdgeChange` fold them.
    *
    * @param existing the ends (out, in) of each edge that exists as read, among those the operations name and those
    *                 of every vertex they remove
    * @param skipMissing leave out a `RemoveEdge` of an edge that does not exist at that point, rather than fail. For
    *                    the transaction's reads, which see such an edge missing, as it is
    * @return the operations with removals resolved; `EdgeNotFound` for a `RemoveEdge` of an edge that does not exist
    *         at that point
    */
  def expand(ops: Vector[Operation], existing: Map[GraphId, (GraphId, GraphId)],
             skipMissing: Boolean = false): Either[Exception, Vector[Operation]] =
    // The edges that exist at each point, in a fixed order so that the expansion is too
    val byId = ByteString.unsignedLexicographicalComparator()
    val initial = VectorMap.from(existing.toVector.sortWith((a, b) => byId.compare(a._1.bytes, b._1.bytes) < 0))
    val start: Either[Exception, (VectorMap[GraphId, (GraphId, GraphId)], Vector[Operation])] = Right((initial, Vector()))
    ops.foldLeft(start): (acc, op) =>
      acc.flatMap: (live, out) =>
        op match
          case AddEdge(id, _, outId, inId, _) =>
            // An id already live fails IdAlreadyInUse in the edge's own fold
            Right((if live.contains(id) then live else live.updated(id, (outId, inId)), out :+ op))
          case RemoveEdge(id) =>
            live.get(id) match
              case None => if skipMissing then Right((live, out)) else Left(EdgeNotFound(id))
              case Some((outId, inId)) => Right((live.removed(id), out :+ EdgeRemoved(id, outId, inId)))
          case RemoveVertex(v) =>
            val incident = live.filter((_, ends) => ends._1 == v || ends._2 == v)
            Right((live -- incident.keys, out ++ incident.map((id, ends) => EdgeRemoved(id, ends._1, ends._2)) :+ op))
          case _ =>
            Right((live, out :+ op))
    .map(_._2)

/** What a transaction's operations do to one vertex, all of them applied in order. Both the commit and the reads
  * inside a transaction derive a vertex's new state from this, so the two always agree. They fold the operations as
  * `Operation.expand` resolves them.
  *
  * @param created the label, when the transaction creates the vertex, a vertex it removed earlier included. Its
  *                properties and edges then start empty, whatever was read
  * @param properties the new value of each changed key; None removes the key
  * @param addOut the edges added out of the vertex, in the order added
  * @param addIn the edges added into the vertex, in the order added. A self-loop is in both
  * @param removesExisting whether the vertex as read is removed, with every edge it had
  * @param removeOut the edges out of the vertex as read whose copies are removed from it; `removeIn` likewise into it.
  *                  Empty when the vertex is removed
  */
final case class VertexChange(id: GraphId, created: Option[String], properties: Map[String, Option[ByteString]],
                              addOut: Vector[EdgeEnd] = Vector(), addIn: Vector[EdgeEnd] = Vector(),
                              removesExisting: Boolean = false, removeOut: Set[GraphId] = Set(),
                              removeIn: Set[GraphId] = Set()):
  def addsEdges: Boolean = addOut.nonEmpty || addIn.nonEmpty

  def removesCopies: Boolean = removeOut.nonEmpty || removeIn.nonEmpty

object VertexChange:

  /** Applies `ops`, the operations on vertex `id` in the order they were made, to the vertex as read.
    *
    * @param existed whether the vertex existed when read
    */
  def apply(id: GraphId, existed: Boolean, ops: Seq[Operation]): Either[Exception, VertexChange] =
    ops.foldLeft[Either[Exception, VertexChange]](Right(VertexChange(id, None, Map()))): (acc, op) =>
      acc.flatMap: change =>
        val exists = (existed && !change.removesExisting) || change.created.isDefined
        op match
          case Operation.AddVertex(_, label, properties) =>
            if exists then Left(IdAlreadyInUse(id))
            else Right(change.copy(created = Some(label), properties = properties.map((k, v) => k -> Some(v))))
          case Operation.SetVertexProperty(_, key, value) =>
            if exists then Right(change.copy(properties = change.properties + (key -> Some(value))))
            else Left(VertexNotFound(id))
          case Operation.RemoveVertexProperty(_, key) =>
            if exists then Right(change.copy(properties = change.properties + (key -> None)))
            else Left(VertexNotFound(id))
          case Operation.RemoveVertex(_) =>
            // Its edges were removed just before (`Operation.expand`), so no edge is left added to it
            if !exists then Left(VertexNotFound(id))
            else Right(VertexChange(id, None, Map(), removesExisting = existed))
          case Operation.AddEdge(edgeId, label, outId, inId, _) =>
            if !exists then
              Left(VertexNotFound(id))
            else
              val out = if outId == id then Vector(EdgeEnd(edgeId, label, inId)) else Vector()
              val in = if inId == id then Vector(EdgeEnd(edgeId, label, outId)) else Vector()
              Right(change.copy(addOut = change.addOut ++ out, addIn = change.addIn ++ in))
          case Operation.EdgeRemoved(edgeId, outId, inId) =>
            // An edge the transaction added is dropped from the adds; any other is a copy as read
            def drop(adds: Vector[EdgeEnd], removes: Set[GraphId], end: Boolean) =
              if !end then (adds, removes)
              else if adds.exists(_.edgeId == edgeId) then (adds.filterNot(_.edgeId == edgeId), removes)
              else (adds, removes + edgeId)
            val (addOut, removeOut) = drop(change.addOut, change.removeOut, outId == id)
            val (addIn, removeIn) = drop(change.addIn, change.removeIn, inId == id)
            Right(change.copy(addOut = addOut, addIn = addIn, removeOut = removeOut, removeIn = removeIn))
          case Operation.SetEdgeProperty(_, _, _) | Operation.RemoveEdgeProperty(_, _) | Operation.RemoveEdge(_) =>
            Right(change)

/** What a transaction's operations do to one edge, all of them applied in order. As with `VertexChange`, the commit
  * and the reads inside a transaction both derive the edge's new state from this, from the operations as
  * `Operation.expand` resolves them. Whether the endpoints exist is each endpoint's `VertexChange`'s to say.
  *
  * @param created the edge, when the transaction creates it, an edge it removed earlier included. Its properties
  *                then start empty
  * @param properties the new value of each changed key; None removes the key
  * @param removesExisting whether the edge as read is removed
  */
final case class EdgeChange(id: GraphId, created: Option[Edge], properties: Map[String, Option[ByteString]],
                            removesExisting: Boolean = false)

object EdgeChange:

  /** Applies `ops`, the operations on edge `id` in the order they were made, to the edge as read.
    *
    * @param existed whether the edge existed when read
    */
  def apply(id: GraphId, existed: Boolean, ops: Seq[Operation]): Either[Exception, EdgeChange] =
    ops.foldLeft[Either[Exception, EdgeChange]](Right(EdgeChange(id, None, Map()))): (acc, op) =>
      acc.flatMap: change =>
        val exists = (existed && !change.removesExisting) || change.created.isDefined
        op match
          case Operation.AddEdge(_, label, outId, inId, properties) =>
            if exists then Left(IdAlreadyInUse(id))
            else Right(change.copy(created = Some(Edge(id, label, outId, inId)),
              properties = properties.map((k, v) => k -> Some(v))))
          case Operation.SetEdgeProperty(_, key, value) =>
            if exists then Right(change.copy(properties = change.properties + (key -> Some(value))))
            else Left(EdgeNotFound(id))
          case Operation.RemoveEdgeProperty(_, key) =>
            if exists then Right(change.copy(properties = change.properties + (key -> None)))
            else Left(EdgeNotFound(id))
          case Operation.EdgeRemoved(_, _, _) | Operation.RemoveEdge(_) =>
            // A RemoveEdge left unresolved is of an edge that does not exist (`Operation.expand`)
            if !exists || op.isInstanceOf[Operation.RemoveEdge] then Left(EdgeNotFound(id))
            else Right(EdgeChange(id, None, Map(), removesExisting = existed))
          case _ => Right(change)
