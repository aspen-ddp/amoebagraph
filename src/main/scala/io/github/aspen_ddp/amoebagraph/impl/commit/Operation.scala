package io.github.aspen_ddp.amoebagraph.impl.commit

import com.google.protobuf.ByteString
import io.github.aspen_ddp.amoebagraph.{Edge, EdgeEnd, GraphId}
import io.github.aspen_ddp.amoebagraph.error.{EdgeNotFound, IdAlreadyInUse, VertexNotFound}

/** One buffered write of a graph transaction */
enum Operation:
  case AddVertex(id: GraphId, label: String, properties: Map[String, ByteString])
  case SetVertexProperty(id: GraphId, key: String, value: ByteString)
  case RemoveVertexProperty(id: GraphId, key: String)
  case AddEdge(id: GraphId, label: String, outId: GraphId, inId: GraphId, properties: Map[String, ByteString])
  case SetEdgeProperty(id: GraphId, key: String, value: ByteString)
  case RemoveEdgeProperty(id: GraphId, key: String)

  /** The vertices whose own state the operation changes: an added edge's endpoints get its copies. A change to an
    * edge's properties is the edge's own; which vertices it writes depends on where the properties are stored
    */
  def vertexIds: Seq[GraphId] = this match
    case AddVertex(id, _, _) => Seq(id)
    case SetVertexProperty(id, _, _) => Seq(id)
    case RemoveVertexProperty(id, _) => Seq(id)
    case AddEdge(_, _, outId, inId, _) => Seq(outId, inId).distinct
    case SetEdgeProperty(_, _, _) => Seq()
    case RemoveEdgeProperty(_, _) => Seq()

  /** The edge the operation writes, if any */
  def edgeId: Option[GraphId] = this match
    case AddEdge(id, _, _, _, _) => Some(id)
    case SetEdgeProperty(id, _, _) => Some(id)
    case RemoveEdgeProperty(id, _) => Some(id)
    case _ => None

/** What a transaction's operations do to one vertex, all of them applied in order. Both the commit and the reads
  * inside a transaction derive a vertex's new state from this, so the two always agree.
  *
  * @param created the label, when the transaction creates the vertex. Its properties then start empty, whatever
  *                was read
  * @param properties the new value of each changed key; None removes the key
  * @param addOut the edges added out of the vertex, in the order added
  * @param addIn the edges added into the vertex, in the order added. A self-loop is in both
  */
final case class VertexChange(id: GraphId, created: Option[String], properties: Map[String, Option[ByteString]],
                              addOut: Vector[EdgeEnd] = Vector(), addIn: Vector[EdgeEnd] = Vector()):
  def addsEdges: Boolean = addOut.nonEmpty || addIn.nonEmpty

object VertexChange:

  /** Applies `ops`, the operations on vertex `id` in the order they were made, to the vertex as read.
    *
    * @param existed whether the vertex existed when read
    */
  def apply(id: GraphId, existed: Boolean, ops: Seq[Operation]): Either[Exception, VertexChange] =
    ops.foldLeft[Either[Exception, VertexChange]](Right(VertexChange(id, None, Map()))): (acc, op) =>
      acc.flatMap: change =>
        val exists = existed || change.created.isDefined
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
          case Operation.AddEdge(edgeId, label, outId, inId, _) =>
            if !exists then
              Left(VertexNotFound(id))
            else
              val out = if outId == id then Vector(EdgeEnd(edgeId, label, inId)) else Vector()
              val in = if inId == id then Vector(EdgeEnd(edgeId, label, outId)) else Vector()
              Right(change.copy(addOut = change.addOut ++ out, addIn = change.addIn ++ in))
          case Operation.SetEdgeProperty(_, _, _) | Operation.RemoveEdgeProperty(_, _) =>
            Right(change)

/** What a transaction's operations do to one edge, all of them applied in order. As with `VertexChange`, the commit
  * and the reads inside a transaction both derive the edge's new state from this. Whether the endpoints exist is
  * each endpoint's `VertexChange`'s to say.
  *
  * @param created the edge, when the transaction creates it. Its properties then start empty
  * @param properties the new value of each changed key; None removes the key
  */
final case class EdgeChange(id: GraphId, created: Option[Edge], properties: Map[String, Option[ByteString]])

object EdgeChange:

  /** Applies `ops`, the operations on edge `id` in the order they were made, to the edge as read.
    *
    * @param existed whether the edge existed when read
    */
  def apply(id: GraphId, existed: Boolean, ops: Seq[Operation]): Either[Exception, EdgeChange] =
    ops.foldLeft[Either[Exception, EdgeChange]](Right(EdgeChange(id, None, Map()))): (acc, op) =>
      acc.flatMap: change =>
        val exists = existed || change.created.isDefined
        op match
          case Operation.AddEdge(_, label, outId, inId, properties) =>
            if exists then Left(IdAlreadyInUse(id))
            else Right(EdgeChange(id, Some(Edge(id, label, outId, inId)), properties.map((k, v) => k -> Some(v))))
          case Operation.SetEdgeProperty(_, key, value) =>
            if exists then Right(change.copy(properties = change.properties + (key -> Some(value))))
            else Left(EdgeNotFound(id))
          case Operation.RemoveEdgeProperty(_, key) =>
            if exists then Right(change.copy(properties = change.properties + (key -> None)))
            else Left(EdgeNotFound(id))
          case _ => Right(change)
