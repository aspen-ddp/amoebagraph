package io.github.aspen_ddp.amoebagraph.impl.commit

import com.google.protobuf.ByteString
import io.github.aspen_ddp.amoebagraph.GraphId
import io.github.aspen_ddp.amoebagraph.error.{IdAlreadyInUse, VertexNotFound}

/** One buffered write of a graph transaction */
enum Operation:
  case AddVertex(id: GraphId, label: String, properties: Map[String, ByteString])
  case SetVertexProperty(id: GraphId, key: String, value: ByteString)
  case RemoveVertexProperty(id: GraphId, key: String)

  /** The vertex the operation writes */
  def vertexId: GraphId = this match
    case AddVertex(id, _, _) => id
    case SetVertexProperty(id, _, _) => id
    case RemoveVertexProperty(id, _) => id

/** What a transaction's operations do to one vertex, all of them applied in order. Both the commit and the reads
  * inside a transaction derive a vertex's new state from this, so the two always agree.
  *
  * @param created the label, when the transaction creates the vertex. Its properties then start empty, whatever
  *                was read
  * @param properties the new value of each changed key; None removes the key
  */
final case class VertexChange(id: GraphId, created: Option[String], properties: Map[String, Option[ByteString]])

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
            else Right(VertexChange(id, Some(label), properties.map((k, v) => k -> Some(v))))
          case Operation.SetVertexProperty(_, key, value) =>
            if exists then Right(change.copy(properties = change.properties + (key -> Some(value))))
            else Left(VertexNotFound(id))
          case Operation.RemoveVertexProperty(_, key) =>
            if exists then Right(change.copy(properties = change.properties + (key -> None)))
            else Left(VertexNotFound(id))
