package io.github.aspen_ddp.amoebagraph

import com.google.protobuf.ByteString

import scala.concurrent.Future

/** The reads offered both by a database and, seeing its own buffered writes, by a transaction */
trait GraphReads:
  /** The vertex, or None if there is none */
  def getVertex(id: GraphId): Future[Option[Vertex]]

  /** The value of one property of the vertex, or None if it has none. Fails `VertexNotFound` if there is no vertex */
  def vertexProperty(id: GraphId, key: String): Future[Option[ByteString]]

  /** Every property of the vertex. Fails `VertexNotFound` if there is no vertex */
  def vertexProperties(id: GraphId): Future[Map[String, ByteString]]

  /** The edge, or None if there is none */
  def getEdge(id: GraphId): Future[Option[Edge]]

  /** The value of one property of the edge, or None if it has none. Fails `EdgeNotFound` if there is no edge */
  def edgeProperty(id: GraphId, key: String): Future[Option[ByteString]]

  /** Every property of the edge. Fails `EdgeNotFound` if there is no edge */
  def edgeProperties(id: GraphId): Future[Map[String, ByteString]]

  /** Runs `fn` on each of the vertex's edges in the direction with one of `labels` (empty `labels`: every label), one
    * at a time. With `Both`, outgoing edges come first, and a self-loop is visited twice. Fails `VertexNotFound` if
    * there is no vertex
    */
  def foreachEdge(vertexId: GraphId, direction: Direction, labels: Set[String] = Set())
                 (fn: Edge => Future[Unit]): Future[Unit]
