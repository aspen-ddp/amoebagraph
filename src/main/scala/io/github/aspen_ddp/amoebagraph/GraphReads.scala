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
