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

  // The walks. Each walks its index or label tree node by node, never holding the whole of it, and runs `fn` on one
  // element at a time, each after the previous one's future completes, so a slow `fn` slows the walk. A failing `fn`
  // ends the walk and fails it. Committed vertices come in id order, committed edges in no particular order (each
  // vertex's outgoing edges are read together); in a transaction, the elements it creates follow them.
  //
  // A walk is not isolated: an element committed or removed while it runs may or may not be seen. In a transaction, a
  // walk sees the transaction's own buffered writes (it yields the elements the transaction adds and skips those it
  // removes) but records nothing in the transaction's read set: a walk is no decision on any one element, so `commit`
  // does not fail because an element walked over changed. A transaction that depends on an element reads it with
  // `getVertex` or `getEdge`, which are checked at commit. (Expanding the transaction's buffered removals reads what
  // they remove, as any read in the transaction does.)

  /** Runs `fn` on every vertex */
  def foreachVertex(fn: Vertex => Future[Unit]): Future[Unit]

  /** Runs `fn` on every edge */
  def foreachEdge(fn: Edge => Future[Unit]): Future[Unit]

  /** Runs `fn` on every vertex with the label */
  def foreachVertexWithLabel(label: String)(fn: Vertex => Future[Unit]): Future[Unit]

  /** Runs `fn` on every edge with the label */
  def foreachEdgeWithLabel(label: String)(fn: Edge => Future[Unit]): Future[Unit]

  /** Runs `fn` on each vertex label once, in unsigned UTF-8 byte order, one label at a time. A label whose tree is
    * empty and not yet swept may be listed. In a transaction, also each label of a vertex the transaction creates.
    * Records nothing in the read set
    */
  def foreachVertexLabel(fn: String => Future[Unit]): Future[Unit]

  /** As `foreachVertexLabel`, for edge labels */
  def foreachEdgeLabel(fn: String => Future[Unit]): Future[Unit]
