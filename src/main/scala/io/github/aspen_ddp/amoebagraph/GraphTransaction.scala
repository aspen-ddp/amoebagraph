package io.github.aspen_ddp.amoebagraph

import com.google.protobuf.ByteString
import io.github.aspen_ddp.amoebagraph.error.{EdgeNotFound, IdTooLarge, LabelTooLarge, PropertyKeyTooLarge, PropertyValueTooLarge, VertexNotFound}
import io.github.aspen_ddp.amoebagraph.impl.{ObjectReads, TransactionReads}
import io.github.aspen_ddp.amoebagraph.impl.commit.{CommitAttempt, CommitLoop, EdgeChange, Operation, ReadSet, VertexChange}
import io.github.aspen_ddp.amoebagraph.impl.records.{EdgeCopy, PropertySet, VertexRecord}

import java.nio.charset.StandardCharsets
import java.util.UUID
import scala.concurrent.{ExecutionContext, Future}

/** A graph transaction. Writes are buffered in memory and committed together, as one Aspen transaction, by `commit`.
  * Reads see the transaction's own buffered writes over what is committed.
  *
  * Reads go to Aspen on first use and are remembered (`TransactionReads`): the transaction sees one state of each
  * vertex, edge, property and index entry it reads, however often it reads it. `commit` checks that what was read is
  * still current, and fails `ReadConflict` if it is not. A read that cannot be completed from what was remembered,
  * because an object it leads to was removed since, fails `ReadConflict` at once.
  *
  * A write whose size or length is over a limit fails the call at once; every other error (an id in use, a missing
  * vertex or edge) fails `commit`, which is when the transaction reads what it writes. So a buffered `removeEdge` of an
  * edge that does not exist fails `commit` with `EdgeNotFound`, and the transaction's reads leave it out: they see the
  * edge missing, as it is, and no other read fails because of it.
  */
class GraphTransaction(db: GraphDatabase) extends GraphReads:

  /** Identifies this transaction in what it creates, so a retry can recognise its own commit */
  val token: UUID = UUID.randomUUID()

  private given ExecutionContext = db.client.clientContext

  private val config = db.limits.config

  private val reads = new TransactionReads(db.client, db.reads)

  private var ops: Vector[Operation] = Vector()

  /** The buffered operations expanded (`expanded`), with how many operations they are of */
  private var expansion: Option[(Int, Future[Vector[Operation]])] = None

  /** What the transaction's reads saw */
  private[amoebagraph] def readSet: ReadSet = reads.readSet

  def addVertex(id: GraphId, label: String, properties: Map[String, ByteString] = Map()): Unit =
    checkId(id)
    checkLabel(label)
    properties.foreach(checkProperty)
    buffer(Operation.AddVertex(id, label, properties))

  def setVertexProperty(id: GraphId, key: String, value: ByteString): Unit =
    checkId(id)
    checkProperty(key, value)
    buffer(Operation.SetVertexProperty(id, key, value))

  def removeVertexProperty(id: GraphId, key: String): Unit =
    checkId(id)
    checkKey(key)
    buffer(Operation.RemoveVertexProperty(id, key))

  /** Removes the vertex and every edge it has at this point of the transaction: their copies in its neighbours, their
    * index entries, property trees and large values, and the vertex's own. The id may be used again, in this
    * transaction too. `commit` fails `VertexTooLargeToDelete` if that would touch more objects than one transaction
    * may (`CommitAttempt.MaxObjectsPerRemoval`)
    */
  def removeVertex(id: GraphId): Unit =
    checkId(id)
    buffer(Operation.RemoveVertex(id))

  /** Adds an edge from vertex `outId` to vertex `inId`. Edge ids are apart from vertex ids: an edge may have the id of
    * a vertex
    */
  def addEdge(id: GraphId, label: String, outId: GraphId, inId: GraphId,
              properties: Map[String, ByteString] = Map()): Unit =
    checkId(id)
    checkId(outId)
    checkId(inId)
    checkLabel(label)
    properties.foreach(checkProperty)
    buffer(Operation.AddEdge(id, label, outId, inId, properties))

  def setEdgeProperty(id: GraphId, key: String, value: ByteString): Unit =
    checkId(id)
    checkProperty(key, value)
    buffer(Operation.SetEdgeProperty(id, key, value))

  def removeEdgeProperty(id: GraphId, key: String): Unit =
    checkId(id)
    checkKey(key)
    buffer(Operation.RemoveEdgeProperty(id, key))

  /** Removes the edge: both copies, its index entries, its property tree and its large values */
  def removeEdge(id: GraphId): Unit =
    checkId(id)
    buffer(Operation.RemoveEdge(id))

  /** Commits every buffered write, retrying collisions with other transactions up to `maxAttempts` attempts in all */
  def commit(maxAttempts: Int = 10): Future[Unit] =
    val toCommit = buffered
    if toCommit.isEmpty then
      Future.unit
    else
      CommitLoop.run(maxAttempts, CommitLoop.defaultBackoff,
        mayHaveCommitted => new CommitAttempt(db, toCommit, token, mayHaveCommitted, readSet = readSet).run())

  /** None too when the transaction's own writes would fail `VertexNotFound` on this vertex */
  def getVertex(id: GraphId): Future[Option[Vertex]] =
    view(id).map(_.map(v => Vertex(id, v.label))).recover:
      case e: VertexNotFound if e.id == id => None

  def vertexProperty(id: GraphId, key: String): Future[Option[ByteString]] =
    existingView(id).flatMap(v => propertyValue(v.base, v.changes, key))

  def vertexProperties(id: GraphId): Future[Map[String, ByteString]] =
    existingView(id).flatMap(v => propertyValues(v.base, v.changes))

  /** None too when the transaction's own writes would fail `EdgeNotFound` on this edge */
  def getEdge(id: GraphId): Future[Option[Edge]] =
    edgeView(id).map(_.map(_.edge)).recover:
      case e: EdgeNotFound if e.id == id => None

  def edgeProperty(id: GraphId, key: String): Future[Option[ByteString]] =
    existingEdgeView(id).flatMap(e => propertyValue(e.base, e.changes, key))

  def edgeProperties(id: GraphId): Future[Map[String, ByteString]] =
    existingEdgeView(id).flatMap(e => propertyValues(e.base, e.changes))

  def foreachEdge(vertexId: GraphId, direction: Direction, labels: Set[String] = Set())
                 (fn: Edge => Future[Unit]): Future[Unit] =
    for
      v <- existingView(vertexId)
      (out, in) <- v.committed.fold(Future.successful((Vector(), Vector())))(reads.edgeCopies(_, direction))
      kept = (copies: Vector[EdgeCopy], removed: Set[GraphId]) =>
        copies.filterNot(c => removed.contains(c.edgeId)).map(ObjectReads.end)
      edges = Edge.adjacent(vertexId, kept(out, v.removeOut) ++ v.addOut, kept(in, v.removeIn) ++ v.addIn,
        direction, labels)
      _ <- Edge.foreachInTurn(edges)(fn)
    yield ()

  /** A vertex as this transaction sees it.
    *
    * @param base the committed properties the transaction starts from, None for a vertex it creates
    * @param changes the transaction's own property changes; None removes the key
    * @param committed the committed vertex, None for a vertex the transaction creates
    * @param addOut the edges the transaction adds out of the vertex
    * @param addIn the edges the transaction adds into the vertex
    * @param removeOut the committed edges out of the vertex the transaction removes; `removeIn` likewise into it
    */
  private final case class VertexView(label: String, base: Option[PropertySet],
                                      changes: Map[String, Option[ByteString]], committed: Option[VertexRecord],
                                      addOut: Vector[EdgeEnd], addIn: Vector[EdgeEnd], removeOut: Set[GraphId] = Set(),
                                      removeIn: Set[GraphId] = Set())

  /** An edge as this transaction sees it; `base` and `changes` as in `VertexView` */
  private final case class EdgeView(edge: Edge, base: Option[PropertySet], changes: Map[String, Option[ByteString]])

  /** The committed vertex with this transaction's operations on it applied, as the commit applies them */
  private def view(id: GraphId): Future[Option[VertexView]] =
    for
      ops <- expanded
      read <- reads.vertex(id)
      change <- Future.fromTry(VertexChange(id, read.isDefined, ops.filter(_.vertexIds.contains(id))).toTry)
    yield
      change.created match
        case Some(label) => Some(VertexView(label, None, change.properties, None, change.addOut, change.addIn))
        case None if change.removesExisting => None
        case None =>
          read.map: rv =>
            VertexView(rv.record.label, Some(rv.record.properties), change.properties, Some(rv.record),
              change.addOut, change.addIn, change.removeOut, change.removeIn)

  private def existingView(id: GraphId): Future[VertexView] =
    view(id).flatMap:
      case Some(v) => Future.successful(v)
      case None => Future.failed(VertexNotFound(id))

  /** The committed edge with this transaction's operations on it applied, as the commit applies them */
  private def edgeView(id: GraphId): Future[Option[EdgeView]] =
    for
      ops <- expanded
      read <- reads.edge(id)
      change <- Future.fromTry(EdgeChange(id, read.isDefined, ops.filter(_.edgeId.contains(id))).toTry)
    yield
      change.created match
        case Some(edge) => Some(EdgeView(edge, None, change.properties))
        case None if change.removesExisting => None
        case None => read.map(re => EdgeView(re.edge, Some(re.copy.properties), change.properties))

  private def existingEdgeView(id: GraphId): Future[EdgeView] =
    edgeView(id).flatMap:
      case Some(e) => Future.successful(e)
      case None => Future.failed(EdgeNotFound(id))

  private def propertyValue(base: Option[PropertySet], changes: Map[String, Option[ByteString]],
                            key: String): Future[Option[ByteString]] =
    changes.get(key) match
      case Some(changed) => Future.successful(changed)
      case None => base.fold(Future.successful(None))(reads.propertyValue(_, key))

  private def propertyValues(base: Option[PropertySet],
                             changes: Map[String, Option[ByteString]]): Future[Map[String, ByteString]] =
    base.fold(Future.successful(Map.empty[String, ByteString]))(reads.propertyValues).map: committed =>
      changes.foldLeft(committed):
        case (acc, (k, Some(value))) => acc + (k -> value)
        case (acc, (k, None)) => acc - k

  private def buffered: Vector[Operation] = synchronized(ops)

  /** The buffered operations with their removals resolved as the commit resolves them (`Operation.expand`), from the
    * committed edges they remove; but a `RemoveEdge` of an edge that does not exist is left out, failing only `commit`.
    * Kept until another operation is buffered, or until it fails, so a later read tries again
    */
  private def expanded: Future[Vector[Operation]] =
    val ops = buffered
    val (result, fresh) = synchronized:
      expansion match
        case Some((n, result)) if n == ops.size => (result, false)
        case _ =>
          val result = expand(ops)
          expansion = Some((ops.size, result))
          (result, true)
    if fresh then
      result.failed.foreach(_ => synchronized { if expansion.exists(_._2 eq result) then expansion = None })
    result

  private def expand(ops: Vector[Operation]): Future[Vector[Operation]] =
    val edgeIds = ops.collect { case Operation.RemoveEdge(id) => id }.distinct
    val vertexIds = ops.collect { case Operation.RemoveVertex(id) => id }.distinct
    if edgeIds.isEmpty && vertexIds.isEmpty then
      Future.successful(ops)
    else
      val removedEdges = edgeIds.map(id => reads.edge(id).map(_.map(re => id -> (re.edge.outId, re.edge.inId))))
      val incident = vertexIds.map: v =>
        reads.vertex(v).flatMap:
          case None => Future.successful(Vector())
          case Some(rv) =>
            reads.edgeCopies(rv.record).map: (out, in) =>
              out.map(c => c.edgeId -> (v, c.otherId)) ++ in.map(c => c.edgeId -> (c.otherId, v))
      for
        edges <- Future.sequence(removedEdges)
        ends <- Future.sequence(incident)
        result <- Future.fromTry(Operation.expand(ops, (edges.flatten ++ ends.flatten).toMap,
          skipMissing = true).toTry)
      yield
        result

  private def buffer(op: Operation): Unit = synchronized:
    ops :+= op

  private def utf8Size(s: String): Int = s.getBytes(StandardCharsets.UTF_8).length

  private def checkId(id: GraphId): Unit =
    if id.size > config.propertyKeyLimit then
      throw IdTooLarge(id.size, config.propertyKeyLimit)

  private def checkLabel(label: String): Unit =
    val size = utf8Size(label)
    if size > config.propertyKeyLimit then
      throw LabelTooLarge(label, size, config.propertyKeyLimit)

  private def checkKey(key: String): Unit =
    val size = utf8Size(key)
    if size > config.propertyKeyLimit then
      throw PropertyKeyTooLarge(key, size, config.propertyKeyLimit)

  private def checkProperty(key: String, value: ByteString): Unit =
    checkKey(key)
    if value.size > config.absoluteValueLimit then
      throw PropertyValueTooLarge(key, value.size, config.absoluteValueLimit)
