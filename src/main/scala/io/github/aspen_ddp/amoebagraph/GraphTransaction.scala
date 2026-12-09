package io.github.aspen_ddp.amoebagraph

import com.google.protobuf.ByteString
import io.github.aspen_ddp.amoebagraph.error.{IdTooLarge, LabelTooLarge, PropertyKeyTooLarge, PropertyValueTooLarge, VertexNotFound}
import io.github.aspen_ddp.amoebagraph.impl.commit.{CommitAttempt, CommitLoop, Operation, VertexChange}
import io.github.aspen_ddp.amoebagraph.impl.records.PropertySet

import java.nio.charset.StandardCharsets
import java.util.UUID
import scala.concurrent.{ExecutionContext, Future}

/** A graph transaction. Writes are buffered in memory and committed together, as one Aspen transaction, by `commit`.
  * Reads see the transaction's own buffered writes over what is committed.
  *
  * A write whose size or length is over a limit fails the call at once; every other error (an id in use, a missing
  * vertex) fails `commit`, which is when the transaction reads what it writes.
  */
class GraphTransaction(db: GraphDatabase) extends GraphReads:

  /** Identifies this transaction in what it creates, so a retry can recognise its own commit */
  val token: UUID = UUID.randomUUID()

  private given ExecutionContext = db.client.clientContext

  private val config = db.limits.config

  private var ops: Vector[Operation] = Vector()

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

  /** Commits every buffered write, retrying collisions with other transactions up to `maxAttempts` attempts in all */
  def commit(maxAttempts: Int = 10): Future[Unit] =
    val toCommit = buffered
    if toCommit.isEmpty then
      Future.unit
    else
      CommitLoop.run(maxAttempts, CommitLoop.defaultBackoff,
        mayHaveCommitted => new CommitAttempt(db, toCommit, token, mayHaveCommitted).run())

  /** None too when the transaction's own writes would fail `VertexNotFound` on this vertex */
  def getVertex(id: GraphId): Future[Option[Vertex]] =
    view(id).map(_.map(v => Vertex(id, v.label))).recover:
      case e: VertexNotFound if e.id == id => None

  def vertexProperty(id: GraphId, key: String): Future[Option[ByteString]] =
    existingView(id).flatMap: v =>
      v.changes.get(key) match
        case Some(changed) => Future.successful(changed)
        case None => v.base.fold(Future.successful(None))(db.reads.propertyValue(_, key))

  def vertexProperties(id: GraphId): Future[Map[String, ByteString]] =
    existingView(id).flatMap: v =>
      v.base.fold(Future.successful(Map.empty[String, ByteString]))(db.reads.propertyValues).map: base =>
        v.changes.foldLeft(base):
          case (acc, (k, Some(value))) => acc + (k -> value)
          case (acc, (k, None)) => acc - k

  /** A vertex as this transaction sees it.
    *
    * @param base the committed properties the transaction starts from, None for a vertex it creates
    * @param changes the transaction's own property changes; None removes the key
    */
  private final case class VertexView(label: String, base: Option[PropertySet],
                                      changes: Map[String, Option[ByteString]])

  /** The committed vertex with this transaction's operations on it applied, as the commit applies them */
  private def view(id: GraphId): Future[Option[VertexView]] =
    val mine = buffered.filter(_.vertexId == id)
    db.reads.vertex(id).flatMap: read =>
      if mine.isEmpty then
        Future.successful(read.map(rv => VertexView(rv.record.label, Some(rv.record.properties), Map())))
      else
        Future.fromTry(VertexChange(id, read.isDefined, mine).toTry).map: change =>
          change.created match
            case Some(label) => Some(VertexView(label, None, change.properties))
            case None => read.map(rv => VertexView(rv.record.label, Some(rv.record.properties), change.properties))

  private def existingView(id: GraphId): Future[VertexView] =
    view(id).flatMap:
      case Some(v) => Future.successful(v)
      case None => Future.failed(VertexNotFound(id))

  private def buffered: Vector[Operation] = synchronized(ops)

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
