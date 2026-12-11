package io.github.aspen_ddp.amoebagraph

import com.google.protobuf.ByteString
import io.github.aspen_ddp.amoebagraph.error.{EdgeNotFound, IdTooLarge, LabelTooLarge, PropertyKeyTooLarge, PropertyValueTooLarge, VertexNotFound}
import io.github.aspen_ddp.amoebagraph.impl.{IndexKind, ObjectReads, ReadEdge, ReadVertex, TransactionReads}
import io.github.aspen_ddp.amoebagraph.impl.commit.{AttemptOutcome, CommitAttempt, CommitLoop, EdgeChange, Operation, ReadSet, VertexChange}
import io.github.aspen_ddp.amoebagraph.impl.index.{IndexDefinition, IndexKeys, IndexLookups}
import io.github.aspen_ddp.amoebagraph.impl.records.{EdgeCopy, PropertySet, VertexRecord}
import io.github.aspen_ddp.aspen.common.objects.Key

import java.nio.charset.StandardCharsets
import java.util.UUID
import java.util.concurrent.atomic.AtomicReference
import scala.concurrent.{ExecutionContext, Future}
import scala.util.{Success, Try}
import scala.util.control.NonFatal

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

  /** Whether `commit` was called */
  private var committing = false

  /** The buffered operations expanded (`expanded`), with how many operations they are of */
  private var expansion: Option[(Int, Future[Expansion])] = None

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
    * transaction too.
    *
    * A vertex whose removal would touch more objects than one transaction may (`CommitAttempt.MaxObjectsPerRemoval`),
    * or write more than the byte budget (`DatabaseConfig.maxTransactionBytes`), is removed durably. The commit removes
    * the vertex from the indexes and removes, inline, the edges of it this transaction names; an Aspen system task,
    * run by the hosts, removes its other edges and its objects afterwards. Every read and commit treats those
    * edges as absent from the commit on. Hosts need AmoebaGraph's jar to run the task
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

  /** Commits every buffered write, and checks that what the transaction read is still current, as one Aspen
    * transaction, retrying collisions with other transactions up to `maxAttempts` attempts in all. A transaction that
    * only read commits an Aspen transaction of those checks alone; one that neither read nor wrote commits nothing.
    * A transaction commits once: a second call fails `IllegalStateException`, whatever the first's outcome.
    *
    * Fails with:
    *  - `ReadConflict` when something the transaction read changed: nothing was committed, and the transaction's logic
    *    can run again in a new transaction (`GraphDatabase.withRetries` does);
    *  - `TooManyCollisions` when every attempt collided with other transactions: nothing was committed;
    *  - `CommitOutcomeUnknown` when an attempt's outcome was unknown and no later attempt settled it: no attempt
    *    commits its Aspen transaction `CommitLoop.UnknownOutcomeDeadline` (2 minutes) or more after the first unknown
    *    attempt's start, nor once what the unknown attempt may have written has changed (a vertex or edge it adds
    *    removed by another transaction since, say). The transaction may have committed;
    *  - the domain errors of its writes: `IdAlreadyInUse`, `VertexNotFound`, `EdgeNotFound` and `TransactionTooLarge`
    *    (it would stage more than `DatabaseConfig.maxTransactionBytes`, even with every vertex it removes removed
    *    durably); nothing was committed;
    *  - `TooManyRemovalsInProgress` when it removes a vertex durably but too many durable removals are running: nothing
    *    was committed, and the transaction may succeed once some have finished;
    *  - `IndexedValueTooLarge` when it gives a property that a Building or Ready index of the vertex's label covers a
    *    value over `DatabaseConfig.indexedValueLimit`: nothing was committed;
    *  - `UniqueValueInUse` when it gives a property that a Building or Ready unique index of the vertex's label covers
    *    a value another vertex holds, or that two of its vertices would hold: nothing was committed.
    */
  def commit(maxAttempts: Int = 10): Future[Unit] =
    val first = synchronized:
      val was = committing
      committing = true
      !was
    val toCommit = buffered
    if !first then
      Future.failed(IllegalStateException("commit was already called on this transaction"))
    else if toCommit.isEmpty && readSet.isEmpty then
      Future.unit
    else
      // Every attempt's tombstones, as any of them may be the one that committed (an unknown outcome, recognised)
      var tombstoned = Set.empty[(IndexKind, GraphId)]
      var durable = false
      // What the first attempt that ended Unknown read of the keys of the ids added, for the attempts after it
      var firstUnknownReads: Option[CommitAttempt.IndexReads] = None
      CommitLoop.run(maxAttempts, CommitLoop.defaultBackoff, deadline =>
        val attempt = new CommitAttempt(db, toCommit, token, deadline.isDefined, readSet = readSet,
          deadline = deadline, firstUnknownReads = firstUnknownReads)
        attempt.run().andThen: outcome =>
          tombstoned ++= attempt.tombstoned
          durable ||= attempt.removedDurably
          if outcome == Success(AttemptOutcome.Unknown) && firstUnknownReads.isEmpty then
            firstUnknownReads = Some(attempt.addedIndexReads)
      ).map: _ =>
        // A durable removal's tombstones all wait for its cleanup to finish: the sweep gets them. The queue is no
        // part of the commit, which has succeeded whatever offering does
        if !durable && tombstoned.nonEmpty then
          try db.offerTombstones(token, tombstoned.toVector)
          catch case NonFatal(e) => scribe.warn(s"Queueing the tombstones of transaction $token failed", e)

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

  def foreachVertex(fn: Vertex => Future[Unit]): Future[Unit] =
    walkVertices(db.foreachVertex, _ => true)(fn)

  def foreachEdge(fn: Edge => Future[Unit]): Future[Unit] =
    walkEdges(db.foreachEdge, _ => true)(fn)

  def foreachVertexWithLabel(label: String)(fn: Vertex => Future[Unit]): Future[Unit] =
    walkVertices(db.foreachVertexWithLabel(label), _ == label)(fn)

  def foreachEdgeWithLabel(label: String)(fn: Edge => Future[Unit]): Future[Unit] =
    walkEdges(db.foreachEdgeWithLabel(label), _ == label)(fn)

  /** As `GraphDatabase.foreachVertexLabel`, with the labels of the vertices the transaction creates merged in. Records
    * nothing in the read set
    */
  def foreachVertexLabel(fn: String => Future[Unit]): Future[Unit] =
    expanded.flatMap: expansion =>
      val own = expansion.ops.flatMap(op => op.vertexIds.map(_ -> op)).groupMap(_._1)(_._2)
      createdLabels(own, expansion.existingVertices, id => db.getVertex(id).map(_.isDefined),
        vertexWalkChange, (v: Vertex) => v.label).flatMap(mergingLabels(db.foreachVertexLabel, _, fn))

  /** As `GraphDatabase.foreachEdgeLabel`, with the labels of the edges the transaction creates merged in. Records
    * nothing in the read set
    */
  def foreachEdgeLabel(fn: String => Future[Unit]): Future[Unit] =
    expanded.flatMap: expansion =>
      val own = expansion.ops.flatMap(op => op.edgeId.map(_ -> op)).groupMap(_._1)(_._2)
      createdLabels(own, expansion.existingEdges, id => db.getEdge(id).map(_.isDefined),
        edgeWalkChange, (e: Edge) => e.label).flatMap(mergingLabels(db.foreachEdgeLabel, _, fn))

  /** The labels of the elements `own` operations create, as the walks find them: each element existed if the
    * expansion read it as existing or it is committed (a walk reaches a committed element, which `walkApplying` takes
    * as existing). An element whose operations would fail `commit` fails this, as it fails a walk. Reads the
    * committed elements outside the transaction, recording nothing
    */
  private def createdLabels[A](own: Map[GraphId, Vector[Operation]], existing: Set[GraphId],
                               committed: GraphId => Future[Boolean],
                               change: (GraphId, Boolean, Vector[Operation]) => Either[Exception, WalkChange[A]],
                               label: A => String): Future[Vector[String]] =
    own.toVector.foldLeft(Future.successful(Vector.empty[String])): (acc, entry) =>
      val (id, ops) = entry
      for
        labels <- acc
        existed <- if existing.contains(id) then Future.successful(true) else committed(id)
        c <- Future.fromTry(change(id, existed, ops).toTry)
      yield
        labels ++ c.created.map(label)

  /** Runs `fn` on each label of the committed listing and of `own`, each once, in unsigned UTF-8 byte order */
  private def mergingLabels(committed: (String => Future[Unit]) => Future[Unit], own: Vector[String],
                            fn: String => Future[Unit]): Future[Unit] =
    def compare(a: String, b: String): Int =
      java.util.Arrays.compareUnsigned(a.getBytes(StandardCharsets.UTF_8), b.getBytes(StandardCharsets.UTF_8))
    // Read and written by one step at a time: `committed` runs `fn` on one label at a time
    var pending = own.distinct.sortWith(compare(_, _) < 0)
    def runBefore(bound: Option[String]): Future[Unit] =
      val (due, rest) = pending.span(p => bound.forall(compare(p, _) < 0))
      pending = bound.fold(rest)(b => rest.filterNot(compare(_, b) == 0))
      due.foldLeft(Future.unit)((acc, l) => acc.flatMap(_ => fn(l)))
    committed(l => runBefore(Some(l)).flatMap(_ => fn(l))).flatMap(_ => runBefore(None))

  /** As `GraphDatabase.foreachVertexWithValue`, with the transaction's own writes merged in (`vertexLookup`) */
  def foreachVertexWithValue(label: String, key: String, value: ByteString)(fn: Vertex => Future[Unit]): Future[Unit] =
    vertexLookup(label, key, Some(Bound(value, true)), Some(Bound(value, true)))(fn)

  /** As `GraphDatabase.foreachVertexInRange`, with the transaction's own writes merged in (`vertexLookup`) */
  def foreachVertexInRange(label: String, key: String, from: Option[Bound], to: Option[Bound])
                          (fn: Vertex => Future[Unit]): Future[Unit] =
    vertexLookup(label, key, from, to)(fn)

  /** As `GraphDatabase.foreachEdgeWithValue`, with the transaction's own writes merged in (`edgeLookup`) */
  def foreachEdgeWithValue(label: String, key: String, value: ByteString)(fn: Edge => Future[Unit]): Future[Unit] =
    edgeLookup(label, key, Some(Bound(value, true)), Some(Bound(value, true)))(fn)

  /** As `GraphDatabase.foreachEdgeInRange`, with the transaction's own writes merged in (`edgeLookup`) */
  def foreachEdgeInRange(label: String, key: String, from: Option[Bound], to: Option[Bound])
                        (fn: Edge => Future[Unit]): Future[Unit] =
    edgeLookup(label, key, from, to)(fn)

  /** Where a vertex or edge is in a lookup: its key in the index tree, then its id. The id orders the elements of one
    * value of a unique index, of which the transaction may, until its commit fails, hold several
    */
  private final case class LookupPlace(key: Key, id: Key):
    def before(other: LookupPlace): Boolean =
      val c = IndexLookups.compare(key, other.key)
      c < 0 || (c == 0 && IndexLookups.compare(id, other.id) < 0)

  /** The committed lookup of a vertex index with the transaction's vertices merged in (`lookup`), each as
    * `vertexLookupView` gives it
    */
  private def vertexLookup(label: String, key: String, from: Option[Bound], to: Option[Bound])
                          (fn: Vertex => Future[Unit]): Future[Unit] =
    // Expanded afresh with committed reads: the cached expansion reads, and records, what the removals remove
    ObjectReads.rereadOnRemoval(expand(buffered, committedReads)).flatMap: expansion =>
      // Edge operations change neither a vertex's label nor its properties: the committed lookup stands for those
      val own = expansion.ops.flatMap:
        case op @ (_: Operation.AddVertex | _: Operation.SetVertexProperty | _: Operation.RemoveVertexProperty |
                   _: Operation.RemoveVertex) => op.vertexIds
        case _ => Nil
      .toSet
      val leaves = (id: GraphId) =>
        vertexLookupView(id, label, key, expansion.ops).map:
          case Some((`label`, Some(value))) => Some((Vertex(id, label), value))
          case _ => None
      lookup[Vertex](from, to, own, _.id, IndexLookups.entries(db, label, key, from, to), leaves)(fn)

  /** The committed lookup of an edge index with the transaction's edges merged in (`lookup`), each as
    * `edgeLookupView` gives it. The edges a vertex removal removes are among them, by the expansion
    */
  private def edgeLookup(label: String, key: String, from: Option[Bound], to: Option[Bound])
                        (fn: Edge => Future[Unit]): Future[Unit] =
    ObjectReads.rereadOnRemoval(expand(buffered, committedReads)).flatMap: expansion =>
      val own = expansion.ops.flatMap(_.edgeId).toSet
      val leaves = (id: GraphId) =>
        edgeLookupView(id, label, key, expansion.ops).map:
          case Some((edge, Some(value))) if edge.label == label => Some((edge, value))
          case _ => None
      lookup[Edge](from, to, own, _.id, IndexLookups.edgeEntries(db, label, key, from, to), leaves)(fn)

  /** Runs `fn` on each element of the committed lookup between the bounds, and each the transaction's operations
    * bring into it, in the index's order, as the transaction leaves them. An element among `own`, those whose label or
    * properties the transaction changes (or that it creates or removes), is shown only if, as it leaves it, it has the
    * label and a value within the bounds, wherever the committed lookup had it: so an element it creates or moves
    * into the bounds is merged in at its place, and one it removes or moves out is hidden.
    *
    * Records nothing in the read set, as walks do: the committed lookup reads outside the transaction, and so does
    * each of those elements' state (`leaves`), so a lookup adds no reason for the commit to fail `ReadConflict`.
    * As the transaction's other reads do, an element whose own operations (`VertexChange`, `EdgeChange`) would fail
    * `commit` fails the lookup (`IdAlreadyInUse`); one they would fail as not found is absent. An edge's endpoints are
    * not checked, as `getEdge` and the walks do not: an edge added to a vertex that does not exist, or is being
    * removed durably, is shown, and its failure surfaces at `commit` (`VertexNotFound`)
    *
    * @param committed the committed lookup (`IndexLookups.entries` or `edgeEntries`) between the bounds
    * @param leaves an element of `own` as the transaction leaves it, with its value, when it has the lookup's label and
    *               a value
    */
  private def lookup[A](from: Option[Bound], to: Option[Bound], own: Set[GraphId], idOf: A => GraphId,
                        committed: (IndexDefinition => Future[(Key, A) => Future[Unit]]) => Future[IndexDefinition],
                        leaves: GraphId => Future[Option[(A, ByteString)]])
                       (fn: A => Future[Unit]): Future[Unit] =
    // The transaction's elements in the lookup not yet visited, in order. Read and set between callbacks only: the
    // tree walk (Aspen's `TierEngine.walk`) runs each callback once the previous one's future has completed
    val pending = AtomicReference(Vector.empty[(LookupPlace, A)])
    def visitBefore(limit: Option[LookupPlace]): Future[Unit] =
      val (due, rest) = pending.get.span((place, _) => limit.forall(place.before))
      pending.set(rest)
      due.foldLeft(Future.unit)((acc, entry) => acc.flatMap(_ => fn(entry._2)))
    def place(d: IndexDefinition, id: GraphId): Future[Option[(LookupPlace, A)]] =
      leaves(id).map:
        case Some((element, value)) if IndexLookups.within(value, from, to) =>
          val k = if d.unique then IndexKeys.uniqueKey(value) else IndexKeys.entryKey(value, id)
          Some((LookupPlace(k, ObjectReads.idKey(id)), element))
        case _ => None
    committed: d =>
      Future.sequence(own.toVector.map(place(d, _))).map: places =>
        pending.set(places.flatten.sortWith((a, b) => a._1.before(b._1)))
        (k, element) =>
          visitBefore(Some(LookupPlace(k, ObjectReads.idKey(idOf(element))))).flatMap: _ =>
            if own.contains(idOf(element)) then Future.unit else fn(element)
    .flatMap(_ => visitBefore(None))

  private def walkVertices(committed: (Vertex => Future[Unit]) => Future[Unit], wanted: String => Boolean)
                          (fn: Vertex => Future[Unit]): Future[Unit] =
    expanded.flatMap: expansion =>
      val own = expansion.ops.flatMap(op => op.vertexIds.map(_ -> op)).groupMap(_._1)(_._2)
      walkApplying(committed, _.id, _.label, wanted, own, expansion.existingVertices, fn)(vertexWalkChange)

  private def vertexWalkChange(id: GraphId, existed: Boolean, ops: Vector[Operation])
      : Either[Exception, WalkChange[Vertex]] =
    VertexChange(id, existed, ops) match
      case Left(e: VertexNotFound) if e.id == id => Right(WalkChange(None, removes = true))
      case other => other.map(c => WalkChange(c.created.map(Vertex(id, _)), c.removesExisting))

  private def walkEdges(committed: (Edge => Future[Unit]) => Future[Unit], wanted: String => Boolean)
                       (fn: Edge => Future[Unit]): Future[Unit] =
    expanded.flatMap: expansion =>
      val own = expansion.ops.flatMap(op => op.edgeId.map(_ -> op)).groupMap(_._1)(_._2)
      walkApplying(committed, _.id, _.label, wanted, own, expansion.existingEdges, fn)(edgeWalkChange)

  private def edgeWalkChange(id: GraphId, existed: Boolean, ops: Vector[Operation])
      : Either[Exception, WalkChange[Edge]] =
    EdgeChange(id, existed, ops) match
      case Left(e: EdgeNotFound) if e.id == id => Right(WalkChange(None, removes = true))
      case other => other.map(c => WalkChange(c.created, c.removesExisting))

  /** What a transaction's operations do to a walked element: the element they create, if any, and whether they remove
    * the element as committed
    */
  private final case class WalkChange[A](created: Option[A], removes: Boolean)

  /** Runs `fn` on each element of the `committed` walk that has a `wanted` label as this transaction's operations leave
    * it, then on each element the transaction creates with a `wanted` label that the walk did not reach, in id order.
    * Records nothing in the read set: the committed walk reads outside the transaction, and the elements the
    * transaction creates were read, if at all, by its expansion. As the transaction's other reads do, an element whose
    * operations would fail `commit` fails the walk; one they would fail as not found is absent.
    *
    * @param own each element's operations, from the transaction's expansion, in order
    * @param existing the elements among those `own` names that the expansion read as existing. An element the walk did
    *                 not reach existed, as the transaction sees it, only if it is among them
    * @param change what `own` operations do to an element, from whether it existed
    */
  private def walkApplying[A](committed: (A => Future[Unit]) => Future[Unit], idOf: A => GraphId, label: A => String,
                              wanted: String => Boolean, own: Map[GraphId, Vector[Operation]], existing: Set[GraphId],
                              fn: A => Future[Unit])
                             (change: (GraphId, Boolean, Vector[Operation]) => Either[Exception, WalkChange[A]])
      : Future[Unit] =
    // Only elements with operations are remembered, so this holds no more than the transaction does
    val reached = AtomicReference(Set.empty[GraphId])
    def visit(element: Option[A]): Future[Unit] =
      element.filter(a => wanted(label(a))).fold(Future.unit)(fn)
    def visitCommitted(a: A): Future[Unit] =
      val id = idOf(a)
      own.get(id) match
        case None => visit(Some(a))
        case Some(ops) =>
          reached.updateAndGet(_ + id)
          Future.fromTry(change(id, true, ops).toTry).flatMap: c =>
            visit(c.created.orElse(if c.removes then None else Some(a)))
    def visitCreated(id: GraphId): Future[Unit] =
      Future.fromTry(change(id, existing.contains(id), own(id)).toTry).flatMap(c => visit(c.created))
    def visitUnreached(): Future[Unit] =
      (own.keySet -- reached.get).toVector.sorted.foldLeft(Future.unit)((acc, id) => acc.flatMap(_ => visitCreated(id)))
    committed(visitCommitted).flatMap(_ => visitUnreached())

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

  /** The buffered operations as `Operation.expand` resolves them, and which of the vertices and edges they remove (an
    * edge removed with its vertex included) exist as the transaction read them
    */
  private final case class Expansion(ops: Vector[Operation], existingVertices: Set[GraphId],
                                     existingEdges: Set[GraphId])

  /** An edge as this transaction sees it; `base` and `changes` as in `VertexView` */
  private final case class EdgeView(edge: Edge, base: Option[PropertySet], changes: Map[String, Option[ByteString]])

  /** The committed vertex with this transaction's operations on it applied, as the commit applies them */
  private def view(id: GraphId): Future[Option[VertexView]] =
    for
      ops <- expanded.map(_.ops)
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

  /** The label and the value of property `key` of vertex `id` as this transaction leaves it, as `view` gives them
    * from `ops`, the buffered operations expanded; but from a read of the committed vertex outside the transaction:
    * neither the read nor what it sees is remembered or recorded. None for a vertex the transaction's writes would
    * fail `VertexNotFound` on.
    *
    * The value is the one the commit indexes (`IndexKeys`): a committed value no index holds, large or over
    * `indexedValueLimit`, is none; a value the transaction gives the key over that limit, on a vertex it leaves with
    * `label`, fails `IndexedValueTooLarge`, as the commit then would, the index on `label` being Ready
    */
  private def vertexLookupView(id: GraphId, label: String, key: String,
                               ops: Vector[Operation]): Future[Option[(String, Option[ByteString])]] =
    val committed = ObjectReads.rereadOnRemoval:
      for
        read <- db.reads.vertex(id)
        change <- Future.fromTry(VertexChange(id, read.isDefined, ops.filter(_.vertexIds.contains(id))).toTry)
        left = change.created.orElse(if change.removesExisting then None else read.map(_.record.label))
        value <- lookupValue(label, key, left.contains(label), change.properties, change.created.isDefined,
          read.map(_.record.properties))
      yield
        left.map(_ -> value)
    committed.recover:
      case e: VertexNotFound if e.id == id => None

  /** The edge `id` as this transaction leaves it, with the value of its property `key`, as `edgeView` gives them from
    * `ops`, the buffered operations expanded; but from a read of the committed edge outside the transaction, as
    * `vertexLookupView` reads. None for an edge the operations remove (directly or with a vertex), one they would
    * fail `EdgeNotFound` on, and one whose out or in vertex the removal register names, which reads as absent.
    * Only the edge's own operations are applied (`EdgeChange`), as in `getEdge` and the walks: its endpoints are not
    * checked, so an edge added to a vertex that does not exist is shown, and fails `commit` with `VertexNotFound`.
    * The value is the one the commit indexes, as in `vertexLookupView`, the edge's label in place of the vertex's
    */
  private def edgeLookupView(id: GraphId, label: String, key: String,
                             ops: Vector[Operation]): Future[Option[(Edge, Option[ByteString])]] =
    val committed = ObjectReads.rereadOnRemoval:
      for
        read <- db.reads.edge(id)
        change <- Future.fromTry(EdgeChange(id, read.isDefined, ops.filter(_.edgeId.contains(id))).toTry)
        left = change.created.orElse(if change.removesExisting then None else read.map(_.edge))
        value <- lookupValue(label, key, left.exists(_.label == label), change.properties, change.created.isDefined,
          read.map(_.copy.properties))
      yield
        left.map(_ -> value)
    committed.recover:
      case e: EdgeNotFound if e.id == id => None

  /** The value of property `key` of an element as this transaction leaves it, as the commit indexes it
    * (`vertexLookupView`): a value the transaction gives the key, checked against `indexedValueLimit` when the element
    * is left with the lookup's `label` (`hasLabel`); none for an element it creates without the key; otherwise the
    * committed value in `base`, none when no index holds it
    *
    * @param changes the transaction's property changes of the element; None removes the key
    * @param base the committed properties, None for an element that does not exist as read
    */
  private def lookupValue(label: String, key: String, hasLabel: Boolean, changes: Map[String, Option[ByteString]],
                          created: Boolean, base: Option[PropertySet]): Future[Option[ByteString]] =
    val limit = db.config.indexedValueLimit
    changes.get(key) match
      case Some(changed) =>
        Future.fromTry(Try:
          if hasLabel then changed.foreach(IndexKeys.checkIndexed(label, key, _, limit))
          changed)
      case None if created => Future.successful(None)
      case None =>
        base.fold(Future.successful(None)): props =>
          db.reads.storedValues(props, Set(key)).map(_.get(key).flatMap(IndexKeys.indexable(_, limit)))

  private def existingView(id: GraphId): Future[VertexView] =
    view(id).flatMap:
      case Some(v) => Future.successful(v)
      case None => Future.failed(VertexNotFound(id))

  /** The committed edge with this transaction's operations on it applied, as the commit applies them */
  private def edgeView(id: GraphId): Future[Option[EdgeView]] =
    for
      ops <- expanded.map(_.ops)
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
  private def expanded: Future[Expansion] =
    val ops = buffered
    val (result, fresh) = synchronized:
      expansion match
        case Some((n, result)) if n == ops.size => (result, false)
        case _ =>
          val result = expand(ops, transactionReads)
          expansion = Some((ops.size, result))
          (result, true)
    if fresh then
      result.failed.foreach(_ => synchronized { if expansion.exists(_._2 eq result) then expansion = None })
    result

  /** Where an expansion reads the vertices and edges that buffered removals remove */
  private final case class ExpansionReads(vertex: GraphId => Future[Option[ReadVertex]],
                                          edge: GraphId => Future[Option[ReadEdge]],
                                          edgeCopies: VertexRecord => Future[(Vector[EdgeCopy], Vector[EdgeCopy])])

  /** The transaction's own reads: remembered, and recorded in the read set */
  private val transactionReads = ExpansionReads(reads.vertex, reads.edge, reads.edgeCopies(_))

  /** Reads of what is committed, outside the transaction: neither remembered nor recorded. The copies are filtered
    * by the removal register as `TransactionReads.edgeCopies` filters them. An expansion with these is run under
    * `ObjectReads.rereadOnRemoval`, as a vertex read may lead to lists deleted since
    */
  private val committedReads = ExpansionReads(db.reads.vertex, db.reads.edge, record =>
    db.reads.removals().zip(db.reads.edgeCopies(record)).map:
      case (r, (out, in)) => (out.filterNot(r.dangling), in.filterNot(r.dangling)))

  private def expand(ops: Vector[Operation], reads: ExpansionReads): Future[Expansion] =
    val edgeIds = ops.collect { case Operation.RemoveEdge(id) => id }.distinct
    val vertexIds = ops.collect { case Operation.RemoveVertex(id) => id }.distinct
    if edgeIds.isEmpty && vertexIds.isEmpty then
      Future.successful(Expansion(ops, Set(), Set()))
    else
      val removedEdges = edgeIds.map(id => reads.edge(id).map(_.map(re => id -> (re.edge.outId, re.edge.inId))))
      val incident = vertexIds.map: v =>
        reads.vertex(v).flatMap:
          case None => Future.successful(None)
          case Some(rv) =>
            reads.edgeCopies(rv.record).map: (out, in) =>
              Some(v -> (out.map(c => c.edgeId -> (v, c.otherId)) ++ in.map(c => c.edgeId -> (c.otherId, v))))
      for
        edges <- Future.sequence(removedEdges)
        removedVertices <- Future.sequence(incident)
        existing = (edges.flatten ++ removedVertices.flatten.flatMap(_._2)).toMap
        result <- Future.fromTry(Operation.expand(ops, existing, skipMissing = true).toTry)
      yield
        Expansion(result, removedVertices.flatten.map(_._1).toSet, existing.keySet)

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
