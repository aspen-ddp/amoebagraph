package io.github.aspen_ddp.amoebagraph.impl.index

import com.google.protobuf.ByteString
import io.github.aspen_ddp.amoebagraph.{Bound, Edge, GraphDatabase, IndexState, IndexedElement, Vertex}
import io.github.aspen_ddp.amoebagraph.error.{IndexNotFound, IndexNotReady}
import io.github.aspen_ddp.amoebagraph.impl.RemovalRegister
import io.github.aspen_ddp.amoebagraph.impl.records.RecordCodec
import io.github.aspen_ddp.aspen.client.InvalidObject
import io.github.aspen_ddp.aspen.client.KeyValueObjectState.ValueState
import io.github.aspen_ddp.aspen.client.tkvl.KeyValueListNode
import io.github.aspen_ddp.aspen.common.objects.Key

import java.util.concurrent.atomic.AtomicReference
import scala.concurrent.{ExecutionContext, Future}

/** Lookups answered from the committed entries of a Ready index tree. A lookup reads the label's definitions from the
  * catalog, then walks the tree between the keys of its bounds (`IndexKeys`) a node at a time, as label walks do,
  * and makes each `Vertex` from the entry alone, without reading the vertex. Nothing is recorded in any read set, and
  * a lookup is not isolated from commits during it.
  */
object IndexLookups:

  /** Runs `fn` on each vertex of `label` whose `key` is `value`, in id order */
  def withValue(db: GraphDatabase, label: String, key: String, value: ByteString)
               (fn: Vertex => Future[Unit]): Future[Unit] =
    inRange(db, label, key, Some(Bound(value, true)), Some(Bound(value, true)))(fn)

  /** Runs `fn` on each vertex of `label` whose `key` is within the bounds, in value order, then id order. A `None`
    * bound is open on its side
    */
  def inRange(db: GraphDatabase, label: String, key: String, from: Option[Bound], to: Option[Bound])
             (fn: Vertex => Future[Unit]): Future[Unit] =
    given ExecutionContext = db.client.clientContext
    entries(db, label, key, from, to)(_ => Future.successful((_, vertex) => fn(vertex))).map(_ => ())

  /** As `inRange`, for a caller that merges other vertices among the committed ones (a transaction's own): once the
    * definition is read and found Ready, `start` gives the function run on each entry, with the entry's key and its
    * vertex. Completes with the definition once every entry was visited
    */
  def entries(db: GraphDatabase, label: String, key: String, from: Option[Bound], to: Option[Bound])
             (start: IndexDefinition => Future[(Key, Vertex) => Future[Unit]]): Future[IndexDefinition] =
    committed(db, IndexedElement.Vertex, label, key, from, to, d => Future.successful(vertexOf(label, d)))(start)

  /** Runs `fn` on each edge of label `label` whose `key` is `value`, in id order */
  def edgesWithValue(db: GraphDatabase, label: String, key: String, value: ByteString)
                    (fn: Edge => Future[Unit]): Future[Unit] =
    edgesInRange(db, label, key, Some(Bound(value, true)), Some(Bound(value, true)))(fn)

  /** Runs `fn` on each edge of label `label` whose `key` is within the bounds, in value order, then id order */
  def edgesInRange(db: GraphDatabase, label: String, key: String, from: Option[Bound], to: Option[Bound])
                  (fn: Edge => Future[Unit]): Future[Unit] =
    given ExecutionContext = db.client.clientContext
    edgeEntries(db, label, key, from, to)(_ => Future.successful((_, edge) => fn(edge))).map(_ => ())

  /** As `entries`, for the edges of an edge label. The removal register is read once, before the walk: an entry whose
    * out or in vertex it names is dangling and is skipped, so are the entries a vertex's removal leaves until its
    * cleanup deletes them
    */
  def edgeEntries(db: GraphDatabase, label: String, key: String, from: Option[Bound], to: Option[Bound])
                 (start: IndexDefinition => Future[(Key, Edge) => Future[Unit]]): Future[IndexDefinition] =
    given ExecutionContext = db.client.clientContext
    def decoder(d: IndexDefinition): Future[(Key, Array[Byte]) => Option[Edge]] =
      RemovalRegister.read(db.client, db.removalRegister).map: register =>
        (_, bytes) =>
          val e = RecordCodec.decodeEdgeIndexEntry(bytes)
          if register.names(e.out) || register.names(e.in) then None
          else Some(Edge(e.id, label, e.outId, e.inId))
    committed(db, IndexedElement.Edge, label, key, from, to, decoder)(start)

  private def vertexOf(label: String, d: IndexDefinition): (Key, Array[Byte]) => Option[Vertex] =
    if d.unique then (_, bytes) => Some(Vertex(RecordCodec.decodeUniqueEntry(bytes).id, label))
    else (k, _) => Some(Vertex(IndexKeys.idOf(k), label))

  /** The committed walk of a vertex or edge index: reads the definition, fails `IndexNotFound` or `IndexNotReady`,
    * and walks the tree between the bounds' keys. `decoder`, run once the definition is Ready and before the walk,
    * gives the function making each result from an entry's key and value, `None` to skip the entry
    */
  private def committed[A](db: GraphDatabase, element: IndexedElement, label: String, key: String,
                           from: Option[Bound], to: Option[Bound],
                           decoder: IndexDefinition => Future[(Key, Array[Byte]) => Option[A]])
                          (start: IndexDefinition => Future[(Key, A) => Future[Unit]]): Future[IndexDefinition] =
    given ExecutionContext = db.client.clientContext
    IndexCatalog.read(db.client, db.indexCatalog, element, label).flatMap: read =>
      read.find(key) match
        case None => Future.failed(IndexNotFound(label, key, element))
        case Some(d) if d.state != IndexState.Ready => Future.failed(IndexNotReady(label, key, d.state, element))
        case Some(d) =>
          val lower = from.map(IndexKeys.lowerKey(_, d.unique))
          val upper = to.map(IndexKeys.upperKey(_, d.unique))
          if lower.isDefined && upper.isDefined && compare(lower.get, upper.get) >= 0 then start(d).map(_ => d)
          else
            for
              decode <- decoder(d)
              fn <- start(d)
              _ <- walk(db, element, label, d, lower, upper, decode, fn).recoverWith(dropped(db, element, label, d))
            yield d

  /** A walk that found the tree deleted (`IndexTrees.lookupTree`): the index was dropped during the lookup, and its
    * drop task deleted the tree since. It is reported as the lookup would have been once the drop committed,
    * `IndexNotFound`, when the catalog, read again, no longer holds the index; otherwise as it is
    */
  private def dropped(db: GraphDatabase, element: IndexedElement, label: String, d: IndexDefinition)
      : PartialFunction[Throwable, Future[Unit]] =
    given ExecutionContext = db.client.clientContext
    {
      case e: InvalidObject if e.provesDeletion =>
        IndexCatalog.read(db.client, db.indexCatalog, element, label).flatMap: read =>
          if read.find(d.propertyKey).exists(_.uuid == d.uuid) then Future.failed(e)
          else Future.failed(IndexNotFound(label, d.propertyKey, element))
    }

  /** Whether `value` is within the bounds, in the unsigned byte order the index trees keep values in */
  def within(value: ByteString, from: Option[Bound], to: Option[Bound]): Boolean =
    val order = ByteString.unsignedLexicographicalComparator()
    def side(b: Bound, sign: Int): Boolean =
      val c = order.compare(value, b.value) * sign
      c > 0 || (c == 0 && b.inclusive)
    from.forall(side(_, 1)) && to.forall(side(_, -1))

  private def walk[A](db: GraphDatabase, element: IndexedElement, label: String, d: IndexDefinition,
                      lower: Option[Key], upper: Option[Key], decode: (Key, Array[Byte]) => Option[A],
                      fn: (Key, A) => Future[Unit]): Future[Unit] =
    given ExecutionContext = db.client.clientContext
    // `TieredKeyValueList` logs a failing callback and goes on, so the first failure is kept here instead, ends the
    // walk, and fails it. Aspen's `foreachInRange` has no `stopWhen`, so after a failure a bounded walk still reads
    // the rest of its range, its entries skipped (`visit`); `foreachFrom` stops
    val failure = AtomicReference[Option[Throwable]](None)
    def visit(k: Key, bytes: Array[Byte]): Future[Unit] =
      if failure.get.isDefined then Future.unit
      else
        decode(k, bytes) match
          case None => Future.unit
          case Some(result) => Future.delegate(fn(k, result)).recover { case e => failure.set(Some(e)) }
    IndexTrees.lookupTree(db.client, d.host).flatMap: tree =>
      val onEntry = (_: KeyValueListNode, k: Key, vs: ValueState) =>
        visit(k, vs.value.bytes)
      val start = lower.getOrElse(Key.AbsoluteMinimum)
      upper match
        case Some(end) => tree.foreachInRange(start, end, onEntry)
        case None => tree.foreachFrom(start, onEntry, stopWhen = () => failure.get.isDefined)
    .flatMap(_ => failure.get.fold(Future.unit)(Future.failed))

  /** Unsigned lexicographic order, the `ByteArrayKeyOrdering` of the index trees */
  def compare(a: Key, b: Key): Int = java.util.Arrays.compareUnsigned(a.bytes, b.bytes)
