package io.github.aspen_ddp.amoebagraph.impl.index

import com.google.protobuf.ByteString
import io.github.aspen_ddp.amoebagraph.{Bound, GraphDatabase, IndexState, IndexedElement, Vertex}
import io.github.aspen_ddp.amoebagraph.error.{IndexNotFound, IndexNotReady}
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
    given ExecutionContext = db.client.clientContext
    IndexCatalog.read(db.client, db.indexCatalog, IndexedElement.Vertex, label).flatMap: read =>
      read.find(key) match
        case None => Future.failed(IndexNotFound(label, key))
        case Some(d) if d.state != IndexState.Ready => Future.failed(IndexNotReady(label, key, d.state))
        case Some(d) =>
          val lower = from.map(IndexKeys.lowerKey(_, d.unique))
          val upper = to.map(IndexKeys.upperKey(_, d.unique))
          if lower.isDefined && upper.isDefined && compare(lower.get, upper.get) >= 0 then start(d).map(_ => d)
          else
            start(d).flatMap(fn => walk(db, label, d, lower, upper, fn).recoverWith(dropped(db, label, d)))
              .map(_ => d)

  /** A walk that found the tree deleted (`IndexTrees.lookupTree`): the index was dropped during the lookup, and its
    * drop task deleted the tree since. It is reported as the lookup would have been once the drop committed,
    * `IndexNotFound`, when the catalog, read again, no longer holds the index; otherwise as it is
    */
  private def dropped(db: GraphDatabase, label: String, d: IndexDefinition)
      : PartialFunction[Throwable, Future[Unit]] =
    given ExecutionContext = db.client.clientContext
    {
      case e: InvalidObject if e.provesDeletion =>
        IndexCatalog.read(db.client, db.indexCatalog, IndexedElement.Vertex, label).flatMap: read =>
          if read.find(d.propertyKey).exists(_.uuid == d.uuid) then Future.failed(e)
          else Future.failed(IndexNotFound(label, d.propertyKey))
    }

  /** Whether `value` is within the bounds, in the unsigned byte order the index trees keep values in */
  def within(value: ByteString, from: Option[Bound], to: Option[Bound]): Boolean =
    val order = ByteString.unsignedLexicographicalComparator()
    def side(b: Bound, sign: Int): Boolean =
      val c = order.compare(value, b.value) * sign
      c > 0 || (c == 0 && b.inclusive)
    from.forall(side(_, 1)) && to.forall(side(_, -1))

  private def walk(db: GraphDatabase, label: String, d: IndexDefinition, lower: Option[Key], upper: Option[Key],
                   fn: (Key, Vertex) => Future[Unit]): Future[Unit] =
    given ExecutionContext = db.client.clientContext
    // `TieredKeyValueList` logs a failing callback and goes on, so the first failure is kept here instead, ends the
    // walk, and fails it. Aspen's `foreachInRange` has no `stopWhen`, so after a failure a bounded walk still reads
    // the rest of its range, its entries skipped (`visit`); `foreachFrom` stops
    val failure = AtomicReference[Option[Throwable]](None)
    def visit(k: Key, bytes: Array[Byte]): Future[Unit] =
      if failure.get.isDefined then Future.unit
      else
        val vertex =
          if d.unique then Vertex(RecordCodec.decodeUniqueEntry(bytes).id, label)
          else Vertex(IndexKeys.idOf(k), label)
        Future.delegate(fn(k, vertex)).recover { case e => failure.set(Some(e)) }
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
