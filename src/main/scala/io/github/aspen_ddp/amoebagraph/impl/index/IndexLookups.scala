package io.github.aspen_ddp.amoebagraph.impl.index

import com.google.protobuf.ByteString
import io.github.aspen_ddp.amoebagraph.{Bound, GraphDatabase, IndexState, Vertex}
import io.github.aspen_ddp.amoebagraph.error.{IndexNotFound, IndexNotReady}
import io.github.aspen_ddp.amoebagraph.impl.records.RecordCodec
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
    walk(db, label, key, { d =>
      val (lower, upper) = IndexKeys.exact(value, d.unique)
      (Some(lower), Some(upper))
    }, fn)

  /** Runs `fn` on each vertex of `label` whose `key` is within the bounds, in value order, then id order. A `None`
    * bound is open on its side
    */
  def inRange(db: GraphDatabase, label: String, key: String, from: Option[Bound], to: Option[Bound])
             (fn: Vertex => Future[Unit]): Future[Unit] =
    walk(db, label, key, d => (from.map(IndexKeys.lowerKey(_, d.unique)), to.map(IndexKeys.upperKey(_, d.unique))), fn)

  private def walk(db: GraphDatabase, label: String, key: String,
                   keys: IndexDefinition => (Option[Key], Option[Key]),
                   fn: Vertex => Future[Unit]): Future[Unit] =
    given ExecutionContext = db.client.clientContext
    IndexCatalog.read(db.client, db.indexCatalog, label).flatMap: read =>
      read.find(key) match
        case None => Future.failed(IndexNotFound(label, key))
        case Some(d) if d.state != IndexState.Ready => Future.failed(IndexNotReady(label, key, d.state))
        case Some(d) =>
          val (lower, upper) = keys(d)
          if lower.isDefined && upper.isDefined && compare(lower.get, upper.get) >= 0 then Future.unit
          else
            // `TieredKeyValueList` logs a failing callback and goes on, so the first failure is kept here instead,
            // ends the walk, and fails it. Aspen's `foreachInRange` has no `stopWhen`, so after a failure a bounded
            // walk still reads the rest of its range, its entries skipped (`visit`); `foreachFrom` stops
            val failure = AtomicReference[Option[Throwable]](None)
            def visit(k: Key, bytes: Array[Byte]): Future[Unit] =
              if failure.get.isDefined then Future.unit
              else
                val vertex =
                  if d.unique then Vertex(RecordCodec.decodeUniqueEntry(bytes).id, label)
                  else Vertex(IndexKeys.idOf(k), label)
                Future.delegate(fn(vertex)).recover { case e => failure.set(Some(e)) }
            IndexTrees.tree(db.client, d.host).flatMap: tree =>
              val onEntry = (_: KeyValueListNode, k: Key, vs: ValueState) =>
                visit(k, vs.value.bytes)
              val start = lower.getOrElse(Key.AbsoluteMinimum)
              upper match
                case Some(end) => tree.foreachInRange(start, end, onEntry)
                case None => tree.foreachFrom(start, onEntry, stopWhen = () => failure.get.isDefined)
            .flatMap(_ => failure.get.fold(Future.unit)(Future.failed))

  /** Unsigned lexicographic order, the `ByteArrayKeyOrdering` of the index trees */
  private def compare(a: Key, b: Key): Int = java.util.Arrays.compareUnsigned(a.bytes, b.bytes)
