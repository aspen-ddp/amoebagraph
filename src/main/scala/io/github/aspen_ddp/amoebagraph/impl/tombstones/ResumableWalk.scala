package io.github.aspen_ddp.amoebagraph.impl.tombstones

import io.github.aspen_ddp.aspen.client.InvalidObject
import io.github.aspen_ddp.aspen.client.KeyValueObjectState.ValueState
import io.github.aspen_ddp.aspen.client.tkvl.{KeyValueListNode, TieredKeyValueList}
import io.github.aspen_ddp.aspen.common.objects.Key

import java.util.concurrent.atomic.AtomicReference
import scala.concurrent.{ExecutionContext, Future}
import scala.util.{Failure, Success}

/** A walk of every key of a tree, one node at a time (`TieredKeyValueList.foreach`), that outlives the deletion of the
  * node it is in: the walk of the sweeps, whose callbacks delete keys of the tree being walked
  */
object ResumableWalk:

  /** Calls `visit` for each key of the tree `tree` gives, in order, one at a time. Aspen's walk descends again itself
    * when a join deletes the node it is about to read, up to a limit; past that, a read proving the node deleted goes
    * on from the last key visited, read from a fresh `tree()`, as long as a key was visited since the walk last went
    * on, so a link to a node deleted for good still fails the walk. A key is visited once. The first failure of
    * `visit` ends the walk and fails it; any other failure fails it at once
    */
  def run(tree: () => Future[TieredKeyValueList])(visit: (Key, ValueState) => Future[Unit])
         (using ExecutionContext): Future[Unit] =
    new Walk(tree, visit).walk(None)

  /** One walk's state, changed only by the callback and what it waits on, one key after another */
  private class Walk(tree: () => Future[TieredKeyValueList], visitKey: (Key, ValueState) => Future[Unit])
                    (using ExecutionContext):

    /** The last key visited, from which a walk ended by a deleted node goes on */
    private var last: Option[Key] = None
    /** `TieredKeyValueList.foreach` logs a failing callback and goes on, so the first failure is kept here, ends the
      * walk, and fails it
      */
    private val failure = AtomicReference[Option[Throwable]](None)

    /** Walks the tree from `from`, exclusive, or from its start */
    def walk(from: Option[Key]): Future[Unit] =
      tree().flatMap: t =>
        from match
          case None => t.foreach(visit, stopWhen = () => failure.get.isDefined)
          case Some(key) => t.foreachFrom(key, visit, stopWhen = () => failure.get.isDefined)
      .transformWith:
        case Success(_) => failure.get.fold(Future.unit)(Future.failed)
        case Failure(e: InvalidObject) if e.provesDeletion && failure.get.isEmpty && last.isDefined && last != from =>
          walk(last)
        case Failure(e) => Future.failed(failure.get.getOrElse(e))

    private def visit(node: KeyValueListNode, key: Key, state: ValueState): Future[Unit] =
      // `foreachFrom` is inclusive: the key a walk goes on from was visited already
      if last.contains(key) then
        Future.unit
      else
        last = Some(key)
        Future.delegate(visitKey(key, state)).recover { case e => failure.set(Some(e)) }
