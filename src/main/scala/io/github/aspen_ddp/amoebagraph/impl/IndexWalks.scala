package io.github.aspen_ddp.amoebagraph.impl

import io.github.aspen_ddp.amoebagraph.GraphId
import io.github.aspen_ddp.amoebagraph.impl.records.RecordCodec
import io.github.aspen_ddp.aspen.client.{AspenClient, InvalidObject}
import io.github.aspen_ddp.aspen.client.tkvl.TieredKeyValueList
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, Key, Value}

import java.util.concurrent.atomic.AtomicReference
import scala.concurrent.{ExecutionContext, Future}
import scala.util.Failure
import scala.util.control.NoStackTrace

/** Walks of the committed vertices and edges: of the vertex and edge indexes, and of label trees. Each walks its tree
  * entry by entry in id order (`TieredKeyValueList.foreach`), one node at a time, never the whole tree, and reads the
  * element an entry names through `ObjectReads` when it reaches the entry. `fn` runs on one element at a time, each
  * after the previous one's future completes.
  *
  * An entry naming no element is skipped: a tombstone, and an entry whose element was removed after the walk read the
  * entry (its read proves the vertex deleted, or the outgoing vertex no longer holds the edge). An edge walk reads the
  * removal register once, at its start, and skips each edge an end of which it names (`ObjectReads.edgeAt`): a vertex
  * being removed has no entries left, but edges through its neighbours do. An overflow node
  * deleted under an edge's read, by any removal, is not proof: the list is read again from its vertex
  * (`ObjectReads.edgeAt`). Any other failure, a
  * failing `fn` included, ends the walk and fails it. Walks are not isolated: a change committed during a walk may or
  * may not be seen.
  */
class IndexWalks(client: AspenClient, indexes: Indexes, reads: ObjectReads):

  private given ExecutionContext = client.clientContext

  /** Every vertex the vertex index holds */
  def vertices(fn: ReadVertex => Future[Unit]): Future[Unit] =
    walk(indexes.tree(IndexKind.Vertex)): (_, value) =>
      RecordCodec.decodeIndexEntry(value.bytes).live.fold(Future.unit)(vertexAt(_, fn))

  /** Every edge the edge index holds */
  def edges(fn: ReadEdge => Future[Unit]): Future[Unit] =
    reads.removals().flatMap: register =>
      walk(indexes.tree(IndexKind.Edge)): (key, value) =>
        RecordCodec.decodeIndexEntry(value.bytes).live
          .fold(Future.unit)(edgeAt(_, ObjectReads.keyId(key), register, fn))

  /** Every vertex the label's tree holds; none if the label has no tree */
  def verticesWithLabel(label: String)(fn: ReadVertex => Future[Unit]): Future[Unit] =
    walkLabel(IndexKind.VertexLabel, label): (_, value) =>
      vertexAt(ObjectReads.labelEntry(value).pointer, fn)

  /** Every edge the label's tree holds; none if the label has no tree. An entry left by a dangling edge whose id is
    * used again since finds the new edge, which is passed over unless it has the label
    */
  def edgesWithLabel(label: String)(fn: ReadEdge => Future[Unit]): Future[Unit] =
    reads.removals().flatMap: register =>
      walkLabel(IndexKind.EdgeLabel, label): (key, value) =>
        edgeAt(ObjectReads.labelEntry(value).pointer, ObjectReads.keyId(key), register,
          re => if re.copy.label == label then fn(re) else Future.unit)

  private def vertexAt(ptr: DataObjectPointer, fn: ReadVertex => Future[Unit]): Future[Unit] =
    unlessRemoved(reads.readVertex(ptr).map(Some(_))).flatMap(_.fold(Future.unit)(fn))

  private def edgeAt(outPointer: DataObjectPointer, id: GraphId, register: RemovalRegister,
                     fn: ReadEdge => Future[Unit]): Future[Unit] =
    unlessRemoved(reads.edgeAt(outPointer, id, register)).flatMap(_.fold(Future.unit)(fn))

  /** None when the read proves an object it read deleted */
  private def unlessRemoved[A](read: Future[Option[A]]): Future[Option[A]] =
    read.recover:
      case e: InvalidObject if e.provesDeletion => None

  /** Walks the label's tree. A host deleted after the label index named it, by the deletion of the label's empty tree
    * (`LabelDeletion`), is an empty label: a host already deleted opens as an empty tree (`LabelTreeRootManager`), and
    * when walking the tree fails proving an object deleted, the host is read again, and if that read proves it deleted
    * too the walk ends there without failing. Otherwise (a node deleted by joins the walk could not get past) the walk
    * fails with the original error. A failing `visit` fails the walk as it is
    */
  private def walkLabel(kind: IndexKind, label: String)(visit: (Key, Value) => Future[Unit]): Future[Unit] =
    reads.labelHost(kind, label).flatMap:
      case None => Future.unit
      case Some(host) =>
        walk(indexes.labelTree(host)): (key, value) =>
          Future.delegate(visit(key, value)).recoverWith { case e => Future.failed(IndexWalks.VisitFailed(e)) }
        .recoverWith:
          case e: InvalidObject if e.provesDeletion =>
            client.read(host).transformWith:
              case Failure(again: InvalidObject) if again.provesDeletion => Future.unit
              case _ => Future.failed(e)
          case e: IndexWalks.VisitFailed => Future.failed(e.cause)

  /** Runs `visit` on each entry of the tree in turn. `TieredKeyValueList.foreach` logs a failing callback and goes on,
    * so the first failure is kept here instead, ends the walk, and fails it
    */
  private def walk(tree: Future[TieredKeyValueList])(visit: (Key, Value) => Future[Unit]): Future[Unit] =
    val failure = AtomicReference[Option[Throwable]](None)
    tree.flatMap: t =>
      t.foreach((_, key, vs) => Future.delegate(visit(key, vs.value)).recover { case e => failure.set(Some(e)) },
        stopWhen = () => failure.get.isDefined)
    .flatMap(_ => failure.get.fold(Future.unit)(Future.failed))

object IndexWalks:

  /** A failure of a walk's callback, apart from the walk's own reads */
  private final class VisitFailed(val cause: Throwable) extends Exception(cause) with NoStackTrace
