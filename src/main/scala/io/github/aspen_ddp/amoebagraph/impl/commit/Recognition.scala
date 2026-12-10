package io.github.aspen_ddp.amoebagraph.impl.commit

import io.github.aspen_ddp.amoebagraph.{GraphDatabase, GraphId}
import io.github.aspen_ddp.amoebagraph.impl.{IndexKind, ObjectReads, ReadIndexEntry}
import io.github.aspen_ddp.amoebagraph.impl.records.IndexEntry
import io.github.aspen_ddp.aspen.common.objects.Key

import java.util.UUID
import scala.concurrent.{ExecutionContext, Future}

/** What an earlier attempt of a transaction, one that may have committed (its outcome was unknown), already did.
  *
  * Only that transaction writes its token, so finding it proves that one of its attempts committed, and an attempt
  * commits whole: every operation is then applied. That is the case when a vertex or edge the operations add holds
  * the token (the vertex record's, the edge's copy in its outgoing vertex), or when the index entry of a vertex or
  * edge they remove is a tombstone holding it. The attempt then stages nothing and reports `Committed`, as Aspen asks
  * of a retry that finds its own commit. Property changes are not replayed then: they were applied, and writing them
  * again would only undo later transactions' changes to the same keys.
  *
  * Without that proof, every operation is replayed (property sets and removes are idempotent) but the removal of a
  * vertex or edge already gone (no entry, or a tombstone of another transaction): it may be the earlier attempt's own
  * removal, its tombstone since replaced, and is taken as applied. An add finding its id held by another transaction's
  * vertex or edge, or an operation finding its vertex or edge missing, fails `CommitOutcomeUnknown` (`CommitAttempt`):
  * the earlier attempt may have committed, and what it wrote changed since.
  *
  * Neither proves the case of an add whose vertex or edge the earlier attempt created, and another transaction then
  * removed: the key holds that transaction's tombstone, with no trace of the token. So an add finding its key a
  * tombstone of another transaction fails `CommitOutcomeUnknown` too (`CommitAttempt`), unless the key is at the
  * revision the first attempt of unknown outcome read of it. Every attempt before that one collided, so its reads
  * precede any commit of the transaction's: the same revision proves that no attempt of the transaction wrote the key
  * since, and the add proceeds over the tombstone. A key absent then and absent now proceeds too: had an attempt
  * created the id and another transaction removed it, its tombstone is not deleted before the deletion floor
  * (`TombstoneCleanupSettings.floor`), which no retry outlives (`CommitLoop.UnknownOutcomeDeadline`).
  */
private[commit] object Recognition:

  enum Result:
    /** An earlier attempt committed */
    case Committed
    /** The operations left to apply, and the index keys of the removals taken as applied */
    case Remaining(ops: Vector[Operation], applied: Set[(IndexRef, Key)])

  def recognise(db: GraphDatabase, ops: Vector[Operation], token: UUID)(using ExecutionContext): Future[Result] =
    val reads = db.reads
    val addedVertices = ops.collect { case Operation.AddVertex(id, _, _) => id }.distinct
    val addedEdges = ops.collect { case Operation.AddEdge(id, _, _, _, _) => id }.distinct
    // A removal of an id the operations added before it removes their own vertex or edge, not a stored one
    def addedBefore(i: Int, id: GraphId, vertex: Boolean) = ops.take(i).exists:
      case Operation.AddVertex(v, _, _) => vertex && v == id
      case Operation.AddEdge(e, _, _, _, _) => !vertex && e == id
      case _ => false
    val storedRemovals = ops.zipWithIndex.filter:
      case (Operation.RemoveVertex(id), i) => !addedBefore(i, id, true)
      case (Operation.RemoveEdge(id), i) => !addedBefore(i, id, false)
      case _ => false
    val removedVertices = storedRemovals.collect { case (Operation.RemoveVertex(id), _) => id }.distinct
    val removedEdges = storedRemovals.collect { case (Operation.RemoveEdge(id), _) => id }.distinct
    def entries(kind: IndexKind, ids: Vector[GraphId]) =
      Future.sequence(ids.map(id => reads.indexEntry(kind, id).map(id -> _)))
    for
      ownVertex <- Future.sequence(addedVertices.map(id => reads.vertex(id).map(_.exists(_.record.token == token))))
      // Read whether or not an end of it is being removed: that removal may have started after the earlier attempt
      ownEdge <- Future.sequence(addedEdges.map: id =>
        ObjectReads.rereadOnRemoval(reads.edgeOutPointer(id).flatMap(_.fold(Future.successful(None)): ptr =>
          reads.edgeAtUnfiltered(ptr, id, token))).map(_.isDefined))
      vertexEntries <- entries(IndexKind.Vertex, removedVertices)
      edgeEntries <- entries(IndexKind.Edge, removedEdges)
    yield
      def ownTombstone(e: Option[ReadIndexEntry]) = e.exists(_.entry == IndexEntry.Removed(token))
      def gone(es: Vector[(GraphId, Option[ReadIndexEntry])]) = es.filter(_._2.flatMap(_.entry.live).isEmpty).map(_._1)
      if (ownVertex ++ ownEdge).contains(true) || (vertexEntries ++ edgeEntries).exists(e => ownTombstone(e._2)) then
        Result.Committed
      else
        val goneVertices = gone(vertexEntries).toSet
        val goneEdges = gone(edgeEntries).toSet
        val applied = storedRemovals.collect:
          case (Operation.RemoveVertex(id), i) if goneVertices.contains(id) => i -> (IndexKind.Vertex, id)
          case (Operation.RemoveEdge(id), i) if goneEdges.contains(id) => i -> (IndexKind.Edge, id)
        .toMap
        val remaining = ops.zipWithIndex.filterNot((_, i) => applied.contains(i)).map(_._1)
        Result.Remaining(remaining,
          applied.values.map((kind, id) => (IndexRef.Index(kind), ObjectReads.idKey(id))).toSet)
