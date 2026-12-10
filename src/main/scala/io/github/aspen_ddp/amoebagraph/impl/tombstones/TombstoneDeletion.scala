package io.github.aspen_ddp.amoebagraph.impl.tombstones

import io.github.aspen_ddp.amoebagraph.GraphDatabase
import io.github.aspen_ddp.amoebagraph.impl.IndexKind
import io.github.aspen_ddp.amoebagraph.impl.records.{IndexEntry, RecordCodec}
import io.github.aspen_ddp.aspen.client.{Transaction, TransactionAborted, TransactionOutcomeUnknown}
import io.github.aspen_ddp.aspen.client.KeyValueObjectState.ValueState
import io.github.aspen_ddp.aspen.client.tkvl.KeyNotAtRevision
import io.github.aspen_ddp.aspen.common.objects.{Key, ObjectRevision}

import java.util.UUID
import scala.concurrent.{ExecutionContext, Future}
import scala.concurrent.duration.FiniteDuration

/** The rule that decides when an index tombstone may be deleted, and the transaction that deletes a batch of them */
object TombstoneDeletion:

  /** The token of the tombstone `state` holds, if it may be deleted: the entry is a tombstone, its token is not that
    * of a removal still in the removal register (its cleanup still needs the tombstone), and its timestamp is at
    * least `minAge` before `nowMillis`. A timestamp ahead of the local clock is a negative age, so is kept.
    */
  def deletable(state: ValueState, nowMillis: Long, minAge: FiniteDuration, registered: Set[UUID]): Option[UUID] =
    RecordCodec.decodeIndexEntry(state.value.bytes) match
      case IndexEntry.Removed(token)
        if !registered.contains(token) && nowMillis - state.timestamp.wallTime >= minAge.toMillis => Some(token)
      case _ => None

  /** Deletes `keys` from the tree of `kind` in one Aspen transaction, each requiring the revision it was read at, so a
    * key rewritten since (a tombstone overwritten by a new vertex) is never deleted. True if it committed; false if
    * it aborted, a key was not at its revision, or its outcome was unknown. Any other failure fails the future.
    */
  def deleteBatch(db: GraphDatabase, kind: IndexKind, keys: Vector[(Key, ObjectRevision)]): Future[Boolean] =
    given ExecutionContext = db.client.clientContext
    if keys.isEmpty then
      Future.successful(true)
    else
      db.client.transact: tx =>
        given Transaction = tx
        db.indexes.tree(kind).flatMap(_.prepareUpdates(Nil, Nil, deletesAtRevision = keys.toList))
      .map(_ => true)
      .recover:
        case _: TransactionAborted | _: KeyNotAtRevision | _: TransactionOutcomeUnknown => false

  /** The tokens of the removal register's entries: the removals whose cleanup has not finished */
  def registeredTokens(db: GraphDatabase): Future[Set[UUID]] =
    given ExecutionContext = db.client.clientContext
    db.reads.removals().map(_.entries.values.map(_.token).toSet)
