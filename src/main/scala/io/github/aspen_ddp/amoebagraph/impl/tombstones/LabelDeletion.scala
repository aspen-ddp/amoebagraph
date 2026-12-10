package io.github.aspen_ddp.amoebagraph.impl.tombstones

import io.github.aspen_ddp.amoebagraph.GraphDatabase
import io.github.aspen_ddp.amoebagraph.impl.{Allocation, IndexKind, Indexes}
import io.github.aspen_ddp.aspen.client.{InvalidObject, KeyValueObjectState, Transaction, TransactionAborted, TransactionOutcomeUnknown}
import io.github.aspen_ddp.aspen.client.KeyValueObjectState.ValueState
import io.github.aspen_ddp.aspen.client.tkvl.KeyNotAtRevision
import io.github.aspen_ddp.aspen.common.objects.{Key, KeyValueObjectPointer, ObjectRevision}

import java.util.concurrent.atomic.AtomicReference
import scala.concurrent.{ExecutionContext, Future}
import scala.util.control.NoStackTrace

/** The deletion of an empty label's tree, its host and its entry in the label index, in one Aspen transaction */
object LabelDeletion:

  enum Outcome:
    /** The tree, its host and the label index entry were deleted */
    case Deleted
    /** The tree holds an entry, as read or when the transaction locked it: nothing was deleted */
    case NotEmpty
    /** The label key, the host or a node changed after it was read, or the outcome is unknown: nothing was deleted,
      * as far as is known. A later sweep tries again
      */
    case Raced
    /** The tree has more than `MaxObjects` objects, its host included: it is skipped */
    case TooLarge

  /** The most objects, the host and the nodes of every tier, one deletion reads and deletes */
  val MaxObjects: Int = 1000

  /** A node of the tree as read: its tier, and its state */
  private final case class ReadNode(tier: Int, pointer: KeyValueObjectPointer, state: KeyValueObjectState)

  /** The prepared transaction found the tree no longer empty: it is not committed */
  private object FilledSinceRead extends Exception("the label tree holds an entry") with NoStackTrace

  /** Deletes the tree of the label `key` of the label index of `kind` (`IndexKind.VertexLabel` or
    * `IndexKind.EdgeLabel`), its host and its index entry, if the tree is empty. `state` is the label key's value as
    * read from that index: the host's pointer, at `state.revision`.
    *
    * Reads the host and every node of the tree (`foreachNode`), each for its revision, refcount and contents, then runs
    * `afterRead` (tests commit a racing transaction there), then one transaction:
    *  - the label key is deleted at `state.revision` (`deletesAtRevision`): a commit inserting into the tree requires
    *    the key at the revision it read, so none commits after this one;
    *  - `prepareRequireEmpty` puts an empty `FullContentLock` on every tier-0 node, read afresh, which an insert
    *    committed or in flight fails. If an entry has arrived it returns false, and the transaction is failed before
    *    it commits: `NotEmpty`;
    *  - each tier-0 node's refcount is set to zero (the node already carries the lock's update), each upper-tier node
    *    is deleted at its revision (`Allocation.deleteAt`), and the host at its revision and its root key's revision
    *    (`Allocation.deleteTreeHost`).
    * The key's deletion is the pin; nothing is allocated.
    *
    * A failed transaction, a key not at `state.revision`, an unknown outcome, and a read proving the host or a node
    * deleted (by a deletion before this one, or a join) are `Raced`. Any other failure fails the future.
    */
  def deleteIfEmpty(db: GraphDatabase, kind: IndexKind, key: Key, state: ValueState,
                    afterRead: () => Future[Unit] = () => Future.unit): Future[Outcome] =
    given ExecutionContext = db.client.clientContext
    val host = KeyValueObjectPointer(state.value.bytes)
    readTree(db, host).flatMap:
      case Left(outcome) => Future.successful(outcome)
      case Right((hostState, nodes)) =>
        afterRead().flatMap(_ => delete(db, kind, key, state.revision, host, hostState, nodes))
    .recover:
      case FilledSinceRead => Outcome.NotEmpty
      case _: TransactionAborted | _: KeyNotAtRevision | _: TransactionOutcomeUnknown => Outcome.Raced
      case e: InvalidObject if e.provesDeletion => Outcome.Raced

  /** The host and every node of the tree, or the outcome that ends the deletion before its transaction */
  private def readTree(db: GraphDatabase, host: KeyValueObjectPointer)
                      (using ExecutionContext): Future[Either[Outcome, (KeyValueObjectState, Vector[ReadNode])]] =
    val pointers = AtomicReference(Vector.empty[(Int, KeyValueObjectPointer)])
    for
      hostState <- db.client.read(host)
      tree <- db.indexes.labelTree(host)
      walk <- tree.foreachNode((tier, ptr) => Future.successful(pointers.updateAndGet(_ :+ (tier -> ptr))))
      found = pointers.get
      nodes <-
        if !walk.complete || 1 + found.size > MaxObjects then
          Future.successful(Vector.empty)
        else
          Future.sequence(found.map((tier, ptr) => db.client.read(ptr).map(ReadNode(tier, ptr, _))))
    yield
      if !walk.complete then
        Left(Outcome.Raced)
      else if 1 + found.size > MaxObjects then
        Left(Outcome.TooLarge)
      else if nodes.exists(n => n.tier == 0 && n.state.contents.nonEmpty) then
        Left(Outcome.NotEmpty)
      else
        Right(hostState -> nodes)

  private def delete(db: GraphDatabase, kind: IndexKind, key: Key, keyRevision: ObjectRevision,
                     host: KeyValueObjectPointer, hostState: KeyValueObjectState, nodes: Vector[ReadNode])
                    (using ExecutionContext): Future[Outcome] =
    db.client.transact: tx =>
      given Transaction = tx
      for
        index <- db.indexes.tree(kind)
        _ <- index.prepareUpdates(Nil, Nil, deletesAtRevision = List(key -> keyRevision))
        tree <- db.indexes.labelTree(host)
        empty <- tree.prepareRequireEmpty()
      yield
        if !empty then
          throw FilledSinceRead
        nodes.foreach: n =>
          if n.tier == 0 then
            tx.setRefcount(n.pointer, n.state.refcount, n.state.refcount.setCount(0))
          else
            Allocation.deleteAt(n.pointer, n.state.revision, n.state.refcount)
        Allocation.deleteTreeHost(host, hostState.revision, hostState.contents(Indexes.RootKey).revision,
          hostState.refcount)
    .map(_ => Outcome.Deleted)
