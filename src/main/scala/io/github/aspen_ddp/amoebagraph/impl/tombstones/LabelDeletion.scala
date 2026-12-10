package io.github.aspen_ddp.amoebagraph.impl.tombstones

import io.github.aspen_ddp.amoebagraph.GraphDatabase
import io.github.aspen_ddp.amoebagraph.impl.{Allocation, IndexKind, Indexes}
import io.github.aspen_ddp.aspen.client.{InvalidObject, KeyValueObjectState, Transaction, TransactionAborted, TransactionOutcomeUnknown}
import io.github.aspen_ddp.aspen.client.KeyValueObjectState.ValueState
import io.github.aspen_ddp.aspen.client.tkvl.{KeyNotAtRevision, TieredKeyValueList}
import io.github.aspen_ddp.aspen.common.objects.{Key, KeyValueObjectPointer, ObjectRevision}

import java.util.concurrent.atomic.{AtomicBoolean, AtomicReference}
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
    * Walks the tree's entries up to the first: one found is `NotEmpty` at once. Only a tree that looks empty has every
    * node read (`foreachNode`), each for its revision, refcount and contents; then `afterRead` runs (tests commit a
    * racing transaction there), then one transaction:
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
    * The tier-0 nodes deleted are those read before `afterRead`; the lock is on those `prepareRequireEmpty` reads
    * afresh. A tier-0 node split off in between, and emptied again before the lock's read, is locked but not
    * deleted: an unreachable empty object once the label key is gone. No entry can be lost that way, as any entry
    * fails the lock.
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

  /** The host and every node of the tree, or the outcome that ends the deletion before its transaction. A first walk of
    * the entries stops at the first one: a tree holding one is `NotEmpty` without its nodes being walked, so a large
    * live label costs a sweep one node read or so. A host without a root key is no label tree host as read: `Raced`
    */
  private def readTree(db: GraphDatabase, host: KeyValueObjectPointer)
                      (using ExecutionContext): Future[Either[Outcome, (KeyValueObjectState, Vector[ReadNode])]] =
    db.client.read(host).flatMap: hostState =>
      if !hostState.contents.contains(Indexes.RootKey) then
        Future.successful(Left(Outcome.Raced))
      else
        db.indexes.labelTree(host).flatMap: tree =>
          holdsEntry(tree).flatMap:
            case true => Future.successful(Left(Outcome.NotEmpty))
            case false => readNodes(db, tree).map(_.map(hostState -> _))

  /** Whether the tree holds an entry, walking it only up to the first */
  private def holdsEntry(tree: TieredKeyValueList)(using ExecutionContext): Future[Boolean] =
    val seen = AtomicBoolean(false)
    tree.foreach((_, _, _) => Future.successful(seen.set(true)), stopWhen = () => seen.get).map(_ => seen.get)

  /** Every node of the tree, each read, or the outcome that ends the deletion */
  private def readNodes(db: GraphDatabase, tree: TieredKeyValueList)
                       (using ExecutionContext): Future[Either[Outcome, Vector[ReadNode]]] =
    val pointers = AtomicReference(Vector.empty[(Int, KeyValueObjectPointer)])
    tree.foreachNode((tier, ptr) => Future.successful(pointers.updateAndGet(_ :+ (tier -> ptr)))).flatMap: walk =>
      val found = pointers.get
      if !walk.complete then
        Future.successful(Left(Outcome.Raced))
      else if 1 + found.size > MaxObjects then
        Future.successful(Left(Outcome.TooLarge))
      else
        Future.sequence(found.map((tier, ptr) => db.client.read(ptr).map(ReadNode(tier, ptr, _)))).map: nodes =>
          if nodes.exists(n => n.tier == 0 && n.state.contents.nonEmpty) then
            Left(Outcome.NotEmpty)
          else
            Right(nodes)

  private def delete(db: GraphDatabase, kind: IndexKind, key: Key, keyRevision: ObjectRevision,
                     host: KeyValueObjectPointer, hostState: KeyValueObjectState, nodes: Vector[ReadNode])
                    (using ExecutionContext): Future[Outcome] =
    db.client.transact: tx =>
      given Transaction = tx
      for
        index <- db.indexes.tree(kind)
        _ <- index.prepareUpdates(Nil, Nil, deletesAtRevision = List(key -> keyRevision))
        tree <- db.indexes.labelTree(host)
        // A label tree always has a root node (its host is created holding entries): the lock path always applies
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
