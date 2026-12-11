package io.github.aspen_ddp.amoebagraph.impl

import io.github.aspen_ddp.aspen.client.{AspenClient, ObjectAllocator, Transaction}
import io.github.aspen_ddp.aspen.client.tkvl.{KVObjectRootManager, NodeAllocator, NodeEncoding, Root, RootManager, SplitFinalizationAction, TieredKeyValueList, TreeKind}
import io.github.aspen_ddp.aspen.common.objects.{ByteArrayKeyOrdering, Key, KeyOrdering, KeyValueObjectPointer, ObjectPointer, Value}

import java.util.concurrent.atomic.AtomicReference
import scala.concurrent.{ExecutionContext, Future}

/** The four indexes of a database, each a tree rooted in its own host object */
enum IndexKind:
  case Vertex, Edge, VertexLabel, EdgeLabel

/** A database's index trees and its label trees. Every tree is rooted under `Indexes.RootKey` of a small KeyValue host
  * object of its own, so that two trees whose roots change in one transaction never update one object twice.
  *
  * @param nodeSize the node size of every index and label tree
  */
class Indexes(client: AspenClient,
              hosts: Map[IndexKind, KeyValueObjectPointer],
              indexAllocator: ObjectAllocator,
              nodeSize: Int):

  private val managers: Map[IndexKind, KVObjectRootManager] =
    hosts.map((kind, host) => kind -> new KVObjectRootManager(client, Indexes.RootKey, host))

  def tree(kind: IndexKind): Future[TieredKeyValueList] = managers(kind).getTree()

  /** The tree of the label whose host is `host`. A host deleted with its empty tree (`tombstones.LabelDeletion`) opens
    * as an empty tree, which no write commits into (`LabelTreeRootManager`)
    */
  def labelTree(host: KeyValueObjectPointer): Future[TieredKeyValueList] =
    new LabelTreeRootManager(client, host).getTree()

  /** Allocates the host of a new label's tree, holding `entries`. The caller stores the host's pointer in the same
    * transaction
    */
  def newLabelHost(entries: Map[Key, Value])(using Transaction): Future[KeyValueObjectPointer] =
    Indexes.newTreeHost(client, indexAllocator, nodeSize, TreeKind.KeyValueObjects, ByteArrayKeyOrdering, entries,
      host => new LabelTreeRootManager(client, host))

object Indexes:
  val RootKey: Key = Key("root")

  /** Allocates the host of an index tree (never deleted), of nodes of `nodeSize` from `indexAllocator`, already
    * holding `entries`, so the host is written once in the transaction. The caller stores the host's pointer in the
    * same transaction
    */
  def newHost(client: AspenClient, indexAllocator: ObjectAllocator, nodeSize: Int, entries: Map[Key, Value])
             (using Transaction): Future[KeyValueObjectPointer] =
    newTreeHost(client, indexAllocator, nodeSize, TreeKind.KeyValueObjects, ByteArrayKeyOrdering, entries,
      host => new KVObjectRootManager(client, RootKey, host))

  /** Allocates the KeyValue host of a new tree of `kind`, its root under `RootKey`, whose tier-0 nodes, of at most
    * `nodeSize` bytes from `allocator`, already hold `entries`. Entries too many for one node are divided among a list
    * of nodes (Aspen's `NodeEncoding.allocateChain`), each linked from the one before it, the first from the root: as
    * a root manager's `createInitialNode` does, each node after the first is entered into tier 1 by a
    * `SplitFinalizationAction`, which needs the tree's root manager, `manager` of the host. The host's pointer is only
    * known once it is allocated, after the nodes, so those actions are added then. The caller stores the host's
    * pointer in the same transaction.
    *
    * `hostEntries` are further keys of the host, beside the root. With `firstNode`, a tree of no entries gets its
    * first node, empty, all the same: a tier's first node is never removed, so writes into the tree never update the
    * host (only finalization actions do, in transactions of their own), and a transaction writing into the tree may
    * also update the host's other keys
    */
  def newTreeHost(client: AspenClient, allocator: ObjectAllocator, nodeSize: Int, kind: TreeKind,
                  ordering: KeyOrdering, entries: Map[Key, Value], manager: KeyValueObjectPointer => RootManager,
                  hostEntries: Map[Key, Value] = Map(), firstNode: Boolean = false)
                 (using tx: Transaction): Future[KeyValueObjectPointer] =
    given ExecutionContext = client.clientContext
    val nodeAllocator = new NodeAllocator(client, List(allocator.allocatorId -> nodeSize))
    val laterNodes = AtomicReference(Vector.empty[(Key, ObjectPointer)])
    def chain(): Future[Option[ObjectPointer]] =
      if entries.isEmpty && !firstNode then
        Future.successful(None)
      else
        nodeAllocator.getAllocatorForTier(0, kind).flatMap: tier0 =>
          NodeEncoding(kind).allocateChain(tier0, ordering, entries, nodeSize, (minimum, node) =>
            laterNodes.updateAndGet(_ :+ (minimum -> node))
            Future.unit)
        .map(Some(_))
    for
      _ <- nodeAllocator.validate(kind)
      head <- chain()
      root = Root(0, ordering, head, nodeAllocator, kind)
      host <- allocator.allocateKeyValueObject(hostEntries + (RootKey -> Value(root.encode())))
    yield
      val mgr = manager(host)
      laterNodes.get.foreach((minimum, node) => SplitFinalizationAction.addToTransaction(mgr, 1, minimum, node, tx))
      host
