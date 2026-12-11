package io.github.aspen_ddp.amoebagraph.impl

import io.github.aspen_ddp.aspen.client.{AspenClient, ConflictingRequirements, InvalidObject, KeyValueObjectState,
  ObjectAllocator, Transaction}
import io.github.aspen_ddp.aspen.client.tkvl.{InitialNodeAlreadyExists, InvalidRoot, ListNode, NodeAllocator, NodeEncoding, Root, RootManager, RootState, SplitFinalizationAction, TierCache, TreeKind}
import io.github.aspen_ddp.aspen.common.objects.{Insert, Key, KeyOrdering, KeyValueObjectPointer, ObjectPointer, ObjectRevision, Value}
import io.github.aspen_ddp.aspen.common.transaction.{KeyValueUpdate, SharedKeyGuard}

import scala.concurrent.{ExecutionContext, Future}

/** The root manager of a tree that AmoebaGraph deletes, host and all, while finalization actions of earlier writes to
  * it (splits, joins, tail removals) may still be pending: a property tree (`PropertyTreeRootManager`), deleted with
  * its vertex or edge, and a label tree (`LabelTreeRootManager`), deleted by the sweep once empty. The root is kept
  * under `Indexes.RootKey` of the KeyValue host object `host`, as Aspen's `KVObjectRootManager` keeps it, which this
  * follows.
  *
  * The difference: the actions decode this root manager, and a host read that proves the host deleted
  * (`InvalidObject.provesDeletion`) reads, on their read paths (`getRoot`, `getRootNode`, `getFreshRootNode`), as an
  * empty tree of `kind` and `ordering`: they then complete instead of retrying forever. Write paths
  * (`prepareRootUpdate`, `createInitialNode`, `prepareRequireEmpty`, `prepareGuardEmpty`) and `readStoredRoot` still
  * fail on a deleted host.
  *
  * @param description names the tree in read descriptions, as in "AmoebaGraph property tree"
  * @param readsDeleted whether the read paths read a deleted host as an empty tree; false for a reader that must
  *                     tell a deleted tree from an empty one, which then fails as the write paths do
  */
abstract class DeletableTreeRootManager(val client: AspenClient,
                                        val host: KeyValueObjectPointer,
                                        val cache: TierCache,
                                        kind: TreeKind,
                                        ordering: KeyOrdering,
                                        description: String,
                                        readsDeleted: Boolean = true) extends RootManager:

  protected given ExecutionContext = client.clientContext

  private val treeKey: Key = Indexes.RootKey

  def getRoot(): Future[Root] = readState().map(_.root)

  def getRootNode(): Future[(Int, KeyOrdering, Option[ListNode])] =
    readState().map(rd => (rd.root.tier, rd.root.ordering, rd.node))

  def getFreshRootNode(): Future[(Int, KeyOrdering, Option[ListNode])] =
    readState(fresh = true).map(rd => (rd.root.tier, rd.root.ordering, rd.node))

  def readStoredRoot(): Future[Root] = readHostRoot().map(_._1)

  def getAllocatorForTier(tier: Int): Future[ObjectAllocator] =
    readState().flatMap(rd => rd.root.nodeAllocator.getAllocatorForTier(tier, rd.root.kind))

  def getMaxNodeSize(tier: Int): Future[Int] = readState().map(_.root.nodeAllocator.getMaxNodeSize(tier))

  def encode(): Array[Byte] = host.toArray

  def prepareRootUpdate(newTier: Int, onewRoot: Option[ObjectPointer])(using tx: Transaction): Future[Unit] =
    readState(fresh = true, tolerateDeletion = false).map: rd =>
      val data = rd.root.copy(tier = newTier, orootObject = onewRoot).encode()
      tx.update(host, None, None, KeyValueUpdate.KeyRevision(treeKey, rd.revision) :: Nil, Insert(treeKey, data) :: Nil)

  /** As `KVObjectRootManager.prepareRequireEmpty` */
  override def prepareRequireEmpty()(using tx: Transaction): Future[Boolean] =
    readState(fresh = true, tolerateDeletion = false).map: rd =>
      if rd.node.isDefined then
        false
      else
        RootManager.updateInitialRoot(host, tx):
          tx.update(host, None, None, KeyValueUpdate.KeyRevision(treeKey, rd.revision) :: Nil, Nil)
        true

  /** As `KVObjectRootManager.prepareGuardEmpty`: a shared guard on the root key at its revision as read fresh, so any
    * number of transactions may guard one empty tree at once, and only the first node's creation collides with them.
    * A deleted host fails, as on the other write paths
    */
  override def prepareGuardEmpty()(using tx: Transaction): Future[Boolean] =
    readState(fresh = true, tolerateDeletion = false).map: rd =>
      if rd.node.isDefined then
        false
      else
        // Aborts if refused (another guard of the host by this transaction contradicts it), as Aspen's does
        try tx.guardKeys(host, None, List(SharedKeyGuard.Item.Present(treeKey, rd.revision)))
        catch case err: ConflictingRequirements => tx.abortAndThrow(err)
        true

  /** As `KVObjectRootManager.createInitialNode`: commits only while the tree is still empty */
  def createInitialNode(contents: Map[Key, Value])(using tx: Transaction): Future[Unit] =
    def onSplit(newMinimum: Key, newNode: ObjectPointer): Future[Unit] =
      SplitFinalizationAction.addToTransaction(this, 1, newMinimum, newNode, tx)
      Future.unit
    for
      RootState(root, rootRevision, onode, _) <- readState(fresh = true, tolerateDeletion = false)
      // A concurrent creator may have won; checked before allocating so that a loser stages nothing
      _ = if onode.isDefined then tx.abortAndThrow(InitialNodeAlreadyExists())
      alloc <- root.nodeAllocator.getAllocatorForTier(0, root.kind)
      rptr <- NodeEncoding(root.kind).allocateChain(alloc, root.ordering, contents,
        root.nodeAllocator.getMaxNodeSize(0), onSplit)
    yield
      val newRoot = Root(0, root.ordering, Some(rptr), root.nodeAllocator, root.kind)
      RootManager.updateInitialRoot(host, tx):
        tx.update(host, None, None, KeyValueUpdate.KeyRevision(treeKey, rootRevision) :: Nil,
          Insert(treeKey, newRoot.encode()) :: Nil)

  /** The root state, cached unless `fresh`. With `tolerateDeletion`, a host proven deleted reads as an empty tree,
    * which is never cached
    */
  protected def readState(fresh: Boolean = false, tolerateDeletion: Boolean = readsDeleted): Future[RootState] =
    val read = RootManager.cachedRead(cache, fresh):
      RootManager.readRootState(
        readHost = () => readHostRoot(),
        readNode = (root, rootObject) => NodeEncoding(root.kind).read(client, rootObject, Key.AbsoluteMinimum,
          root.ordering, s"Root node of $description ${host.id}"))
    if !tolerateDeletion then
      read
    else
      read.recover:
        case e: InvalidObject if e.provesDeletion && e.pointer.id == host.id => deleted

  /** The state a deleted tree reads as: empty, of the tree's kind and ordering, never cached */
  private def deleted: RootState =
    RootState(Root(0, ordering, None, new NodeAllocator(client, Nil), kind), ObjectRevision.Null, None,
      cacheable = false)

  /** The root as stored in the host and the revision of its key */
  private def readHostRoot(): Future[(Root, ObjectRevision)] =
    client.read(host, s"Host of $description ${host.id}").map(decodeRoot)(using ExecutionContext.parasitic)

  private def decodeRoot(container: KeyValueObjectState): (Root, ObjectRevision) =
    container.contents.get(treeKey) match
      case None => throw new InvalidRoot
      case Some(v) =>
        try (Root(client, v.value.bytes), v.revision)
        catch case cause: Throwable => throw new InvalidRoot(cause)
