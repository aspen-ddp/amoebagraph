package io.github.aspen_ddp.amoebagraph.impl

import io.github.aspen_ddp.aspen.client.{AspenClient, InvalidObject, KeyValueObjectState, ObjectAllocator, Transaction}
import io.github.aspen_ddp.aspen.client.tkvl.{InvalidRoot, ListNode, NoCache, NodeAllocator, NodeEncoding, Root, RootManager, RootManagerFactory, RootManagerTypeId, RootState, SplitFinalizationAction, TierCache, TreeKind}
import io.github.aspen_ddp.aspen.common.objects.{Insert, Key, KeyOrdering, KeyValueObjectPointer, LexicalKeyOrdering, ObjectPointer, ObjectRevision, Value}
import io.github.aspen_ddp.aspen.common.transaction.KeyValueUpdate

import java.util.UUID
import scala.concurrent.{ExecutionContext, Future}

/** The root manager of a property tree (`PropertyTree`), a vertex's or an edge's: the root under `Indexes.RootKey` of
  * the KeyValue host object `host`, as Aspen's `KVObjectRootManager` keeps it, which this follows.
  *
  * The difference: a property tree is deleted, host and all, when its vertex or edge is removed, and finalization
  * actions of earlier writes to it (splits, joins, tail removals) may still be pending then. They decode this root
  * manager, and a host read that proves the host deleted (`InvalidObject.provesDeletion`) reads, on their read paths
  * (`getRoot`, `getRootNode`, `getFreshRootNode`), as an empty tree: they then complete instead of retrying forever.
  * Write paths (`prepareRootUpdate`, `createInitialNode`, `prepareRequireEmpty`) and `readStoredRoot` still fail on a
  * deleted host.
  *
  * Registered with Aspen through `AmoebaGraphTypes`, which every client of a database and every host must register.
  */
class PropertyTreeRootManager(val client: AspenClient,
                              val host: KeyValueObjectPointer,
                              val cache: TierCache = TierCache.default()) extends RootManager:

  private given ExecutionContext = client.clientContext

  private val treeKey: Key = Indexes.RootKey

  def typeId: RootManagerTypeId = RootManagerTypeId(PropertyTreeRootManager.typeUUID)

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

  /** As `KVObjectRootManager.createInitialNode`: commits only while the tree is still empty */
  def createInitialNode(contents: Map[Key, Value])(using tx: Transaction): Future[Unit] =
    def onSplit(newMinimum: Key, newNode: ObjectPointer): Future[Unit] =
      SplitFinalizationAction.addToTransaction(this, 1, newMinimum, newNode, tx)
      Future.unit
    for
      RootState(root, rootRevision, onode, _) <- readState(fresh = true, tolerateDeletion = false)
      // A concurrent creator may have won; checked before allocating so that a loser stages nothing
      _ = if onode.isDefined then tx.abortAndThrow(new Exception("Initial TKVL node already exists."))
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
  private def readState(fresh: Boolean = false, tolerateDeletion: Boolean = true): Future[RootState] =
    val read = RootManager.cachedRead(cache, fresh):
      RootManager.readRootState(
        readHost = () => readHostRoot(),
        readNode = (root, rootObject) => NodeEncoding(root.kind).read(client, rootObject, Key.AbsoluteMinimum,
          root.ordering, s"Root node of AmoebaGraph property tree ${host.id}"))
    if !tolerateDeletion then
      read
    else
      read.recover:
        case e: InvalidObject if e.provesDeletion && e.pointer.id == host.id => PropertyTreeRootManager.deleted(client)

  /** The root as stored in the host and the revision of its key */
  private def readHostRoot(): Future[(Root, ObjectRevision)] =
    client.read(host, s"Host of AmoebaGraph property tree ${host.id}").map(decodeRoot)(using ExecutionContext.parasitic)

  private def decodeRoot(container: KeyValueObjectState): (Root, ObjectRevision) =
    container.contents.get(treeKey) match
      case None => throw new InvalidRoot
      case Some(v) =>
        try (Root(client, v.value.bytes), v.revision)
        catch case cause: Throwable => throw new InvalidRoot(cause)

object PropertyTreeRootManager extends RootManagerFactory:

  /** Persisted in finalization actions: never to change */
  val typeUUID: UUID = UUID.fromString("6F1C2B7E-3D84-4E0A-9B51-A2C7D04E8F13")

  def createRootManager(client: AspenClient, data: Array[Byte]): PropertyTreeRootManager =
    new PropertyTreeRootManager(client, KeyValueObjectPointer(data), NoCache)

  /** The state a deleted tree reads as: empty, of the kind and ordering of every property tree, never cached */
  private def deleted(client: AspenClient): RootState =
    RootState(Root(0, LexicalKeyOrdering, None, new NodeAllocator(client, Nil), TreeKind.DataObjects),
      ObjectRevision.Null, None, cacheable = false)
