package io.github.aspen_ddp.amoebagraph.impl.index

import io.github.aspen_ddp.amoebagraph.impl.Indexes
import io.github.aspen_ddp.amoebagraph.impl.records.{BuildProgress, RecordCodec}
import io.github.aspen_ddp.aspen.client.{AspenClient, ObjectAllocator, Transaction}
import io.github.aspen_ddp.aspen.client.tkvl.{TieredKeyValueList, TreeKind}
import io.github.aspen_ddp.aspen.common.objects.{ByteArrayKeyOrdering, Insert, Key, KeyValueObjectPointer, ObjectRevision, Value}
import io.github.aspen_ddp.aspen.common.transaction.KeyValueUpdate

import scala.concurrent.{ExecutionContext, Future}

/** A build's progress as read from its index's host, with the revision of the `build` key */
final case class ReadProgress(progress: BuildProgress, revision: ObjectRevision)

/** The trees of property indexes. Each is a KeyValueObjects tree under unsigned byte order (`IndexTreeRootManager`),
  * rooted in a host object of its own, which also holds the build's progress under `BuildKey`. The tree has its first
  * node from the start (`newHost`), so a build step can write into the tree and update `BuildKey` in one transaction
  * without updating the host twice
  */
object IndexTrees:
  val BuildKey: Key = Key("build")

  def tree(client: AspenClient, host: KeyValueObjectPointer): Future[TieredKeyValueList] =
    new IndexTreeRootManager(client, host).getTree()

  /** The tree, for a lookup: a host deleted under the walk fails it with `InvalidObject` rather than reading as an
    * empty tree. A walk that finds a node deleted descends again from the root (a join may have moved its entries),
    * and a dropped index's tree, read as empty there, would end the walk early, answering in part
    */
  def lookupTree(client: AspenClient, host: KeyValueObjectPointer): Future[TieredKeyValueList] =
    new IndexTreeRootManager(client, host, readsDeleted = false).getTree()

  /** Allocates the host of a new, empty index tree, with its first node, of nodes of `nodeSize` from
    * `indexAllocator`, and the progress of a build not yet started. The caller stores the host's pointer in the same
    * transaction
    */
  def newHost(client: AspenClient, indexAllocator: ObjectAllocator, nodeSize: Int)
             (using Transaction): Future[KeyValueObjectPointer] =
    val notStarted = BuildProgress(started = false, labelHost = None, lastKey = None, indexed = 0)
    Indexes.newTreeHost(client, indexAllocator, nodeSize, TreeKind.KeyValueObjects, ByteArrayKeyOrdering, Map(),
      host => new IndexTreeRootManager(client, host),
      hostEntries = Map(BuildKey -> Value(RecordCodec.encode(notStarted))), firstNode = true)

  def readProgress(client: AspenClient, host: KeyValueObjectPointer): Future[ReadProgress] =
    given ExecutionContext = client.clientContext
    client.read(host).map: kvos =>
      val vs = kvos.contents.getOrElse(BuildKey,
        throw IllegalStateException(s"the index host ${host.id} holds no build progress"))
      ReadProgress(RecordCodec.decodeBuildProgress(vs.value.bytes), vs.revision)

  /** Writes `progress` at the `build` key's revision as read: the pin of a build step */
  def stageProgress(host: KeyValueObjectPointer, read: ReadProgress, progress: BuildProgress)
                   (using tx: Transaction): Unit =
    tx.update(host, None, None, KeyValueUpdate.KeyRevision(BuildKey, read.revision) :: Nil,
      Insert(BuildKey, RecordCodec.encode(progress)) :: Nil)
