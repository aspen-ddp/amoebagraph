package io.github.aspen_ddp.amoebagraph.impl.index

import io.github.aspen_ddp.amoebagraph.impl.DeletableTreeRootManager
import io.github.aspen_ddp.aspen.client.AspenClient
import io.github.aspen_ddp.aspen.client.tkvl.{NoCache, RootManagerFactory, RootManagerTypeId, TierCache, TieredKeyValueList, TreeKind}
import io.github.aspen_ddp.aspen.common.objects.{ByteArrayKeyOrdering, KeyValueObjectPointer}

import java.util.UUID
import scala.concurrent.Future

/** The root manager of a property index's tree (`IndexTrees`): a KeyValueObjects tree of byte-array keys, under
  * unsigned byte order as `IndexKeys` needs, rooted in the KeyValue host object `host`, which also holds the build's
  * progress (`IndexTrees.BuildKey`).
  *
  * A dropped index's tree is deleted, host and all, and finalization actions of earlier writes to it may still be
  * pending then: as `DeletableTreeRootManager` describes, they read the deleted tree as empty and complete.
  *
  * Registered with Aspen through `AmoebaGraphTypes`, which every client of a database and every host must register.
  *
  * @param readsDeleted as `DeletableTreeRootManager`: false for a lookup, which must not take a tree deleted under it
  *                     for the end of its walk (`IndexTrees.lookupTree`)
  */
class IndexTreeRootManager(client: AspenClient,
                           host: KeyValueObjectPointer,
                           cache: TierCache = TierCache.default(),
                           readsDeleted: Boolean = true)
  extends DeletableTreeRootManager(client, host, cache, TreeKind.KeyValueObjects, ByteArrayKeyOrdering,
    "AmoebaGraph property index tree", readsDeleted):

  def typeId: RootManagerTypeId = RootManagerTypeId(IndexTreeRootManager.typeUUID)

  /** The tree, its root read first, as `KVObjectRootManager.getTree` */
  def getTree(): Future[TieredKeyValueList] = readState().map(_ => new TieredKeyValueList(client, this))

object IndexTreeRootManager extends RootManagerFactory:

  /** Persisted in finalization actions: never to change */
  val typeUUID: UUID = UUID.fromString("5b0f6f9e-3c0a-4f3e-9d6e-2a7c1e4b8d10")

  def createRootManager(client: AspenClient, data: Array[Byte]): IndexTreeRootManager =
    new IndexTreeRootManager(client, KeyValueObjectPointer(data), NoCache)
