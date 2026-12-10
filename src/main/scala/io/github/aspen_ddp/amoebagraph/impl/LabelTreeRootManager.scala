package io.github.aspen_ddp.amoebagraph.impl

import io.github.aspen_ddp.aspen.client.AspenClient
import io.github.aspen_ddp.aspen.client.tkvl.{NoCache, RootManagerFactory, RootManagerTypeId, TierCache, TieredKeyValueList, TreeKind}
import io.github.aspen_ddp.aspen.common.objects.{ByteArrayKeyOrdering, KeyValueObjectPointer}

import java.util.UUID
import scala.concurrent.Future

/** The root manager of a label's tree (`Indexes.labelTree`): a KeyValueObjects tree of byte-array keys, rooted in the
  * KeyValue host object `host`, as Aspen's `KVObjectRootManager` keeps it.
  *
  * The sweep deletes an empty label's tree, host and all (`tombstones.LabelDeletion`), and finalization actions of
  * earlier writes to it may still be pending then: as `DeletableTreeRootManager` describes, they read the deleted tree
  * as empty and complete.
  *
  * Registered with Aspen through `AmoebaGraphTypes`, which every client of a database and every host must register.
  */
class LabelTreeRootManager(client: AspenClient,
                           host: KeyValueObjectPointer,
                           cache: TierCache = TierCache.default())
  extends DeletableTreeRootManager(client, host, cache, TreeKind.KeyValueObjects, ByteArrayKeyOrdering,
    "AmoebaGraph label tree"):

  def typeId: RootManagerTypeId = RootManagerTypeId(LabelTreeRootManager.typeUUID)

  /** The tree, its root read first, as `KVObjectRootManager.getTree` */
  def getTree(): Future[TieredKeyValueList] = readState().map(_ => new TieredKeyValueList(client, this))

object LabelTreeRootManager extends RootManagerFactory:

  /** Persisted in finalization actions: never to change */
  val typeUUID: UUID = UUID.fromString("AB176526-B83B-4D00-A47B-069634ACA978")

  def createRootManager(client: AspenClient, data: Array[Byte]): LabelTreeRootManager =
    new LabelTreeRootManager(client, KeyValueObjectPointer(data), NoCache)
