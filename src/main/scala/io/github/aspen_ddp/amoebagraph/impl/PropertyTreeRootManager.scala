package io.github.aspen_ddp.amoebagraph.impl

import io.github.aspen_ddp.aspen.client.AspenClient
import io.github.aspen_ddp.aspen.client.tkvl.{NoCache, RootManagerFactory, RootManagerTypeId, TierCache, TreeKind}
import io.github.aspen_ddp.aspen.common.objects.{KeyValueObjectPointer, LexicalKeyOrdering}

import java.util.UUID

/** The root manager of a property tree (`PropertyTree`), a vertex's or an edge's: a DataObjects tree of lexical keys,
  * rooted in the KeyValue host object `host`.
  *
  * A property tree is deleted, host and all, when its vertex or edge is removed, and finalization actions of earlier
  * writes to it may still be pending then: as `DeletableTreeRootManager` describes, they read the deleted tree as
  * empty and complete.
  *
  * Registered with Aspen through `AmoebaGraphTypes`, which every client of a database and every host must register.
  */
class PropertyTreeRootManager(client: AspenClient,
                              host: KeyValueObjectPointer,
                              cache: TierCache = TierCache.default())
  extends DeletableTreeRootManager(client, host, cache, TreeKind.DataObjects, LexicalKeyOrdering,
    "AmoebaGraph property tree"):

  def typeId: RootManagerTypeId = RootManagerTypeId(PropertyTreeRootManager.typeUUID)

object PropertyTreeRootManager extends RootManagerFactory:

  /** Persisted in finalization actions: never to change */
  val typeUUID: UUID = UUID.fromString("6F1C2B7E-3D84-4E0A-9B51-A2C7D04E8F13")

  def createRootManager(client: AspenClient, data: Array[Byte]): PropertyTreeRootManager =
    new PropertyTreeRootManager(client, KeyValueObjectPointer(data), NoCache)
