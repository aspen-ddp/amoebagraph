package io.github.aspen_ddp.amoebagraph.impl

import io.github.aspen_ddp.aspen.client.{AspenClient, ObjectAllocator, Transaction}
import io.github.aspen_ddp.aspen.client.tkvl.{KVObjectRootManager, NodeAllocator, Root, TieredKeyValueList}
import io.github.aspen_ddp.aspen.common.objects.{ByteArrayKeyOrdering, Key, KeyValueObjectPointer, Value}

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

  /** The tree of the label whose host is `host` */
  def labelTree(host: KeyValueObjectPointer): Future[TieredKeyValueList] =
    new KVObjectRootManager(client, Indexes.RootKey, host).getTree()

  /** Allocates the host of a new label's tree, holding `entries`. The caller stores the host's pointer in the same
    * transaction
    */
  def newLabelHost(entries: Map[Key, Value])(using Transaction): Future[KeyValueObjectPointer] =
    Indexes.newHost(client, indexAllocator, nodeSize, entries)

object Indexes:
  val RootKey: Key = Key("root")

  /** Allocates a host whose tree, of nodes of `nodeSize` from `indexAllocator`, already holds `entries`, so the host is
    * written once in the transaction. The caller stores the host's pointer in the same transaction
    */
  def newHost(client: AspenClient, indexAllocator: ObjectAllocator, nodeSize: Int, entries: Map[Key, Value])
             (using Transaction): Future[KeyValueObjectPointer] =
    given ExecutionContext = client.clientContext
    val nodeAllocator = new NodeAllocator(client, List(indexAllocator.allocatorId -> nodeSize))
    for
      root <- Root.create(client, ByteArrayKeyOrdering, nodeAllocator, entries)
      host <- indexAllocator.allocateKeyValueObject(Map(RootKey -> Value(root.encode())))
    yield
      host
