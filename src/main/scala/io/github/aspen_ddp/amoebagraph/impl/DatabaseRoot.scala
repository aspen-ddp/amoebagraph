package io.github.aspen_ddp.amoebagraph.impl

import io.github.aspen_ddp.amoebagraph.DatabaseConfig
import io.github.aspen_ddp.aspen.client.KeyValueObjectState
import io.github.aspen_ddp.aspen.common.objects.{Key, KeyValueObjectPointer, Value}
import io.github.aspen_ddp.aspen.common.util.{byte2uuid, uuid2byte}

import java.util.UUID

/** The content of a database's root KeyValue object: its uuid, its configuration, the hosts of its four indexes, its
  * removal register, its index catalog, and
  * the host of its users tree, absent until the first user is added (`users.UserStore`)
  */
final case class DatabaseRoot(uuid: UUID, config: DatabaseConfig, indexHosts: Map[IndexKind, KeyValueObjectPointer],
                        removalRegister: KeyValueObjectPointer, users: Option[KeyValueObjectPointer],
                        indexCatalog: KeyValueObjectPointer):

  def content: Map[Key, Value] =
    Map(
      DatabaseRoot.UuidKey -> Value(uuid2byte(uuid)),
      DatabaseRoot.ConfigKey -> Value(config.encode()),
      DatabaseRoot.RemovalRegisterKey -> Value(removalRegister.toArray),
      DatabaseRoot.IndexCatalogKey -> Value(indexCatalog.toArray)
    ) ++ indexHosts.map((kind, host) => DatabaseRoot.indexKey(kind) -> Value(host.toArray)) ++
      users.map(host => DatabaseRoot.UsersKey -> Value(host.toArray))

object DatabaseRoot:
  val UuidKey: Key = Key("uuid")
  val ConfigKey: Key = Key("config")
  val RemovalRegisterKey: Key = Key("removal-register")
  val UsersKey: Key = Key("users")
  val IndexCatalogKey: Key = Key("index-catalog")

  def indexKey(kind: IndexKind): Key = kind match
    case IndexKind.Vertex => Key("vertex-index")
    case IndexKind.Edge => Key("edge-index")
    case IndexKind.VertexLabel => Key("vertex-label-index")
    case IndexKind.EdgeLabel => Key("edge-label-index")

  def decode(kvos: KeyValueObjectState): DatabaseRoot =
    def bytes(key: Key): Array[Byte] = kvos.contents(key).value.bytes
    if !kvos.contents.contains(RemovalRegisterKey) then
      throw IllegalStateException("the database predates the removal register; create it again")
    if !kvos.contents.contains(IndexCatalogKey) then
      throw IllegalStateException("the database predates property indexes; create it again")
    DatabaseRoot(
      byte2uuid(bytes(UuidKey)),
      DatabaseConfig.decode(bytes(ConfigKey)),
      IndexKind.values.map(kind => kind -> KeyValueObjectPointer(bytes(indexKey(kind)))).toMap,
      KeyValueObjectPointer(bytes(RemovalRegisterKey)),
      kvos.contents.get(UsersKey).map(vs => KeyValueObjectPointer(vs.value.bytes)),
      KeyValueObjectPointer(bytes(IndexCatalogKey))
    )
