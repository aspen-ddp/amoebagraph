package io.github.aspen_ddp.amoebagraph.impl

import io.github.aspen_ddp.amoebagraph.DatabaseConfig
import io.github.aspen_ddp.aspen.client.KeyValueObjectState
import io.github.aspen_ddp.aspen.common.objects.{Key, KeyValueObjectPointer, Value}
import io.github.aspen_ddp.aspen.common.util.{byte2uuid, uuid2byte}

import java.util.UUID

/** The content of a database's root KeyValue object: its uuid, its configuration and the hosts of its four indexes */
final case class DatabaseRoot(uuid: UUID, config: DatabaseConfig, indexHosts: Map[IndexKind, KeyValueObjectPointer]):

  def content: Map[Key, Value] =
    Map(
      DatabaseRoot.UuidKey -> Value(uuid2byte(uuid)),
      DatabaseRoot.ConfigKey -> Value(config.encode())
    ) ++ indexHosts.map((kind, host) => DatabaseRoot.indexKey(kind) -> Value(host.toArray))

object DatabaseRoot:
  val UuidKey: Key = Key("uuid")
  val ConfigKey: Key = Key("config")

  def indexKey(kind: IndexKind): Key = kind match
    case IndexKind.Vertex => Key("vertex-index")
    case IndexKind.Edge => Key("edge-index")
    case IndexKind.VertexLabel => Key("vertex-label-index")
    case IndexKind.EdgeLabel => Key("edge-label-index")

  def decode(kvos: KeyValueObjectState): DatabaseRoot =
    def bytes(key: Key): Array[Byte] = kvos.contents(key).value.bytes
    DatabaseRoot(
      byte2uuid(bytes(UuidKey)),
      DatabaseConfig.decode(bytes(ConfigKey)),
      IndexKind.values.map(kind => kind -> KeyValueObjectPointer(bytes(indexKey(kind)))).toMap
    )
