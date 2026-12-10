package io.github.aspen_ddp.amoebagraph.cmdline

import io.github.aspen_ddp.amoebagraph.{DatabaseConfig, GraphDatabase}
import io.github.aspen_ddp.amoebagraph.error.{DatabaseNameInUse, InvalidConfig}
import io.github.aspen_ddp.aspen.client.AspenClient
import io.github.aspen_ddp.aspen.cmdline.{CommandSupport, ConfigError}

import java.util.UUID
import scala.concurrent.{ExecutionContext, Future}

object CreateCommand:

  /** The size options of `create`, by name, with the DatabaseConfig they change */
  val SizeOptions: List[(String, (DatabaseConfig, Int) => DatabaseConfig)] = List(
    "vertex-embedded" -> ((c, n) => c.copy(vertexEmbeddedPropertiesLimit = n)),
    "edge-embedded" -> ((c, n) => c.copy(edgeEmbeddedPropertiesLimit = n)),
    "property-tree-node" -> ((c, n) => c.copy(propertyTreeNodeSize = n)),
    "index-node" -> ((c, n) => c.copy(indexTreeNodeSize = n)),
    "key-limit" -> ((c, n) => c.copy(propertyKeyLimit = n)),
    "embedded-value" -> ((c, n) => c.copy(embeddedValueLimit = n)),
    "absolute-value" -> ((c, n) => c.copy(absoluteValueLimit = n)))

  /** Creates the database `name` and yields its UUID. The allocators are names or UUIDs of storage pools or allocation
    * groups; `index` and `node` not given are `allocator`. `sizes` are in bytes, by the names of `SizeOptions`; the
    * sizes not given keep the DatabaseConfig defaults. What the user got wrong fails with a one-line ConfigError
    */
  def create(client: AspenClient, name: String, allocator: String, index: Option[String], node: Option[String],
             sizes: Map[String, Int]): Future[UUID] =
    given ExecutionContext = client.clientContext

    val unknown = sizes.keys.filterNot(k => SizeOptions.exists(_._1 == k)).toList.sorted
    if unknown.nonEmpty then
      Future.failed(ConfigError(s"Unknown size option ${unknown.map(k => s"'$k'").mkString(", ")}"))
    else
      val fcreated = for
        indexId <- CommandSupport.allocatorId(client, index.getOrElse(allocator))
        nodeId <- CommandSupport.allocatorId(client, node.getOrElse(allocator))
        config = SizeOptions.foldLeft(DatabaseConfig(indexId, nodeId)):
          case (c, (key, set)) => sizes.get(key).fold(c)(set(c, _))
        db <- GraphDatabase.create(client, name, config)
      yield
        db.uuid

      fcreated.recover:
        case err: DatabaseNameInUse => throw ConfigError(err.getMessage)
        case err: InvalidConfig => throw ConfigError(oneLine(err.getMessage))

  private def oneLine(text: String): String = text.linesIterator.map(_.trim).filter(_.nonEmpty).mkString(" ")
