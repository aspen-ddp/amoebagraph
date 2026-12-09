package io.github.aspen_ddp.amoebagraph.impl

import io.github.aspen_ddp.amoebagraph.DatabaseConfig
import io.github.aspen_ddp.amoebagraph.error.InvalidConfig
import io.github.aspen_ddp.aspen.client.tkvl.NodeAllocator

/** The configuration with the limits of the allocators applied.
  *
  * @param config the configuration, with absoluteValueLimit capped at objectLimit and indexTreeNodeSize capped by the
  *               index allocator
  * @param objectLimit the effective per-object size limit of the node allocator
  * @param indexNodeSize the size of index tree nodes, as the index allocator can hold them
  */
final case class Limits(config: DatabaseConfig, objectLimit: Int, indexNodeSize: Int)

object Limits:
  val DefaultObjectLimit: Int = 10 * 1024 * 1024

  def from(config: DatabaseConfig, nodeMaxObjectSize: Option[Int], indexKvNodeLimit: Option[Int]): Either[InvalidConfig, Limits] =
    val objectLimit = nodeMaxObjectSize.fold(DefaultObjectLimit)(m => math.min(m, DefaultObjectLimit))

    val positive = List(
      "vertexEmbeddedPropertiesLimit" -> config.vertexEmbeddedPropertiesLimit,
      "edgeEmbeddedPropertiesLimit" -> config.edgeEmbeddedPropertiesLimit,
      "propertyTreeNodeSize" -> config.propertyTreeNodeSize,
      "indexTreeNodeSize" -> config.indexTreeNodeSize,
      "propertyKeyLimit" -> config.propertyKeyLimit,
      "embeddedValueLimit" -> config.embeddedValueLimit,
      "absoluteValueLimit" -> config.absoluteValueLimit
    )
    val fitting = List(
      "vertexEmbeddedPropertiesLimit" -> config.vertexEmbeddedPropertiesLimit,
      "edgeEmbeddedPropertiesLimit" -> config.edgeEmbeddedPropertiesLimit,
      "embeddedValueLimit" -> config.embeddedValueLimit,
      "propertyTreeNodeSize" -> config.propertyTreeNodeSize
    )

    positive.find(_._2 <= 0) match
      case Some((name, v)) => Left(InvalidConfig(s"$name must be positive, not $v"))
      case None =>
        fitting.find(_._2 > objectLimit) match
          case Some((name, v)) =>
            Left(InvalidConfig(s"$name of $v bytes exceeds the node allocator's object limit of $objectLimit bytes"))
          case None =>
            val indexNodeSize = NodeAllocator.fittingNodeSize(config.indexTreeNodeSize, indexKvNodeLimit)
            val capped = config.copy(
              absoluteValueLimit = math.min(config.absoluteValueLimit, objectLimit),
              indexTreeNodeSize = indexNodeSize
            )
            Right(Limits(capped, objectLimit, indexNodeSize))
