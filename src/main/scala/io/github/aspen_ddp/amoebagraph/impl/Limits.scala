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

  /** Room allowed per tree entry beside its key and embedded value: an index entry's pointer or tombstone, a label
    * tree's pointer, a large value's pointer, and the length prefixes, revision and timestamp a node stores with each
    */
  val EntryOverhead: Int = 256

  /** Refuses with `InvalidConfig` a limit that is not positive, a size that does not fit the node allocator's
    * objects, and a key or embedded value limit with which a tree node could not hold two entries of the largest size
    * (so that a full node can split): an index or label tree node (`indexNodeSize`), keyed by ids and labels up to
    * `propertyKeyLimit`, and a property tree node, holding keys and embedded values up to their limits. Each entry is
    * allowed `EntryOverhead` bytes beside them. This is a floor that rules out configurations that cannot work; it
    * does not count a node's own keys (its minimum, and its link's), which Aspen stores beside its entries
    */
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
            val indexEntry = config.propertyKeyLimit + EntryOverhead
            val treeEntry = config.propertyKeyLimit + config.embeddedValueLimit + EntryOverhead
            if 2 * indexEntry > indexNodeSize then
              Left(InvalidConfig(s"propertyKeyLimit of ${config.propertyKeyLimit} bytes leaves no room for two ids " +
                s"or labels in an index or label tree node of $indexNodeSize bytes"))
            else if 2 * treeEntry > config.propertyTreeNodeSize then
              Left(InvalidConfig(s"propertyTreeNodeSize of ${config.propertyTreeNodeSize} bytes leaves no room for " +
                s"two properties of the largest key (propertyKeyLimit, ${config.propertyKeyLimit} bytes) and " +
                s"embedded value (embeddedValueLimit, ${config.embeddedValueLimit} bytes)"))
            else
              val capped = config.copy(
                absoluteValueLimit = math.min(config.absoluteValueLimit, objectLimit),
                indexTreeNodeSize = indexNodeSize
              )
              Right(Limits(capped, objectLimit, indexNodeSize))
