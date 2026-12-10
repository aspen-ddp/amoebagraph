package io.github.aspen_ddp.amoebagraph.impl

import io.github.aspen_ddp.amoebagraph.DatabaseConfig
import io.github.aspen_ddp.amoebagraph.error.InvalidConfig
import io.github.aspen_ddp.aspen.client.tkvl.NodeAllocator
import io.github.aspen_ddp.aspen.common.util.Varint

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

  /** Bytes allowed for an encoded Aspen object pointer (`ObjectPointer.encodedSize`): a length varint, a type byte,
    * the object and pool UUIDs (33 bytes with the type), and the store pointer, which is a few bytes
    */
  val PointerAllowance: Int = 64

  /** What a KeyValue node stores with each entry beside its key and value: its revision (16 bytes) and timestamp (8)
    * (`KVObjectState.idaEncodedPairSize`)
    */
  val PairOverhead: Int = 24

  /** The largest value of an index or label tree entry: an `IndexEntry` (a pointer, or a removal's 16-byte token, in
    * protobuf framing), a label index entry's host pointer, a label tree entry's pointer
    */
  val IndexValueAllowance: Int = PointerAllowance + 8

  /** The protobuf framing of a property tree entry's `StoredValue` around its bytes or its large value's pointer */
  val StoredValueFraming: Int = 16

  private def varint(n: Int): Int = Varint.getUnsignedIntEncodingLength(n)

  /** `n` bytes with their length prefix */
  private def prefixed(n: Int): Int = varint(n) + n

  /** The smallest index or label tree node (KeyValue objects) in which any node can split, with ids and labels up to
    * `keyLimit` bytes. A split leaves at least one entry in the left node, which then stores its minimum, its maximum
    * (the new right node's minimum) and its right link, which carries that minimum again with a pointer: four keys,
    * as Aspen's `KeyValueListNode.planSplit` sizes the node (`nodeOverhead`, `idaEncodedPairSize`). Sized for a
    * replicated IDA, whose segments are the whole value: an erasure-coded one stores less
    */
  def indexNodeFloor(keyLimit: Int): Int =
    val key = prefixed(keyLimit)
    val rightLink = prefixed(key + PointerAllowance)
    val entry = PairOverhead + key + prefixed(IndexValueAllowance)
    1 + key + key + rightLink + varint(2) + entry

  /** The smallest property tree node (DataObjects) that takes a property whose key is `keyLimit` bytes and whose
    * embedded value is `valueLimit` bytes: Aspen accepts an entry only if it fits beside the node's minimum and a link
    * carrying the entry's own key (`DataObjectNodeEncoding.planInsert`), three keys in all
    */
  def propertyNodeFloor(keyLimit: Int, valueLimit: Int): Int =
    val minimum = varint(keyLimit << 1) + keyLimit
    val link = prefixed(keyLimit) + PointerAllowance
    val entry = prefixed(keyLimit) + prefixed(math.max(valueLimit, PointerAllowance) + StoredValueFraming)
    minimum + link + entry

  /** Refuses with `InvalidConfig` a limit that is not positive, a size that does not fit the node allocator's
    * objects, an index node size (`indexNodeSize`, after the index allocator's cap) below `indexNodeFloor` of
    * `propertyKeyLimit`, and a property tree node size below `propertyNodeFloor` of `propertyKeyLimit` and
    * `embeddedValueLimit`. The floors follow Aspen's node encodings, with allowances (`PointerAllowance`,
    * `IndexValueAllowance`, `StoredValueFraming`) for the pointers and protobuf framing they cannot know exactly;
    * they are sized for a replicated IDA, which stores whole values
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
            val indexFloor = indexNodeFloor(config.propertyKeyLimit)
            val treeFloor = propertyNodeFloor(config.propertyKeyLimit, config.embeddedValueLimit)
            if indexNodeSize < indexFloor then
              Left(InvalidConfig(s"propertyKeyLimit of ${config.propertyKeyLimit} bytes needs index and label tree " +
                s"nodes of at least $indexFloor bytes to split, not $indexNodeSize"))
            else if config.propertyTreeNodeSize < treeFloor then
              Left(InvalidConfig(s"propertyTreeNodeSize of ${config.propertyTreeNodeSize} bytes is below the " +
                s"$treeFloor bytes a property of the largest key (propertyKeyLimit, ${config.propertyKeyLimit} bytes) " +
                s"and embedded value (embeddedValueLimit, ${config.embeddedValueLimit} bytes) needs"))
            else
              val capped = config.copy(
                absoluteValueLimit = math.min(config.absoluteValueLimit, objectLimit),
                indexTreeNodeSize = indexNodeSize
              )
              Right(Limits(capped, objectLimit, indexNodeSize))
