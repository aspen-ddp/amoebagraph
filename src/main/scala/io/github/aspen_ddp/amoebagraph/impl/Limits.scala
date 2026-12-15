package io.github.aspen_ddp.amoebagraph.impl

import io.github.aspen_ddp.amoebagraph.DatabaseConfig
import io.github.aspen_ddp.amoebagraph.error.InvalidConfig
import io.github.aspen_ddp.aspen.client.tkvl.NodeAllocator
import io.github.aspen_ddp.aspen.common.SizeLimits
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
  /** Bytes of a commit's per-store budget Aspen counts that `StagedBytes` does not: the 63 bytes of the transaction, its
    * serialized description (every object it reads, checks or updates adds its pointer and requirement) and 30 bytes
    * with each object update. A commit that stays within `maxTransactionBytes` of object bytes stays under Aspen's
    * per-store cap when that leaves this much room. It is the size of one object: staged bytes count whole objects
    * and add an allowance for each, so the description of even tens of thousands of objects fits
    */
  val TransactionReserve: Int = SizeLimits.MaxObjectBytes

  /** The largest `maxTransactionBytes`: what Aspen lets one store receive in a transaction
    * (`SizeLimits.MaxStoreTransactionBytes`) less `TransactionReserve`. A commit within the budget then never fails
    * with Aspen's `TransactionSizeLimitExceeded`
    */
  val MaxTransactionBytesLimit: Long = SizeLimits.MaxStoreTransactionBytes - TransactionReserve

  /** Bytes allowed for an encoded Aspen object pointer (`ObjectPointer.encodedSize`): a length varint, a type byte,
    * the object and pool UUIDs (33 bytes with the type), and the store pointer, which is a few bytes
    */
  val PointerAllowance: Int = 64

  /** What a KeyValue node stores with each entry beside its key and value: its revision (16 bytes) and timestamp (8)
    * (`KVObjectState.idaEncodedPairSize`)
    */
  val PairOverhead: Int = 24

  /** The largest value of an index or label tree entry: an `IndexEntry` (a pointer and a 16-byte creating token, or a
    * removal's token, in protobuf framing), a label index entry's host pointer, a label tree entry's `LabelEntry` (a
    * pointer and a creating token)
    */
  val IndexValueAllowance: Int = PointerAllowance + 24

  /** The protobuf framing of a property tree entry's `StoredValue` around its bytes or its large value's pointer */
  val StoredValueFraming: Int = 16

  /** The largest value of an edge index entry (`EdgeIndexEntry`, of unique and non-unique edge indexes alike) when ids
    * are up to `idLimit` bytes (`propertyKeyLimit`): three ids and two pointers, each with a tag and a length, and
    * the 16-byte token with its tag and length
    */
  def edgeIndexValueAllowance(idLimit: Int): Int =
    3 * (1 + prefixed(idLimit)) + 2 * (1 + prefixed(PointerAllowance)) + 2 + 16

  /** The index node floor a configuration needs: that of the largest non-unique index key, an escaped value (each byte
    * may double), the terminator and an id, holding the largest value of any index entry, a vertex's or an edge's.
    * It exceeds the floor of the largest id or label, so it covers label trees and the id indexes too
    */
  def requiredIndexNodeFloor(indexedValueLimit: Int, propertyKeyLimit: Int): Int =
    indexNodeFloor(2 * indexedValueLimit + 2 + propertyKeyLimit,
      math.max(IndexValueAllowance, edgeIndexValueAllowance(propertyKeyLimit)))

  private def varint(n: Int): Int = Varint.getUnsignedIntEncodingLength(n)

  /** `n` bytes with their length prefix */
  private def prefixed(n: Int): Int = varint(n) + n

  /** Bytes allowed for a KeyValue node's count of entries, a varint */
  val CountAllowance: Int = 5

  /** The smallest index or label tree node (KeyValue objects) in which every split Aspen may plan with ids and labels
    * up to `keyLimit` bytes finds a split point that fits. Aspen's two-way splits (`KeyValueListNode.planSplit`, from
    * an insert, a rename or a relink) have no fallback to more nodes, so this must hold for each of them.
    *
    * Sizes follow `KeyValueListNode.nodeOverhead` and `KVObjectState.idaEncodedPairSize`. Every pair is at most `pair`
    * bytes. The left node of a split stores, beside its pairs, its minimum, its maximum and its right link (that
    * maximum again with a pointer): at most `left` bytes. The right node stores its minimum and its link: at most
    * `right`. Before the split the node held pairs within `floor - held`, `held` being the least overhead of any
    * node, and the split adds at most one pair (an insert, or a rename to a longer key); a relink adds none. So the
    * pairs total at most `floor - held + pair`. A split point fits when the pairs left of it total at most
    * `floor - left` and those right of it at most `floor - right`: an interval of length
    * `2 floor - left - right - total`. As consecutive split points are at most `pair` apart, some split point, never
    * the first or last, lies in an interval at least `pair` long, which holds when
    * `floor >= 2 pair + left + right - held`. This covers pairs of every size, not only the largest.
    */
  def indexNodeFloor(keyLimit: Int, valueAllowance: Int = IndexValueAllowance): Int =
    val key = prefixed(keyLimit)
    val link = prefixed(key + PointerAllowance)
    val pair = PairOverhead + key + prefixed(valueAllowance)
    val left = 1 + key + key + link + CountAllowance
    val right = 1 + key + link + CountAllowance
    // A mask byte, an empty minimum (always counted) and a count of one
    val held = 1 + prefixed(0) + varint(1)
    2 * pair + left + right - held

  /** The smallest property tree node (DataObjects) in which every split Aspen may plan, of properties whose key is up
    * to `keyLimit` bytes and whose embedded value is up to `valueLimit` bytes, finds a split point that fits. Aspen's
    * inserts and relinks split DataObject nodes in two (`DataObjectNodeEncoding.planSplit`) with no fallback.
    *
    * The argument is `indexNodeFloor`'s, over `DataObjectNodeEncoding.nodeOverhead` and `entrySize`. Each node of a
    * split stores its minimum and a link (a key and a pointer), at most `overhead` bytes beside its entries, and an
    * empty node with no link stores one byte. Hence `floor >= 2 entry + 2 overhead - 1`.
    */
  def propertyNodeFloor(keyLimit: Int, valueLimit: Int): Int =
    val overhead = varint(keyLimit << 1) + keyLimit + prefixed(keyLimit) + PointerAllowance
    val entry = prefixed(keyLimit) + prefixed(math.max(valueLimit, PointerAllowance) + StoredValueFraming)
    2 * entry + 2 * overhead - 1

  /** The smallest per-commit byte budget: two of the largest objects, plus an index and a label tree batch that may
    * each split a node
    */
  def minTransactionBytes(objectLimit: Int, indexNodeSize: Int): Long =
    2L * objectLimit + 4L * indexNodeSize

  /** Refuses with `InvalidConfig` a limit that is not positive, a size that does not fit the node allocator's
    * objects, a `maxTransactionBytes` below `minTransactionBytes` or above `MaxTransactionBytesLimit`, an `indexedValueLimit` over `embeddedValueLimit`, an index node size (`indexNodeSize`, after the index
    * allocator's cap) below `indexNodeFloor` of `propertyKeyLimit` (or of the largest non-unique index key,
    * `2 * indexedValueLimit + 2 + propertyKeyLimit`, holding the largest edge index entry,
    * `edgeIndexValueAllowance`), and a property tree node size below `propertyNodeFloor` of
    * `propertyKeyLimit` and
    * `embeddedValueLimit`. The floors follow Aspen's node encodings, with allowances (`PointerAllowance`,
    * `IndexValueAllowance`, `StoredValueFraming`) for the pointers and protobuf framing they cannot know exactly.
    *
    * They count each KeyValue value at its own length. That is what a Replication IDA stores, and a ReedSolomon IDA
    * stores no more for the values sized here (a slice of `n / k + 1` bytes). A RandomAccessReedSolomon IDA is not
    * covered: its slices hold whole rows of `cellSize` bytes, so a small value can grow to a cell, and with large
    * cells an index tree's nodes may need far more than the floor. The index allocator's KeyValue node limit still
    * caps the node size, but nothing here checks that splits fit under such an IDA
    */
  def from(config: DatabaseConfig, nodeMaxObjectSize: Option[Int], indexKvNodeLimit: Option[Int]): Either[InvalidConfig, Limits] =
    val objectLimit = nodeMaxObjectSize.fold(SizeLimits.MaxObjectBytes)(m => math.min(m, SizeLimits.MaxObjectBytes))

    val positive = List(
      "vertexEmbeddedPropertiesLimit" -> config.vertexEmbeddedPropertiesLimit,
      "edgeEmbeddedPropertiesLimit" -> config.edgeEmbeddedPropertiesLimit,
      "propertyTreeNodeSize" -> config.propertyTreeNodeSize,
      "indexTreeNodeSize" -> config.indexTreeNodeSize,
      "propertyKeyLimit" -> config.propertyKeyLimit,
      "embeddedValueLimit" -> config.embeddedValueLimit,
      "absoluteValueLimit" -> config.absoluteValueLimit,
      "maxTransactionBytes" -> config.maxTransactionBytes,
      "indexedValueLimit" -> config.indexedValueLimit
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
            val indexKeyFloor = requiredIndexNodeFloor(config.indexedValueLimit, config.propertyKeyLimit)
            val treeFloor = propertyNodeFloor(config.propertyKeyLimit, config.embeddedValueLimit)
            if config.indexedValueLimit > config.embeddedValueLimit then
              Left(InvalidConfig(s"indexedValueLimit of ${config.indexedValueLimit} bytes exceeds " +
                s"embeddedValueLimit of ${config.embeddedValueLimit} bytes"))
            else if indexNodeSize < indexKeyFloor then
              Left(InvalidConfig(s"indexedValueLimit of ${config.indexedValueLimit} bytes and propertyKeyLimit of " +
                s"${config.propertyKeyLimit} bytes need index and label tree nodes of at least $indexKeyFloor " +
                s"bytes (the largest edge index entry included) to split, not $indexNodeSize"))
            else if config.propertyTreeNodeSize < treeFloor then
              Left(InvalidConfig(s"propertyTreeNodeSize of ${config.propertyTreeNodeSize} bytes is below the " +
                s"$treeFloor bytes a property of the largest key (propertyKeyLimit, ${config.propertyKeyLimit} bytes) " +
                s"and embedded value (embeddedValueLimit, ${config.embeddedValueLimit} bytes) needs"))
            else if config.maxTransactionBytes < minTransactionBytes(objectLimit, indexNodeSize) then
              Left(InvalidConfig(s"maxTransactionBytes of ${config.maxTransactionBytes} bytes is below the " +
                s"${minTransactionBytes(objectLimit, indexNodeSize)} bytes one edge operation may write"))
            else if config.maxTransactionBytes > MaxTransactionBytesLimit then
              Left(InvalidConfig(s"maxTransactionBytes of ${config.maxTransactionBytes} bytes is above the " +
                s"$MaxTransactionBytesLimit bytes that keep a commit under Aspen's per-store transaction limit of " +
                s"${SizeLimits.MaxStoreTransactionBytes} bytes"))
            else
              val capped = config.copy(
                absoluteValueLimit = math.min(config.absoluteValueLimit, objectLimit),
                indexTreeNodeSize = indexNodeSize
              )
              Right(Limits(capped, objectLimit, indexNodeSize))
