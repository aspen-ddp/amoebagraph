package io.github.aspen_ddp.amoebagraph.impl

import com.google.protobuf.ByteString
import io.github.aspen_ddp.amoebagraph.GraphId
import io.github.aspen_ddp.amoebagraph.impl.records.{EdgeIndexEntry, RecordCodec}
import io.github.aspen_ddp.aspen.client.KeyValueObjectState.ValueState
import io.github.aspen_ddp.aspen.client.tkvl.{DataObjectNodeEncoding, KeyValueListNode, KeyValueListPointer, NodeLink, PutRequirement}
import io.github.aspen_ddp.aspen.common.HLCTimestamp
import io.github.aspen_ddp.aspen.common.ida.Replication
import io.github.aspen_ddp.aspen.common.objects.{ByteArrayKeyOrdering, DataObjectPointer, Key, KeyValueObjectPointer, ObjectId, ObjectRevision, Value}
import io.github.aspen_ddp.aspen.common.pool.PoolId
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.util.UUID
import scala.util.Random

/** At the floors `Limits` computes, every split Aspen's two-way-only paths may plan (an insert or a rename into a full
  * node, a relink to a link whose minimum is longer) has a split point that fits, for nodes of every minimum and link
  * key length, filled with entries up to the limits. Drives Aspen's planning functions directly, which is what the
  * floors are derived from
  */
class NodeFloorSuite extends AnyFunSuite with Matchers:

  private val ida = Replication(3, 2)
  private val pool = PoolId(UUID.randomUUID())
  // A store pointer of a few bytes, as stores have
  private val kvPointer = KeyValueObjectPointer(ObjectId(UUID.randomUUID()), pool, Array[Byte](1, 2, 3, 4))
  private val dataPointer = DataObjectPointer(ObjectId(UUID.randomUUID()), pool, Array[Byte](1, 2, 3, 4))

  /** A key of `size` bytes that sorts after every key of a smaller `rank` */
  private def key(rank: Int, size: Int): Key = Key(Array.fill[Byte](size)(rank.toByte))

  private def state(v: Value) = ValueState(v, ObjectRevision.Null, HLCTimestamp.now)

  private val indexValue = Value(Array.fill[Byte](Limits.IndexValueAllowance)(7))

  /** Fills a KeyValue node of `floor` bytes with entries of `sizes` in turn, inserting each through `planInsert` until
    * one splits the node; the split must be planned. Returns how many entries the node held before
    */
  private def fillKeyValue(floor: Int, minimum: Int, tail: Option[Int], sizes: Iterator[Int],
                           value: Value = indexValue): Int =
    val shapeOf = (contents: Map[Key, ValueState]) =>
      KeyValueListNode.NodeShape(kvPointer, ida, ByteArrayKeyOrdering, key(1, minimum), tail.map(key(250, _)),
        tail.map(t => KeyValueListPointer(key(250, t), kvPointer)), contents)
    var contents = Map.empty[Key, ValueState]
    var rank = 2
    var split = false
    while !split do
      val k = key(rank, sizes.next())
      KeyValueListNode.planInsert(shapeOf(contents), k, value, floor, PutRequirement.Checked) match
        case _: KeyValueListNode.InPlace => contents += k -> state(value)
        case _ => split = true
      rank += 1
    contents.size

  /** As `fillKeyValue`, but the node, once full with a link of `tail`, is relinked to a link of `newTail` */
  private def relinkKeyValue(floor: Int, minimum: Int, tail: Int, newTail: Int, keySize: Int): Unit =
    var contents = Map.empty[Key, ValueState]
    var rank = 2
    def shape = KeyValueListNode.NodeShape(kvPointer, ida, ByteArrayKeyOrdering, key(1, minimum), Some(key(250, tail)),
      Some(KeyValueListPointer(key(250, tail), kvPointer)), contents)
    var full = false
    while !full do
      val k = key(rank, keySize)
      KeyValueListNode.planInsert(shape, k, indexValue, floor, PutRequirement.Checked) match
        case _: KeyValueListNode.InPlace => contents += k -> state(indexValue)
        case _ => full = true
      rank += 1
    KeyValueListNode.planRelink(shape, Some(KeyValueListPointer(key(251, newTail), kvPointer)), floor)

  private def lengths(limit: Int): Seq[Int] = (0 to limit by math.max(1, limit / 32)) :+ limit

  for keyLimit <- Seq(128, 1024, 16 * 1024) do
    test(s"index nodes at the floor split every full node, keys of $keyLimit bytes"):
      val floor = Limits.indexNodeFloor(keyLimit)
      for
        minimum <- lengths(keyLimit)
        tail <- None +: lengths(keyLimit).filter(_ > 0).map(Some(_))
      do
        withClue(s"minimum $minimum, link $tail: "):
          fillKeyValue(floor, minimum, tail, Iterator.continually(keyLimit))
      for
        minimum <- lengths(keyLimit)
        tail <- lengths(keyLimit).filter(_ > 0)
      do
        withClue(s"relink, minimum $minimum, link $tail: "):
          relinkKeyValue(floor, minimum, tail, keyLimit, keyLimit)

  test("index nodes at the floor split full nodes of keys of any size"):
    val keyLimit = 1024
    val floor = Limits.indexNodeFloor(keyLimit)
    val random = Random(7)
    for _ <- 1 to 300 do
      val minimum = random.nextInt(keyLimit + 1)
      val tail = Option.when(random.nextBoolean())(1 + random.nextInt(keyLimit))
      fillKeyValue(floor, minimum, tail, Iterator.continually(1 + random.nextInt(keyLimit)))

  for (indexedLimit, idLimit) <- Seq((8, 64), (256, 255), (256, 1024), (1024, 4 * 1024), (256, 16 * 1024)) do
    test(s"index nodes at the floor a config requires split every full node of the largest edge entries, " +
      s"values of $indexedLimit and ids of $idLimit bytes"):
      def id = GraphId(ByteString.copyFrom(Array.fill[Byte](idLimit)(5)))
      def pointer = DataObjectPointer(ObjectId(UUID.randomUUID()), pool, Array[Byte](1, 2, 3, 4))
      val value = Value(RecordCodec.encode(EdgeIndexEntry(id, id, pointer, id, pointer, UUID.randomUUID())))
      value.bytes.length should be <= Limits.edgeIndexValueAllowance(idLimit)
      val keyLimit = 2 * indexedLimit + 2 + idLimit
      val floor = Limits.requiredIndexNodeFloor(indexedLimit, idLimit)
      for
        minimum <- lengths(keyLimit)
        tail <- None +: lengths(keyLimit).filter(_ > 0).map(Some(_))
      do
        withClue(s"minimum $minimum, link $tail: "):
          fillKeyValue(floor, minimum, tail, Iterator.continually(keyLimit), value)
      val random = Random(11)
      for _ <- 1 to 100 do
        val minimum = random.nextInt(keyLimit + 1)
        val tail = Option.when(random.nextBoolean())(1 + random.nextInt(keyLimit))
        fillKeyValue(floor, minimum, tail, Iterator.continually(1 + random.nextInt(keyLimit)), value)

  /** Fills a property tree node with entries of the largest key and value until one needs a split, which must be
    * planned; then relinks the full node to a link of the largest key, which must be planned too
    */
  private def fillProperty(floor: Int, minimum: Int, link: Option[Int], keyLimit: Int, valueLimit: Int): Unit =
    val value = Value(Array.fill[Byte](math.max(valueLimit, Limits.PointerAllowance) + Limits.StoredValueFraming)(3))
    val min = if minimum == 0 then Key.AbsoluteMinimum else key(1, minimum)
    val nodeLink = link.map(l => NodeLink(key(250, l), dataPointer))
    var entries = List.empty[(Key, Value)]
    var rank = 2
    var split = false
    while !split do
      val content = DataObjectNodeEncoding.NodeContent(min, nodeLink, entries)
      val k = key(rank, keyLimit)
      DataObjectNodeEncoding.planInsert(dataPointer, content, ByteArrayKeyOrdering, k, value, floor) match
        case DataObjectNodeEncoding.Rewrite(all) => entries = all
        case DataObjectNodeEncoding.NeedsSplit(all) =>
          DataObjectNodeEncoding.planSplit(min, nodeLink, all, dataPointer, floor)
          split = true
      rank += 1
    val full = DataObjectNodeEncoding.NodeContent(min, nodeLink, entries)
    val longer = Some(NodeLink(key(251, keyLimit), dataPointer))
    DataObjectNodeEncoding.planRelink(full, longer, floor) match
      case DataObjectNodeEncoding.NeedsSplit(all) => DataObjectNodeEncoding.planSplit(min, longer, all, dataPointer, floor)
      case _ =>

  for (keyLimit, valueLimit) <- Seq((128, 512), (1024, 16 * 1024), (16 * 1024, 64 * 1024)) do
    test(s"property tree nodes at the floor split every full node, keys of $keyLimit and values of $valueLimit bytes"):
      val floor = Limits.propertyNodeFloor(keyLimit, valueLimit)
      for
        minimum <- lengths(keyLimit)
        link <- None +: lengths(keyLimit).filter(_ > 0).map(Some(_))
      do
        withClue(s"minimum $minimum, link $link: "):
          fillProperty(floor, minimum, link, keyLimit, valueLimit)

  test("the default index and property tree node sizes are at or above their floors"):
    val defaults = io.github.aspen_ddp.amoebagraph.DatabaseConfig(
      io.github.aspen_ddp.aspen.client.PoolObjectAllocatorId(pool), io.github.aspen_ddp.aspen.client.PoolObjectAllocatorId(pool))
    Limits.indexNodeFloor(defaults.propertyKeyLimit) should be <= defaults.indexTreeNodeSize
    Limits.propertyNodeFloor(defaults.propertyKeyLimit, defaults.embeddedValueLimit) should be <=
      defaults.propertyTreeNodeSize
