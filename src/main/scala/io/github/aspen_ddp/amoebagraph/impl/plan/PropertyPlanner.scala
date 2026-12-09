package io.github.aspen_ddp.amoebagraph.impl.plan

import com.google.protobuf.ByteString
import io.github.aspen_ddp.amoebagraph.error.{PropertyKeyTooLarge, PropertyValueTooLarge}
import io.github.aspen_ddp.amoebagraph.impl.Limits
import io.github.aspen_ddp.amoebagraph.impl.records.{RecordCodec, StoredValue}
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, ObjectId}
import io.github.aspen_ddp.aspen.common.pool.PoolId

import java.util.UUID

/** What becomes of one property value */
enum ValueDecision:
  /** The stored value is unchanged */
  case Keep(v: StoredValue)
  /** The value is held in the entry itself */
  case Inline(bytes: ByteString)
  /** The value goes into an object that is allocated by the transaction */
  case NewLarge(bytes: ByteString)

/** The result of planning a property change.
  *
  * @param entries the entries after the change: the unchanged entries of `current` as Keep plus the decisions for the
  *                changed keys. For an embedded result this is the complete final set. For a tree, insert every non-Keep
  *                entry and delete `removed`. On a move from embedded to tree, insert every entry, Keep included
  * @param toTree true when the final entries belong in a (new or existing) property tree rather than the record
  * @param freedLarge the objects of large values that the change overwrites or removes
  * @param removed the keys whose change is a removal and that are present in `current`
  */
final case class PropertyPlan(entries: Map[String, ValueDecision], toTree: Boolean, freedLarge: List[DataObjectPointer],
                              removed: Set[String])

object PropertyPlanner:

  /** A pointer that encodes to exactly NewPointerReserve bytes, standing in for the pointer of a new large value */
  private val reservedPointer: DataObjectPointer =
    val id = ObjectId(UUID.randomUUID())
    val pool = PoolId(UUID.randomUUID())
    val base = DataObjectPointer(id, pool, Array.emptyByteArray).toArray.length
    DataObjectPointer(id, pool, Array.fill[Byte](RecordCodec.NewPointerReserve - base)(0x7f))

  /** Plans a property change.
    *
    * @param current the entries the caller read; for a tree, the current values of the changed keys
    * @param inTree whether the properties are already in a tree
    * @param changes the new value of each changed key; None removes the key
    * @param embeddedLimit the vertex or edge embedded properties limit
    */
  def plan(current: Map[String, StoredValue], inTree: Boolean, changes: Map[String, Option[ByteString]],
           embeddedLimit: Int, limits: Limits): Either[Exception, PropertyPlan] =
    val config = limits.config

    val violation: Option[Exception] = changes.iterator.flatMap: (key, value) =>
      val keySize = key.getBytes("UTF-8").length
      if keySize > config.propertyKeyLimit then
        Some(PropertyKeyTooLarge(key, keySize, config.propertyKeyLimit))
      else
        value.filter(_.size > config.absoluteValueLimit).map: v =>
          PropertyValueTooLarge(key, v.size, config.absoluteValueLimit)
    .nextOption()

    violation match
      case Some(e) => Left(e)
      case None =>
        val decided: Map[String, ValueDecision] = changes.collect:
          case (key, Some(v)) =>
            key -> (if v.size <= config.embeddedValueLimit then ValueDecision.Inline(v) else ValueDecision.NewLarge(v))
        val kept = current.collect:
          case (key, v) if !changes.contains(key) => key -> ValueDecision.Keep(v)
        val entries = kept ++ decided

        val freed = changes.keys.toList.sorted.flatMap: key =>
          current.get(key).collect:
            case StoredValue.Large(p, _) => p

        Right(PropertyPlan(entries, inTree || embeddedSize(entries) > embeddedLimit, freed,
          changes.collect { case (key, None) if current.contains(key) => key }.toSet))

  /** The encoded size of the entries as an embedded map, each new large value counted with a reserved pointer */
  private def embeddedSize(entries: Map[String, ValueDecision]): Int =
    RecordCodec.encodedSize(entries.map:
      case (key, ValueDecision.Keep(v)) => key -> v
      case (key, ValueDecision.Inline(b)) => key -> StoredValue.Inline(b)
      case (key, ValueDecision.NewLarge(b)) => key -> StoredValue.Large(reservedPointer, b.size))
