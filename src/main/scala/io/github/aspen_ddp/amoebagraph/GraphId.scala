package io.github.aspen_ddp.amoebagraph

import com.google.protobuf.{ByteString, InvalidProtocolBufferException}
import io.github.aspen_ddp.amoebagraph.codec.TypedId as PbTypedId

import java.nio.ByteBuffer
import java.util.UUID

/** The opaque identity of a vertex: bytes ordered unsigned byte-wise, the same as Aspen's ByteArrayKeyOrdering */
final case class GraphId(bytes: ByteString):
  def size: Int = bytes.size

object GraphId:
  given Ordering[GraphId] with
    def compare(a: GraphId, b: GraphId): Int =
      java.util.Arrays.compareUnsigned(a.bytes.toByteArray, b.bytes.toByteArray)

/** A GraphId built from a typed value. Floating point values are normalised (-0.0 becomes 0.0, every NaN the canonical
  * NaN) so that equal values always give equal bytes.
  */
enum TypedId:
  case IntId(v: Int)
  case LongId(v: Long)
  case FloatId(v: Float)
  case DoubleId(v: Double)
  case StringId(v: String)
  case UuidId(v: UUID)

  def toGraphId: GraphId =
    val pb = this match
      case IntId(v)    => PbTypedId(PbTypedId.Value.IntId(v))
      case LongId(v)   => PbTypedId(PbTypedId.Value.LongId(v))
      case FloatId(v)  => PbTypedId(PbTypedId.Value.FloatId(TypedId.normalise(v)))
      case DoubleId(v) => PbTypedId(PbTypedId.Value.DoubleId(TypedId.normalise(v)))
      case StringId(v) => PbTypedId(PbTypedId.Value.StringId(v))
      case UuidId(v)   =>
        val bb = ByteBuffer.allocate(16).putLong(v.getMostSignificantBits).putLong(v.getLeastSignificantBits)
        PbTypedId(PbTypedId.Value.UuidId(ByteString.copyFrom(bb.array())))
    GraphId(pb.toByteString)

object TypedId:
  private def normalise(v: Float): Float =
    if v.isNaN then Float.NaN
    else if v == 0.0f then 0.0f
    else v

  private def normalise(v: Double): Double =
    if v.isNaN then Double.NaN
    else if v == 0.0 then 0.0
    else v

  /** None if the bytes are not a serialized TypedId or hold no value */
  def decode(id: GraphId): Option[TypedId] =
    try
      PbTypedId.parseFrom(id.bytes.toByteArray).value match
        case PbTypedId.Value.IntId(v)    => Some(IntId(v))
        case PbTypedId.Value.LongId(v)   => Some(LongId(v))
        case PbTypedId.Value.FloatId(v)  => Some(FloatId(v))
        case PbTypedId.Value.DoubleId(v) => Some(DoubleId(v))
        case PbTypedId.Value.StringId(v) => Some(StringId(v))
        case PbTypedId.Value.UuidId(v) if v.size == 16 =>
          val bb = v.asReadOnlyByteBuffer()
          Some(UuidId(UUID(bb.getLong, bb.getLong)))
        case _ => None
    catch
      case _: InvalidProtocolBufferException => None
