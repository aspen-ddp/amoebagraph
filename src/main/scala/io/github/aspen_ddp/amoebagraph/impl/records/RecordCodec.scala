package io.github.aspen_ddp.amoebagraph.impl.records

import com.google.protobuf.ByteString
import io.github.aspen_ddp.amoebagraph.{GraphId, IndexState}
import io.github.aspen_ddp.amoebagraph.impl.index.IndexDefinition
import io.github.aspen_ddp.amoebagraph.codec as pb
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, KeyValueObjectPointer, ObjectPointer}

import java.nio.ByteBuffer
import java.util.UUID

/** Encodes the persisted records. Map entries are written in sorted key order so equal records give equal bytes. */
object RecordCodec:

  /** Bytes the planners count for a pointer that is not allocated yet */
  val NewPointerReserve: Int = 128

  def encode(v: VertexRecord): Array[Byte] = toPb(v).toByteArray
  def encodedSize(v: VertexRecord): Int = toPb(v).serializedSize
  def decodeVertex(a: Array[Byte]): VertexRecord = fromPb(pb.Vertex.parseFrom(a))

  def encode(n: OverflowNode): Array[Byte] = toPb(n).toByteArray
  def encodedSize(n: OverflowNode): Int = toPb(n).serializedSize
  def decodeOverflowNode(a: Array[Byte]): OverflowNode = fromPb(pb.OverflowNode.parseFrom(a))

  def encode(entries: Map[String, StoredValue]): Array[Byte] = entriesToPb(entries).toByteArray
  def encodedSize(entries: Map[String, StoredValue]): Int = entriesToPb(entries).serializedSize
  def decodeEntries(a: Array[Byte]): Map[String, StoredValue] = entriesFromPb(pb.PropertyEntries.parseFrom(a))

  def encode(e: IndexEntry): Array[Byte] = (e match
    case IndexEntry.Live(p, token) =>
      pb.IndexEntry(pb.IndexEntry.Value.Live(pb.IndexEntry.Live(bytes(p.toArray), uuidToBytes(token))))
    case IndexEntry.Removed(token) => pb.IndexEntry(pb.IndexEntry.Value.Removed(pb.IndexEntry.Removed(uuidToBytes(token))))
  ).toByteArray

  def decodeIndexEntry(a: Array[Byte]): IndexEntry = pb.IndexEntry.parseFrom(a).value match
    case pb.IndexEntry.Value.Live(l) =>
      IndexEntry.Live(DataObjectPointer(l.pointer.toByteArray), uuidFromBytes(l.token))
    case pb.IndexEntry.Value.Removed(r) => IndexEntry.Removed(uuidFromBytes(r.token))
    case pb.IndexEntry.Value.Empty => throw IllegalArgumentException("IndexEntry has no value")

  def encode(e: LabelEntry): Array[Byte] = pb.LabelEntry(bytes(e.pointer.toArray), uuidToBytes(e.token)).toByteArray

  def decodeLabelEntry(a: Array[Byte]): LabelEntry =
    val l = pb.LabelEntry.parseFrom(a)
    LabelEntry(DataObjectPointer(l.pointer.toByteArray), uuidFromBytes(l.token))

  def encode(e: UniqueEntry): Array[Byte] =
    pb.UniqueEntry(e.id.bytes, bytes(e.pointer.toArray), uuidToBytes(e.token)).toByteArray

  def encode(e: EdgeIndexEntry): Array[Byte] =
    pb.EdgeIndexEntry(e.id.bytes, e.outId.bytes, bytes(e.out.toArray), e.inId.bytes, bytes(e.in.toArray),
      uuidToBytes(e.token)).toByteArray

  def decodeEdgeIndexEntry(a: Array[Byte]): EdgeIndexEntry =
    val e = pb.EdgeIndexEntry.parseFrom(a)
    EdgeIndexEntry(GraphId(e.id), GraphId(e.outId), DataObjectPointer(e.out.toByteArray), GraphId(e.inId),
      DataObjectPointer(e.in.toByteArray), uuidFromBytes(e.token))

  def decodeUniqueEntry(a: Array[Byte]): UniqueEntry =
    val u = pb.UniqueEntry.parseFrom(a)
    UniqueEntry(GraphId(u.id), DataObjectPointer(u.pointer.toByteArray), uuidFromBytes(u.token))

  def encode(p: BuildProgress): Array[Byte] =
    pb.BuildProgress(p.started, p.labelHost.fold(ByteString.EMPTY)(h => bytes(h.toArray)),
      p.lastKey.getOrElse(ByteString.EMPTY), p.lastKey.isDefined, p.indexed).toByteArray

  def decodeBuildProgress(a: Array[Byte]): BuildProgress =
    val p = pb.BuildProgress.parseFrom(a)
    BuildProgress(p.started,
      Option.when(!p.labelHost.isEmpty)(KeyValueObjectPointer(p.labelHost.toByteArray)),
      Option.when(p.hasLastKey)(p.lastKey), p.indexed)

  def encode(p: DropProgress): Array[Byte] =
    pb.DropProgress(p.tier, bytes(p.next.toArray), p.leftmost.map(l => bytes(l.toArray))).toByteArray

  def decodeDropProgress(a: Array[Byte]): DropProgress =
    val p = pb.DropProgress.parseFrom(a)
    DropProgress(p.tier, ObjectPointer(p.next.toByteArray), p.leftmost.map(l => ObjectPointer(l.toByteArray)).toVector)

  def encodeDefinitions(definitions: Vector[IndexDefinition]): Array[Byte] =
    pb.IndexDefinitions(definitions.map: d =>
      val (state, failure) = d.state match
        case IndexState.Building => (pb.IndexDefinition.State.BUILDING, "")
        case IndexState.Ready => (pb.IndexDefinition.State.READY, "")
        case IndexState.Failed(reason) => (pb.IndexDefinition.State.FAILED, reason)
      pb.IndexDefinition(d.propertyKey, d.unique, uuidToBytes(d.uuid), bytes(d.host.toArray), state, failure)
    ).toByteArray

  def decodeDefinitions(a: Array[Byte]): Vector[IndexDefinition] =
    pb.IndexDefinitions.parseFrom(a).definitions.toVector.map: d =>
      val state = d.state match
        case pb.IndexDefinition.State.BUILDING => IndexState.Building
        case pb.IndexDefinition.State.READY => IndexState.Ready
        case pb.IndexDefinition.State.FAILED => IndexState.Failed(d.failure)
        case pb.IndexDefinition.State.Unrecognized(n) => throw IllegalArgumentException(s"IndexDefinition state $n")
      IndexDefinition(d.propertyKey, d.unique, uuidFromBytes(d.uuid), KeyValueObjectPointer(d.host.toByteArray), state)

  def encodeValue(v: StoredValue): Array[Byte] = valueToPb(v).toByteArray
  def encodedSize(v: StoredValue): Int = valueToPb(v).serializedSize
  def decodeValue(a: Array[Byte]): StoredValue = valueFromPb(pb.StoredValue.parseFrom(a))

  private def bytes(a: Array[Byte]): ByteString = ByteString.copyFrom(a)

  private def uuidToBytes(u: UUID): ByteString =
    bytes(ByteBuffer.allocate(16).putLong(u.getMostSignificantBits).putLong(u.getLeastSignificantBits).array())

  private def uuidFromBytes(b: ByteString): UUID =
    val bb = b.asReadOnlyByteBuffer()
    UUID(bb.getLong, bb.getLong)

  private def valueToPb(v: StoredValue): pb.StoredValue = v match
    case StoredValue.Inline(b) => pb.StoredValue(pb.StoredValue.Value.Inline(b))
    case StoredValue.Large(p, size) =>
      pb.StoredValue(pb.StoredValue.Value.Large(pb.StoredValue.Large(bytes(p.toArray), size)))

  private def valueFromPb(v: pb.StoredValue): StoredValue = v.value match
    case pb.StoredValue.Value.Inline(b) => StoredValue.Inline(b)
    case pb.StoredValue.Value.Large(l)  => StoredValue.Large(DataObjectPointer(l.pointer.toByteArray), l.size)
    case pb.StoredValue.Value.Empty     => throw IllegalArgumentException("StoredValue has no value")

  private def entriesToPb(entries: Map[String, StoredValue]): pb.PropertyEntries =
    pb.PropertyEntries(entries.toSeq.sortBy(_._1).map((k, v) => pb.PropertyEntry(k, Some(valueToPb(v)))))

  private def entriesFromPb(e: pb.PropertyEntries): Map[String, StoredValue] =
    e.entries.map(x => x.key -> valueFromPb(x.value.getOrElse(throw IllegalArgumentException("entry has no value")))).toMap

  private def propsToPb(p: PropertySet): pb.PropertySet = p match
    case PropertySet.Embedded(entries) => pb.PropertySet(pb.PropertySet.Value.Embedded(entriesToPb(entries)))
    case PropertySet.Tree(host)        => pb.PropertySet(pb.PropertySet.Value.Tree(bytes(host.toArray)))

  private def propsFromPb(p: pb.PropertySet): PropertySet = p.value match
    case pb.PropertySet.Value.Embedded(e) => PropertySet.Embedded(entriesFromPb(e))
    case pb.PropertySet.Value.Tree(b)     => PropertySet.Tree(KeyValueObjectPointer(b.toByteArray))
    case pb.PropertySet.Value.Empty       => throw IllegalArgumentException("PropertySet has no value")

  private def copyToPb(c: EdgeCopy): pb.EdgeCopy =
    pb.EdgeCopy(c.edgeId.bytes, c.label, bytes(c.other.toArray), c.otherId.bytes, Some(propsToPb(c.properties)),
      uuidToBytes(c.token))

  private def copyFromPb(c: pb.EdgeCopy): EdgeCopy =
    EdgeCopy(GraphId(c.edgeId), c.label, DataObjectPointer(c.other.toByteArray), GraphId(c.otherId),
      propsFromPb(c.properties.getOrElse(throw IllegalArgumentException("EdgeCopy has no properties"))),
      uuidFromBytes(c.token))

  private def edgesToPb(e: EdgeSet): pb.EdgeSet = e match
    case EdgeSet.Embedded(out, in) =>
      pb.EdgeSet(pb.EdgeSet.Value.Embedded(pb.EdgeSet.Embedded(out.map(copyToPb), in.map(copyToPb))))
    case EdgeSet.Overflow(outHead, inHead) =>
      pb.EdgeSet(pb.EdgeSet.Value.Overflow(
        pb.EdgeSet.Overflow(outHead.map(p => bytes(p.toArray)), inHead.map(p => bytes(p.toArray)))))

  private def edgesFromPb(e: pb.EdgeSet): EdgeSet = e.value match
    case pb.EdgeSet.Value.Embedded(x) => EdgeSet.Embedded(x.out.map(copyFromPb).toVector, x.in.map(copyFromPb).toVector)
    case pb.EdgeSet.Value.Overflow(x) =>
      EdgeSet.Overflow(x.outHead.map(b => DataObjectPointer(b.toByteArray)), x.inHead.map(b => DataObjectPointer(b.toByteArray)))
    case pb.EdgeSet.Value.Empty => throw IllegalArgumentException("EdgeSet has no value")

  private def toPb(v: VertexRecord): pb.Vertex =
    pb.Vertex(v.id.bytes, v.label, Some(propsToPb(v.properties)), Some(edgesToPb(v.edges)), uuidToBytes(v.token))

  private def fromPb(v: pb.Vertex): VertexRecord =
    VertexRecord(GraphId(v.id), v.label,
      propsFromPb(v.properties.getOrElse(throw IllegalArgumentException("Vertex has no properties"))),
      edgesFromPb(v.edges.getOrElse(throw IllegalArgumentException("Vertex has no edges"))),
      uuidFromBytes(v.token))

  private def toPb(n: OverflowNode): pb.OverflowNode =
    pb.OverflowNode(n.edges.map(copyToPb), n.next.map(p => bytes(p.toArray)))

  private def fromPb(n: pb.OverflowNode): OverflowNode =
    OverflowNode(n.edges.map(copyFromPb).toVector, n.next.map(b => DataObjectPointer(b.toByteArray)))
