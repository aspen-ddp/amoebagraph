package io.github.aspen_ddp.amoebagraph.impl.index

import io.github.aspen_ddp.amoebagraph.{GraphId, IndexedElement}
import io.github.aspen_ddp.amoebagraph.impl.records.RecordCodec
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, Key}

import java.util.UUID

/** An index entry as unique staging and builds compare it and test it for dangling: the id of the vertex or edge
  * indexed, the creating token, and the vertex's pointer, or an edge's outgoing then incoming vertex's pointers
  */
private[amoebagraph] final case class HeldEntry(id: GraphId, token: UUID, pointers: Vector[DataObjectPointer])

private[amoebagraph] object HeldEntry:
  /** Decodes the value `bytes` of the entry at `key` of an index of `element`s, unique or not */
  def of(element: IndexedElement, unique: Boolean, key: Key, bytes: Array[Byte]): HeldEntry = element match
    case IndexedElement.Vertex =>
      if unique then
        val e = RecordCodec.decodeUniqueEntry(bytes)
        HeldEntry(e.id, e.token, Vector(e.pointer))
      else
        val e = RecordCodec.decodeLabelEntry(bytes)
        HeldEntry(IndexKeys.idOf(key), e.token, Vector(e.pointer))
    case IndexedElement.Edge =>
      val e = RecordCodec.decodeEdgeIndexEntry(bytes)
      HeldEntry(e.id, e.token, Vector(e.out, e.in))
