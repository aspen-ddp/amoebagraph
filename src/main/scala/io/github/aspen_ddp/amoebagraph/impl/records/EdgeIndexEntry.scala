package io.github.aspen_ddp.amoebagraph.impl.records

import io.github.aspen_ddp.amoebagraph.GraphId
import io.github.aspen_ddp.aspen.common.objects.DataObjectPointer

import java.util.UUID

/** The value of an edge index entry, of unique and non-unique edge indexes alike: the edge's id, its outgoing vertex's
  * id and pointer, its incoming vertex's id and pointer, and the creating token
  */
final case class EdgeIndexEntry(id: GraphId, outId: GraphId, out: DataObjectPointer, inId: GraphId,
                                in: DataObjectPointer, token: UUID)
