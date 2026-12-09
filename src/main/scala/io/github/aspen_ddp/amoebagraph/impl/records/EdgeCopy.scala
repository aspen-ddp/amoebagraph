package io.github.aspen_ddp.amoebagraph.impl.records

import io.github.aspen_ddp.amoebagraph.GraphId
import io.github.aspen_ddp.aspen.common.objects.DataObjectPointer

import java.util.UUID

/** One vertex's copy of an edge: `other` is the vertex at the far end */
final case class EdgeCopy(edgeId: GraphId,
                          label: String,
                          other: DataObjectPointer,
                          otherId: GraphId,
                          properties: PropertySet,
                          token: UUID)
