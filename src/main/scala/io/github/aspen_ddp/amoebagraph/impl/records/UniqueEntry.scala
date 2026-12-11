package io.github.aspen_ddp.amoebagraph.impl.records

import io.github.aspen_ddp.amoebagraph.GraphId
import io.github.aspen_ddp.aspen.common.objects.DataObjectPointer

import java.util.UUID

/** The value of a unique index entry: the vertex's id and pointer, and the creating token */
final case class UniqueEntry(id: GraphId, pointer: DataObjectPointer, token: UUID)
