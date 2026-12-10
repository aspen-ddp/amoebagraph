package io.github.aspen_ddp.amoebagraph.impl.records

import io.github.aspen_ddp.aspen.common.objects.DataObjectPointer

import java.util.UUID

/** The value of a vertex or edge label tree entry: the vertex's pointer, for an edge its outgoing vertex's, and the
  * token of the graph transaction that created the vertex or edge
  */
final case class LabelEntry(pointer: DataObjectPointer, token: UUID)
