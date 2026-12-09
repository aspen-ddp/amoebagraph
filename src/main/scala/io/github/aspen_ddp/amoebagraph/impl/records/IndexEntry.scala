package io.github.aspen_ddp.amoebagraph.impl.records

import io.github.aspen_ddp.aspen.common.objects.DataObjectPointer

import java.util.UUID

/** The value of a vertex or edge index entry */
enum IndexEntry:
  /** The vertex's pointer; for an edge, its outgoing vertex's */
  case Live(pointer: DataObjectPointer)
  /** Left by the removal of the vertex or edge, by the graph transaction with this token. Read as no entry */
  case Removed(token: UUID)

  def live: Option[DataObjectPointer] = this match
    case Live(p) => Some(p)
    case Removed(_) => None
