package io.github.aspen_ddp.amoebagraph.impl.records

import io.github.aspen_ddp.aspen.common.objects.DataObjectPointer

import java.util.UUID

/** The value of a vertex or edge index entry */
enum IndexEntry:
  /** The vertex's pointer, for an edge its outgoing vertex's, and the token of the graph transaction that created the
    * vertex or edge: the token its record or copies hold
    */
  case Live(pointer: DataObjectPointer, token: UUID)
  /** Left by the removal of the vertex or edge, by the graph transaction with this token. Read as no entry */
  case Removed(token: UUID)

  def live: Option[DataObjectPointer] = this match
    case Live(p, _) => Some(p)
    case Removed(_) => None
