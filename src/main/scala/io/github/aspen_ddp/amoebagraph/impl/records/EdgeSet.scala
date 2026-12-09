package io.github.aspen_ddp.amoebagraph.impl.records

import io.github.aspen_ddp.aspen.common.objects.DataObjectPointer

/** A vertex's edges: embedded, or chains of overflow nodes (the heads of the out and in chains) */
enum EdgeSet:
  case Embedded(out: Vector[EdgeCopy], in: Vector[EdgeCopy])
  case Overflow(outHead: Option[DataObjectPointer], inHead: Option[DataObjectPointer])
