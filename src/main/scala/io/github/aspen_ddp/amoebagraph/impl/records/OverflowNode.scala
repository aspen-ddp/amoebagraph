package io.github.aspen_ddp.amoebagraph.impl.records

import io.github.aspen_ddp.aspen.common.objects.DataObjectPointer

final case class OverflowNode(edges: Vector[EdgeCopy], next: Option[DataObjectPointer])
