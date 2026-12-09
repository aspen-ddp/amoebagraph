package io.github.aspen_ddp.amoebagraph.impl.plan

import io.github.aspen_ddp.amoebagraph.impl.records.RecordCodec
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, ObjectId}
import io.github.aspen_ddp.aspen.common.pool.PoolId

import java.util.UUID

/** Stands in for a pointer that is not allocated yet when planners measure encoded sizes */
private[plan] object ReservedPointer:

  /** A pointer that encodes to exactly NewPointerReserve bytes */
  val value: DataObjectPointer =
    val id = ObjectId(UUID.randomUUID())
    val pool = PoolId(UUID.randomUUID())
    val base = DataObjectPointer(id, pool, Array.emptyByteArray).toArray.length
    DataObjectPointer(id, pool, Array.fill[Byte](RecordCodec.NewPointerReserve - base)(0x7f))
