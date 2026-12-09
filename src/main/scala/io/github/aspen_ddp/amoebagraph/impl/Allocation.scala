package io.github.aspen_ddp.amoebagraph.impl

import io.github.aspen_ddp.aspen.client.{ObjectAllocator, Transaction}
import io.github.aspen_ddp.aspen.common.DataBuffer
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, ObjectPointer, ObjectRefcount, ObjectRevision}

import scala.concurrent.Future

/** Allocating DataObjects pointer first, so objects allocated in one transaction can hold each other's pointers, and
  * deleting objects
  */
object Allocation:

  /** Adds the allocation of a DataObject to the transaction, without content. `writeAllocated` must give it content in
    * the same transaction
    */
  def allocateFirst(alloc: ObjectAllocator)(using Transaction): Future[DataObjectPointer] =
    alloc.allocateDataObject()

  /** Gives `ptr`, from `allocateFirst` in this transaction, its content and its initial refcount */
  def writeAllocated(ptr: DataObjectPointer, content: Array[Byte])(using tx: Transaction): Unit =
    tx.overwrite(ptr, ObjectRevision.Allocating, DataBuffer(content))
    tx.setRefcount(ptr, ObjectRefcount.Allocating, ObjectRefcount(0, 1))

  /** Deletes the object, whose refcount was read as `refcount` */
  def delete(ptr: ObjectPointer, refcount: ObjectRefcount)(using tx: Transaction): Unit =
    tx.setRefcount(ptr, refcount, refcount.setCount(0))
