package io.github.aspen_ddp.amoebagraph.impl

import io.github.aspen_ddp.aspen.client.{ObjectAllocator, Transaction}
import io.github.aspen_ddp.aspen.common.DataBuffer
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, KeyValueObjectPointer, ObjectPointer, ObjectRefcount, ObjectRevision}
import io.github.aspen_ddp.aspen.common.transaction.KeyValueUpdate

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

  /** Deletes the object read at `revision` with `refcount`, and only while it is still at that revision: its version
    * is bumped too, as Aspen's TKVL does for the nodes it deletes. A racing write of the object then aborts one
    * transaction or the other, rather than content being written into a deleted object or lost with it. For objects
    * whose content the deletion depends on (vertices, overflow nodes, property tree nodes and hosts); large values
    * never change, and `delete` suits them
    */
  def deleteAt(ptr: ObjectPointer, revision: ObjectRevision, refcount: ObjectRefcount)(using tx: Transaction): Unit =
    tx.bumpVersion(ptr, revision)
    tx.setRefcount(ptr, refcount, refcount.setCount(0))

  /** Deletes the host of a tree (a KeyValue object holding the root under `Indexes.RootKey`) read at `revision`, with
    * its root key at `rootRevision`, and only while both still hold. Changing a tree's root, the creation of its
    * first node included, rewrites the root key and leaves the object's revision as it was: a deletion bound to the
    * object's revision alone would commit alongside a first insert into an empty tree, orphaning its new node.
    * `also` are further requirements on the host's keys
    */
  def deleteTreeHost(host: KeyValueObjectPointer, revision: ObjectRevision, rootRevision: ObjectRevision,
                     refcount: ObjectRefcount, also: List[KeyValueUpdate.KeyRequirement] = Nil)
                    (using tx: Transaction): Unit =
    tx.update(host, Some(revision), None, KeyValueUpdate.KeyRevision(Indexes.RootKey, rootRevision) :: also, Nil)
    tx.setRefcount(host, refcount, refcount.setCount(0))
