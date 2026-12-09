package io.github.aspen_ddp.amoebagraph.impl

import io.github.aspen_ddp.amoebagraph.GraphTestSuite
import io.github.aspen_ddp.aspen.client.Transaction
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, Key, Value}

import java.util.UUID
import scala.concurrent.ExecutionContext

class AllocationSuite extends GraphTestSuite:

  atest("objects allocated pointer first can hold each other's pointers"):
    given ExecutionContext = executionContext
    val holderId = UUID.randomUUID()
    val key = Key("a")
    for
      alloc <- client.getAllocator(defaultConfig.nodeAllocator)
      (a, b) <- client.transact: t =>
        given Transaction = t
        for
          a <- Allocation.allocateFirst(alloc)
          b <- Allocation.allocateFirst(alloc)
          _ = Allocation.writeAllocated(a, b.toArray)
          _ = Allocation.writeAllocated(b, a.toArray)
          holder <- alloc.allocateKeyValueObject(Map(key -> Value(a.toArray)))
          // Pins the transaction and stores the holder's pointer
          _ <- client.prepareRegisterObject(holderId, holder)
        yield
          (a, b)
      _ <- waitForTransactionsToComplete()
      holder <- client.getRegisteredKeyValueObject(holderId)
      kvos <- client.read(holder)
      held = DataObjectPointer(kvos.contents(key).value.bytes)
      aState <- client.read(held)
      bState <- client.read(DataObjectPointer(aState.data.getByteArray))
    yield
      held should be(a)
      DataObjectPointer(aState.data.getByteArray) should be(b)
      DataObjectPointer(bState.data.getByteArray) should be(a)
