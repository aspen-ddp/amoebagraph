package io.github.aspen_ddp.amoebagraph.impl

import io.github.aspen_ddp.amoebagraph.{GraphDatabase, GraphTestSuite}
import io.github.aspen_ddp.aspen.client.Transaction

import java.util.UUID
import scala.concurrent.ExecutionContext

class RemovalRegisterSuite extends GraphTestSuite:

  atest("a new database has an empty register, and a loaded one finds it"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      r <- db.reads.removals()
      loaded <- GraphDatabase.load(client, "g")
      r2 <- loaded.reads.removals()
    yield
      r.entries shouldBe empty
      r.contentSize shouldBe 0
      r2.pointer.id shouldBe r.pointer.id

  atest("entries added and removed are read back"):
    given ExecutionContext = executionContext
    val token = UUID.randomUUID()
    for
      db <- newDatabase()
      alloc <- client.getAllocator(defaultConfig.nodeAllocator)
      r0 <- db.reads.removals()
      vertex <- client.transact: t =>
        given Transaction = t
        for
          p <- Allocation.allocateFirst(alloc)
          _ = Allocation.writeAllocated(p, Array[Byte](1))
          // Pins the transaction and stores the pointer
          _ <- client.prepareRegisterObject(UUID.randomUUID(), p)
        yield
          p
      _ <- waitForTransactionsToComplete()
      _ <- client.transact: t =>
        given Transaction = t
        RemovalRegister.stageAdd(r0, RemovalEntry(vertex, token))
        scala.concurrent.Future.unit
      _ <- waitForTransactionsToComplete()
      r1 <- db.reads.removals()
      _ <- client.transact: t =>
        given Transaction = t
        RemovalRegister.stageRemove(r1, vertex)
        scala.concurrent.Future.unit
      _ <- waitForTransactionsToComplete()
      r2 <- db.reads.removals()
    yield
      r1.names(vertex) shouldBe true
      r1.entries(vertex.id).token shouldBe token
      r1.contentSize shouldBe RemovalRegister.entrySize(vertex)
      r2.names(vertex) shouldBe false
      r2.entries shouldBe empty
