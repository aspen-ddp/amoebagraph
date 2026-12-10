package io.github.aspen_ddp.amoebagraph.impl.tombstones

import com.google.protobuf.ByteString
import io.github.aspen_ddp.amoebagraph.{GraphDatabase, GraphId, GraphTestSuite}
import io.github.aspen_ddp.amoebagraph.impl.{IndexKind, ObjectReads}
import io.github.aspen_ddp.amoebagraph.impl.records.{IndexEntry, RecordCodec}
import io.github.aspen_ddp.aspen.client.KeyValueObjectState.ValueState
import io.github.aspen_ddp.aspen.common.HLCTimestamp
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, ObjectRevision, Value}

import java.util.UUID
import scala.concurrent.{ExecutionContext, Future}
import scala.concurrent.duration.*

class TombstoneDeletionSuite extends GraphTestSuite:

  private def id(s: String): GraphId = GraphId(ByteString.copyFromUtf8(s))

  private val Now = 10_000_000L

  private def state(entry: IndexEntry, wallTime: Long): ValueState =
    ValueState(Value(RecordCodec.encode(entry)), ObjectRevision(io.github.aspen_ddp.aspen.common.transaction.TransactionId(UUID.randomUUID())),
      HLCTimestamp(wallTime << 16))

  test("a tombstone at least minAge old gives its token"):
    val token = UUID.randomUUID()
    val s = state(IndexEntry.Removed(token), Now - 1.minute.toMillis)
    TombstoneDeletion.deletable(s, Now, 1.minute, Set()) should be (Some(token))
    TombstoneDeletion.deletable(s, Now, 1.minute + 1.millis, Set()) should be (None)

  test("a tombstone younger than minAge is kept"):
    val s = state(IndexEntry.Removed(UUID.randomUUID()), Now - 59.seconds.toMillis)
    TombstoneDeletion.deletable(s, Now, 1.minute, Set()) should be (None)

  test("a tombstone stamped ahead of the local clock is kept"):
    val s = state(IndexEntry.Removed(UUID.randomUUID()), Now + 5.seconds.toMillis)
    TombstoneDeletion.deletable(s, Now, Duration.Zero, Set()) should be (None)

  test("a tombstone whose removal is registered is kept"):
    val token = UUID.randomUUID()
    val s = state(IndexEntry.Removed(token), Now - 1.hour.toMillis)
    TombstoneDeletion.deletable(s, Now, 1.minute, Set(token)) should be (None)
    TombstoneDeletion.deletable(s, Now, 1.minute, Set(UUID.randomUUID())) should be (Some(token))

  test("a live entry is kept"):
    val ptr = DataObjectPointer(io.github.aspen_ddp.aspen.common.objects.ObjectId(UUID.randomUUID()),
      io.github.aspen_ddp.aspen.common.pool.PoolId(UUID.randomUUID()), Array[Byte](1, 2, 3, 4))
    val s = state(IndexEntry.Live(ptr, UUID.randomUUID()), Now - 1.hour.toMillis)
    TombstoneDeletion.deletable(s, Now, 1.minute, Set()) should be (None)

  private def keyState(db: GraphDatabase, v: GraphId)(using ExecutionContext): Future[Option[ValueState]] =
    db.indexes.tree(IndexKind.Vertex).flatMap(_.get(ObjectReads.idKey(v)))

  private def removed(db: GraphDatabase, v: GraphId)(using ExecutionContext): Future[Unit] =
    val tx = db.newTransaction()
    tx.addVertex(v, "x")
    for
      _ <- tx.commit()
      _ <- waitForTransactionsToComplete()
      rm = db.newTransaction()
      _ = rm.removeVertex(v)
      _ <- rm.commit()
      _ <- waitForTransactionsToComplete()
    yield ()

  atest("deleting a tombstone at its revision removes the key, and the id can be created again"):
    val v = id("v")
    for
      db <- newDatabase()
      _ <- removed(db, v)
      s <- keyState(db, v).map(_.get)
      _ = RecordCodec.decodeIndexEntry(s.value.bytes) shouldBe a [IndexEntry.Removed]
      ok <- TombstoneDeletion.deleteBatch(db, IndexKind.Vertex, Vector(ObjectReads.idKey(v) -> s.revision))
      _ <- waitForTransactionsToComplete()
      after <- keyState(db, v)
      again = db.newTransaction()
      _ = again.addVertex(v, "x")
      _ <- again.commit()
    yield
      ok should be (true)
      after should be (None)

  atest("a tombstone overwritten since it was read is not deleted"):
    val v = id("w")
    for
      db <- newDatabase()
      _ <- removed(db, v)
      s <- keyState(db, v).map(_.get)
      again = db.newTransaction()
      _ = again.addVertex(v, "x")
      _ <- again.commit()
      _ <- waitForTransactionsToComplete()
      ok <- TombstoneDeletion.deleteBatch(db, IndexKind.Vertex, Vector(ObjectReads.idKey(v) -> s.revision))
      _ <- waitForTransactionsToComplete()
      after <- keyState(db, v)
    yield
      ok should be (false)
      RecordCodec.decodeIndexEntry(after.get.value.bytes) shouldBe a [IndexEntry.Live]

  atest("an empty batch is true"):
    for
      db <- newDatabase()
      ok <- TombstoneDeletion.deleteBatch(db, IndexKind.Vertex, Vector())
    yield
      ok should be (true)

  atest("registeredTokens is empty for a database with no removal in progress"):
    for
      db <- newDatabase()
      tokens <- TombstoneDeletion.registeredTokens(db)
    yield
      tokens should be (Set.empty[UUID])
