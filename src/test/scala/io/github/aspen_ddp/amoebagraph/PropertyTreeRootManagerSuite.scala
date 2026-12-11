package io.github.aspen_ddp.amoebagraph

import com.google.protobuf.ByteString
import io.github.aspen_ddp.amoebagraph.impl.PropertyTreeRootManager
import io.github.aspen_ddp.amoebagraph.impl.records.PropertySet
import io.github.aspen_ddp.aspen.client.tkvl.{InitialNodeAlreadyExists, SplitFinalizationAction}
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, Key, KeyValueObjectPointer, Value}

import java.util.concurrent.{CompletableFuture, TimeUnit}
import scala.concurrent.{ExecutionContext, Future, Promise}

/** Property trees deleted with their vertex or edge while finalization actions of earlier writes to them are pending:
  * those actions read the deleted tree as empty and complete (`PropertyTreeRootManager`).
  *
  * Small limits as in RemovalSuite, so that a few kilobytes of properties make a tree and split its nodes.
  */
class PropertyTreeRootManagerSuite extends GraphTestSuite:

  override def testPoolMaxSliceSize: Option[Int] = Some(8 * 1024)

  private def smallLimits(c: DatabaseConfig): DatabaseConfig =
    c.copy(vertexEmbeddedPropertiesLimit = 2 * 1024, edgeEmbeddedPropertiesLimit = 1024,
      propertyTreeNodeSize = 4 * 1024, embeddedValueLimit = 512, propertyKeyLimit = 256,
      indexedValueLimit = 8)

  private def id(s: String): GraphId = GraphId(ByteString.copyFromUtf8(s))
  private def filled(size: Int, b: Int): ByteString = ByteString.copyFrom(Array.fill[Byte](size)(b.toByte))

  /** `f`'s result, or None if it has not completed within `seconds` */
  private def within[A](seconds: Long)(f: Future[A])(using ExecutionContext): Future[Option[A]] =
    val timeout = Promise[Option[A]]()
    CompletableFuture.delayedExecutor(seconds, TimeUnit.SECONDS).execute(() => timeout.trySuccess(None))
    Future.firstCompletedOf(Seq(f.map(Some(_)), timeout.future))

  private def treeHost(db: GraphDatabase, v: GraphId)(using ExecutionContext): Future[KeyValueObjectPointer] =
    db.reads.vertex(v).map: rv =>
      rv.get.record.properties match
        case PropertySet.Tree(host) => host
        case other => fail(s"not a tree: $other")

  atest("a split finalization action on a removed vertex's property tree completes"):
    given ExecutionContext = executionContext
    val v = id("v")
    for
      db <- newDatabase(config = smallLimits)
      _ <- db.newTransaction().tap(_.addVertex(v, "person", (1 to 8).map(i => s"t$i" -> filled(300, i)).toMap))
        .commit()
      _ <- waitForTransactionsToComplete()
      host <- treeHost(db, v)
      _ <- db.newTransaction().tap(_.removeVertex(v)).commit()
      _ <- waitForTransactionsToComplete()
      // As if a split of the tree's root node had committed just before the removal, its action still to run.
      // Nothing reads the transaction description
      action = new SplitFinalizationAction(client, null, new PropertyTreeRootManager(client, host), 1, Key("t5"), host)
      _ = action.execute()
      completed <- within(20)(action.complete)
    yield
      completed should be(Some(()))

  atest("creating the initial node of a property tree that has one fails InitialNodeAlreadyExists, staging nothing"):
    given ExecutionContext = executionContext
    val v = id("v")
    for
      db <- newDatabase(config = smallLimits)
      _ <- db.newTransaction().tap(_.addVertex(v, "person", (1 to 8).map(i => s"t$i" -> filled(300, i)).toMap))
        .commit()
      _ <- waitForTransactionsToComplete()
      host <- treeHost(db, v)
      // As a creator that read the tree empty, then lost to another: its fresh read finds the node
      tx = client.newTransaction()
      err <- new PropertyTreeRootManager(client, host).createInitialNode(Map(Key("x") -> Value(Array[Byte](1))))(using tx)
        .failed
      txErr <- tx.result.failed
    yield
      err shouldBe an[InitialNodeAlreadyExists]
      txErr should be theSameInstanceAs err

  atest("removing a vertex right after writes split its property tree lets their finalization actions complete"):
    given ExecutionContext = executionContext
    val v = id("v")
    for
      db <- newDatabase(config = smallLimits)
      _ <- db.newTransaction().tap(_.addVertex(v, "person", (1 to 8).map(i => s"t$i" -> filled(300, i)).toMap))
        .commit()
      _ <- waitForTransactionsToComplete()
      // Each commit grows the tree past a node; nothing waits for their finalization actions
      _ <- (1 to 6).foldLeft(Future.unit): (acc, round) =>
        acc.flatMap: _ =>
          db.newTransaction().tap(tx => (1 to 5).foreach(i => tx.setVertexProperty(v, s"r$round-$i", filled(300, i))))
            .commit()
      _ <- db.newTransaction().tap(_.removeVertex(v)).commit()
      settled <- within(60)(waitForTransactionsToComplete())
      gone <- db.getVertex(v)
    yield
      settled should be(Some(()))
      gone should be(None)

  atest("a new vertex with more properties than a tree node holds starts its tree with nodes that fit"):
    given ExecutionContext = executionContext
    val v = id("v")
    val props = (1 to 20).map(i => f"p$i%02d" -> filled(300, i)).toMap
    for
      db <- newDatabase(config = smallLimits)
      _ <- db.newTransaction().tap(_.addVertex(v, "person", props)).commit()
      _ <- waitForTransactionsToComplete()
      host <- treeHost(db, v)
      (_, leaves) <- db.reads.treeLeaves(host)
      sizes <- Future.sequence(leaves.map(n => client.read(DataObjectPointer(n.pointer.toArray)).map(_.data.size)))
      read <- db.vertexProperties(v)
    yield
      leaves.size should be > 1
      all(sizes) should be <= db.config.propertyTreeNodeSize
      read should be(props)

  extension (tx: GraphTransaction)
    private def tap(f: GraphTransaction => Unit): GraphTransaction =
      f(tx)
      tx
