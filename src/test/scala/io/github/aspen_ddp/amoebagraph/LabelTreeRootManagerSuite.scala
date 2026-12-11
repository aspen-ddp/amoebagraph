package io.github.aspen_ddp.amoebagraph

import com.google.protobuf.ByteString
import io.github.aspen_ddp.amoebagraph.impl.{IndexKind, LabelTreeRootManager}
import io.github.aspen_ddp.amoebagraph.impl.tombstones.LabelDeletion
import io.github.aspen_ddp.aspen.client.{InvalidObject, Transaction}
import io.github.aspen_ddp.aspen.client.tkvl.{SplitFinalizationAction, TKVLInsert, TailRemovalFinalizationAction,
  TreeKind}
import io.github.aspen_ddp.aspen.client.KeyValueObjectState.ValueState
import io.github.aspen_ddp.aspen.common.objects.{ByteArrayKeyOrdering, Key, KeyValueObjectPointer, Value}

import java.util.concurrent.{CompletableFuture, TimeUnit}
import scala.concurrent.{ExecutionContext, Future, Promise}

/** Label trees deleted by the sweep (`LabelDeletion`) while finalization actions of earlier writes to them are pending:
  * those actions read the deleted tree as empty and complete (`LabelTreeRootManager`)
  */
class LabelTreeRootManagerSuite extends GraphTestSuite:

  private def id(s: String): GraphId = GraphId(ByteString.copyFromUtf8(s))

  /** `f`'s result, or None if it has not completed within `seconds` */
  private def within[A](seconds: Long)(f: Future[A])(using ExecutionContext): Future[Option[A]] =
    val timeout = Promise[Option[A]]()
    CompletableFuture.delayedExecutor(seconds, TimeUnit.SECONDS).execute(() => timeout.trySuccess(None))
    Future.firstCompletedOf(Seq(f.map(Some(_)), timeout.future))

  private def commit(db: GraphDatabase)(ops: GraphTransaction => Unit)(using ExecutionContext): Future[Unit] =
    val tx = db.newTransaction()
    ops(tx)
    tx.commit().flatMap(_ => waitForTransactionsToComplete())

  private def stateOf(db: GraphDatabase, label: String)(using ExecutionContext): Future[ValueState] =
    db.indexes.tree(IndexKind.VertexLabel).flatMap(_.get(Key(label)))
      .map(_.getOrElse(fail(s"no label key for $label")))

  private def host(state: ValueState): KeyValueObjectPointer = KeyValueObjectPointer(state.value.bytes)

  /** A database whose label "temp" had vertex a, since removed, and its tree then deleted by `LabelDeletion`. With the
    * label's state as read before the deletion, and the tree as opened then
    */
  private def deletedTemp()(using ExecutionContext) =
    for
      db <- newDatabase()
      _ <- commit(db)(_.addVertex(id("a"), "temp"))
      _ <- commit(db)(_.removeVertex(id("a")))
      state <- stateOf(db, "temp")
      tree <- db.indexes.labelTree(host(state))
      outcome <- LabelDeletion.deleteIfEmpty(db, IndexKind.VertexLabel, Key("temp"), state)
      _ <- waitForTransactionsToComplete()
    yield
      outcome should be (LabelDeletion.Outcome.Deleted)
      (db, state, tree)

  atest("a split finalization action on a deleted label tree completes"):
    given ExecutionContext = executionContext
    for
      (_, state, tree) <- deletedTemp()
      // As if a split had committed just before the deletion, its action still to run. Nothing reads the description
      action = new SplitFinalizationAction(client, null, tree.rootManager, 1, Key("x"), host(state))
      _ = action.execute()
      completed <- within(20)(action.complete)
    yield
      completed should be (Some(()))

  atest("a tail removal finalization action on a deleted label tree completes"):
    given ExecutionContext = executionContext
    for
      (_, state, tree) <- deletedTemp()
      action = new TailRemovalFinalizationAction(client, null, tree.rootManager, 1, Key("x"), host(state))
      _ = action.execute()
      completed <- within(20)(action.complete)
    yield
      completed should be (Some(()))

  atest("a deleted label host reads as an empty tree on read paths, and fails on write paths"):
    given ExecutionContext = executionContext
    for
      (_, state, _) <- deletedTemp()
      mgr = new LabelTreeRootManager(client, host(state))
      (tier, ordering, node) <- mgr.getRootNode()
      (_, _, freshNode) <- mgr.getFreshRootNode()
      root <- mgr.getRoot()
      tree <- mgr.getTree()
      entry <- tree.get(Key("x"))
      stored <- mgr.readStoredRoot().map(_ => None).recover { case e: InvalidObject => Some(e.provesDeletion) }
      update <- client.transact { tx =>
          given Transaction = tx
          mgr.prepareRootUpdate(0, None)
        }.map(_ => None).recover { case e: InvalidObject => Some(e.provesDeletion) }
    yield
      tier should be (0)
      ordering should be (ByteArrayKeyOrdering)
      node should be (None)
      freshNode should be (None)
      root.kind should be (TreeKind.KeyValueObjects)
      root.orootObject should be (None)
      entry should be (None)
      stored should be (Some(true))
      update should be (Some(true))

  atest("a decoded label tree root manager names the same host"):
    given ExecutionContext = executionContext
    for
      (_, state, _) <- deletedTemp()
    yield
      val mgr = new LabelTreeRootManager(client, host(state))
      val decoded = LabelTreeRootManager.createRootManager(client, mgr.encode())
      decoded.host should be (host(state))
      decoded.typeId should be (mgr.typeId)

  atest("prepareGuardEmpty guards an empty label tree without excluding another guard"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      _ <- commit(db): tx =>
        tx.addVertex(id("a"), "person")
        tx.addVertex(id("b"), "person")
      // A label whose tree has no node yet
      _ <- client.transact: tx =>
        given Transaction = tx
        tx.replaySafe("a label key inserted under DoesNotExist")
        for
          host <- db.indexes.newLabelHost(Map())
          index <- db.indexes.tree(IndexKind.VertexLabel)
          _ <- index.prepareUpdates(List(TKVLInsert(Key("empty"), Value(host.toArray), requireDoesNotExist = true)),
            Nil)
        yield ()
      _ <- waitForTransactionsToComplete()
      mgr <- stateOf(db, "empty").map(s => new LabelTreeRootManager(client, host(s)))
      vertices <- Future.sequence(Seq("a", "b").map(v => db.reads.vertex(id(v)).map(_.get)))
      // Each guards the empty tree, its pin a version bump of a vertex of its own; both commit together, their Accepts
      // held until both have committed, so neither can wait for the other
      staged <- Future.sequence(vertices.map: rv =>
        val tx = client.newTransaction()
        given Transaction = tx
        mgr.prepareGuardEmpty().map: guarded =>
          tx.bumpVersion(rv.pointer, rv.state.revision)
          tx -> guarded)
      hold = AcceptHold()
      _ = hold.start()
      _ <- Future.sequence(staged.map(_._1.commit()))
      together = hold.release()
      _ <- waitForTransactionsToComplete()
      after <- Future.sequence(vertices.map(rv => client.readMetadata(rv.pointer).map(_.revision)))
    yield
      staged.map(_._2) should be (Seq(true, true))
      together should be (true)
      after.zip(vertices.map(_.state.revision)).count(_ == _) should be (0)

  atest("label trees are opened and created with the label tree root manager"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      _ <- commit(db)(_.addVertex(id("a"), "person"))
      state <- stateOf(db, "person")
      tree <- db.indexes.labelTree(host(state))
    yield
      tree.rootManager shouldBe a [LabelTreeRootManager]
