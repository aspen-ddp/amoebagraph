package io.github.aspen_ddp.amoebagraph

import com.google.protobuf.ByteString
import io.github.aspen_ddp.amoebagraph.impl.{Allocation, IndexKind, IndexWalks, Limits, ObjectReads}
import io.github.aspen_ddp.amoebagraph.impl.tombstones.LabelDeletion
import io.github.aspen_ddp.aspen.client.{InvalidObject, Transaction}
import io.github.aspen_ddp.aspen.client.KeyValueObjectState.ValueState
import io.github.aspen_ddp.aspen.common.objects.{Key, KeyValueObjectPointer}

import scala.concurrent.{ExecutionContext, Future}

/** `LabelDeletion.deleteIfEmpty`: an empty label's tree, host and label index entry are deleted in one transaction; a
  * label holding an entry, or one changed after the deletion read it, is kept
  */
class LabelDeletionSuite extends GraphTestSuite:

  private def id(s: String): GraphId = GraphId(ByteString.copyFromUtf8(s))

  private def commit(db: GraphDatabase)(ops: GraphTransaction => Unit)(using ExecutionContext): Future[Unit] =
    val tx = db.newTransaction()
    ops(tx)
    tx.commit().flatMap(_ => waitForTransactionsToComplete())

  /** The label key's value in the label index of `kind` */
  private def labelState(db: GraphDatabase, kind: IndexKind, label: String)
                        (using ExecutionContext): Future[Option[ValueState]] =
    db.indexes.tree(kind).flatMap(_.get(Key(label)))

  /** The label key's value in the vertex label index, which holds the label */
  private def stateOf(db: GraphDatabase, label: String)(using ExecutionContext): Future[ValueState] =
    labelState(db, IndexKind.VertexLabel, label).map(_.getOrElse(fail(s"no label key for $label")))

  private def host(state: ValueState): KeyValueObjectPointer = KeyValueObjectPointer(state.value.bytes)

  private def labelled(db: GraphDatabase, label: String)(using ExecutionContext): Future[Set[GraphId]] =
    var found = Set.empty[GraphId]
    db.foreachVertexWithLabel(label)(v => Future.successful { found += v.id }).map(_ => found)

  /** Every node of the label tree under `host` */
  private def nodes(db: GraphDatabase, host: KeyValueObjectPointer)
                   (using ExecutionContext): Future[Vector[KeyValueObjectPointer]] =
    var found = Vector.empty[KeyValueObjectPointer]
    db.indexes.labelTree(host).flatMap(_.foreachNode((_, p) => Future.successful { found :+= p })).map(_ => found)

  /** True if reading `ptr` proves it deleted */
  private def deleted(ptr: KeyValueObjectPointer)(using ExecutionContext): Future[Boolean] =
    client.read(ptr).map(_ => false).recover { case e: InvalidObject => e.provesDeletion }

  private def deleteIfEmpty(db: GraphDatabase, label: String, state: ValueState,
                            afterRead: () => Future[Unit] = () => Future.unit)
                           (using ExecutionContext): Future[LabelDeletion.Outcome] =
    LabelDeletion.deleteIfEmpty(db, IndexKind.VertexLabel, Key(label), state, afterRead)
      .flatMap(o => waitForTransactionsToComplete().map(_ => o))

  /** A database whose label "temp" had vertex a, since removed: its tree is empty */
  private def emptiedTemp()(using ExecutionContext): Future[GraphDatabase] =
    for
      db <- newDatabase()
      _ <- commit(db)(_.addVertex(id("a"), "temp"))
      _ <- commit(db)(_.removeVertex(id("a")))
    yield
      db

  atest("an emptied vertex label's tree, host and index entry are deleted"):
    given ExecutionContext = executionContext
    for
      db <- emptiedTemp()
      state <- stateOf(db, "temp")
      treeNodes <- nodes(db, host(state))
      outcome <- deleteIfEmpty(db, "temp", state)
      after <- labelState(db, IndexKind.VertexLabel, "temp")
      hostDeleted <- deleted(host(state))
      nodesDeleted <- Future.sequence(treeNodes.map(deleted))
      found <- labelled(db, "temp")
    yield
      outcome should be (LabelDeletion.Outcome.Deleted)
      after should be (None)
      hostDeleted should be (true)
      treeNodes should not be empty
      nodesDeleted.forall(identity) should be (true)
      found should be (Set())

  atest("a label tree holding an entry is kept"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      _ <- commit(db)(_.addVertex(id("a"), "person"))
      state <- stateOf(db, "person")
      outcome <- deleteIfEmpty(db, "person", state)
      after <- labelState(db, IndexKind.VertexLabel, "person")
      found <- labelled(db, "person")
    yield
      outcome should be (LabelDeletion.Outcome.NotEmpty)
      after.map(_.revision) should be (Some(state.revision))
      found should be (Set(id("a")))

  atest("a label filled after the deletion read it empty is kept"):
    given ExecutionContext = executionContext
    for
      db <- emptiedTemp()
      state <- stateOf(db, "temp")
      outcome <- deleteIfEmpty(db, "temp", state, () => commit(db)(_.addVertex(id("b"), "temp")))
      after <- labelState(db, IndexKind.VertexLabel, "temp")
      found <- labelled(db, "temp")
    yield
      // The insert committed before the transaction: its lock finds the entry (`prepareRequireEmpty` false)
      outcome should be (LabelDeletion.Outcome.NotEmpty)
      after.map(_.revision) should be (Some(state.revision))
      found should be (Set(id("b")))

  atest("a label used again after its tree was deleted gets a new tree"):
    given ExecutionContext = executionContext
    for
      db <- emptiedTemp()
      state <- stateOf(db, "temp")
      outcome <- deleteIfEmpty(db, "temp", state)
      _ <- commit(db)(_.addVertex(id("c"), "temp"))
      again <- stateOf(db, "temp")
      found <- labelled(db, "temp")
    yield
      outcome should be (LabelDeletion.Outcome.Deleted)
      host(again) should not be (host(state))
      found should be (Set(id("c")))

  atest("a stale label state, the key since rewritten, is a race"):
    given ExecutionContext = executionContext
    for
      db <- emptiedTemp()
      state <- stateOf(db, "temp")
      first <- deleteIfEmpty(db, "temp", state)
      _ <- commit(db)(_.addVertex(id("d"), "temp"))
      second <- deleteIfEmpty(db, "temp", state)
      found <- labelled(db, "temp")
    yield
      first should be (LabelDeletion.Outcome.Deleted)
      second should be (LabelDeletion.Outcome.Raced)
      found should be (Set(id("d")))

  atest("a stale label state, only the key deleted since and the tree kept, is a race that deletes nothing"):
    given ExecutionContext = executionContext
    for
      db <- emptiedTemp()
      state <- stateOf(db, "temp")
      treeNodes <- nodes(db, host(state))
      // Only the label key goes: the host and nodes stay, so only the key's deletion at its revision fails
      _ <- client.transact: tx =>
        given Transaction = tx
        db.indexes.tree(IndexKind.VertexLabel)
          .flatMap(_.prepareUpdates(Nil, Nil, deletesAtRevision = List(Key("temp") -> state.revision)))
      _ <- waitForTransactionsToComplete()
      outcome <- deleteIfEmpty(db, "temp", state)
      hostDeleted <- deleted(host(state))
      nodesDeleted <- Future.sequence(treeNodes.map(deleted))
    yield
      outcome should be (LabelDeletion.Outcome.Raced)
      hostDeleted should be (false)
      nodesDeleted.exists(identity) should be (false)

  atest("a label walk that finds its host deleted yields nothing"):
    given ExecutionContext = executionContext
    for
      db <- emptiedTemp()
      state <- stateOf(db, "temp")
      outcome <- deleteIfEmpty(db, "temp", state)
      // The label index read before the deletion, the tree read after it
      stale = new ObjectReads(db.client, db.indexes, db.removalRegister):
        override def labelHost(kind: IndexKind, label: String): Future[Option[KeyValueObjectPointer]] =
          Future.successful(Some(host(state)))
      visited <- {
        var n = 0
        new IndexWalks(db.client, db.indexes, stale).verticesWithLabel("temp")(_ => Future.successful { n += 1 })
          .map(_ => n)
      }
    yield
      outcome should be (LabelDeletion.Outcome.Deleted)
      visited should be (0)

  /** A database whose label "big" spans several tier-0 nodes, its second tier-0 node then deleted under the tree, as
    * no join would: its left neighbour still links to it. With the label's state and its tier-0 nodes as first read
    */
  private def danglingBig()
                         (using ExecutionContext): Future[(GraphDatabase, ValueState, Vector[KeyValueObjectPointer])] =
    for
      // Long ids in small nodes, so the label's 60 entries take several tier-0 nodes
      db <- newDatabase(config = _.copy(propertyKeyLimit = 256, indexedValueLimit = 8,
        indexTreeNodeSize = Limits.indexNodeFloor(2 * 8 + 2 + 256)))
      _ <- commit(db)(tx => (0 until 60).foreach(n => tx.addVertex(id(f"$n%03d" + "x" * 200), "big")))
      state <- stateOf(db, "big")
      tier0 <- {
        var found = Vector.empty[KeyValueObjectPointer]
        db.indexes.labelTree(host(state))
          .flatMap(_.foreachNode((tier, p) => Future.successful { if tier == 0 then found :+= p }))
          .map(_ => found)
      }
      second <- client.read(tier0(1))
      _ <- client.transact: tx =>
        given Transaction = tx
        Allocation.deleteAt(tier0(1), second.revision, second.refcount)
        Future.unit
      _ <- waitForTransactionsToComplete()
    yield
      (db, state, tier0)

  atest("a label walk that cannot read a node of a live host fails"):
    given ExecutionContext = executionContext
    for
      (db, _, tier0) <- danglingBig()
      walked <- labelled(db, "big").map(Right(_)).recover { case e: InvalidObject => Left(e.provesDeletion) }
    yield
      tier0.size should be > 2
      walked should be (Left(true))

  atest("a label holding an entry is not walked node by node"):
    given ExecutionContext = executionContext
    for
      // A walk of every node would end at the deleted node, incomplete: Raced. The first entry decides first
      (db, state, _) <- danglingBig()
      outcome <- LabelDeletion.deleteIfEmpty(db, IndexKind.VertexLabel, Key("big"), state)
    yield
      outcome should be (LabelDeletion.Outcome.NotEmpty)
