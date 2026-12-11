package io.github.aspen_ddp.amoebagraph.impl.index

import io.github.aspen_ddp.amoebagraph.GraphDatabase
import io.github.aspen_ddp.amoebagraph.impl.{Allocation, Indexes}
import io.github.aspen_ddp.amoebagraph.impl.records.{DropProgress, RecordCodec}
import io.github.aspen_ddp.aspen.client.{InvalidObject, KeyValueObjectState, Transaction}
import io.github.aspen_ddp.aspen.client.tkvl.{ListNode, NodeEncoding, Root}
import io.github.aspen_ddp.aspen.common.objects.{Insert, Key, KeyValueObjectPointer, ObjectPointer}
import io.github.aspen_ddp.aspen.common.transaction.KeyValueUpdate

import scala.concurrent.{ExecutionContext, Future}

/** The deletion of a dropped index's tree, in steps of up to `batch` nodes. It deletes each tier along its right
  * links from the tier's leftmost node, tier 0 first and then each tier upward, and the host last. The links of tier
  * 0 reach every node there is, a node split off but not yet entered in the tier above (a finalization action still
  * pending) included, and no step reads a tier again to find the nodes of another.
  *
  * Where the deletion stands is kept in the host under `DropKey` (`DropProgress`): the first step finds the leftmost
  * node of every tier by descending from the root, and every step writes the node it will delete next. That write, at
  * the key's revision as read, is the step's pin, together with each node's deletion at its revision as read: two
  * runners never apply one step twice, and a racing write of a node aborts one transaction or the other. The step
  * that deletes the last node deletes the host, with `DropKey` at its revision as read, as well.
  */
object IndexDrop:

  val DropKey: Key = Key("drop")

  /** Deletes the next batch of the tree hosted at `host`: `Finished` when the host was deleted, by this step or one
    * before it, `Continue` when nodes remain. Fails with the transaction's failure when it raced
    */
  def step(db: GraphDatabase, host: KeyValueObjectPointer, batch: Int): Future[BuildOutcome] =
    given ExecutionContext = db.client.clientContext
    // Only the host's deletion ends the task: a node proved deleted anywhere else is a race (another runner of the
    // task deleted it, or a join did), and the step fails to be run again from the position then stored
    db.client.read(host).map(Some(_)).recover:
      case e: InvalidObject if e.provesDeletion => None
    .flatMap:
      case None => Future.successful(BuildOutcome.Finished)
      case Some(hostState) => stepOn(db, host, batch, hostState)

  private def stepOn(db: GraphDatabase, host: KeyValueObjectPointer, batch: Int, hostState: KeyValueObjectState)
                    (using ExecutionContext): Future[BuildOutcome] =
    val rootState = hostState.contents(Indexes.RootKey)
    val root = Root(db.client, rootState.value.bytes)
    val stored = hostState.contents.get(DropKey)
    val encoding = NodeEncoding(root.kind)
    val dropRequirement = stored match
      case Some(vs) => KeyValueUpdate.KeyRevision(DropKey, vs.revision)
      case None => KeyValueUpdate.DoesNotExist(DropKey)

    def read(pointer: ObjectPointer): Future[ListNode] =
      encoding.read(db.client, pointer, Key.AbsoluteMinimum, root.ordering, "AmoebaGraph index drop")

    // The leftmost nodes from the tier of `node` down to tier `stop`, lowest first, found through each node's first
    // entry; `found` holds the nodes met so far, the lowest first
    def descend(node: ListNode, tier: Int, stop: Int, found: List[ObjectPointer]): Future[Vector[ObjectPointer]] =
      if tier == stop then
        Future.successful(found.toVector)
      else
        node.get(Key.AbsoluteMinimum) match
          case None => Future.failed(IllegalStateException(s"tier $tier of an index tree has no leftmost entry"))
          case Some(v) =>
            val child = ObjectPointer(v.bytes)
            read(child).flatMap(descend(_, tier - 1, stop, child :: found))

    // The leftmost node of every tier, lowest first, found from the root; None if the tree has no nodes
    def leftmostNodes(): Future[Option[Vector[ObjectPointer]]] =
      root.orootObject match
        case None => Future.successful(None)
        case Some(top) =>
          read(top).flatMap(descend(_, root.tier, 0, List(top)).map(Some(_)))
            .recover:
              case e: InvalidObject if e.provesDeletion => None

    // Up to `batch` nodes from `pointer` of `tier` on, and the node to delete after them
    def collect(progress: DropProgress, found: Vector[(Int, ListNode)])
               : Future[(Vector[(Int, ListNode)], Option[DropProgress])] =
      if found.size >= batch then
        Future.successful((found, Some(progress)))
      else
        read(progress.next).flatMap: node =>
          val here = found :+ (progress.tier -> node)
          node.link match
            case Some(link) => collect(progress.copy(next = link.pointer), here)
            case None if progress.tier + 1 < progress.leftmost.size =>
              collect(progress.copy(tier = progress.tier + 1, next = progress.leftmost(progress.tier + 1)), here)
            case None => Future.successful((here, None))

    // A tree that grew a tier since the position was stored (a split finalization still pending at the drop made a
    // new root): the new tiers are put on top of its `leftmost`, so that the walk reaches them. The host's deletion
    // requires the root key as read here, so a tree growing after this read fails the step
    def withNewTiers(progress: DropProgress): Future[DropProgress] =
      val known = progress.leftmost.size
      root.orootObject match
        case Some(top) if root.tier >= known =>
          read(top).flatMap(descend(_, root.tier, known, List(top)))
            .map(newTiers => progress.copy(leftmost = progress.leftmost ++ newTiers))
        case _ => Future.successful(progress)

    val position: Future[Option[DropProgress]] = stored match
      case Some(vs) => withNewTiers(RecordCodec.decodeDropProgress(vs.value.bytes)).map(Some(_))
      case None => leftmostNodes().map(_.map(l => DropProgress(0, l.head, l)))

    position.flatMap:
      case None => Future.successful((Vector.empty[(Int, ListNode)], None))
      case Some(progress) => collect(progress, Vector.empty)
    .flatMap: (nodes, next) =>
      db.client.transact: tx =>
        given Transaction = tx
        nodes.foreach((_, n) => Allocation.deleteAt(n.pointer, n.revision, n.refcount))
        next match
          case None =>
            Allocation.deleteTreeHost(host, hostState.revision, rootState.revision, hostState.refcount,
              dropRequirement :: Nil)
          case Some(p) =>
            tx.update(host, None, None, dropRequirement :: Nil, Insert(DropKey, RecordCodec.encode(p)) :: Nil)
        Future.successful(())
      .map(_ => if next.isEmpty then BuildOutcome.Finished else BuildOutcome.Continue)
