package io.github.aspen_ddp.amoebagraph.impl.index

import io.github.aspen_ddp.amoebagraph.GraphDatabase
import io.github.aspen_ddp.amoebagraph.impl.{Allocation, Indexes}
import io.github.aspen_ddp.aspen.client.{InvalidObject, Transaction}
import io.github.aspen_ddp.aspen.client.tkvl.{ListNode, NodeEncoding, Root}
import io.github.aspen_ddp.aspen.common.objects.{Key, KeyValueObjectPointer, ObjectPointer}

import scala.concurrent.{ExecutionContext, Future}

/** The deletion of a dropped index's tree, in steps. Each step deletes up to `batch` nodes, deepest tier first and
  * each tier left to right, every one at the revision it was read, in one transaction; the step that reaches the last
  * node deletes the host as well, at its revision and its root key's. A node deleted at its revision is the pin of
  * the transaction, and a racing write of it aborts one transaction or the other.
  *
  * A step finds the nodes from the host downwards, each tier through the entries of the tier above, and passes over a
  * node a step before it deleted. The tiers above the lowest are read whole; the lowest only as far as `batch`
  * nodes. So a step does not need the nodes the steps before it deleted, which the tiers above still point to. A
  * node split off in a tier but not yet entered in the tier above, by a finalization action still pending, is not
  * found: it is left behind, unreachable, once the host is gone.
  */
object IndexDrop:

  /** Deletes the next batch of the tree hosted at `host`: `Finished` when the host was deleted, by this step or one
    * before it, `Continue` when nodes remain. Fails with the transaction's failure when it raced
    */
  def step(db: GraphDatabase, host: KeyValueObjectPointer, batch: Int): Future[BuildOutcome] =
    given ExecutionContext = db.client.clientContext
    db.client.read(host).flatMap: hostState =>
      val rootState = hostState.contents(Indexes.RootKey)
      val root = Root(db.client, rootState.value.bytes)
      nextNodes(db, root, batch).flatMap: (nodes, last) =>
        db.client.transact: tx =>
          given Transaction = tx
          nodes.foreach(n => Allocation.deleteAt(n.pointer, n.revision, n.refcount))
          if last then
            Allocation.deleteTreeHost(host, hostState.revision, rootState.revision, hostState.refcount)
          Future.successful(())
        .map(_ => if last then BuildOutcome.Finished else BuildOutcome.Continue)
    .recover:
      case e: InvalidObject if e.provesDeletion => BuildOutcome.Finished

  /** At most `batch` of the tree's nodes still there, deepest tier first, and whether they are all of them */
  private def nextNodes(db: GraphDatabase, root: Root, batch: Int)
                       (using ExecutionContext): Future[(Vector[ListNode], Boolean)] =
    val encoding = NodeEncoding(root.kind)

    def read(pointer: ObjectPointer, minimum: Key): Future[Option[ListNode]] =
      Future.delegate(encoding.read(db.client, pointer, minimum, root.ordering, "AmoebaGraph index drop"))
        .map(Some(_))
        .recover:
          case e: InvalidObject if e.provesDeletion => None

    def children(node: ListNode): Vector[(Key, ObjectPointer)] =
      node.entries.map((k, v) => (k, ObjectPointer(v.bytes))).toVector

    // The nodes of tier 0 from `pointers` on, at most `batch`, and whether none was left unread
    def lowest(pointers: Vector[(Key, ObjectPointer)]): Future[(Vector[ListNode], Boolean)] =
      def loop(rest: List[(Key, ObjectPointer)], found: Vector[ListNode]): Future[(Vector[ListNode], Boolean)] =
        rest match
          case _ if found.size >= batch => Future.successful((found, rest.isEmpty))
          case Nil => Future.successful((found, true))
          case (minimum, pointer) :: tail => read(pointer, minimum).flatMap(n => loop(tail, found ++ n))
      loop(pointers.toList, Vector.empty)

    // The rows of tiers `tier` and below from the nodes of `tier`, lowest tier first
    def rows(tier: Int, row: Vector[ListNode]): Future[(Vector[Vector[ListNode]], Boolean)] =
      val below = row.flatMap(children)
      if tier == 1 then
        lowest(below).map((bottom, all) => (Vector(bottom, row), all))
      else
        Future.sequence(below.map((k, p) => read(p, k))).map(_.flatten)
          .flatMap(rows(tier - 1, _)).map((rs, all) => (rs :+ row, all))

    root.orootObject match
      case None => Future.successful((Vector.empty, true))
      case Some(rootPointer) =>
        read(rootPointer, Key.AbsoluteMinimum).flatMap:
          case None => Future.successful((Vector.empty, true))
          case Some(top) =>
            val tiersAbove =
              if root.tier == 0 then Future.successful((Vector(Vector(top)), true))
              else rows(root.tier, Vector(top))
            tiersAbove.map: (byTier, all) =>
              val ordered = byTier.flatten
              (ordered.take(batch), all && ordered.size <= batch)
