package io.github.aspen_ddp.amoebagraph.impl.removal

import io.github.aspen_ddp.amoebagraph.{Direction, GraphDatabase, GraphId, IndexedElement}
import io.github.aspen_ddp.amoebagraph.impl.{Allocation, IndexKind, Limits, ObjectReads, ReadIndexEntry, ReadNode, ReadVertex, RemovalRegister}
import io.github.aspen_ddp.amoebagraph.impl.commit.{Collided, OwnedObjects, StagedBytes}
import io.github.aspen_ddp.amoebagraph.impl.index.{HeldEntry, IndexCatalog, IndexDefinition, IndexKeys, IndexTrees, LabelIndexes}
import io.github.aspen_ddp.amoebagraph.impl.plan.EdgeListPlanner
import io.github.aspen_ddp.amoebagraph.impl.records.{EdgeCopy, EdgeSet, IndexEntry, OverflowNode, PropertySet, RecordCodec, StoredValue}
import io.github.aspen_ddp.aspen.client.{InvalidObject, Transaction}
import io.github.aspen_ddp.aspen.client.tkvl.{KeyNotAbsent, KeyNotAtRevision, TKVLInsert, TieredKeyValueList}
import io.github.aspen_ddp.aspen.common.DataBuffer
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, KeyValueObjectPointer, ObjectId, Value}

import java.util.UUID
import scala.collection.concurrent.TrieMap
import scala.concurrent.{ExecutionContext, Future}

/** One batch of the cleanup of V, the vertex `v`, whose removal the graph transaction `token` began.
  *
  * The batch takes the copies of V's first place holding any: its embedded out copies, its embedded in copies, the
  * head node of its out list, else that of its in list. It takes them in order for as long as its estimate of the
  * bytes written stays within `budget` (`bytes`), and always at least one. For each copy taken it removes the
  * neighbour's copy of the edge, found by the edge's id and its other end being V (of two copies with one id, a
  * dangling edge's and a new edge's that used the id again, only the old one goes); the edge's index entry (a
  * tombstone) and its label tree entry, only while they still name the old edge: while they hold the creating token
  * V's copy holds; the edge's entries in the property indexes of its label that commits maintain (Building or
  * Ready), each deleted at its key's revision as read only while it names the edge (its id and creating token); and
  * the edge's property tree and large values, if they still exist. A neighbour the register names
  * (both ends being removed, a self-loop included) keeps its copy for its own cleanup, which deletes its objects, and
  * is not read; a deleted neighbour has none. Then V loses
  * the copies taken: V is rewritten, or its head node is, or unlinked when emptied. When that leaves V without a copy
  * the batch deletes V, its overflow node, property tree and large values, and removes V's register entry.
  *
  * V's objects the batch reads, and every neighbour object it changes, are written or deleted at their revisions as
  * read, and every index or label key changed is changed at its revision as read, so two runners of one cleanup
  * conflict rather than both applying a batch. V is written or deleted at its revision by every batch: that is the
  * transaction's pin. The batch reads the edge catalog key of each label among V's copies at its place, in one read
  * of the catalog, and guards that of each label among the edges it takes, shared, at its revision as read (absent
  * when absent): a definition change during the batch is a race. Every property index key it reads and does not delete
  * is bound as read, guarded absent or at its revision, as a commit binds an old value's key: a build step that read
  * the register before V's removal and enters an edge after the batch read its key then fails the batch, whose next
  * step deletes that entry. A neighbour's objects the batch only reads are not guarded, so edge changes elsewhere in
  * a busy neighbour do not abort it: copies move only forward along a list (a split moves a node's later copies into
  * nodes inserted after it, rewriting it), an unlink rewrites the predecessor and deletes the node, each an object the
  * batch writes if it depends on it, and no transaction adds a copy whose other end is a vertex the register names.
  *
  * A batch after a raced one runs apart (`commitApart`): the node holding a copy, on a hub often its head, may change
  * faster than the batch reads. Removing a dangling copy is safe on its own, for the same reason, so each neighbour
  * loses its copies first in a small transaction of its own that reads it afresh, and the batch then writes none.
  */
private[amoebagraph] class CleanupBatch(db: GraphDatabase, register: RemovalRegister, v: ReadVertex, token: UUID,
                                        budget: Long):

  import CleanupBatch.*
  import CleanupPlan.*

  private val reads = db.reads
  private given ExecutionContext = db.client.clientContext

  private val vertex = v.pointer

  /** The trees of the property indexes the batch reads keys of, each built once for the reads, by host. Staging
    * takes each tree afresh, as a commit does
    */
  private val indexTrees = TrieMap[ObjectId, Future[TieredKeyValueList]]()

  private def indexTree(host: KeyValueObjectPointer): Future[TieredKeyValueList] =
    indexTrees.getOrElseUpdate(host.id, IndexTrees.tree(db.client, host))

  /** The copy is V's copy of an edge, in a neighbour: the edge's other end is V */
  private def toV(c: EdgeCopy): Boolean = c.other.id == vertex.id

  /** Prepares and commits the batch; `apart` (a step after a raced step), with `commitApart` */
  def run(apart: Boolean = false): Future[CleanupProgress] =
    prepare().flatMap(p => if apart then commitApart(p) else commit(p)).recoverWith:
      case e: InvalidObject if e.provesDeletion => Future.failed(Collided("an object the batch read was deleted"))

  /** Reads what the batch takes and decides it, staging nothing */
  def prepare(): Future[Prepared] =
    for
      (place, last) <- locate()
      copies = place.fold(Vector())(copiesOf)
      catalog <- IndexCatalog.readLabels(db.client, db.indexCatalog,
        copies.map(c => IndexedElement.Edge -> c.label).distinct)
      vOwned <- if last then ownedObjects(v.record.properties) else Future.successful(OwnedObjects(None, Vector()))
      (plan, unlink) <- take(place, copies, last, vOwned, catalog)
    yield
      val labels = plan.works.map(_.copy.label).distinct.flatMap(l => catalog.get(IndexedElement.Edge -> l))
      Prepared(place, plan, unlink, last && plan.works.size == copies.size, vOwned, labels)

  /** Stages and commits what `prepare` decided */
  def commit(p: Prepared): Future[CleanupProgress] =
    stageAndCommit(p.place, p.plan, p.unlink, p.done, p.vOwned, p.catalog)
      .map(_ => if p.done then CleanupProgress.Done else CleanupProgress.Continuing)

  /** Removes the neighbours' copies of what `prepare` decided in small transactions of their own (`clear`), a run of
    * the works at a time (`runs`), then commits the works with no neighbour object written. Each small transaction
    * reads its neighbour afresh, so it races the neighbour's writers over one read and one commit, not over the batch's
    * reads. When one fails, the works of the runs before it are committed first, and the step then fails with its
    * error: V's copy and the neighbour's go together, so no later step finds a neighbour without the copy V still
    * holds, which it could only tell by reading the neighbour's list to its end
    */
  def commitApart(p: Prepared,
                  clear: (DataObjectPointer, Map[Direction, Set[GraphId]]) => Future[Unit] = clearNeighbour(_, _))
      : Future[CleanupProgress] =
    def from(rs: List[Run], cleared: Int): Future[CleanupProgress] = rs match
      case Nil => commit(p.withoutNeighbourWrites(p.plan.works.size))
      case r :: rest =>
        r.clear.fold(Future.unit)(clear.tupled).transformWith:
          case scala.util.Success(_) => from(rest, r.until)
          case scala.util.Failure(e) if cleared == 0 => Future.failed(e)
          case scala.util.Failure(e) => commit(p.withoutNeighbourWrites(cleared)).flatMap(_ => Future.failed(e))
    from(runs(p).toList, 0)

  // ---- Clearing neighbours apart ----

  /** Removes V's copies of the edges in `removes` (by direction) from the neighbour at `n`, read afresh, in a
    * transaction of its own that writes only the objects holding them, at their revisions as read (its pin), and
    * unlinks no node it empties: unlinking rewrites the predecessor, often a busy head. None when the neighbour is
    * deleted or holds none of the copies
    */
  private[removal] def clearNeighbour(n: DataObjectPointer, removes: Map[Direction, Set[GraphId]]): Future[Unit] =
    readFresh(n, removes).flatMap:
      case NeighbourRead.Deleted => Future.unit
      case r: NeighbourRead.Read =>
        val holds = removes.exists((d, ids) => r.copies(d).exists(c => ids.contains(c.edgeId) && toV(c)))
        if !holds then
          Future.unit
        else
          val tx = db.client.newTransaction()
          try stageNeighbour(r, removes, unlink = false)(using tx)
          catch
            case e: Throwable =>
              tx.abort(e)
              throw e
          tx.commit().map(_ => ())

  /** The neighbour at `n` as it is now: its vertex, and of each direction in `removes`, its list head first as far as
    * the node holding the last of V's copies of those edges, or to its end. Deleted when its object is
    */
  private def readFresh(n: DataObjectPointer, removes: Map[Direction, Set[GraphId]]): Future[NeighbourRead] =
    optional(reads.readVertex(n)).flatMap:
      case None => Future.successful(NeighbourRead.Deleted)
      case Some(rv) =>
        rv.record.edges match
          case EdgeSet.Embedded(_, _) => Future.successful(NeighbourRead.Read(rv, Map()))
          case EdgeSet.Overflow(outHead, inHead) =>
            val lists = removes.toVector.map: (d, ids) =>
              def enough(ns: Vector[ReadNode]) =
                ids.subsetOf(ns.flatMap(_.node.edges).filter(toV).map(_.edgeId).toSet)
              reads.listNodes(if d == Direction.Out then outHead else inHead, enough).map(d -> _)
            Future.sequence(lists).map(ls => NeighbourRead.Read(rv, ls.toMap))

  // ---- Reading and choosing the batch ----

  /** V's first place holding copies, and whether V holds no copy outside it. None when V holds none at all. An empty
    * head node is a place too: the batch unlinks it
    */
  private def locate(): Future[(Option[Place], Boolean)] = v.record.edges match
    case EdgeSet.Embedded(out, in) =>
      if out.nonEmpty then Future.successful((Some(Place.Embedded(Direction.Out)), in.isEmpty))
      else if in.nonEmpty then Future.successful((Some(Place.Embedded(Direction.In)), true))
      else Future.successful((None, true))
    case EdgeSet.Overflow(outHead, inHead) =>
      (outHead, inHead) match
        case (Some(h), _) =>
          reads.readNode(h).map(n => (Some(Place.Head(Direction.Out, n)), n.node.next.isEmpty && inHead.isEmpty))
        case (None, Some(h)) =>
          reads.readNode(h).map(n => (Some(Place.Head(Direction.In, n)), n.node.next.isEmpty))
        case (None, None) => Future.successful((None, true))

  private def copiesOf(place: Place): Vector[EdgeCopy] = place match
    case Place.Embedded(d) =>
      v.record.edges match
        case EdgeSet.Embedded(out, in) => if d == Direction.Out then out else in
        case EdgeSet.Overflow(_, _) => Vector()
    case Place.Head(_, node) => node.node.edges

  /** The longest prefix of `copies` whose bytes, unlinking the neighbours' nodes it empties, are within the budget, and
    * whether to unlink them. A first copy over the budget is taken alone, without unlinking
    */
  private def take(place: Option[Place], copies: Vector[EdgeCopy], last: Boolean, vOwned: OwnedObjects,
                   catalog: Map[(IndexedElement, String), LabelIndexes]): Future[(Plan, Boolean)] =
    val base = v.state.data.size.toLong + place.fold(0L):
      case Place.Head(_, node) => node.state.data.size.toLong + StagedBytes.DeletionAllowance
      case Place.Embedded(_) => 0L
    def total(plan: Plan, unlink: Boolean): Long =
      val done = last && plan.works.size == copies.size
      val deletingV = if done then
        (1 + vOwned.count) * StagedBytes.DeletionAllowance + RemovalRegister.entrySize(vertex)
      else 0
      // Each label's catalog key, guarded
      val guards = plan.works.map(_.copy.label).distinct
        .map(l => IndexCatalog.labelKey(IndexedElement.Edge, l).bytes.length.toLong + Limits.PairOverhead).sum
      base + plan.bytes(unlink, db.limits.indexNodeSize) + deletingV + guards
    def from(i: Int, plan: Plan): Future[(Plan, Boolean)] =
      if i == copies.size then
        Future.successful((plan, true))
      else
        add(plan, place.get.direction, copies(i), catalog).flatMap: next =>
          if total(next, true) <= budget then from(i + 1, next)
          else if plan.works.isEmpty then Future.successful((next, false))
          else Future.successful((plan, true))
    from(0, Plan.empty)

  /** The plan with V's copy `c`, held in V's `direction` list, added: the neighbour read as far as its copy of the
    * edge, the edge's entries, tree and large values read, and its property index keys (`indexKeys`). An entry is the
    * old edge's when it holds the creating token of V's copy: a new edge that used the id again was created by another
    * transaction, whose token its entries hold
    */
  private def add(plan: Plan, direction: Direction, c: EdgeCopy,
                  catalog: Map[(IndexedElement, String), LabelIndexes]): Future[Plan] =
    val vOut = direction == Direction.Out
    val n = c.other
    // The neighbour's direction holding its copy of the edge
    val nDirection = if vOut then Direction.In else Direction.Out
    def old(x: EdgeCopy) = x.edgeId == c.edgeId && toV(x)
    // A neighbour the register names keeps its copy, for its own cleanup to delete with its objects: it is not read
    val readsNeighbour = !toV(c) && !register.names(n)
    def ownToken(entry: IndexEntry) = entry match
      case IndexEntry.Live(_, token) => token == c.token
      case IndexEntry.Removed(_) => false
    for
      neighbour <- if readsNeighbour then readNeighbour(plan, n, nDirection, old).map(Some(_))
                   else Future.successful(None)
      index <- reads.indexEntry(IndexKind.Edge, c.edgeId)
      label <- labelEntry(c)
      owned <- ownedObjects(c.properties)
      keys <- indexKeys(c, owned, catalog.get(IndexedElement.Edge -> c.label).fold(Vector())(_.maintained))
    yield
      val work = EdgeWork(c, index.filter(e => ownToken(e.entry)), label.filter(_.entry.token == c.token), owned, keys)
      val removes = neighbour.exists:
        case r: NeighbourRead.Read => r.copies(nDirection).exists(old)
        case NeighbourRead.Deleted => false
      plan.add(work, neighbour.map(n.id -> _), Option.when(removes)((n.id, nDirection, c.edgeId)), vertex)

  /** The neighbour at `n` as `plan` read it, read on in `direction` as far as a copy `wanted` holds for, or to its
    * end when it holds none. Deleted when its object is
    */
  private def readNeighbour(plan: Plan, n: DataObjectPointer, direction: Direction,
                            wanted: EdgeCopy => Boolean): Future[NeighbourRead] =
    val read = plan.neighbours.get(n.id) match
      case Some(r) => Future.successful(r)
      case None => optional(reads.readVertex(n)).map(_.fold(NeighbourRead.Deleted)(NeighbourRead.Read(_, Map())))
    read.flatMap:
      case NeighbourRead.Deleted => Future.successful(NeighbourRead.Deleted)
      case r @ NeighbourRead.Read(rv, nodes) =>
        rv.record.edges match
          case EdgeSet.Embedded(_, _) => Future.successful(r)
          case EdgeSet.Overflow(outHead, inHead) =>
            val head = if direction == Direction.Out then outHead else inHead
            val already = nodes.getOrElse(direction, Vector())
            def enough(ns: Vector[ReadNode]) = ns.exists(_.node.edges.exists(wanted))
            val start = already.lastOption.fold(head)(_.node.next)
            if enough(already) || (already.nonEmpty && start.isEmpty) then
              Future.successful(r)
            else
              reads.listNodes(start, more => enough(already ++ more))
                .map(more => r.copy(nodes = nodes + (direction -> (already ++ more))))

  /** The key of each value the edge holds in the property indexes `definitions` of its label, as read. Its values
    * come from V's copy, or from its property tree, read whole (`owned`)
    */
  private def indexKeys(c: EdgeCopy, owned: OwnedObjects,
                        definitions: Vector[IndexDefinition]): Future[Vector[EdgeIndexKeyRead]] =
    val held = EdgeWork.held(c, owned)
    val limit = db.config.indexedValueLimit
    Future.sequence(definitions.flatMap: d =>
      held.get(d.propertyKey).flatMap(IndexKeys.indexable(_, limit)).map: value =>
        val key = if d.unique then IndexKeys.uniqueKey(value) else IndexKeys.entryKey(value, c.edgeId)
        indexTree(d.host).flatMap(_.get(key)).map: vs =>
          EdgeIndexKeyRead(d, key, vs.map(s =>
            HeldEntry.of(IndexedElement.Edge, d.unique, key, s.value.bytes) -> s.revision)))

  /** The edge's entry in its label's tree, if there is one. A tree deleted since its host was read holds none: only an
    * empty tree is deleted
    */
  private def labelEntry(c: EdgeCopy): Future[Option[LabelRead]] =
    val key = ObjectReads.idKey(c.edgeId)
    reads.labelHost(IndexKind.EdgeLabel, c.label).flatMap:
      case None => Future.successful(None)
      case Some(host) =>
        db.indexes.labelTree(host).flatMap(_.get(key)).map(_.map: vs =>
          LabelRead(host, key, ObjectReads.labelEntry(vs.value), vs.revision))
        .recover:
          case e: InvalidObject if e.provesDeletion => None

  /** What a property set holds that still exists: its tree, read whole, and its large values */
  private def ownedObjects(props: PropertySet): Future[OwnedObjects] =
    def large(values: Map[String, StoredValue]) =
      Future.sequence(values.values.collect { case StoredValue.Large(p, _) => p }.toVector
        .map(p => optional(reads.refcount(p)).map(_.map(p -> _))))
        .map(_.flatten)
    props match
      case PropertySet.Embedded(entries) => large(entries).map(OwnedObjects(None, _))
      case PropertySet.Tree(host) =>
        optional(reads.readTree(host)).flatMap:
          case None => Future.successful(OwnedObjects(None, Vector()))
          case Some(tree) => large(tree.values).map(OwnedObjects(Some(tree), _))

  // ---- Staging and committing ----

  private def stageAndCommit(place: Option[Place], plan: Plan, unlink: Boolean, done: Boolean,
                             vOwned: OwnedObjects, catalog: Vector[LabelIndexes]): Future[Unit] =
    val tx = db.client.newTransaction()
    given Transaction = tx
    val staged = Future.delegate:
      stageV(place, plan.works.size, done)
      catalog.foreach(IndexCatalog.guard(db.indexCatalog, _))
      plan.neighbours.foreach((id, n) => stageNeighbour(n, plan.removals.getOrElse(id, Map()), unlink))
      plan.works.foreach(w => deleteOwned(w.owned))
      if done then
        deleteOwned(vOwned)
        RemovalRegister.stageRemove(register, vertex)
      for
        _ <- stageTombstones(plan.works.flatMap(w => w.index.map(w.copy.edgeId -> _)))
        _ <- stageLabelDeletes(plan.works.flatMap(_.label))
        _ <- stagePropertyIndexKeys(plan.works)
      yield ()
    staged.transformWith:
      case scala.util.Success(_) => tx.commit().map(_ => ())
      case scala.util.Failure(err) =>
        tx.abort(err)
        err match
          case _: KeyNotAtRevision | _: KeyNotAbsent =>
            Future.failed(Collided("an edge's index, label or property index entry changed after it was read"))
          case _ => Future.failed(err)

  /** Removes the first `taken` copies of the place from V: rewrites V, and its head node or unlinks it when emptied,
    * or, when `done`, deletes V and the node
    */
  private def stageV(place: Option[Place], taken: Int, done: Boolean)(using tx: Transaction): Unit =
    def rewrite(edges: EdgeSet) =
      val content = RecordCodec.encode(v.record.copy(edges = normalised(edges)))
      tx.overwrite(vertex, v.state.revision, DataBuffer(content))
    place match
      case None => ()
      case Some(Place.Embedded(d)) =>
        if !done then
          v.record.edges match
            case EdgeSet.Embedded(out, in) =>
              rewrite(if d == Direction.Out then EdgeSet.Embedded(out.drop(taken), in)
                      else EdgeSet.Embedded(out, in.drop(taken)))
            case other => throw IllegalStateException(s"embedded copies in a vertex with lists: $other")
      case Some(Place.Head(d, node)) =>
        val left = node.node.edges.drop(taken)
        val head =
          if left.isEmpty then
            Allocation.deleteAt(node.pointer, node.state.revision, node.state.refcount)
            node.node.next
          else
            val content = RecordCodec.encode(node.node.copy(edges = left))
            tx.overwrite(node.pointer, node.state.revision, DataBuffer(content))
            Some(node.pointer)
        if !done then
          v.record.edges match
            case EdgeSet.Overflow(out, in) =>
              rewrite(if d == Direction.Out then EdgeSet.Overflow(head, in) else EdgeSet.Overflow(out, head))
            case other => throw IllegalStateException(s"a head node in a vertex without lists: $other")
    if done then
      Allocation.deleteAt(vertex, v.state.revision, v.state.refcount)

  /** Removes V's copies of the edges in `removes` (by direction) from the neighbour, which is written once, its nodes
    * each once. Whatever of it was read and is not written is left unguarded (see the class's description)
    */
  private def stageNeighbour(n: NeighbourRead, removes: Map[Direction, Set[GraphId]], unlink: Boolean)
                            (using tx: Transaction): Unit = n match
    case NeighbourRead.Deleted => ()
    case NeighbourRead.Read(rv, nodes) =>
      def removed(d: Direction)(c: EdgeCopy) = removes.getOrElse(d, Set()).contains(c.edgeId) && toV(c)
      def write(edges: EdgeSet) =
        tx.overwrite(rv.pointer, rv.state.revision, DataBuffer(RecordCodec.encode(rv.record.copy(edges = edges))))
      rv.record.edges match
        case EdgeSet.Embedded(out, in) =>
          if removes.nonEmpty then
            write(EdgeSet.Embedded(out.filterNot(removed(Direction.Out)), in.filterNot(removed(Direction.In))))
        case EdgeSet.Overflow(outHead, inHead) =>
          def list(d: Direction) =
            stageList(nodes.getOrElse(d, Vector()), removes.contains(d), removed(d), unlink)
          (list(Direction.Out), list(Direction.In)) match
            case (None, None) => ()
            case (out, in) => write(normalised(EdgeSet.Overflow(out.getOrElse(outHead), in.getOrElse(inHead))))

  /** Removes the copies `removed` holds for from a neighbour's list, of which `nodes` were read, head first
    * (`EdgeListPlanner.planListRemoval`); the nodes read and not written are left unguarded. Returns the list's new
    * head when it changes: None when the list is left with no edge
    */
  private def stageList(nodes: Vector[ReadNode], removes: Boolean, removed: EdgeCopy => Boolean, unlink: Boolean)
                       (using tx: Transaction): Option[Option[DataObjectPointer]] =
    def delete(rn: ReadNode) = Allocation.deleteAt(rn.pointer, rn.state.revision, rn.state.refcount)
    if !removes then
      None
    else
      val change = EdgeListPlanner.planListRemoval(nodes.map(_.node), removed, db.limits.objectLimit, unlink)
      if change.emptied then
        nodes.foreach(delete)
        Some(None)
      else
        // The node a rewritten node links to: the next node read that stays, or where the nodes read end
        def successor(index: Int): Option[DataObjectPointer] =
          nodes.indices.find(j => j > index && !change.unlinked.contains(j)).map(nodes(_).pointer)
            .orElse(nodes.last.node.next)
        nodes.indices.foreach: i =>
          val rn = nodes(i)
          change.rewrites.get(i) match
            case Some(r) =>
              // Removing copies only shrinks a node: it is never split
              require(r.inserted.isEmpty, "a removal split a node")
              tx.overwrite(rn.pointer, rn.state.revision,
                DataBuffer(RecordCodec.encode(OverflowNode(r.edges, successor(i)))))
            case None if change.unlinked.contains(i) => delete(rn)
            case None => ()
        None

  /** Overwrites each entry with a tombstone at its key's revision as read */
  private def stageTombstones(entries: Vector[(GraphId, ReadIndexEntry)])(using Transaction): Future[Unit] =
    if entries.isEmpty then
      Future.unit
    else
      val tombstone = Value(RecordCodec.encode(IndexEntry.Removed(token)))
      db.indexes.tree(IndexKind.Edge).flatMap(_.prepareUpdates(entries.toList.map: (id, read) =>
        TKVLInsert(ObjectReads.idKey(id), tombstone, requiredRevision = Some(read.revision)), Nil))

  /** Deletes each entry at its key's revision as read, one batch per label tree */
  private def stageLabelDeletes(entries: Vector[LabelRead])(using Transaction): Future[Unit] =
    entries.groupBy(_.host.id).values.foldLeft(Future.unit): (acc, ofTree) =>
      acc.flatMap: _ =>
        db.indexes.labelTree(ofTree.head.host).flatMap(_.prepareUpdates(Nil, Nil,
          deletesAtRevision = ofTree.toList.map(l => l.key -> l.revision)))

  /** Deletes each property index key read that names its edge, at its revision as read, and guards every other key
    * read as read: at its revision, or absent. A key read for two edges (a unique value both held) gets one
    * requirement: deleted when it names either. One batch per index tree
    */
  private def stagePropertyIndexKeys(works: Vector[EdgeWork])(using Transaction): Future[Unit] =
    val reads = works.flatMap(w => w.indexKeys.map(r => r -> w.names(r)))
    reads.groupBy(_._1.definition.host.id).values.foldLeft(Future.unit): (acc, ofTree) =>
      acc.flatMap: _ =>
        val byKey = ofTree.groupBy(_._1.key).values.map(rs => rs.find(_._2).getOrElse(rs.head)).toList
        val deletes = byKey.collect { case (r, true) => r.key -> r.held.get._2 }
        val guardAt = byKey.collect { case (r, false) if r.held.isDefined => r.key -> r.held.get._2 }
        val absent = byKey.collect { case (r, false) if r.held.isEmpty => r.key }
        IndexTrees.tree(db.client, ofTree.head._1.definition.host).flatMap(_.prepareUpdates(Nil, Nil,
          deletesAtRevision = deletes, guardAtRevision = guardAt, guardAbsent = absent))

  /** Deletes a property tree's host and nodes at their revisions as read, and the large values */
  private def deleteOwned(owned: OwnedObjects)(using Transaction): Unit =
    owned.tree.foreach: t =>
      t.host.pointer match
        case host: KeyValueObjectPointer =>
          Allocation.deleteTreeHost(host, t.host.revision, t.rootRevision, t.host.refcount)
        case other => throw IllegalStateException(s"a property tree's host is not a KeyValue object: $other")
      t.nodes.foreach(o => Allocation.deleteAt(o.pointer, o.revision, o.refcount))
    owned.large.foreach((ptr, refcount) => Allocation.delete(ptr, refcount))

private[amoebagraph] object CleanupBatch:

  /** What a batch read and decided: where it takes V's copies from, its plan, whether it unlinks the neighbours' nodes
    * it empties, whether it is V's last batch, what V owns (read only for the last batch), and the edge catalog key of
    * each label of the edges it takes, as read
    */
  final case class Prepared(place: Option[CleanupPlan.Place], plan: CleanupPlan.Plan, unlink: Boolean, done: Boolean,
                            vOwned: OwnedObjects, catalog: Vector[LabelIndexes]):
    /** As prepared, with only the first `taken` works and no neighbour losing a copy: once `commitApart` removed
      * those works' copies, no neighbour object is written. V is deleted only when every work is taken
      */
    def withoutNeighbourWrites(taken: Int): Prepared =
      copy(plan = plan.copy(works = plan.works.take(taken), removals = Map()), done = done && taken == plan.works.size)

  /** The works of a batch apart before index `until` (from the previous run's), and the neighbour, if any, whose
    * copies of them a small transaction removes, with the edges it loses by direction
    */
  final case class Run(until: Int, clear: Option[(DataObjectPointer, Map[Direction, Set[GraphId]])])

  /** The works of `p`, in order, cut into runs that each clear at most one neighbour: a run ends where the next work's
    * copy is in another neighbour. A neighbour with works in several runs is cleared once per run
    */
  def runs(p: Prepared): Vector[Run] =
    val works = p.plan.works
    def loses(c: EdgeCopy): Option[Direction] =
      p.plan.removals.get(c.other.id).flatMap(_.collectFirst { case (d, ids) if ids.contains(c.edgeId) => d })
    works.indices.foldLeft(Vector.empty[Run]): (acc, i) =>
      val c = works(i).copy
      loses(c) match
        case None =>
          acc.lastOption.fold(acc :+ Run(i + 1, None))(last => acc.init :+ last.copy(until = i + 1))
        case Some(d) =>
          acc.lastOption match
            case Some(Run(_, Some((n, removes)))) if n.id == c.other.id =>
              acc.init :+ Run(i + 1, Some(n -> (removes + (d -> (removes.getOrElse(d, Set()) + c.edgeId)))))
            case Some(Run(_, None)) =>
              acc.init :+ Run(i + 1, Some(c.other -> Map(d -> Set(c.edgeId))))
            case _ =>
              acc :+ Run(i + 1, Some(c.other -> Map(d -> Set(c.edgeId))))

  /** The read's result, None if it found its object deleted */
  def optional[A](read: Future[A])(using ExecutionContext): Future[Option[A]] =
    read.map(Some(_)).recover:
      case e: InvalidObject if e.provesDeletion => None

  /** A vertex left with no list goes back to (empty) embedded edges */
  def normalised(edges: EdgeSet): EdgeSet = edges match
    case EdgeSet.Overflow(None, None) => EdgeSet.Embedded(Vector(), Vector())
    case other => other
