package io.github.aspen_ddp.amoebagraph.impl.removal

import io.github.aspen_ddp.amoebagraph.{Direction, GraphId}
import io.github.aspen_ddp.amoebagraph.impl.{Limits, ObjectReads, ReadIndexEntry, ReadNode, ReadVertex}
import io.github.aspen_ddp.amoebagraph.impl.commit.{OwnedObjects, StagedBytes}
import io.github.aspen_ddp.amoebagraph.impl.index.{HeldEntry, IndexDefinition}
import io.github.aspen_ddp.amoebagraph.impl.records.{EdgeCopy, EdgeSet, LabelEntry, PropertySet, StoredValue}
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, Key, KeyValueObjectPointer, ObjectId, ObjectRevision}

/** What a `CleanupBatch` reads and decides before it stages anything, and its estimate of the bytes it writes */
private[amoebagraph] object CleanupPlan:

  /** Where a batch takes V's copies from */
  enum Place:
    case Embedded(d: Direction)
    case Head(d: Direction, node: ReadNode)

    def direction: Direction = this match
      case Embedded(d) => d
      case Head(d, _) => d

  /** A neighbour as a batch read it */
  enum NeighbourRead:
    /** Its object is deleted: it was removed inline, or by its own cleanup */
    case Deleted
    /** Its vertex, and the nodes read of each of its lists, head first */
    case Read(vertex: ReadVertex, nodes: Map[Direction, Vector[ReadNode]])

  extension (r: NeighbourRead.Read)
    /** Its copies in the direction, as far as they were read */
    def copies(d: Direction): Vector[EdgeCopy] = r.vertex.record.edges match
      case EdgeSet.Embedded(out, in) => if d == Direction.Out then out else in
      case EdgeSet.Overflow(_, _) => r.nodes.getOrElse(d, Vector()).flatMap(_.node.edges)

  /** An edge's entry in its label's tree as read: the tree's host, the key, the entry and its revision */
  final case class LabelRead(host: KeyValueObjectPointer, key: Key, entry: LabelEntry, revision: ObjectRevision)

  /** The key of an edge's value in a property index of its label, as read: the entry it held and its revision, None
    * when absent
    */
  final case class EdgeIndexKeyRead(definition: IndexDefinition, key: Key, held: Option[(HeldEntry, ObjectRevision)])

  /** An edge a batch removes: V's copy, the edge's index and label entries when they still name it (hold its creating
    * token), what its properties hold that still exists, and the key of each value it holds in a property index of its
    * label that commits maintain, as read
    */
  final case class EdgeWork(copy: EdgeCopy, index: Option[ReadIndexEntry], label: Option[LabelRead],
                            owned: OwnedObjects, indexKeys: Vector[EdgeIndexKeyRead]):
    /** Whether the key read holds an entry of this edge: its id and creating token. The batch deletes it */
    def names(r: EdgeIndexKeyRead): Boolean =
      r.held.exists((h, _) => h.id == copy.edgeId && h.token == copy.token)

    /** The property index trees it deletes a key of */
    def indexHosts: Set[ObjectId] = indexKeys.filter(names).map(_.definition.host.id).toSet

    /** Its tombstone, label entry delete, the deletes and guards of its property index keys, and its objects deleted */
    def bytes: Long =
      val key = ObjectReads.idKey(copy.edgeId).bytes.length.toLong
      index.fold(0L)(_ => key + Limits.IndexValueAllowance + Limits.PairOverhead) + label.fold(0L)(_ => key) +
        indexKeys.map(_.key.bytes.length.toLong + Limits.PairOverhead).sum +
        owned.count.toLong * StagedBytes.DeletionAllowance

  object EdgeWork:
    /** Every property an edge holds, as read: embedded in its copy, or in its property tree, read whole */
    def held(copy: EdgeCopy, owned: OwnedObjects): Map[String, StoredValue] = copy.properties match
      case PropertySet.Embedded(entries) => entries
      case PropertySet.Tree(_) => owned.tree.fold(Map())(_.values)

  /** Bytes estimated with the neighbours' emptied nodes unlinked, and without */
  final case class Bytes(unlinking: Long, keeping: Long):
    def +(o: Bytes): Bytes = Bytes(unlinking + o.unlinking, keeping + o.keeping)
    def -(o: Bytes): Bytes = Bytes(unlinking - o.unlinking, keeping - o.keeping)
    def apply(unlink: Boolean): Long = if unlink then unlinking else keeping

  object Bytes:
    val zero: Bytes = Bytes(0, 0)

  /** The copies a batch has taken so far and what it read for them.
    *
    * @param neighbours each neighbour read, by object id
    * @param removals the edges whose old copies each neighbour loses, by neighbour and direction
    * @param neighbourBytes the estimate of each neighbour's writes, and `neighbourTotal` their sum
    * @param edgeBytes the estimate of the edges' index and label writes and deletions
    * @param trees the index, label and property index trees the batch writes: each batch may split or join a node or
    *              two
    */
  final case class Plan(works: Vector[EdgeWork], neighbours: Map[ObjectId, NeighbourRead],
                        removals: Map[ObjectId, Map[Direction, Set[GraphId]]], neighbourBytes: Map[ObjectId, Bytes],
                        neighbourTotal: Bytes, edgeBytes: Long, trees: Set[TreeRef]):

    /** An upper estimate of the bytes the batch writes, V and its place aside: each object written counts its size as
      * read, removals only shrink it, and each one deleted `StagedBytes.DeletionAllowance`
      */
    def bytes(unlink: Boolean, indexNodeSize: Int): Long =
      neighbourTotal(unlink) + edgeBytes + 2L * indexNodeSize * trees.size

    /** With `work` added, and the neighbour read for it, which loses V's copy `removal` (id, direction, edge) */
    def add(work: EdgeWork, neighbour: Option[(ObjectId, NeighbourRead)],
            removal: Option[(ObjectId, Direction, GraphId)], vertex: DataObjectPointer): Plan =
      val withRemoval = removal.fold(removals): (id, d, e) =>
        val of = removals.getOrElse(id, Map())
        removals + (id -> (of + (d -> (of.getOrElse(d, Set()) + e))))
      val withNeighbour = neighbours ++ neighbour
      val (bytesNow, totalNow) = neighbour.fold((neighbourBytes, neighbourTotal)): (id, n) =>
        val now = Plan.neighbourBytes(n, withRemoval.getOrElse(id, Map()), vertex)
        (neighbourBytes + (id -> now), neighbourTotal - neighbourBytes.getOrElse(id, Bytes.zero) + now)
      val touched = work.index.map(_ => TreeRef.EdgeIndex).toSet ++ work.label.map(l => TreeRef.LabelTree(l.host.id)) ++
        work.indexHosts.map(TreeRef.PropertyIndex(_))
      Plan(works :+ work, withNeighbour, withRemoval, bytesNow, totalNow, edgeBytes + work.bytes, trees ++ touched)

  object Plan:
    val empty: Plan = Plan(Vector(), Map(), Map(), Map(), Bytes.zero, 0, Set())

    /** A neighbour's writes: what of it the batch only reads costs nothing, as it is not locked. Its vertex counts its
      * size when it is written: it holds embedded copies and loses one, or a list is emptied, which happens when it
      * was read to its end and every node read is left without a copy (`EdgeListPlanner.planListRemoval`). Each node
      * of an emptied list is deleted. Otherwise, of each list read, a node losing a copy counts its size, and,
      * unlinking, a node other than the head that is left empty is deleted and its predecessor rewritten, its `next`
      * then another pointer (`Limits.PointerAllowance` for one that encodes longer)
      */
    def neighbourBytes(n: NeighbourRead, removes: Map[Direction, Set[GraphId]], vertex: DataObjectPointer): Bytes =
      n match
        case NeighbourRead.Deleted => Bytes.zero
        case NeighbourRead.Read(rv, nodes) =>
          def removed(ids: Set[GraphId])(c: EdgeCopy) = ids.contains(c.edgeId) && c.other.id == vertex.id
          def emptied(d: Direction, ns: Vector[ReadNode]) =
            val ids = removes.getOrElse(d, Set())
            ids.nonEmpty && ns.lastOption.exists(_.node.next.isEmpty) && ns.forall(_.node.edges.forall(removed(ids)))
          val written = rv.record.edges match
            case EdgeSet.Embedded(_, _) => removes.values.exists(_.nonEmpty)
            case EdgeSet.Overflow(_, _) => nodes.exists(emptied)
          val own = if written then rv.state.data.size.toLong else 0L
          nodes.foldLeft(Bytes(own, own)): (acc, entry) =>
            val (d, ns) = entry
            val ids = removes.getOrElse(d, Set())
            if emptied(d, ns) then
              val deletions = ns.size.toLong * StagedBytes.DeletionAllowance
              acc + Bytes(deletions, deletions)
            else
              ns.indices.foldLeft(acc): (sum, i) =>
                val size = ns(i).state.data.size.toLong
                val edges = ns(i).node.edges
                val touched = edges.exists(removed(ids))
                val rewritten = if touched then size else 0L
                val unlinked =
                  if i > 0 && ids.nonEmpty && edges.forall(removed(ids)) then
                    StagedBytes.DeletionAllowance + ns(i - 1).state.data.size.toLong + Limits.PointerAllowance
                  else 0L
                sum + Bytes(rewritten + unlinked, rewritten)

  /** An index or label tree a batch writes */
  enum TreeRef:
    case EdgeIndex
    case LabelTree(host: ObjectId)
    case PropertyIndex(host: ObjectId)
