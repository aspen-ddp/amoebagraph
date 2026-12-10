package io.github.aspen_ddp.amoebagraph.impl.plan

import io.github.aspen_ddp.amoebagraph.GraphId
import io.github.aspen_ddp.amoebagraph.impl.records.{EdgeCopy, EdgeSet, OverflowNode, RecordCodec, VertexRecord}

/** The edge copies a transaction adds to, and removes from, one vertex */
final case class EdgeChanges(addOut: Vector[EdgeCopy], addIn: Vector[EdgeCopy], removeOut: Set[GraphId],
                             removeIn: Set[GraphId])

/** Where a vertex's edges go after a change */
enum EmbeddedPlan:
  /** The edges still fit in the vertex record */
  case StayEmbedded(out: Vector[EdgeCopy], in: Vector[EdgeCopy])
  /** The edges move to overflow lists. Each direction's new list is given as node contents, head first */
  case MoveToOverflow(out: Vector[Vector[EdgeCopy]], in: Vector[Vector[EdgeCopy]])

/** What becomes of the head of an overflow list receiving new edges */
enum ListPlan:
  case Unchanged
  /** The head node gets these edges (its old edges plus the adds) and keeps its `next` */
  case RewriteHead(edges: Vector[EdgeCopy])
  /** The old head is unchanged, with contents `oldHead`. `newHeads` are new nodes, head first, and the last of them links
    * to the old head
    */
  case PushHeads(oldHead: Vector[EdgeCopy], newHeads: Vector[Vector[EdgeCopy]])

/** A node of an overflow list whose contents change. When they no longer fit in it, it keeps the first of them and
  * `inserted` are new nodes, in order, linked after it and in front of its old `next`
  */
final case class NodeRewrite(edges: Vector[EdgeCopy], inserted: Vector[Vector[EdgeCopy]])

/** A change to one overflow list.
  *
  * @param rewrites the nodes rewritten, by their index in the nodes planned from (0 is the head): those whose contents
  *                 change, and the predecessor of each unlinked node, which then links past it. Each links to its
  *                 `inserted` nodes, then to the next node not unlinked
  * @param newHeads new nodes pushed in front of the head, head first; the last of them links to the old head
  * @param unlinked the nodes other than the head that the change empties. They are deleted
  * @param emptied the change leaves the list without a single edge: every node, the head included, is deleted and the
  *                list has no head. Then there is nothing else in the change
  */
final case class ListChange(rewrites: Map[Int, NodeRewrite], newHeads: Vector[Vector[EdgeCopy]],
                            unlinked: Set[Int] = Set(), emptied: Boolean = false)

object EdgeListPlanner:

  /** Plans a vertex's edges after `changes`. Removals are applied first, then adds are appended to the end of each
    * direction. When the whole vertex no longer encodes within `objectLimit`, every edge moves to overflow lists, packed
    * in that order into nodes from the head onward.
    *
    * @param vertexWithoutEdges the vertex record; its `edges` field is ignored
    */
  def planEmbedded(vertexWithoutEdges: VertexRecord, out: Vector[EdgeCopy], in: Vector[EdgeCopy], changes: EdgeChanges,
                   objectLimit: Int): EmbeddedPlan =
    val newOut = out.filterNot(e => changes.removeOut.contains(e.edgeId)) ++ changes.addOut
    val newIn = in.filterNot(e => changes.removeIn.contains(e.edgeId)) ++ changes.addIn
    val candidate = vertexWithoutEdges.copy(edges = EdgeSet.Embedded(newOut, newIn))
    if RecordCodec.encodedSize(candidate) <= objectLimit then
      EmbeddedPlan.StayEmbedded(newOut, newIn)
    else
      EmbeddedPlan.MoveToOverflow(pack(newOut, objectLimit), pack(newIn, objectLimit))

  /** Plans adding edges to the head of an overflow list. The adds fill the head if they fit; otherwise the head is
    * left alone and new heads are pushed in front of it.
    */
  def planHeadInsert(head: Option[OverflowNode], adds: Vector[EdgeCopy], objectLimit: Int): ListPlan =
    if adds.isEmpty then
      ListPlan.Unchanged
    else
      head match
        case Some(h) if RecordCodec.encodedSize(h.copy(edges = h.edges ++ adds)) <= objectLimit =>
          ListPlan.RewriteHead(h.edges ++ adds)
        case Some(h) => ListPlan.PushHeads(h.edges, pack(adds, objectLimit))
        case None    => ListPlan.PushHeads(Vector(), pack(adds, objectLimit))

  /** Plans a change to an overflow list: the copies in `remove` are removed and those `rewrite` gives a new state are
    * rewritten, in the nodes read, then `adds` are inserted at the head as `planHeadInsert` does. Every node changes at
    * most once, so a head that both holds a rewritten copy and receives adds is one rewrite, and a node that loses
    * copies and precedes an unlinked node is one rewrite. A node holding a rewritten copy is rewritten even when the
    * copy's new state is the one it had, as a vertex holding one is: the write is what pins the transaction.
    *
    * A node other than the head that is empty after the change, even one read empty, is unlinked: its predecessor (the
    * nearest node before it that stays) links past it. An emptied head stays, so that a vertex whose list holds edges
    * always has its head, which an add may write alone. With `unlink` false none is unlinked: a node the removals
    * empty is rewritten empty and stays, for a later change to unlink, which keeps this one small. Only when the list
    * is read to its end and is left without an edge is it `emptied`.
    *
    * @param nodes the nodes read, head first: a prefix of the list holding every copy `rewrite` gives a new state and
    *              every copy in `remove`, and the head when there are adds
    * @param rewrite the new state of each copy rewritten, None for one left as it is
    */
  def planListChange(nodes: Vector[OverflowNode], rewrite: EdgeCopy => Option[EdgeCopy], remove: Set[GraphId],
                     adds: Vector[EdgeCopy], objectLimit: Int, unlink: Boolean = true): ListChange =
    planChange(nodes, rewrite, e => remove.contains(e.edgeId), adds, objectLimit, unlink)

  /** Plans removing the copies `remove` holds for from an overflow list, as `planListChange` does, but choosing them by
    * copy rather than by id: of two copies with one id (a dangling edge's, and a new edge's that used the id again),
    * one may go and the other stay
    */
  def planListRemoval(nodes: Vector[OverflowNode], remove: EdgeCopy => Boolean, objectLimit: Int,
                      unlink: Boolean): ListChange =
    planChange(nodes, _ => None, remove, Vector(), objectLimit, unlink)

  private def planChange(nodes: Vector[OverflowNode], rewrite: EdgeCopy => Option[EdgeCopy],
                         remove: EdgeCopy => Boolean, adds: Vector[EdgeCopy], objectLimit: Int,
                         unlink: Boolean): ListChange =
    val changed = nodes.zipWithIndex.flatMap: (node, index) =>
      val kept = node.edges.filterNot(remove)
      val rewritten = kept.map(rewrite)
      val edges = kept.zip(rewritten).map((old, now) => now.getOrElse(old))
      if kept.size == node.edges.size && rewritten.forall(_.isEmpty) then
        None
      else if RecordCodec.encodedSize(node.copy(edges = edges)) <= objectLimit then
        Some(index -> NodeRewrite(edges, Vector()))
      else
        val packed = pack(edges, objectLimit)
        Some(index -> NodeRewrite(packed.head, packed.tail))
    .toMap
    def emptyAfter(index: Int) = changed.get(index).fold(nodes(index).edges.isEmpty)(_.edges.isEmpty)
    val readToEnd = nodes.lastOption.exists(_.next.isEmpty)
    if adds.isEmpty && readToEnd && nodes.indices.forall(emptyAfter) then
      ListChange(Map(), Vector(), nodes.indices.drop(1).toSet, emptied = true)
    else
      val unlinked =
        if unlink then
          nodes.indices.filter(i => i > 0 && emptyAfter(i)).toSet
        else
          Set[Int]()
      // The predecessor of each unlinked node links past it, so it is rewritten even when its contents stay
      val relinked = unlinked.map(i => (i - 1 to 0 by -1).find(j => !unlinked.contains(j)).get)
      val rewrites = (changed -- unlinked) ++
        relinked.filterNot(changed.contains).map(j => j -> NodeRewrite(nodes(j).edges, Vector()))
      // The head as rewritten: when it was split, it links to a node not allocated yet
      val head = nodes.headOption.map: h =>
        rewrites.get(0).fold(h): r =>
          OverflowNode(r.edges, if r.inserted.nonEmpty then Some(ReservedPointer.value) else h.next)
      planHeadInsert(head, adds, objectLimit) match
        case ListPlan.Unchanged => ListChange(rewrites, Vector(), unlinked)
        case ListPlan.RewriteHead(edges) =>
          ListChange(rewrites + (0 -> NodeRewrite(edges, rewrites.get(0).fold(Vector())(_.inserted))), Vector(),
            unlinked)
        case ListPlan.PushHeads(_, newHeads) => ListChange(rewrites, newHeads, unlinked)

  /** Packs edges, in order, into nodes that each encode within the limit. Every node is measured as if it had a `next`
    * pointer, which is exact for all but the last node of a list and conservative for the last. A single edge too large
    * for a node still gets a node of its own.
    */
  private def pack(edges: Vector[EdgeCopy], objectLimit: Int): Vector[Vector[EdgeCopy]] =
    val empty = OverflowNode(Vector(), Some(ReservedPointer.value))
    val baseSize = RecordCodec.encodedSize(empty)
    val nodes = Vector.newBuilder[Vector[EdgeCopy]]
    var current = Vector.newBuilder[EdgeCopy]
    var count = 0
    var used = baseSize
    for e <- edges do
      // repeated fields are length-prefixed and independent, so an edge's contribution is the same in any node
      val size = RecordCodec.encodedSize(OverflowNode(Vector(e), None))
      if count > 0 && used + size > objectLimit then
        nodes += current.result()
        current = Vector.newBuilder[EdgeCopy]
        count = 0
        used = baseSize
      current += e
      count += 1
      used += size
    if count > 0 then nodes += current.result()
    nodes.result()
