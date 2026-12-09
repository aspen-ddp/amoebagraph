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

/** A node of an overflow list that loses edges. `unlink` is true for an emptied node other than the head, which its
  * predecessor must then skip. An emptied head is kept as an empty head; the caller drops the list only when every node is empty.
  */
final case class NodeRemoval(index: Int, remaining: Vector[EdgeCopy], unlink: Boolean)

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

  /** Plans the removal of edges from a list. `nodes` is the list head first. Nodes that lose nothing have no entry. */
  def planRemovals(nodes: Vector[OverflowNode], remove: Set[GraphId]): Vector[NodeRemoval] =
    nodes.zipWithIndex.flatMap: (node, index) =>
      val remaining = node.edges.filterNot(e => remove.contains(e.edgeId))
      if remaining.size == node.edges.size then
        None
      else
        Some(NodeRemoval(index, remaining, index > 0 && remaining.isEmpty))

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
