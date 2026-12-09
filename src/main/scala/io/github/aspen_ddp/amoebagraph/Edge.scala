package io.github.aspen_ddp.amoebagraph

import scala.concurrent.{ExecutionContext, Future}

/** An edge from vertex `outId` to vertex `inId` */
final case class Edge(id: GraphId, label: String, outId: GraphId, inId: GraphId)

/** One end of an edge as its vertex sees it: the edge's id and label, and the vertex at the other end */
private[amoebagraph] final case class EdgeEnd(edgeId: GraphId, label: String, otherId: GraphId)

object Edge:

  /** The edges of vertex `vertexId` whose ends are `out` and `in`, in that order, filtered by direction and labels
    * (empty `labels` keeps every label). A self-loop has one end in each list, so `Both` yields it twice.
    */
  private[amoebagraph] def adjacent(vertexId: GraphId, out: Seq[EdgeEnd], in: Seq[EdgeEnd], direction: Direction,
               labels: Set[String]): Vector[Edge] =
    def keep(e: EdgeEnd) = labels.isEmpty || labels.contains(e.label)
    val outEdges = out.filter(keep).map(e => Edge(e.edgeId, e.label, vertexId, e.otherId))
    val inEdges = in.filter(keep).map(e => Edge(e.edgeId, e.label, e.otherId, vertexId))
    direction match
      case Direction.Out => outEdges.toVector
      case Direction.In => inEdges.toVector
      case Direction.Both => (outEdges ++ inEdges).toVector

  /** Runs `fn` on each edge in turn, each after the previous one's future completes */
  private[amoebagraph] def foreachInTurn(edges: Vector[Edge])(fn: Edge => Future[Unit])(using ExecutionContext): Future[Unit] =
    edges.foldLeft(Future.unit)((acc, e) => acc.flatMap(_ => fn(e)))
