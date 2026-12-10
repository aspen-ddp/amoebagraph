# Cheaper whole-graph edge walks

Backlog item "Cheaper whole-graph edge walks" (`IndexWalks.edges`, `IndexWalks.edgesWithLabel`).

## Intent

A general performance improvement: walking every edge, or every edge with a label, is very expensive today. Each
edge is read through its outgoing vertex, reading the vertex and then its outgoing overflow list as far as the
node holding the copy. A high-degree vertex's list is read once per edge in it: O(degree x list size) per vertex.
There is no particular workload behind this change.

## Decided

- **Edge walks need not come in id order.** Ids are opaque, unique byte strings, so an order over them means nothing.
  `GraphReads` stops promising id order for edge walks. Vertex walks keep their order, since it comes free.
- **Whole-graph edge walk: by vertex.** It walks the vertex index, and for each vertex its outgoing copies, reading
  each list once.
- **Label edge walk: grouped within each label-tree node** (option 1 of 3). The entries of one tree node are
  collected and grouped by the outgoing-vertex pointer each holds. Each group's vertex list is read once, as far as
  the furthest wanted copy.

## Approaches considered (label walk)

1. Group within each label-tree node: memory is bounded by one tree node, there is no new setting, and it is never
   worse than today. The gain depends on how many of the label's edges one vertex holds within one tree node.
   **Chosen.**
2. A grouping buffer spanning several tree nodes, up to a configured size: more gain on hubs, but it adds a knob and
   memory.
3. Leave label walks as they are: rejected, because the expensive cost would remain.

Walking all vertices and filtering by label was rejected: a rare label would cost a full scan.

## Design

**`edges`.** Read the removal register once, as today. Walk the vertex index. For each live entry:
- skip a vertex the register names, and a vertex whose read proves it deleted;
- embedded edges: yield the outgoing copies that are not dangling (`register.dangling`);
- overflow: read the outgoing list one node at a time (never the whole list in memory) and yield each node's copies
  that are not dangling before reading the next node;
- an overflow node deleted under the read (`InvalidObject.provesDeletion`): re-read the vertex and walk its list
  again, passing over the edge ids already yielded for this vertex, at most `ObjectReads.MaxRereads` times in all
  (as `fromVertex`). The yielded ids are kept per vertex only.

**`edgesWithLabel`.** Read the register once and walk the label tree as today (`walkLabel`, keeping its handling of a
deleted host). Entries are buffered while they come from the same tree node (`TieredKeyValueList.foreach` reports
the node). When the next node starts, and once more at the end, the buffered group is processed. Its entries are
grouped by outgoing-vertex pointer, groups in order of first appearance. For each pointer:
- skip it if the register names it, or if reading the vertex proves it deleted;
- read the outgoing list only as far as the node in which every wanted id has been found, or to its end;
- for each wanted id, take the first copy of that id that is not dangling (as `findEdge` does today), and yield it if
  its label is the label (an entry left by a dangling edge whose id is used again);
- copies are yielded in list order; a deleted node is re-read from the vertex, as for `edges`.

`fn` still runs on one edge at a time, each after the previous one's future completes. A failing `fn` or read ends
and fails the walk. The walks stay unisolated, as today.

## Also changing

- `GraphReads` walk comment: id order applies to vertex walks only.
- `WalkSuite`: edge walks are compared as sets, and new tests cover reading each list once and a node deleted
  mid-walk.
- `docs/Design.md`: the "Analytical whole-graph scans" trade-off and any description of how edge walks read.
- `Backlog.txt`: the item is removed.

## Left to the builder

The exact helpers in `ObjectReads` (a node-at-a-time list walk shared by both walks), and how to observe "each list
read once" in a test (for example, counting reads through a wrapping `ObjectReads`, or timing a hub of many nodes).
