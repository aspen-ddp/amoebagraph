# Edge property indexes

Date: 2026-12-11. Status: draft design, before planning.
Background: `2026-12-11-property-indexes-design.md` (vertex property indexes, merged) and `docs/Design.md`,
"Property indexes", whose rules this design reuses wherever it does not say otherwise. "As for vertices" below means
"as that section says for vertex indexes".

## Why

`../amoebagraph-tinkerpop` needs to answer `g.E().has(label, key, predicate)` from an index instead of a walk of the
label's edges. Vertex indexes give it `g.V().has(...)`; edges are the other half. Gremlin's `has` needs equality and
ranges (eq, within, gt, gte, lt, lte, between, inside), and the result is a stream of edges, each with its id, label
and both endpoint ids. So a lookup must yield a full `Edge` without reading the edge's vertices.

## Goals

- Declared indexes on edge properties, one per (edge label, property key), optionally unique, beside vertex indexes.
- Exact and range lookups of edges on `GraphDatabase` and `GraphTransaction`, yielding `Edge` from the index entry
  alone.
- An index is never stale, as for vertices. Every commit that changes what an edge index holds updates it in the same
  Aspen transaction: adding an edge, setting or removing an indexed property of one, removing an edge, and removing a
  vertex inline (its edges go with it). The one exception is a durable vertex removal (below): its edges' entries stay
  until the cleanup task deletes them, and every lookup hides them until then, so no lookup ever yields such an edge.
- Background builds and drops as Aspen system durable tasks, as for vertices.
- The commands declare, list and drop edge indexes too.
- A unique edge index refuses a value another live edge holds, with `UniqueValueInUse`.

## Non-goals

- Changes to vertex indexes' behaviour, beyond generalising their code to serve both.
- Composite indexes, typed values, normalisation: as for vertices.
- Index use in `amoebagraph-tinkerpop` (`../Todo.txt` item 3 does that, and gains `g.E()` from this).
- Lookups without a label. The TinkerPop strategy unions labels itself.

## Anti-goals

- A lookup that ever yields an edge that no longer exists, or misses one that does, outside the non-isolation walks
  already have.
- A durable vertex removal whose commit grows with the vertex's degree. Its commit stays small; that is why it is
  durable.
- Edge commits that collide with one another over index definitions: as for vertex labels, writers of one edge label
  only guard its catalog key.

## Approaches

Two ways were weighed of keeping a durably removed vertex's edges out of lookups. A durable removal cannot delete its
edges' entries in its commit (there may be millions), unlike a vertex's own entries.

- **A (chosen). Hide them by the removal register; the cleanup task deletes them.** Each entry carries what an `Edge`
  needs and both endpoints' pointers. A lookup reads the register once and skips an entry whose endpoint it names, the
  rule every edge read already follows for dangling copies. The cleanup task deletes the entries in its batches, with
  the edge's other entries. Costs: larger entries (two ids, two pointers); the cleanup batch reads the catalog and
  writes into index trees.
- **B. Check each hit by reading its outgoing vertex.** Small entries (id and outgoing pointer); removed edges drop out
  because their copy is gone. Rejected: one vertex read per result, possibly a scan of a 10 MiB overflow list for a
  hub, which is what `g.E().has()` over many edges cannot afford.

The user chose A, and to keep unique edge indexes.

## Design

### Catalog and definitions

- Edge labels get their own catalog namespace: key `0x02` followed by the label's UTF-8 bytes
  (`IndexCatalog`). Vertex labels stay `0x01`, the generation `0x00`. A vertex label and an edge label of one name are
  unrelated.
- The value is the same `IndexDefinitions` record. The 64-indexes limit applies per label per namespace;
  `IndexCatalogFull` as for vertices.
- Catalog writes (declare, drop, `Ready`, `Failed`) are as for vertices, generation pin included.

### Index trees, keys and entries

- One TKVL per index under its own host, `IndexTreeRootManager`, as for vertices.
- **Non-unique key:** `escape(value) ++ 00 00 ++ edgeId`, as for vertices. Lookups come in value order, then edge id
  order.
- **Unique key:** the value itself.
- **Entry value:** a new record, `EdgeIndexEntry` (`amoebagraph.proto`): the edge's id (needed in a unique entry, kept
  in both for one record), its out vertex's id and pointer, its in vertex's id and pointer, and its creating token. The
  label is the index's. A lookup builds `Edge(id, label, outId, inId)` from it and checks both pointers against the
  register.
- No tombstones; `indexedValueLimit` and `IndexedValueTooLarge` as for vertices. An edge's indexed value is read from
  its copy's embedded properties or its property tree; large values are never indexed, as `indexedValueLimit` is at
  most `embeddedValueLimit`.
- Builder: check the index node floor (`indexNodeFloor`) still holds with the larger entry values, and widen the
  allowance if needed.

### Commits

Each attempt of a commit that adds an edge, removes one (directly or by an inline vertex removal), or sets or removes
an edge's property reads the edge catalog key of each such edge's label, once per label, alongside the vertex catalog
keys it reads already (the catalog is one object: one read). It guards each such key, standalone and shared, as for
vertices. Edge-only commits no longer skip the catalog; a commit touching no edge or vertex change of these kinds
still reads none.

For each `Building` or `Ready` index of the label, the planner works out the edge's old and new value and plans a
change only where they differ, exactly as for vertices:

- The old value comes from the edge's copy as read (both copies hold the same properties; the commit already reads the
  copy it rewrites), or from its property tree as read: the whole tree for a removal, the changed keys for a property
  change.
- The new value comes from the operations.
- Non-unique: delete the old key bound as read (at its revision, or guarded absent), insert the new key; one
  requirement per key per transaction; an edge removed and added again under one id, label and value in one
  transaction deletes nothing. As for vertices (`Design.md`, "Commits", the race argument included).
- Unique: as for vertices, with "this vertex" read as "this edge" (same id, same creating token), plus one rule
  (below).
- An inline vertex removal removes its edges' entries in its commit: each removed edge's old values come from its copy
  in the removed vertex, or its property tree, which an inline removal already reads to delete. The inline-or-durable
  decision counts that work (my call): `AttemptPlanner.removalSize` counts each edge index entry a removed edge has (one
  per `Building` or `Ready` index of its label whose key it holds) as one more object toward `maxObjectsPerRemoval`
  (1000), so a vertex with heavily indexed edges goes durable before the planner reads thousands of index keys, rather
  than only after the byte budget's fallback.

**A guard of the edge's id-index key**, for an existing edge the commit does not remove whose indexed values it
changes: shared, at the key's revision as read, as for a vertex's. The edge's own removal tombstones that key and the
durable cleanup tombstones it too, so a change racing either collides with it.

**A value held by a dangling edge is free.** A unique key whose entry names an edge with an endpoint the register
names is treated as absent for claiming: the claimer overwrites it at its revision as read, instead of failing
`UniqueValueInUse`. Such an edge is already absent to every read and lookup, and may stay so for as long as its
vertex's cleanup takes. The commit reads the register already (every edge-reading commit does). Its write at the key's
revision makes the cleanup's later delete of that key fail its revision check, and the cleanup only deletes a unique
key whose entry still names its edge (below), so the new entry stays.

### Durable vertex removal

The removal's commit is unchanged: it registers the vertex, and from then on its edges are dangling, hidden from
reads, walks, commits and now lookups. Their index entries stay.

`CleanupBatch` deletes them with the edge's other entries. For the edges a batch takes, it:

- reads the edge catalog key of each label among them and guards each, shared, at its revision as read (a definition
  change during the batch is a race: the step runs again);
- for each `Building` or `Ready` index of the label, takes the edge's value from V's copy or from the property tree it
  already reads whole, reads the entry's key, and deletes it at its revision as read when the entry names this edge
  (same id and creating token). Every key it reads and does not delete is bound as read, as a commit binds an old
  value's key: guarded absent when read absent, or guarded at its revision when another edge's entry holds it. Without
  that, a build step that read the register before the removal and commits after the batch's read of the key could
  leave an entry of a removed edge for good (the batch's tombstone of the id key, at its revision, would still
  succeed after the step's shared guard). As the edge's index and label entries, deleted only while they hold the
  copy's token;
- counts the deletes in its byte budget (`EdgeWork.bytes`).

A build entering an entry for a dangling edge races the cleanup in either order (below). An edge whose other end is
being removed durably by another task is cleaned by whichever task reaches it; each deletes only an entry naming the
edge.

### Building

`IndexBuildTask` and its progress serve both kinds; its state, fixed at enrolment, names the element kind as well.
For an edge index each step:

- reads the catalog key, the progress, the removal register, and the next batch of up to 100 entries of the edge
  label's tree;
- for each entry, reads its outgoing vertex and finds the out copy (embedded, or along the out overflow list from its
  head as far as the node holding it). An edge with no copy there, of another creating token, whose id-index key no
  longer names it, or with an endpoint the register names (dangling: lookups hide it and its cleanup may already have
  passed) is skipped; so is one without the key;
- reads the value from the copy or from the property tree node holding it;
- in one transaction: shared-locks the object holding the out copy (the vertex or the overflow node) and each property
  tree node holding a value, at their revisions as read; guards each edge's id-index key at its revision as read,
  shared; guards the label's edge catalog key; inserts the entries (unique: under `DoesNotExist`, none for a key
  already naming this edge, and a key held by a dangling edge overwritten at its revision as read, as a commit claims
  it); updates the `build` key at its revision as read, the pin.

The out copy's holder is enough to lock: every change of an edge's embedded properties, and its removal, rewrites both
copies; a change of a property in its tree rewrites the tree node, also locked; moving a copy between overflow nodes
rewrites the node it leaves. Failure (`Failed(reason)`), retry with half the batch, `Ready` at the end, the label tree
deleted under the build, and busy vertices delaying it: as for vertices. A hub's long overflow list makes each of its
edges cost a scan from the head; the builder may read a vertex's list once per batch for all of the batch's edges out
of it, as the label walk of edges does (`Design.md`, "Walks"). That is the builder's call.

**A build racing a durable cleanup.** They collide in either order, whatever order the step reads the register and the
id key in:

- *The batch commits inside the step's window.* The batch tombstones the edge's id-index key, a write that gives the
  key a new revision, so the step's shared guard at the revision it read fails, and the step runs again.
- *The step commits inside the batch's window* (after the batch read the edge's index keys). The step wrote a key the
  batch bound as read (guarded absent, or at its revision), so the batch fails, a race, and its next step reads the
  step's entry and deletes it.
- *The step commits before the batch reads the keys.* The batch reads the step's entry, which names the edge, and
  deletes it.

So a step that read the register before the removal registered the vertex, and entered the edge, never leaves its
entry behind.

### Dropping

`IndexDropTask` is unchanged: it deletes a tree whatever its entries are. `dropIndex` names the element kind.

### Lookups

`GraphDatabase` and `GraphTransaction` gain:

- `foreachEdgeWithValue(label, key, value)(fn: Edge => Future[Unit])`: each edge of `label` whose `key` is `value`,
  in edge id order;
- `foreachEdgeInRange(label, key, from, to)(fn)`, with `Bound`s as for vertices: in value order, then id order.

As for vertex lookups (`IndexNotFound`, `IndexNotReady`, a drop during the walk, `fn` in turn, no read-set entries,
not isolated), plus: the lookup reads the removal register once, before its walk, and skips each entry whose out or in
pointer it names. In a transaction the buffered writes are overlaid as for vertices: each edge the transaction adds,
removes (directly or with a vertex), or whose properties it changes is shown only if, as the transaction leaves it, it
has the label and a value within the bounds; the expansion reads with reads that record nothing.

### API, records and commands

- An element kind, `IndexedElement` (`Vertex`, `Edge`), public, in the package root (my call).
- `declareIndex(label, key, unique = false, element = IndexedElement.Vertex)` and
  `dropIndex(label, key, element = IndexedElement.Vertex)` (my call: one method each with a parameter, rather than
  separate edge methods).
- `PropertyIndex` gains `element: IndexedElement`; `listIndexes` yields both kinds.
- Commands: `declare-index` and `drop-index` take `--edge`; `list-indexes` shows the kind.
- `IndexBuildTask` and `IndexDropTask` state records gain the kind. No existing database or persisted task needs to
  keep working.

### Docs

`docs/Design.md`: the property-index section covers both kinds (edge namespace, entry record, the dangling rule in
lookups, cleanup and unique claims); the edge commit path now reads the catalog; "Where it is not appropriate" and
"Open work" lose "no index of edge properties"; the trade-offs table gains the dangling-entry rule (entries of a durably
removed vertex's edges linger until its cleanup, hidden by a register read per lookup). `CLAUDE.md` and `README.md`
where they describe indexes.

## Left to the builder

- How far to generalise the vertex index code (a kind parameter versus parallel edge classes), so long as behaviour
  matches this document and vertex behaviour does not change.
- Reading a hub's out overflow list once per build batch rather than once per edge.
- Exact field numbers and names in `amoebagraph.proto`.
- Tests, mirroring the vertex suites: maintenance (add, set, remove, remove edge, inline vertex removal), unique
  claims (including a value held by a dangling edge), durable removal hiding and cleanup deleting entries, build
  (including a build racing a commit in both orders and racing a cleanup), drop, lookups (committed and in a
  transaction), commands.
