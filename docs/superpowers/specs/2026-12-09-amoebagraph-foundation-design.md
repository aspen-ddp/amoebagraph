# AmoebaGraph Foundation Design

Date: 2026-12-09

## Intent

AmoebaGraph is a native graph database built on Aspen, used as a library in the same way AmoebaFS uses it. This
first project builds the foundation: the stored data model, transactions, indexes and a Scala API. Frontends,
starting with TinkerPop, are separate projects that come later.

The initial target is large-scale systems where collisions are fairly unlikely. The design favours a vertex and its
edges being read in one object read, and pays for that with contention on hub vertices and an extra scan to find an
edge by id. Both costs were accepted.

## Goals

- Several named databases per Aspen system, each with its own configuration, like AmoebaFS filesystems
- Vertices and edges with ids, labels and properties, stored as described below
- Indexes: vertex by id, edge by id, vertices by label, edges by label
- Buffered graph transactions that commit atomically as one Aspen transaction
- Protocol Buffers for every persisted encoding
- An API complete enough for a TinkerPop frontend to be built on it without changing the stored format

## Non-goals

- The TinkerPop frontend itself (a separate project)
- A JanusGraph backend. That is a separate effort and entirely out of scope, not something this layer must support
- Property indexes, full-text or geo search, and a query language
- Multiple values per vertex property key (TinkerPop list or set cardinality) and meta-properties. Each key has one
  value
- Generating ids. Ids are always supplied by the caller
- Durable-task deletion of vertices with huge degree (see Backlog)
- Appending edges to vertex objects instead of rewriting them (see Approaches)

## Anti-goals

- A transaction that retries forever. An id already in use, a size limit exceeded or a vertex that does not exist
  must fail the graph transaction with a specific error rather than count as a collision
- Partial states visible to readers or left behind by a crash. Every graph transaction is one Aspen transaction
- Any use of Aspen internals. As in AmoebaFS, only Aspen's public API is used, and nothing goes in a package under
  `io.github.aspen_ddp.aspen`

## Constraints

- Aspen's transaction rules apply to every commit (Aspen root `CLAUDE.md`). Each object is updated at most once per
  transaction. Every transaction contains a pin. The pointer of every object allocated is stored in another object
  in the same transaction
- Object size: the largest object AmoebaGraph creates is the allocator's `maxObjectSize` when it has one, otherwise
  10 MiB (the largest recommended Aspen object). Everything below that says "10 MiB" means this effective limit
- Scala 3, sbt, built against Aspen's published jar (`sbt publishLocal` in `../aspen`), as AmoebaFS is
- Crash-only: no clean shutdown

## Approaches

1. **Whole-object rewrite (chosen).** A vertex is one protobuf message in a DataObject, rewritten whole on commit.
   Large property sets and long edge lists move to separate objects. Simple, works on every IDA, and a vertex with
   its edges reads in one object read in the common case.
2. **Append edges to the vertex object** with Aspen's append support, compacting later. Cheaper edge inserts on hub
   vertices, but appends work only on Replication and RandomAccessReedSolomon pools and it needs a compaction process.
   Rejected for the foundation: hub contention was accepted. It can be added later as an optimisation.
3. **Vertices as KeyValue objects**, one key per edge. Rejected: it conflicts with the DataObject vertex model chosen
   and loses the compact single read of a vertex.

## Project layout

A single sbt project like AmoebaFS: `build.sbt` with Aspen (`compile->compile;test->test` for its test fixtures),
ScalaPB generating from `src/main/protobuf/amoebagraph.proto` (which imports nothing from Aspen's `codec.proto`;
Aspen values such as pointers and TKVL roots are bytes in Aspen's encodings). Package root
`io.github.aspen_ddp.amoebagraph`. A `CLAUDE.md` like AmoebaFS's, and an `AspenBoundarySuite` enforcing that only
Aspen's public client API is used.

Suggested packages (builder may adjust): root (public API: `GraphDatabase`, `GraphTransaction`, `Vertex`, `Edge`,
ids, config, errors), `impl` (encoding, commit planning, overflow lists, property storage), `cmdline` (a small
`amoebagraph` program), `error`.

## Databases

A database is named and registered like an AmoebaFS filesystem: its name is registered with
`prepareRegisterId("amoebagraph", name, uuid)` and the uuid with `prepareRegisterObject(uuid, rootPointer)`, in the
transaction that creates it. Loading by name follows AmoebaFS `SimpleFileSystem.load`.

The **database root** is a KeyValue object, allocated from the index allocator, holding:

- the database UUID
- the configuration (a protobuf `DatabaseConfig`)
- pointers to four index host objects, small KeyValue objects each holding one index tree's root (Aspen's
  `KVObjectRootManager`). One host per tree (my call, forced by Aspen): `KVObjectRootManager.prepareRootUpdate` stages
  its own update of the host, so two trees rooted in one object whose roots both split in one transaction would update
  that object twice

### Configuration

Fixed at creation (my call: changing limits later would leave existing objects encoded under old limits; can be
revisited). Stored as `DatabaseConfig`:

| Setting | Default |
|---|---|
| Index allocator (ObjectAllocatorId) | required |
| Node allocator (ObjectAllocatorId) | required |
| Vertex embedded properties limit | 128 KiB |
| Edge embedded properties limit | 32 KiB |
| Property TKVL node size | 256 KiB |
| Index and label TKVL node size | 128 KiB (capped at the index allocator's KeyValue limit; must let nodes of 16 KiB keys split, see below) |
| Property key size limit | 16 KiB |
| Embedded property value limit | 64 KiB |
| Absolute property value limit | 10 MiB |

**Index allocator**: the database root, the four index trees, and the per-label host objects.
**Node allocator**: vertex objects, edge overflow nodes, property TKVLs and their host objects, and large-value
objects.

Creation validates the settings: the node size limits must fit the node allocator's `maxObjectSize`, the property
TKVL node size must fit it too, and the absolute value limit is capped at the effective 10 MiB. Tree nodes must be
able to split, with keys up to the key size limit, wherever Aspen splits a node in two (an insert, a rename, a relink),
as those splits have no fallback to more nodes (`Limits.indexNodeFloor`, `Limits.propertyNodeFloor`, which derive the
floor from Aspen's node encodings): about seven keys for an index or label node (two entries, plus the minimum, maximum
and link keys of both halves), so 16 KiB keys need about 112 KiB; a property TKVL node needs two entries of the largest
key and embedded value plus two minimums and links, about 224 KiB with the defaults. The index node size was raised
from 64 KiB to 128 KiB for this.

## Ids

An id is an uninterpreted byte array: the core compares and stores only bytes. Two ids are the same exactly when
their bytes are equal, so the encoder must produce one encoding per value.

The core provides a helper encoding for frontends, a protobuf `TypedId` with a `oneof` over int32, int64, float,
double, string and uuid (16 bytes). Decoding gives back the type so TinkerPop can map it to the right Java type. The
helper serializes deterministically and normalises what would otherwise have two encodings (for example -0.0 and NaN
for floating-point ids; builder decides the exact rule and documents it). Callers may use other encodings; the
core never decodes ids.

Ids are limited to the property key size limit, 16 KiB (my call: ids are TKVL keys and must fit index nodes).

## Labels, property keys and values

- Labels are UTF-8 strings, limited to 16 KiB like keys (my call: they are TKVL keys in the label indexes)
- Property keys are UTF-8 strings of at most 16 KiB
- Property values are opaque bytes to the core. The frontend encodes their types; the core may provide a helper like
  `TypedId` for values (builder's call)
- A value larger than the embedded value limit (64 KiB) is stored in its own DataObject from the node allocator, and
  the property holds its pointer. Values larger than the absolute limit (10 MiB) are refused with
  `PropertyValueTooLarge`. When the property is overwritten or removed, the value object is deleted in the same
  transaction

## Vertices

A vertex is a DataObject from the node allocator holding a protobuf `Vertex`:

- id (bytes)
- label (string)
- properties: either an embedded list of key/value pairs, or the pointer to a property tree (below)
- edges: either embedded lists of outgoing and incoming edge copies, or the pointers to the heads of the outgoing and
  incoming overflow lists (below)
- the creating graph transaction's token (UUID; see Retries)

### Vertex properties

Embedded while the encoded properties stay within the vertex embedded properties limit (128 KiB). When a change
would exceed it, all of the vertex's properties move into a DataObject TKVL (lexical ordering on the key, node size
256 KiB) whose root is hosted in a small KeyValue object, and the vertex holds that host object's pointer.
Hosting the root in its own object (my call) means a root split rewrites only the host, not the vertex. Properties
stay in the tree once moved (my call: avoids flapping between the two forms).

### Edges in vertices

Each edge is stored twice, as a copy in its outgoing vertex and a copy in its incoming vertex. Each copy holds:

- the pointer to the vertex at the other end
- the other end's id (my call: frontends need the adjacent id without reading that vertex)
- the edge id
- the label
- properties: an embedded list, or the pointer to the edge's property tree
- the creating graph transaction's token

Both copies always hold the same properties. While they are embedded, every change to them writes both endpoint
objects. Once they are in the shared tree, a property change writes only the tree (my call: it reduces hub
contention, and a concurrent removal of the edge deletes the tree, so the change aborts against the deleted nodes).
Labels and endpoints of edges, and labels of vertices, never change after creation (my call, as in TinkerPop: no
move logic is needed in indexes or copies). An edge whose
embedded properties would exceed 32 KiB moves its properties into a DataObject TKVL (same form as vertex properties)
**shared** by both copies, which then hold the same host pointer. Large values of an edge are likewise one object
referenced by both copies. Deleting the edge deletes these once.

A self-loop is stored as one outgoing and one incoming copy in the same vertex.

### Edge overflow lists

When writing a vertex would exceed 10 MiB because of its edges, its edges move out of the vertex into two singly
linked lists of DataObjects, one for outgoing and one for incoming copies (my call: direction-filtered scans read
only one list). Moving all edges out on the switch (my call) keeps the vertex small, so property changes no longer
rewrite megabytes, and edge inserts no longer write the vertex object except when a new list head is allocated.

- New edges go into the head node. When the head would exceed 10 MiB, a new head is allocated holding the new edge
  and a pointer to the old head, and the vertex is updated to point at it
- Removing an edge rewrites the node holding it. A node other than the head that becomes empty is unlinked by
  rewriting its predecessor (known from the scan that found the edge) and deleted. An empty head stays until the next
  insert or until the list is empty, when the vertex goes back to (empty) embedded edges (builder's call on exact
  rules)
- Lists are only scanned from the head; there is no index into them

## Indexes

All four are KeyValue TKVLs (`TieredKeyValueList`) allocated from the index allocator, byte-array key ordering,
rooted in the database root.

| Index | Key | Value |
|---|---|---|
| Vertex | vertex id | vertex DataObjectPointer |
| Edge | edge id | outgoing vertex DataObjectPointer |
| VertexLabel | label | pointer to the label's host object |
| EdgeLabel | label | pointer to the label's host object |

Each label host is a small KeyValue object holding the root of that label's tree (key = vertex or edge id, value =
the vertex pointer, for edges the outgoing vertex's pointer). The label tree maps to the host object, not to a root
directly (my call, forced by Aspen: a TKVL root must live at a fixed object and key, and entries of a TKVL move
between nodes as it splits). A label's host and tree are created by the first transaction that uses the label and
are kept when the tree empties (my call: removing them would race with concurrent first users; a later cleanup can be
added).

Inserts into the vertex and edge indexes use `requireDoesNotExist`. A removal does not delete its key from the vertex
or edge index: it overwrites the value with a tombstone at the key's revision as read, and every reader treats a
tombstone as no entry (decided in Task 11: a transaction that only creates is unpinned and replay-safe only while a
key, once inserted, is never absent again). A create over a tombstone overwrites it at the key's revision as read.
Tombstones may be swept once older than Aspen's transaction horizon (see Backlog). Label tree entries are removed
with the per-key checked deletes.

## Graph transactions

The API is a buffered transaction (`GraphTransaction`): the caller adds and removes vertices and edges and sets and
removes properties, all in memory and with read-your-own-writes, then commits. Reads in the transaction go to Aspen
on first use and are remembered.

### What a commit validates (decided: hybrid)

The transaction keeps a **read set**: every object whose content the caller read through the transaction (a vertex,
an edge, properties, an edge scan, an index lookup), with the revision read. It is separate from the objects the
commit itself reads to apply blind writes.

- Objects in the read set are validated at commit: each gets a requirement at the revision the caller read (a
  requirement-only update when the transaction does not also write it; KeyValue index lookups through
  `prepareUpdates`' `requireAtRevision` / `requireAbsent`). If one has changed, whether found while planning or as the
  cause of an abort, the commit fails `ReadConflict` and the caller reruns its own logic in a new transaction. A
  `withRetries` helper that reruns a caller-supplied closure on `ReadConflict` is provided for convenience
- Objects the transaction writes without the caller having read them (for example a hub vertex getting a new edge,
  or an index it inserts into) are re-read and the buffered operations replayed automatically, as below

Which of the two an abort was is decided from the fresh reads of the next attempt: if any read-set object is at a
new revision, `ReadConflict`; otherwise replay.

How it is checked (decided in Task 12): each read reaches Aspen once per transaction and is remembered, so the read
set holds one revision per object (vertex, overflow node, property tree leaf, or the host of an empty tree) and per
index key. After staging, each attempt reads the metadata of every read-set object: a revision other than the one
recorded fails `ReadConflict` (revisions never repeat, so an equal one also held at the attempt's own read). Objects the
transaction does not update get `sharedLockRevision`; index keys join their tree's batch as `requireAtRevision` /
`requireAbsent`, or are held by the batch's own write once the attempt's read of the key equals the caller's. A
commit failing `IdAlreadyInUse`, `VertexNotFound` or `EdgeNotFound` fails `ReadConflict`
instead when the read set is no longer current. A read in a transaction that reaches an object removed since an
earlier remembered read fails `ReadConflict` at once.

On commit:

1. Every object the operations touch is read: vertices (through the vertex index, or the pointers already held),
   overflow nodes, property trees, label hosts
2. All operations are applied in memory per object, so each object, whatever number of operations and self-loops
   touch it, gets one new state
3. Size decisions (spill properties to a tree, move edges to overflow lists, allocate a new list head, large values)
   are made on those final states, in pure planning functions that can be tested without Aspen (as Aspen's TKVL
   `plan*` functions are)
4. One Aspen transaction is built: one update per object at the revision read (which pins it), allocations for new
   objects with their pointers stored in the same transaction, one `prepareUpdates` batch per index or property
   tree, deletions of removed objects
5. On an ordinary abort (a collision) involving only blindly written objects, the commit runs again from step 1
   with fresh reads, replaying the buffered operations. Attempts are bounded with randomized backoff (my call: default 10 attempts, settable per
   transaction); when exhausted the commit fails `TooManyCollisions`

Errors that a retry cannot fix fail the commit immediately: `IdAlreadyInUse`, `VertexNotFound`, `EdgeNotFound`,
size-limit errors, `TransactionTooLarge`, `TooManyRemovalsInProgress`. Because each attempt re-reads the indexes, an id
taken by someone else shows up as `IdAlreadyInUse` on the next attempt rather than as an endless series of aborts
(this covers the requirement that repeated failures check whether the id is already in use).

### Retries after an unknown outcome

A commit past Aspen's transaction horizon fails `TransactionOutcomeUnknown`: it may have committed. The commit
loop records that an attempt ended unknown, and the lenient rules below apply only after that (my call). Otherwise a
missing target fails `VertexNotFound` / `EdgeNotFound`, even on a collision retry. Each graph
transaction has a token (UUID chosen when it is created, outside the retry), stored in every vertex and edge copy it
creates. When retrying after an unknown outcome:

- a create that finds its id in use by an object holding this transaction's token is already applied
- a remove that finds its target gone is already applied

If every operation is found already applied, the commit returns success without writing. Decided in Task 12:
- A token found, in a created vertex or edge copy or in a removal's tombstone, proves that an attempt committed, and an
  attempt commits whole, so the retry returns success without writing anything, property changes included
- Without that proof the operations are replayed, but removals of targets already gone (no entry, or another
  transaction's tombstone) are taken as applied. A create that did commit, but whose vertex or edge another transaction
  has removed since, is not recognised (its tombstone holds the other token) and is created again by the replay
- Property-only transactions write no token, so they are never proven and always replay (sets and removes are
  idempotent)
- In a retry without proof, a change to a read-set object or key that the replay itself writes is not checked, since
  the earlier attempt may have made it. A change to any other part of the read set fails `CommitOutcomeUnknown`, not
  `ReadConflict`: the transaction may have committed, so its logic must not simply run again (`withRetries` does not
  rerun on it). The rule from Aspen is that a retry must recognise its own committed attempt and never report its own
  work as a conflict

### Removing a vertex

Removing a vertex removes, in the same transaction: every edge copy in each neighbour, the edges' entries in the edge
and edge-label indexes, the edges' property trees and large values, the vertex's overflow nodes, property tree,
large values, and its vertex and vertex-label index entries. Above a limit of objects touched
(`CommitAttempt.MaxObjectsPerRemoval`), or over the commit's byte budget, the vertex is removed durably instead: the
commit removes it from the indexes and adds it to a register of removals in progress, which hides its edges from
every read and commit, and an Aspen system task removes the edges and the vertex's objects afterwards. See
`2026-12-09-bounded-and-durable-vertex-removal-design.md`.

## Reads

Outside a transaction (and within one) the API offers at least:

- vertex by id; edge by id (edge index -> outgoing vertex -> scan its outgoing copies, overflow list included)
- a vertex's properties; an edge's properties
- a vertex's edges filtered by direction and labels (scan of the embedded edges or the overflow list), and the
  adjacent vertex ids/pointers
- all vertices and all edges (walking the vertex and edge indexes), vertices or edges with a label (walking the
  label's tree)

Walks are streaming or paged (builder's call on the exact shape), never loading a whole index into memory.

Reads are not isolated beyond what Aspen gives: a read sees committed objects; a commit is checked against the
revisions it read.

## Command line

A minimal `amoebagraph` program on Aspen's `cmdline` toolkit, like `amoebafs`: create a database (name, allocators,
limits) and list databases. Nothing else in this project.

## Testing

- Pure suites for planning and encoding: size decisions, overflow list changes, property spill, id helper
  determinism, with many randomized cases
- Integration suites on Aspen's in-memory fixtures (`IntegrationTestSuite`, `TestNetwork`), as AmoebaFS does:
  create/load databases, CRUD, self-loops, spills to trees and overflow lists, label indexes, concurrent commits
  colliding and retrying, `IdAlreadyInUse`, retries after an unknown outcome, vertex removal with many edges
- `AspenBoundarySuite`

## Left to the builder

- Exact protobuf message shapes and field numbering
- The granularity of read-set entries for trees and overflow lists (per node read is sufficient)
- Package layout below the root
- The `TypedId` normalisation rule and whether a typed-value helper exists
- Empty overflow head handling details
- The vertex-removal object limit
- The streaming/paging shape of walks
- Caching (none required beyond the TKVL tier caches)

## Backlog (not this project)

- Durable-task removal of vertices too large for one transaction
- Appending edges instead of rewriting nodes on Replication/RandomAccessReedSolomon pools
- Cleaning up empty label trees
- Changing a database's limits after creation
- An index into overflow lists for faster edge-by-id lookup
