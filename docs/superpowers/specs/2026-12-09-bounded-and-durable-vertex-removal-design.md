# Bounded commits and durable vertex removal

Covers the first two items of `Backlog.txt`: "Removal bounded by bytes, not objects" and "Durable removal of vertices
too large for one transaction". Builds on `2026-12-09-amoebagraph-foundation-design.md`.

## Intent

Close a correctness gap in the foundation before more is built on it. Two things are wrong today:

- A removal under the 1000-object limit can still write far more than a store accepts in one transaction. The store
  drops the prepare, the client sees `TransactionOutcomeUnknown`, and every retry repeats it. Nothing says why
- A vertex over the limit cannot be removed at all (`VertexTooLargeToDelete`)

After this work, removing a vertex succeeds at any size, and no commit ends in an unknown outcome merely because it
was too large.

Goals:

- A byte budget on every commit, checked when planning, with a clear error
- Removal of any vertex: inline as today when it fits the budgets, through a durable task when it does not
- Every read and every commit treats the edges of a vertex whose durable removal is still running as absent

Non-goals:

- Performance for workloads that remove hub vertices often. Durable removal is the rare path
- Sweeping index tombstones, cleaning up label trees (other Backlog items)

Anti-goals (a failure even if it works):

- Any read, walk or commit that can see an edge whose other end has been removed
- A task that, run twice or by two hosts at once, removes something it should not (a new edge or vertex reusing an id)
- A removal path that ends in `TransactionOutcomeUnknown` because of its size

## Background found while designing

- A store drops a prepare whose share of the transaction exceeds its CRL's `maxTransactionBytes`: half a CRL stream
  minus 8 KiB (`SimpleCRL.maxTransactionBytes`, `StoreAdmission.oversized`). Streams default to capacity / 2048 with a
  64 MiB minimum, so about 32 MiB per store at least, but `crl-max-file-size-mb` can set them lower. A client cannot
  see this limit
- Under replication each store receives every object whole. A removal rewriting three or four 10 MiB neighbours is
  already over 32 MiB
- Edge scans (`ObjectReads.edges`, `TransactionReads.edgeCopies`) return each copy's other end from the copy alone,
  without reading that vertex. `getEdge` reads only the outgoing vertex

## Approaches considered

1. **Inline when small, durable when large (chosen).** A removal within the object limit and the byte budget stays one
   transaction, as today. Above either, it goes durable. Keeps the atomic behaviour most removals have; confines
   dangling copies to the cases that cannot avoid them. Costs two write paths, the durable one rarely exercised:
   tests force it by lowering the thresholds
2. **Always durable.** One path, always exercised, but every removal leaves dangling copies for a while, costs at
   least two transactions, and makes the task runner essential to every database
3. **Byte budget only, durable later.** Does not close the gap; dropped

How readers recognise a dangling copy (chosen: a register):

1. **A register of removals in progress (chosen).** One small object naming the vertices whose durable removal runs.
   One extra small read per scan
2. Check each copy's other end in the vertex index: exact, but an index read per edge on every scan. Rejected
3. Document that scans may show such edges: leaves the gap open. Rejected

Who runs the tasks (chosen: Aspen hosts):

1. **Aspen system durable tasks (`prepareSystemDurableTask`), run by hosts (chosen).** Cleanup finishes even if no
   process opens the database again (the `amoebagraph` command is one-shot). Hosts already load AmoebaGraph's jar.
   About twice the transactions per task, all enrolled in one cluster-wide tree: acceptable for a rare path
2. A per-database `SimpleTaskExecutor` shared by the processes that open it, as AmoebaFS does. Cheaper, but opening a
   database would start background work, and removals stall while no process has the database open. Rejected

## Design

### The byte budget

- New `DatabaseConfig` field `maxTransactionBytes`, persisted in the proto `DatabaseConfig` and so in the root. My
  call: a setting rather than a constant, since clusters with smaller CRL streams need a lower one. Default: see
  "Budget and object sizes" below
- Every commit attempt sums the bytes its plan writes: each overwritten or allocated object's full new content (vertex,
  overflow node, property tree node, large value, label host) and each index or tree batch's inserted keys and values.
  My call: count whole objects regardless of IDA, which over-counts for erasure-coded pools but is safe and simple
- A plan over the budget fails the commit at once with a new error, `TransactionTooLarge` (the bytes, the budget).
  Not retried: the plan is deterministic from what was read, and the caller must split the transaction
- Deletions count only their small fixed cost (they send no data); the builder picks a per-object allowance for
  descriptor overhead and counts it for every object touched

#### Budget and object sizes

An ordinary single-edge operation must fit the budget, or a database at its limits could not add or remove an edge:

- an edge insert rewrites up to two 10 MiB objects (the two vertices or the two list heads), 20 MiB
- an edge removal that empties a non-head node on both sides also rewrites both predecessors: up to four objects

Decided: keep the 10 MiB object limit, default budget 24 MiB, and make unlinking conditional:

- `Limits.from` refuses (`InvalidConfig`) a budget below two of the largest objects plus headroom for the index and
  tree writes of one edge operation (the builder sizes the headroom from the existing limits: index entries, label
  entries, a property tree's nodes)
- A removal that empties a non-head overflow node unlinks it (rewriting its predecessor) only if the plan stays within
  the budget with that rewrite; otherwise the empty node stays in the list. A later insert or removal whose plan has
  room unlinks it. Scans and planners must accept empty non-head nodes anywhere in a list (today they occur only
  briefly or as an empty head)
- So any single-edge operation writes at most two large objects, and a task batch can always remove one edge
- Rejected: shrinking objects to a quarter of the budget (hubs would need twice the nodes), and a 40 MiB-plus budget
  (over what the smallest default CRL accepts)

### Choosing inline or durable

`AttemptPlanner` plans each removed vertex inline, as today. If the vertex's removal exceeds `MaxObjectsPerRemoval`
or the whole plan exceeds the byte budget because of it, that vertex's removal is planned durable instead. A plan
still over the budget with every removal durable fails `TransactionTooLarge`. The early cut-off when reading a huge
vertex's lists (`readRemoved`'s bound) stays: past it the planner stops reading and goes durable rather than failing.

`VertexTooLargeToDelete` is removed, with its mentions in `GraphTransaction`, `CommitAttempt` and the docs.

### A durable removal's commit

In the graph transaction's own Aspen transaction:

- the vertex index entry of V becomes a tombstone with the transaction's token (as an inline removal does, so
  `Recognition` works unchanged after an unknown outcome)
- V's entry in its vertex-label tree is removed
- V's pointer is added to the register
- a system durable task is enrolled with a task id chosen outside the commit's retries, so a retry after an unknown
  outcome does not enroll it twice. One task per commit, for every vertex it removes durably: Aspen updates the system
  task tree's node once per enrollment, and a transaction may update an object only once. The id comes from the
  token and the vertices' object pointers, not their ids: an id removed by an attempt of unknown outcome and created
  again before the retry is another object, which the retry removes with a task of its own

V's objects (vertex, overflow nodes, property tree, large values) are left in place: the task needs V's lists to find
the neighbours.

Other operations on V's edges in the same graph transaction (my calls):

- An edge the transaction removes explicitly is removed whole, inline, both copies included: V's object or node
  holding the copy is rewritten in the same Aspen transaction (still one update per object). The task never meets it.
  If that pushes the plan over the budget, the commit fails `TransactionTooLarge`
- An edge added to V after V's removal in the same transaction fails as it does today (`VertexNotFound`), and an edge
  between two vertices both durably removed likewise
- An edge between V and a neighbour N removed inline in the same transaction, and not named by an operation, is left
  to V's task, as when N is removed during the task: N's copy goes with N's objects, and the edge's index entry, label
  entry and property tree stay for the task. The register names V from the same commit on, so no read sees the edge
- The task tolerates a copy in V whose edge index entry is already a tombstone, or whose neighbour already lacks it:
  that part is done

Enrolling the task: `pinned = false`. The commit already holds pins: the register object's update at its revision and
the vertex index key written at its revision as read, so it does not need to serialize on the system-task tree node.
A failed enrollment (for instance a client without `GraphDatabase.typeFactories`) fails the commit.

Hosts: the task needs AmoebaGraph's jar on hosts, which is already required for the property-tree finalization actions
(CLAUDE.md, "Loading Your Types into Hosts"). A host without the jar cannot run the task, and the task waits until one
can; meanwhile reads stay correct, since the register hides V's edges. My call: no extra check at enrollment; the
README and the `GraphDatabase` docs state the requirement for removal too.

### The task

A new `DurableTaskFactory` type in `AmoebaGraphTypes`, with a fixed type UUID. Its state: the database UUID, the
removing transaction's token and the pointers of the vertices that transaction removes durably, cleaned one after the
other. It loads the database through the registry, not by name.

It works through V's outgoing then incoming lists (or the embedded copies), one batch per transaction:

- a batch takes copies from V's current first node (or embedded list) up to the byte budget, and for each edge:
  removes the copy from the neighbour's vertex or overflow node (skipping a neighbour already deleted), removes the
  edge's index entry (tombstone) and edge-label entry, and deletes its property tree and large values
- it then rewrites V (or unlinks and deletes the finished node) so the copies done are no longer in V's lists. The
  list is the progress record: no separate progress state
- every object read is required at its revision, so two runners of one task conflict instead of double-applying. A
  batch that collides re-reads and continues from what V's lists now hold
- the last batch deletes V's object, its property tree and large values, and removes V's pointer from the register.
  A runner that finds V's pointer no longer in the register finishes at once

Batches (my calls):

- A batch groups the copies of V's current node by the neighbour object holding the other copy, so each neighbour
  object is rewritten once per batch
- The smallest batch is one edge: the neighbour's object and V's node (or V itself, when its copies are embedded or the
  node is its list head, V being small once its edges overflow). Unlinking emptied nodes, the neighbour's or V's, is
  conditional on the budget as for any removal, so a batch can always progress. Millions of edges mean many batches; that is accepted (non-goal: hub performance). Batches
  are steps of one task, not separate enrollments, so they do not add to the cluster-wide task tree

Dangling edges belong to the removal tasks alone: their index entries, label entries and property trees (one tree and
one set of large values per edge, shared by both copies, as in the foundation) are removed only by a task.
- Both ends durably removed at once (V and N both in the register): each task, reaching the edge, skips the copy in the
  other removed vertex (that vertex's own task deletes its objects) and removes the shared entries and tree if they are
  still there. The first to commit does it; the other finds the index entry already a tombstone, or the tree's host
  deleted, and skips
- A self-loop's two copies are both in V; the task removes its shared pieces once
- A neighbour N removed inline during V's task deletes N's own objects, dangling copies with them, but not the
  dangling edges' entries or trees: V's task deletes those when it reaches them

Before removing an edge's index entry or label entry the task checks that the entry still names the old edge,
not merely a pointer: a new edge reusing the id may have the same outgoing vertex. My call: compare through the copy
the entry leads to (its other end being V's pointer, and its token); the builder may instead add the creating token
to `IndexEntry.Live` if that is simpler.

The task's batches are graph-level commits without a graph transaction; they follow the Aspen rules (one update per
object, a pin, stored pointers) and are planned by the same pure planners as far as practical.

### The register

- One KeyValue object, allocated from the index allocator at database creation, its pointer in `DatabaseRoot`. Keys
  are vertex DataObject pointers (encoded), values the removing transaction's token
- Existing databases: none exist outside tests yet; the builder may require recreating them (my call)
- Its capacity is what fits one object. A removal that needs to go durable when it is full fails with a new retryable
  error, `TooManyRemovalsInProgress` (my call). `withRetries` does not rerun on it; the caller retries later

Who consults it, treating a copy whose other end it names, or an edge index entry leading to such a copy or to V, as
absent:

- `ObjectReads`: `edges`, `edge`/`edgeAt`, and so `GraphDatabase`'s reads
- `IndexWalks`: all four walks (V's own entries are already gone; edges through V's neighbours are not)
- `TransactionReads`: reads the register once per transaction, lazily, on the first read that needs it (an edge scan
  or an edge read), and records its object revision in the read set, so a removal starting or finishing before commit
  fails the transaction `ReadConflict`. Transactions that read no edges (property-only, vertex reads) never read it. A
  transaction that read edges conflicts whenever any durable removal starts or finishes meanwhile: intended, since that
  is rare, and `withRetries` reruns it (my call; per-key requirements on the register are a later refinement)
- `AttemptPlanner`: a dangling copy is absent for every operation. Removing a neighbour N deletes N's objects with its
  dangling copies in them but does not touch the dangling edges' index entries or trees. `removeEdge` of a dangling
  edge fails `EdgeNotFound`. A create over a dangling edge's live index entry overwrites it at its revision as read,
  as over a tombstone

Outside transactions the register is read once per call (one small read). A cache is not part of this design.

## Testing

- Lower thresholds (budget, object limit) per test, as `RemovalSuite` does now, to force the durable path on small
  graphs
- Tests run a system task through the in-memory fixtures; check whether `IntegrationTestSuite` runs system tasks and
  add what is needed in Aspen if not
- Cover: a commit over the budget fails `TransactionTooLarge`; a removal over each limit goes durable and completes;
  reads, walks and commits during the task see no dangling edge; two runners of one task; a task interrupted between
  batches; id reuse of the vertex and of an edge during the task; removal of a neighbour during the task; an unknown
  outcome on the removal's commit

## Left to the builder

- The exact byte accounting and per-object overhead allowance
- Batch composition within the budget
- How the task gets a `GraphDatabase` (or the parts it needs) on a host
- Exact interplay of a durable removal with other operations on V's edges in the same graph transaction
- Updating `Backlog.txt` (remove both items; note that durable removal also needs tombstone-sweep awareness) and the
  foundation design's "Removing a vertex" section
