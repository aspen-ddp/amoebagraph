# Edge Property Indexes Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** declared, never-stale indexes on edge properties, one per (edge label, property key), optionally unique,
with exact and range lookups that yield `Edge` from the index entry alone.

**Architecture:** the vertex property index machinery (`impl/index`, `impl/commit/PropertyIndexStaging`) gains an
element kind. Edge labels get their own catalog namespace (`0x02`). Edge index entries carry both endpoints' ids and
pointers, so a lookup builds `Edge` without reads and hides an edge whose endpoint the removal register names. A
durable vertex removal leaves its edges' entries to `CleanupBatch`, which deletes them with the edges' other entries.

**Tech Stack:** Scala 3, Aspen 0.6-SNAPSHOT (TKVL, `SharedKeyGuard`, durable tasks), protobuf, ScalaTest on Aspen's
`IntegrationTestSuite`.

**Spec:** `docs/superpowers/specs/2026-12-11-edge-property-indexes-design.md`. It builds on `docs/Design.md`, "Property
indexes", whose rules apply wherever the spec says "as for vertices". Read both before any task. The spec is the
authority; this plan argues from it.

## Global Constraints

- Every Aspen transaction updates each object at most once, contains a pin, and stores the pointer of every object it
  allocates. Guards (`SharedKeyGuard`, `guardAtRevision`/`guardAbsent`) and shared locks are not pins. Each key gets
  one requirement per transaction.
- AmoebaGraph uses only Aspen's public API (`AspenBoundarySuite`).
- Catalog keys: `0x00` generation, `0x01 ++ UTF-8(label)` vertex labels, `0x02 ++ UTF-8(label)` edge labels. A vertex
  label and an edge label of one name are unrelated. At most 64 indexes per label per namespace.
- Non-unique key: `escape(value) ++ 00 00 ++ edgeId bytes`; unique key: the raw value. Unchanged `IndexKeys`.
- Edge index entry value: `EdgeIndexEntry` (edge id, out id, out pointer, in id, in pointer, creating token), for both
  unique and non-unique edge indexes. Vertex entries stay `LabelEntry` / `UniqueEntry`.
- An edge is dangling when the removal register names its out or in vertex (`RemovalRegister.names`). Dangling edges
  never appear in lookups; a unique value held by a dangling edge is free to claim (commits and builds overwrite the
  key at its revision as read).
- `CommitAttempt.MaxObjectsPerRemoval` (1000) also counts one object per edge index entry of each removed edge.
- Type UUIDs never change: `IndexBuildTask` `9a4d2c71-6e8b-4b52-a1f3-0c5e7d9b2f64`, `IndexDropTask`
  `e3c19b58-2f74-4d0a-8b6e-71a4c5d0f3b2`. Their state maps gain an element key; no persisted task or database needs to
  keep working.
- Vertex index behaviour does not change. Every existing suite stays green after every task.
- Persisted records go in `src/main/protobuf/amoebagraph.proto` (no import of Aspen's `codec.proto`).
- Scala 3 quiet syntax, indented if/then/else. Keep `docs/Design.md` current (Task 9 does the full rewrite).
- Commits end with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- Tests must not be flaky: correctness, then reliability, then speed. A full `sbt test` stays within 100 s of a normal
  run's time per suite.

## Review Focus

1. **A self-loop with an indexed property.** Both copies are in one vertex; the index holds exactly one entry, and
   removing the loop (or its vertex, inline) removes it. Pinned in Tasks 2 (build) and 4 (commits).
2. **An edge whose properties are in a property tree** (past the 32 KiB embedded limit). Setting, removing, building
   and cleanup must read and lock the tree node, as for embedded properties. Pinned in Tasks 2, 4 and 6.
3. **A vertex label and an edge label with one name**, each with an index on one key. Declaring, dropping, lookups and
   commits of one never touch the other. Pinned in Tasks 1 and 2.
4. **An edge whose in vertex (not its out vertex) is being removed durably.** Lookups hide it, a unique value it holds
   is claimable, and the cleanup deletes its entry. Pinned in Tasks 3, 5 and 6.
5. **An edge id reused**: an edge removed and added again under the same id in one transaction (same label, same
   value: no write to the key), and an id reused in a later transaction while a dangling entry of the old edge lingers
   (the cleanup leaves the new edge's entry, by token). Pinned in Tasks 4 and 6.

---

### Task 1: Element kind, catalog namespaces, entry record

**Files:**
- Create: `src/main/scala/io/github/aspen_ddp/amoebagraph/IndexedElement.scala`
- Create: `src/main/scala/io/github/aspen_ddp/amoebagraph/impl/records/EdgeIndexEntry.scala`
- Modify: `impl/index/IndexCatalog.scala`, `impl/records/RecordCodec.scala`, `src/main/protobuf/amoebagraph.proto`,
  `PropertyIndex.scala`, `impl/Limits.scala` (only if the floor check below needs it), and every caller of the changed
  catalog signatures (vertex paths pass `IndexedElement.Vertex`)
- Test: `src/test/scala/io/github/aspen_ddp/amoebagraph/impl/index/IndexCatalogSuite.scala`,
  `impl/records/` codec suite, `impl/NodeFloorSuite.scala`

**Interfaces:**
- Produces:
  - `enum IndexedElement { case Vertex, Edge }` (public, package root).
  - `IndexCatalog.labelKey(element: IndexedElement, label: String): Key`; `read`, `readWithOthers`, `guard`,
    `stageWrite` take the element (via `LabelIndexes.element`); `readAll` returns both namespaces, each
    `LabelIndexes` carrying its element.
  - `LabelIndexes(element: IndexedElement, label: String, ...)` (element first).
  - `final case class EdgeIndexEntry(id: GraphId, outId: GraphId, out: DataObjectPointer, inId: GraphId,
    in: DataObjectPointer, token: UUID)`; `RecordCodec.encode(EdgeIndexEntry)`, `RecordCodec.decodeEdgeIndexEntry`.
  - `PropertyIndex(element: IndexedElement, label, key, unique, state, indexed)`.
  - `private[amoebagraph] final case class HeldEntry(id: GraphId, token: UUID, pointers: Vector[DataObjectPointer])`
    in `impl/index`, with `HeldEntry.of(element, unique, key, bytes)` decoding any index entry (a vertex entry has one
    pointer, an edge entry out then in) — the common view unique staging and builds compare and test for dangling.

- [ ] **Step 1: Write the failing tests**
  - `IndexCatalogSuite` "a vertex label and an edge label of one name have separate keys":
    `labelKey(Vertex, "x").bytes.head == 0x01`, `labelKey(Edge, "x").bytes.head == 0x02`, keys differ; and an
    integration test: declare definitions under `(Vertex, "x")` via `stageWrite`, then `read(Edge, "x")` has none and
    `readAll` returns two `LabelIndexes` after writing both.
  - Codec: `EdgeIndexEntry` round-trips; `HeldEntry.of` on a `LabelEntry`, `UniqueEntry` and `EdgeIndexEntry` gives
    the right id, token and pointers.
  - `NodeFloorSuite`: with default config, the largest edge entry (two 255-byte ids, two pointers, token) under the
    largest non-unique key fits `Limits.indexNodeFloor`'s node; extend the floor if it does not.
- [ ] **Step 2: Run them to verify they fail**
  Run: `sbt 'testOnly *IndexCatalogSuite *NodeFloorSuite *RecordCodec*'` — Expected: compile failure.
- [ ] **Step 3: Implement** the types and signature changes above; update every vertex caller to pass
  `IndexedElement.Vertex`; `listIndexes` fills `element`.
- [ ] **Step 4: Run the full suite** — `sbt test`, expected all green.
- [ ] **Step 5: Commit** — "Edge indexes: element kind, catalog namespaces, edge entry record".

### Task 2: Declaring, building, listing and dropping edge indexes

**Files:**
- Modify: `impl/index/IndexAdmin.scala`, `impl/index/IndexBuild.scala`, `impl/index/IndexBuildTask.scala`,
  `impl/index/IndexDropTask.scala` (task state only), `GraphDatabase.scala`
- Create, if `IndexBuild` would otherwise grow past ~350 lines: `impl/index/EdgeIndexBuild.scala` for the edge step
- Test: create `src/test/scala/io/github/aspen_ddp/amoebagraph/EdgeIndexBuildSuite.scala`; extend
  `SystemTaskSuite` helpers (`indexEntries`, `assertExact`, `definition`, `awaitState`) with an element parameter
  defaulting to `Vertex`

**Interfaces:**
- Consumes: Task 1.
- Produces:
  - `GraphDatabase.declareIndex(label: String, key: String, unique: Boolean = false,
    element: IndexedElement = IndexedElement.Vertex): Future[Unit]`;
    `dropIndex(label, key, element = IndexedElement.Vertex)`; `listIndexes()` yields both kinds.
  - `IndexBuildTask.ElementKey: Key = Key(5)`; `initialState(database, label, key, index, element)`.
  - `IndexBuild.step(db, element, label, key, uuid, batch): Future[BuildOutcome]`.
  - Test helper `SystemTaskSuite.edgeIndexEntries(db, label, key): Future[Map[Key, EdgeIndexEntry]]` and
    `assertExactEdges(db, label, key)` (index entries == a scan of the label's edges with the key, dangling ones
    excluded).

Edge step, per the spec's "Building": reads the catalog key, progress, removal register, then up to the batch's
entries of the edge label tree; per entry reads the outgoing vertex and finds the out copy (embedded, or along the out
overflow list; reading a vertex's list once for all of the batch's edges out of it is allowed); skips an edge with no
copy, another token, an id-index key no longer naming it, an endpoint the register names, or no key; reads the value
from the copy or its property tree node. One transaction: shared locks on each out-copy holder and each tree node
read, shared guards on each edge's id-index key at its revision as read, the edge catalog key guard, the inserts
(unique: `DoesNotExist`; none for a key naming this edge by id and token; a key held by a dangling edge overwritten at
its revision as read), and the `build` key at its revision (pin). Failure rules, halving, `Ready`, label tree deleted:
as for vertices.

- [ ] **Step 1: Write the failing tests** in `EdgeIndexBuildSuite`:
  - "declaring an edge index on existing edges builds it Ready and exact": 30 edges of label `e` with `k` set, some
    embedded, some on a vertex spilled to overflow lists (lower `maxObjectSize` via config as `OverflowSuite` does),
    some with properties in a property tree (`embeddedPropertyLimit` lowered); `assertExactEdges`; `listIndexes`
    shows `PropertyIndex(IndexedElement.Edge, "e", "k", false, IndexState.Ready, None)`.
  - "a self-loop is indexed once": one entry, `outId == inId`.
  - "an edge index on an unused label is Ready at once".
  - "a vertex label and an edge label of one name are indexed separately": vertex label `x` and edge label `x`, both
    with `k`; declare the edge index only; vertex index absent from `listIndexes`, the edge index holds only edges.
  - "a unique edge index over two edges with one value fails" → `Failed(_)`.
  - "an edge value over indexedValueLimit fails the build" → `Failed(_)`.
  - "a dangling edge is skipped and its unique value does not fail the build": register a durable removal of a
    neighbour (lower `maxObjectsPerRemoval` as `DurableRemovalSuite` does, don't run its task), another live edge with
    the same unique value; build is Ready, holds only the live edge.
  - "dropping an edge index deletes its tree and leaves a vertex index of the same label and key".
  - "an edge index build step racing a commit that changes the edge collides and the index stays exact" (commit in
    the step's window, using `IndexBuild.runStep`'s hook as `IndexBuildSuite` does). The reverse order, a step
    committing in a commit's window, needs commit maintenance and is pinned in Task 4.
- [ ] **Step 2: Run to verify they fail** — `sbt 'testOnly *EdgeIndexBuildSuite'`, compile failure.
- [ ] **Step 3: Implement** admin, task state, and the edge build step.
- [ ] **Step 4: Run** `sbt 'testOnly *EdgeIndexBuildSuite *IndexBuildSuite *IndexDropSuite'` then `sbt test`; green.
- [ ] **Step 5: Commit** — "Edge indexes: declare, build, list, drop".

### Task 3: Committed edge lookups

**Files:**
- Modify: `impl/index/IndexLookups.scala`, `GraphDatabase.scala`
- Test: create `src/test/scala/io/github/aspen_ddp/amoebagraph/EdgeIndexLookupSuite.scala`

**Interfaces:**
- Consumes: Tasks 1–2.
- Produces: `GraphDatabase.foreachEdgeWithValue(label: String, key: String, value: ByteString)(fn: Edge => Future[Unit]):
  Future[Unit]`, `foreachEdgeInRange(label, key, from: Option[Bound], to: Option[Bound])(fn)`;
  `IndexLookups.edgeEntries(db, label, key, from, to)` (the committed walk, register read once before it, dangling
  entries skipped), reused by Task 7.

- [ ] **Step 1: Write the failing tests:**
  - "an exact edge lookup yields each edge with the value, in id order, with both endpoints", values `"ab"`,
    `"ab\u0000"`, `"abc"`, `"a"` as in `IndexLookupSuite`; results are `Edge(id, "e", outId, inId)`.
  - "an edge range lookup orders by value then id", open and closed bounds.
  - "an edge lookup fails IndexNotFound / IndexNotReady" (no index; a `Building` index held by not running the task).
  - "an edge lookup hides edges whose out or in vertex is being removed durably": two edges, the out end of one and
    the in end of the other removed durably (task not run): neither yielded; after running the cleanup, still none.
  - "an edge lookup and a vertex lookup of one label name are separate".
- [ ] **Step 2: Verify they fail** — `sbt 'testOnly *EdgeIndexLookupSuite'`.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** the suite, then `sbt test`.
- [ ] **Step 5: Commit** — "Edge indexes: committed lookups".

### Task 4: Commits maintain non-unique edge indexes

**Files:**
- Modify: `impl/commit/AttemptPlanner.scala`, `impl/commit/AttemptPlan.scala`, `impl/commit/PropertyIndexStaging.scala`,
  `impl/commit/CommitAttempt.scala` (guards staging)
- Test: create `src/test/scala/io/github/aspen_ddp/amoebagraph/EdgeIndexMaintenanceSuite.scala`;
  `impl/commit` planner unit suite for `removalSize`

**Interfaces:**
- Consumes: Tasks 1–3.
- Produces:
  - `AttemptPlan.catalog: Map[(IndexedElement, String), LabelIndexes]` (keyed by element and label).
  - `IndexChange` gains `element: IndexedElement` and `ends: Option[(GraphId, GraphId)]` (out, in) for edges; staging
    builds `EdgeIndexEntry` with the endpoints' pointers (from the attempt's pointers, or the edge as read).
  - `AttemptPlan.edgeIndexGuards: Map[GraphId, ObjectRevision]`: the edge id-index key of each existing edge, not
    removed, with index changes.
  - `AttemptPlanner.removalSize(r, edges, indexEntries: GraphId => Int)`: adds, per removed edge, the number of its
    maintained edge index entries.

Planner, per the spec's "Commits": read the edge catalog key of each label of an edge added, removed (directly or by an
inline vertex removal), or whose properties change; old values from the copy as read or its property tree as read;
new values from the operations; plan only differing values; bind the old key as read (delete at revision, or guard
absent); one requirement per key; no edge-only commit with none of these operations reads the catalog. Durable
vertex removals plan no edge index changes.

- [ ] **Step 1: Write the failing tests** (each ends with `assertExactEdges`):
  - "adding an edge with an indexed value enters it", "setting it moves the entry", "removing the property removes
    it", "removing the edge removes it", "a self-loop's entry goes with its removal".
  - "an edge in a property tree: set, remove and remove-edge keep the index exact".
  - "removing a vertex inline removes its edges' entries" (both directions).
  - "removing and re-adding an edge under one id, label and value in one transaction leaves one entry".
  - "a value over indexedValueLimit fails IndexedValueTooLarge" for add and set.
  - "a commit racing a definition change collides once and maintains the new index" (declare during the commit's
    window: its catalog guard fails, retry enters the entry).
  - "a property change racing an edge removal collides" (the edge id-index key guard).
  - "an edge commit guards its label's edge catalog key": with no edge index, a declaration racing the commit
    collides with it once (as the definition-change test above), and `AttemptPlan.catalog` holds `(Edge, label)` read
    absent.
  - "a build step committing inside a commit's window makes the commit collide, and its retry leaves the index
    exact": the commit changes an edge's indexed value (and, separately, removes the edge); the step enters the old
    value after the planner read its key; mirror the vertex reverse-order race tests in `IndexBuildSuite`.
  - "edge index entries count toward the inline removal limit": unit test of `removalSize` with and without index
    entries; integration with `maxObjectsPerRemoval` lowered so a vertex with 6 indexed edges goes durable and the
    same vertex without the index is removed inline.
- [ ] **Step 2: Verify they fail.**
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** `sbt 'testOnly *EdgeIndexMaintenanceSuite *IndexMaintenanceSuite'`, then `sbt test`.
- [ ] **Step 5: Commit** — "Edge indexes: commits maintain non-unique indexes".

### Task 5: Unique edge index maintenance

**Files:**
- Modify: `impl/commit/PropertyIndexStaging.scala`, `impl/commit/AttemptPlanner.scala`
- Test: extend `EdgeIndexMaintenanceSuite` (or `UniqueWritesSuite` for the pure `uniqueWrites` rules)

**Interfaces:**
- Consumes: Task 4; `HeldEntry` (Task 1).
- Produces: `IndexChange.oldEntry` / `newEntry` typed `Option[(HeldEntry, ObjectRevision)]` for both kinds;
  `PropertyIndexStaging.uniqueWrites(changes, token, dangling: HeldEntry => Boolean)` treating a dangling holder as
  absent-for-claiming (claim at the key's revision as read).

- [ ] **Step 1: Write the failing tests:**
  - "a second edge claiming a unique value fails UniqueValueInUse".
  - "a unique value moved between two edges in one transaction commits".
  - "two concurrent commits claiming one unique edge value: one commits, the other fails UniqueValueInUse" (use
    `commitTogetherSettled` with `releaseAfter = FiniteDuration(5, TimeUnit.SECONDS)`, as the vertex test does).
  - "a unique value held by a dangling edge is claimed": edge A holds `x`, its in vertex removed durably (task not
    run); adding edge B with `x` commits; lookup yields B; running the cleanup leaves B's entry.
  - "a unique value held by a vertex is not taken by an edge of the same label name" (namespaces stay separate).
- [ ] **Step 2: Verify they fail.**
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** the suites, then `sbt test`.
- [ ] **Step 5: Commit** — "Edge indexes: unique maintenance, dangling holders".

### Task 6: Durable cleanup deletes edge index entries

**Files:**
- Modify: `impl/removal/CleanupBatch.scala`, `impl/removal/CleanupPlan.scala`
- Test: create `src/test/scala/io/github/aspen_ddp/amoebagraph/EdgeIndexCleanupSuite.scala`

**Interfaces:**
- Consumes: Tasks 1–5.
- Produces: `CleanupPlan.EdgeWork` gains `indexKeys: Vector[EdgeIndexKeyRead]` with
  `final case class EdgeIndexKeyRead(definition: IndexDefinition, key: Key, held: Option[(HeldEntry, ObjectRevision)])`;
  a batch reads the edge catalog key of each label in it (guarded shared at its revision as read, absent if absent),
  deletes each key whose held entry names the edge (id and token) at its revision, and guards every other key it read
  as read (absent, or at its revision). `EdgeWork.bytes` counts the deletes.

- [ ] **Step 1: Write the failing tests:**
  - "a durable removal's cleanup deletes its edges' index entries": 50 edges, non-unique and unique indexes, both
    directions, some with property trees; after the task, every entry gone, `assertExactEdges`.
  - "an edge id reused while the old edge's entry lingers keeps the new edge's entry" (unique and non-unique).
  - "a cleanup batch racing a definition change runs again" (declare between the batch's prepare and commit).
  - "a build step racing a cleanup batch leaves no entry of a removed edge", in each order: batch commits inside the
    step's window; step commits inside the batch's window (batch read the key absent, step inserts, batch commits);
    step commits before the batch reads. Drive with `CleanupBatch.prepare`/`commit` and `IndexBuild.runStep` hooks.
    After the cleanup is done and the register entry gone, `edgeIndexEntries` holds no entry of the removed edges and
    an exact lookup yields none.
- [ ] **Step 2: Verify they fail.**
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** `sbt 'testOnly *EdgeIndexCleanupSuite *VertexCleanupSuite *DurableRemovalSuite'`, then `sbt test`.
- [ ] **Step 5: Commit** — "Edge indexes: durable cleanup deletes entries".

### Task 7: Edge lookups in a transaction

**Files:**
- Modify: `GraphTransaction.scala`, `impl/index/IndexLookups.scala` (or the transaction overlay beside the vertex one)
- Test: extend `EdgeIndexLookupSuite`

**Interfaces:**
- Consumes: Task 3's `edgeEntries`; the transaction's buffered operations and `Operation.expand`, `EdgeChange`.
- Produces: `GraphTransaction.foreachEdgeWithValue` / `foreachEdgeInRange`, same signatures as Task 3.

Overlay, per the spec: each edge the transaction adds, removes (directly or with a vertex), or whose properties it
changes is shown only if, as the transaction leaves it, it has the label and a value within the bounds, at its place
in value-then-id order; hidden where the committed lookup had it otherwise. The expansion reads with non-recording
reads; a lookup adds nothing to the read set. Value rules (`indexable`, `checkIndexed`) as for vertices.

- [ ] **Step 1: Write the failing tests:**
  - "a transaction's edge lookup shows its added edges, hides removed ones and moves changed values".
  - "removing a vertex in the transaction hides its edges from edge lookups".
  - "an edge lookup in a transaction records nothing in the read set" (a concurrent change to a looked-up edge does
    not fail the commit with `ReadConflict`).
  - "a value over indexedValueLimit set in the transaction fails the lookup IndexedValueTooLarge".
- [ ] **Step 2: Verify they fail.**
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** the suite, then `sbt test`.
- [ ] **Step 5: Commit** — "Edge indexes: lookups in a transaction".

### Task 8: Commands

**Files:**
- Modify: `cmdline/AmoebagraphArgs.scala`, `cmdline/Main.scala`
- Test: `src/test/scala/io/github/aspen_ddp/amoebagraph/cmdline/MainSuite.scala`

- [ ] **Step 1: Write the failing tests:** `declare-index <db> <label> <key> --edge [--unique]` declares an edge index;
  `list-indexes <db>` prints the kind (`vertex` / `edge`) on each line; `drop-index <db> <label> <key> --edge` drops
  it and not a vertex index of the same label and key.
- [ ] **Step 2: Verify they fail.**
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** `sbt 'testOnly *MainSuite'`, then `sbt test`.
- [ ] **Step 5: Commit** — "Edge indexes: commands".

### Task 9: Documentation and publish

**Files:**
- Modify: `docs/Design.md`, `CLAUDE.md` (layout table: `IndexedElement`, `EdgeIndexEntry`), `README.md`

- [ ] **Step 1:** `docs/Design.md` per the spec's "Docs": the property index section covers both kinds (namespace,
  entry record, dangling rule in lookups, cleanup and unique claims, edge build, `removalSize`); the edge commit path
  reads the catalog (remove "Edge-only commits read no catalog key"); "Where it is not appropriate" and "Open work"
  drop "no index of edge properties"; the trade-offs table gains the dangling-entry row; the opening "Edges'
  properties cannot be indexed" goes.
- [ ] **Step 2:** `README.md` and `CLAUDE.md` where they describe indexes and the public API.
- [ ] **Step 3:** `sbt test` green; `sbt publishLocal` succeeds.
- [ ] **Step 4: Commit** — "Edge indexes: documentation".
