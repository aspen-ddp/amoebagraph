# Deleting Empty Label Trees Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** The tombstone sweep also deletes empty label trees (their nodes, host object and label index entry) without
ever losing a label entry a concurrent commit adds.

**Architecture:** A new `LabelDeletion` deletes one label's tree in one Aspen transaction that requires the tree empty
(`prepareRequireEmpty`) and the label's index key at the revision read. A new `LabelSweep` walks both label indexes
and calls it for each label; `GraphDatabase.sweepTombstones` and `CleanupService.sweepNow` run it after the tombstone
sweep and add its counts to `SweepReport`. Commits writing into an existing label tree require the label's index key
at the revision read, and every reader treats a deleted host as an empty label.

**Tech Stack:** Scala 3, sbt, Aspen (TKVL, `Transaction`), ScalaTest via Aspen's `IntegrationTestSuite`.

**Spec:** `docs/superpowers/specs/2026-12-10-empty-label-trees-design.md`

## Global Constraints

- Every Aspen transaction updates each object at most once, contains a pin, and stores the pointer of every object it
  allocates (Aspen's root `CLAUDE.md`). The label deletion's pin is the label key deleted at its revision.
- No code in a package under `io.github.aspen_ddp.aspen`; only Aspen's public API (`AspenBoundarySuite`).
- Scala 3 quiet syntax; indented if/then/else.
- `docs/Design.md` is updated in the same change as the behaviour it describes (`CLAUDE.md`).
- Each label is deleted in its own transaction, with the sweep's `batchPause` after each deletion attempt.
- A deletion that races (abort, `KeyNotAtRevision`, unknown outcome, an object proven deleted) is dropped and counted
  as skipped; the next sweep tries again.

## Review Focus

- A commit adding to a label whose tree a sweep deletes between the commit's plan and its staging: the commit retries
  and its entry is in a new tree (Task 2 test "a commit racing the deletion of its label's tree retries into a new
  tree").
- An entry added after the deletion read the tree empty, before it commits: the tree is kept, the entry is walkable
  (Task 1 test "a label filled after the deletion read it empty is kept").
- A label emptied, deleted, then used again: a new host, and walks of the label see only the new entries (Task 1 test
  "a label used again after its tree was deleted gets a new tree").
- A sweep over many labels, some deleted under it by another sweep: the walk goes on rather than failing (Task 3 test
  "two sweeps at once each finish, and the empty label is deleted once").
- Edge labels as well as vertex labels (Task 3 test "an emptied edge label is deleted by the sweep").

---

### Task 1: Deleting one empty label tree

**Files:**
- Create: `src/main/scala/io/github/aspen_ddp/amoebagraph/impl/tombstones/LabelDeletion.scala`
- Modify: `src/main/scala/io/github/aspen_ddp/amoebagraph/impl/IndexWalks.scala` (`walkLabel`)
- Test: `src/test/scala/io/github/aspen_ddp/amoebagraph/LabelDeletionSuite.scala`

**Interfaces:**
- Produces:
  - `enum LabelDeletion.Outcome { case Deleted, NotEmpty, Raced, TooLarge }`
  - `LabelDeletion.MaxObjects: Int = 1000` — a tree with more nodes (all tiers) plus its host is `TooLarge`, skipped.
  - `LabelDeletion.deleteIfEmpty(db: GraphDatabase, kind: IndexKind, key: Key, state: ValueState,
     afterRead: () => Future[Unit] = () => Future.unit): Future[LabelDeletion.Outcome]` — `kind` is
    `IndexKind.VertexLabel` or `IndexKind.EdgeLabel`; `state` is the label key's value as read from that index (the host
    pointer, at `state.revision`). `afterRead` runs between the reads and the transaction; tests commit a racing
    transaction there.

- [ ] **Step 1: Write the failing tests** in `LabelDeletionSuite extends GraphTestSuite`, with a helper
  `labelState(db, kind, label): Future[Option[ValueState]]` reading the label key from `db.indexes.tree(kind)`, and
  `labelled(db, label): Future[Set[GraphId]]` collecting `db.foreachVertexWithLabel`.

  - `"an emptied vertex label's tree, host and index entry are deleted"`: add vertex a with label "temp", remove it;
    `deleteIfEmpty(db, VertexLabel, Key("temp"), state)` is `Deleted`; `labelState(..., "temp")` is `None`;
    `client.read(host)` fails with `InvalidObject` (`provesDeletion` true); so does reading each node pointer the test
    collected with `labelTree(host).foreachNode` before the deletion; `labelled(db, "temp")` is empty.
  - `"a label tree holding an entry is kept"`: vertex a with label "person" kept; outcome `NotEmpty`; the label key is
    still at `state.revision`; `labelled` is `Set(id("a"))`.
  - `"a label filled after the deletion read it empty is kept"`: "temp" emptied as above; `afterRead` commits vertex b
    with label "temp"; outcome `Raced`; `labelled(db, "temp")` is `Set(id("b"))`.
  - `"a label used again after its tree was deleted gets a new tree"`: "temp" emptied and deleted; then add vertex c
    with label "temp"; the label key holds a host other than the deleted one; `labelled(db, "temp")` is
    `Set(id("c"))`.
  - `"a stale label state, the key since rewritten, is a race"`: read "temp"'s state, then delete it with a first call
    (`Deleted`) and add vertex d with label "temp"; a second call with the first, stale, state is `Raced`, and
    `labelled` is `Set(id("d"))`.

- [ ] **Step 2: Run to verify they fail**

  Run: `sbt 'testOnly *LabelDeletionSuite'`
  Expected: compilation fails: `LabelDeletion` not found.

- [ ] **Step 3: Implement `LabelDeletion.deleteIfEmpty`**

  Reads: the host (`db.client.read(host)`: its revision, refcount and the root key's revision), then every node with
  `labelTree(host).foreachNode`, each read (`db.client.read`) for its revision, refcount and contents. Over
  `MaxObjects` objects → `TooLarge`; any tier-0 node holding an entry → `NotEmpty`. Then `afterRead()`, then one
  `db.client.transact`:
  - `db.indexes.tree(kind).prepareUpdates(Nil, Nil, deletesAtRevision = List(key -> state.revision))`;
  - `tree.prepareRequireEmpty()`; `false` → fail the transaction so it is not committed, outcome `NotEmpty`;
  - each tier-0 node read: `tx.setRefcount(ptr, refcount, refcount.setCount(0))` (it already carries the lock's
    update); each upper-tier node: `Allocation.deleteAt(ptr, revision, refcount)`;
  - the host: `Allocation.deleteTreeHost(host, revision, rootRevision, refcount)`.

  Recover `TransactionAborted`, `KeyNotAtRevision`, `TransactionOutcomeUnknown` and `InvalidObject` with
  `provesDeletion` (also from the reads) as `Raced`.

  If Aspen refuses the lock and the refcount change on one object in one transaction (the first test fails that way),
  leave tier-0 nodes out of the transaction and delete them in a second transaction after it commits, each with
  `Allocation.deleteAt` at the revision read: once the label key is gone, no commit reaches them. Say so in the
  scaladoc.

- [ ] **Step 4: Make `IndexWalks.walkLabel` treat a deleted host as an empty label**: recover
  `InvalidObject` with `provesDeletion` from opening and walking the tree as `Future.unit`, as `unlessRemoved` does.

- [ ] **Step 5: Run to verify they pass**

  Run: `sbt 'testOnly *LabelDeletionSuite *WalkSuite'`
  Expected: all pass.

- [ ] **Step 6: Commit**

  `git add` the new files and `IndexWalks.scala`; message "Label deletion: delete an empty label's tree, host and
  index entry in one transaction".

### Task 2: Commits and cleanup against a deleted label tree

**Files:**
- Modify: `src/main/scala/io/github/aspen_ddp/amoebagraph/impl/ObjectReads.scala` (`labelHost`)
- Modify: `src/main/scala/io/github/aspen_ddp/amoebagraph/impl/commit/AttemptPlanner.scala:118-121,373-374`
- Modify: `src/main/scala/io/github/aspen_ddp/amoebagraph/impl/commit/AttemptPlan.scala:130-137`
- Modify: `src/main/scala/io/github/aspen_ddp/amoebagraph/impl/commit/IndexStaging.scala` (`stageLabels`)
- Modify: `src/main/scala/io/github/aspen_ddp/amoebagraph/impl/commit/ReadSet.scala` (`ReadValidation.stageBatch`)
- Modify: `src/main/scala/io/github/aspen_ddp/amoebagraph/impl/removal/CleanupBatch.scala` (`labelEntry`)
- Test: `src/test/scala/io/github/aspen_ddp/amoebagraph/ConcurrencySuite.scala`

**Interfaces:**
- Consumes: `LabelDeletion.deleteIfEmpty` (Task 1).
- Produces:
  - `final case class LabelHost(host: KeyValueObjectPointer, revision: ObjectRevision)` in `impl` (in
    `ObjectReads.scala`): a label's host and the revision of its key in the label index.
  - `ObjectReads.labelHostRead(kind: IndexKind, label: String): Future[Option[LabelHost]]`; `labelHost` keeps its
    signature, mapping it to the pointer.
  - `AttemptPlan.vertexLabelHosts` / `edgeLabelHosts: Map[String, Option[LabelHost]]`.
  - `ReadValidation.stageBatch(..., requireAtRevision: List[(Key, ObjectRevision)] = Nil)`: extra keys required at a
    revision, alongside those the read set adds. A `KeyNotAtRevision` on such a key is left to the caller.

- [ ] **Step 1: Write the failing tests** in `ConcurrencySuite`, using its `commitRacing` with `afterPlan` running
  `LabelDeletion.deleteIfEmpty` on the label (state read just before):
  - `"a commit racing the deletion of its label's tree retries into a new tree"`: vertex a with label "temp" added and
    removed; a transaction adds vertex b with label "temp"; the race deletes "temp" (`Deleted`); the commit succeeds
    with `attempts.get` 2; walking "temp" yields `Set(id("b"))`; the label key's host differs from the deleted one.
  - `"a commit racing the deletion of its edge label's tree retries into a new tree"`: the same with an edge label
    "temp" between kept vertices, walked with `foreachEdgeWithLabel`.
  - `"a commit whose label tree was deleted after staging fails its label key requirement"`: as the first, but the
    deletion runs in `beforeCommit` (pass a `CommitAttempt` with `beforeCommit` instead of `afterPlan`); the commit
    still ends with b walkable under "temp" after its retry.

- [ ] **Step 2: Run to verify they fail**

  Run: `sbt 'testOnly *ConcurrencySuite -- -z "label"'`
  Expected: the new tests fail (an `InvalidObject` from the deleted host, or b missing from the walk).

- [ ] **Step 3: Carry the label key's revision to staging**: `labelHostRead` reads the key's `ValueState`;
  `AttemptPlanner.labelHosts` uses it; `AttemptPlan`'s two maps hold `Option[LabelHost]`.

- [ ] **Step 4: Stage the guard in `IndexStaging.stageLabels`**: for each label with `Some(LabelHost)`, the label
  tree batch as now, recovering `InvalidObject` with `provesDeletion` as `Collided("a label tree was deleted after it
  was read")`; the label index batch now also runs when any label had a host, with
  `requireAtRevision = existing hosts' (labelKey, revision)`, and its recovery maps `KeyNotAtRevision` to
  `Collided("a label tree was deleted after it was read")`. Extend `ReadValidation.stageBatch` with the parameter,
  appending to its `requireAtRevision` list and its byte count.

- [ ] **Step 5: `CleanupBatch.labelEntry`**: recover `InvalidObject` with `provesDeletion` from reading the label tree
  as `None` (the entry is gone with its tree).

- [ ] **Step 6: Run the tests**

  Run: `sbt 'testOnly *ConcurrencySuite *DurableRemovalSuite *VertexCleanupSuite *CleanupBatchSuite'`
  Expected: all pass.

- [ ] **Step 7: Commit**

  Message "Commits require their label's index key; a deleted label tree is a collision".

### Task 3: The label sweep

**Files:**
- Create: `src/main/scala/io/github/aspen_ddp/amoebagraph/impl/tombstones/LabelSweep.scala`
- Create: `src/main/scala/io/github/aspen_ddp/amoebagraph/impl/tombstones/ResumableWalk.scala`
- Modify: `src/main/scala/io/github/aspen_ddp/amoebagraph/impl/tombstones/TombstoneSweep.scala` (its walk moves to
  `ResumableWalk`)
- Modify: `src/main/scala/io/github/aspen_ddp/amoebagraph/SweepReport.scala`
- Modify: `src/main/scala/io/github/aspen_ddp/amoebagraph/GraphDatabase.scala` (`sweepTombstones` and its scaladoc)
- Modify: `src/main/scala/io/github/aspen_ddp/amoebagraph/impl/tombstones/CleanupService.scala` (`sweepNow`)
- Modify: `src/main/scala/io/github/aspen_ddp/amoebagraph/cmdline/Main.scala` (`sweep_tombstones` output and command
  description "Deletes index tombstones older than --min-age, and empty label trees")
- Modify: `docs/Design.md`, `Backlog.txt`
- Test: `src/test/scala/io/github/aspen_ddp/amoebagraph/LabelSweepSuite.scala`,
  `src/test/scala/io/github/aspen_ddp/amoebagraph/TombstoneSweepSuite.scala`

**Interfaces:**
- Consumes: `LabelDeletion.deleteIfEmpty`, `LabelDeletion.Outcome` (Task 1).
- Produces:
  - `SweepReport` gains `labels: Long = 0, labelsDeleted: Long = 0, labelsSkipped: Long = 0` (label keys read, label
    trees deleted, empty trees left: raced or too large); `+` sums them; `Empty` stays all zeros.
  - `ResumableWalk.run(tree: () => Future[TieredKeyValueList])(visit: (Key, ValueState) => Future[Unit]): Future[Unit]`:
    `TreeSweep.walk`'s logic (resume after the last key visited when a node is proven deleted, first callback
    failure ends and fails the walk), shared by both sweeps.
  - `LabelSweep.run(db: GraphDatabase, batchPause: FiniteDuration): Future[SweepReport]`: walks the vertex label index,
    then the edge label index, calling `deleteIfEmpty` per label, sequentially, pausing `batchPause` after each call
    that attempted a transaction (`Deleted` or `Raced`). A failed walk fails the sweep, logged at warn like
    `TombstoneSweep.run`; a `deleteIfEmpty` failure other than the outcomes is logged (rate-limited, as
    `TreeSweep.flush`) and counted skipped.

- [ ] **Step 1: Write the failing tests** in `LabelSweepSuite`:
  - `"an emptied vertex label is deleted by the sweep"`: labels "person" (vertex a kept) and "temp" (vertex b removed);
    `db.sweepTombstones(batchPause = Duration.Zero)` reports `labels = 2, labelsDeleted = 1, labelsSkipped = 0`; the
    vertex label index holds only "person".
  - `"an emptied edge label is deleted by the sweep"`: the same for edge labels "knows" (kept) and "temp" (removed).
  - `"two sweeps at once each finish, and the empty label is deleted once"`: twenty emptied labels; two
    `sweepTombstones` zipped both succeed; their `labelsDeleted` sum to 20; the label index is empty of them.
  - `"the cleanup service's sweep deletes empty labels"`: `startTombstoneCleanup` then `sweepNow()` reports
    `labelsDeleted = 1` (follow `TombstoneCleanupSuite:172`).
- [ ] **Step 2: Update `TombstoneSweepSuite`'s whole-report expectations** (lines 80, 91-92, 240): `removedFive`
  empties "knows", so its sweeps report `labels = 2` and the first sweep `labelsDeleted = 1` (later ones 0, with
  `labels = 1`); `"an empty database"` reports zeros.
- [ ] **Step 3: Run to verify they fail**

  Run: `sbt 'testOnly *LabelSweepSuite *TombstoneSweepSuite'`
  Expected: compilation fails: no `labels` in `SweepReport`.
- [ ] **Step 4: Implement** `ResumableWalk` (moving `TreeSweep.walk`/`visit` there), `LabelSweep`, the `SweepReport`
  fields, and run `LabelSweep.run` after `TombstoneSweep.run` in `GraphDatabase.sweepTombstones` and
  `CleanupService.sweepNow`, summing the reports. `sweep_tombstones` prints `Labels:`, `Labels deleted:`,
  `Labels skipped:` after `Skipped:`.
- [ ] **Step 5: Run the tests**

  Run: `sbt test`
  Expected: all pass.
- [ ] **Step 6: Documentation**: in `docs/Design.md`, "Indexes" says an empty label tree is deleted by the sweep with
  its host and index entry, and that commits writing into a label tree require the label key at its revision;
  "Deleting tombstones" describes the label pass (one transaction per label, what it requires, a race skipped);
  "Open work" drops "empty label trees" (and "stale label entries after id reuse", which the Backlog no longer lists).
  Remove the "Cleaning up empty label trees" item from `Backlog.txt`. In the spec, record which way the tier-0
  deletion went (same transaction or a second one).
- [ ] **Step 7: Commit**

  Message "Sweep deletes empty label trees; Design and Backlog".
