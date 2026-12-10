# Cleanup Batches Without Neighbour Locks Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A durable removal's cleanup batch stops locking the neighbour objects and overflow nodes it reads and does
not write, so that concurrent edge changes elsewhere in a busy neighbour no longer abort it.

**Architecture:** `CleanupBatch` is split into a read stage (`prepare`) and a commit stage (`commit`), so a test can
change a neighbour between the two. `stageNeighbour`/`stageList` drop their `sharedLockRevision` calls. The byte
estimate `CleanupPlan.Plan.neighbourBytes` stops charging for those locks.

**Tech Stack:** Scala 3, sbt, Aspen (in-memory test fixtures through `GraphTestSuite`).

**Spec:** `docs/superpowers/specs/2026-12-10-cleanup-without-neighbour-locks-design.md`

## Global Constraints

- Every Aspen transaction updates each object at most once, contains a pin (V's write or delete in every batch), and
  stores the pointer of every object it allocates. The batch allocates nothing.
- V's own objects stay written or deleted at their revisions as read by every batch. This keeps two runners of one
  cleanup conflicting.
- Every neighbour object the batch changes stays written or deleted at its revision as read.
- Quiet-mode Scala 3 syntax, indented if/then/else (CLAUDE.md).
- `docs/Design.md` is updated in the same change as the behaviour (CLAUDE.md).

## Review Focus

- A change to the **node holding the copy** (on a hub, often its head) must still abort the batch, and a later step
  must finish the cleanup (Task 1, test 2).
- A batch that **unlinks** the emptied node holding the copy while a concurrent insert splits its predecessor: the
  predecessor's write at its revision must abort the batch. This is covered by the existing revision-checked write.
  The reviewer checks that `stageList` still writes the predecessor rather than leaving it unstaged.
- A neighbour read to its end **without** V's copy (a dangling case, from the token tests): it must now stage nothing
  at all for that neighbour. The existing `VertexCleanupSuite` dangling tests cover it and must stay green.
- **Two runners** of one cleanup still never double-apply. The existing "two runners" test covers it.
- The byte estimate stays an **upper bound**. A batch filled to the budget must not fail `TransactionTooLarge`. The
  existing "a cleanup over the budget takes several batches" test and the Task 2 test cover it.

---

### Task 1: A read/commit seam, and no locks on neighbour objects only read

**Files:**
- Modify: `src/main/scala/io/github/aspen_ddp/amoebagraph/impl/removal/CleanupBatch.scala` (`run`, `commit`,
  `stageNeighbour`, `stageList`, `lock`, the class scaladoc)
- Create: `src/test/scala/io/github/aspen_ddp/amoebagraph/impl/removal/CleanupBatchSuite.scala`
- Modify: `docs/Design.md` ("Removing a vertex" paragraph: "Batches lock every object they read, so two runners cannot
  double-apply"; the "Frequent removal of hub vertices" bullet: "may stall behind busy neighbours")
- Modify: `Backlog.txt` (the "Cleanup batches on busy neighbours" item)

**Interfaces:**
- Produces, in `CleanupBatch` (all `private[removal]`):
  - `final case class Prepared(place: Option[CleanupPlan.Place], plan: CleanupPlan.Plan, unlink: Boolean, done: Boolean, vOwned: OwnedObjects)`
    in `object CleanupBatch`
  - `def prepare(): Future[CleanupBatch.Prepared]` is today's `run` up to `take` (locate, copiesOf, ownedObjects, take).
  - `def commit(p: CleanupBatch.Prepared): Future[CleanupProgress]` is today's private `commit`, returning `Done` when
    `p.done`, else `Continuing`.
  - `def run(): Future[CleanupProgress] = prepare().flatMap(commit)`, with today's `recoverWith` (an `InvalidObject`
    that proves deletion becomes `Collided`) kept on the whole of it.
- The constructor stays `CleanupBatch(db, register, v, token, budget)`. The test builds one from
  `db.reads.removals()` and `db.reads.readVertex(vPointer)`, as `VertexCleanup.step` does.

- [ ] **Step 1: Add the seam (pure refactor)**

  Split `run` as in Interfaces. Rename the private staging method that is today `commit(place, plan, unlink, done,
  vOwned)` to `stageAndCommit` (or fold it into `commit(p)`). Behaviour is unchanged.

- [ ] **Step 2: Run the cleanup suites to check the refactor**

  Run: `sbt 'testOnly *VertexCleanupSuite *DurableRemovalSuite'`
  Expected: all pass.

- [ ] **Step 3: Write the failing tests in `CleanupBatchSuite`**

  Package `io.github.aspen_ddp.amoebagraph.impl.removal`, `extends GraphTestSuite`, with
  `testPoolMaxSliceSize = Some(8 * 1024)` and the same `smallLimits` as `VertexCleanupSuite`. Copy its small helpers
  that are needed (`id`, `commit`, `pointer`, `listed`/`inList`). Use `RemovalTestSupport.beginRemoval` and
  `cleanUp`. A local `batch(db, v, token)` builds a `CleanupBatch` with the full budget
  (`db.limits.config.maxTransactionBytes.toLong`).

  Setup shared by both tests (as in `VertexCleanupSuite` "an overflowed neighbour"): vertices `v`, `h`, `o`. Edge `e`
  goes from v to h. Edges o→h are added twenty a transaction until h's in list has at least three nodes. Then
  `beginRemoval(db, id("v"))`.

  Test 1: `atest("a batch commits though an edge is added to the neighbour's list after it read it")`
  - precondition: `inList(h).head.edges.map(_.edgeId)` does not contain `id("e")` (the copy is not in the head)
  - `p <- batch(...).prepare()`; then `commit(db)(_.addEdge(id("late"), "knows", id("o"), id("h")))`; then
    `progress <- batch.commit(p)` on the same batch instance
  - assert `progress shouldBe CleanupProgress.Done` (v holds one edge, so this one batch is the last)
  - assert `inList(h).flatMap(_.edges).map(_.edgeId)` contains `id("late")` and does not contain `id("e")`
  - assert `db.reads.indexEntry(IndexKind.Edge, id("e"))` is `Some(IndexEntry.Removed(token))`

  Test 2: `atest("a change to the node holding the copy, after the batch read it, aborts the batch")`
  - pick the node holding `e`'s copy in `inList(h)` and another edge id `f` in that same node (assert one exists)
  - `p <- batch.prepare()`; then `commit(db)(_.setEdgeProperty(f, "k", ByteString.copyFromUtf8("x")))` (this rewrites
    the copy of `f` in that node); then `batch.commit(p)` must fail: `recoverToExceptionIf[Throwable]` and assert it
    is a `TransactionAborted` or a `Collided`
  - then `cleanUp(db, vPointer, token)` and assert h's in list no longer holds `e` and the register is empty
    (`db.reads.removals()` entries empty)

- [ ] **Step 4: Run them to check that test 1 fails and test 2 passes**

  Run: `sbt 'testOnly *CleanupBatchSuite'`
  Expected: test 1 FAILS. The batch commit aborts on the lock of h's head node (or of h itself), with a
  `TransactionAborted` or similar. Test 2 passes.

- [ ] **Step 5: Drop the locks**

  In `stageNeighbour`, the `Embedded` case with `removes.isEmpty` and the `Overflow` case `(None, None)` stage
  nothing. In `stageList`, the `!removes` branch stages nothing, and `case None => lock(...)` for a node read and not
  written stages nothing. Delete `lock`. Update the scaladocs: `stageNeighbour` ("Whatever of it was read and is not
  written is locked") and `stageList` ("locks the nodes read and not written"). Restate the class scaladoc's last
  paragraph. V's objects and every neighbour object changed are written or deleted at their revisions as read, and
  index and label keys are changed at theirs. Neighbour objects only read are not guarded: copies move only forward
  in a list, a node's split or unlink rewrites an object the batch writes, and no copy pointing at a removed vertex is
  ever added (the spec's reasoning, in two or three lines).

- [ ] **Step 6: Run the tests to check that they pass**

  Run: `sbt 'testOnly *CleanupBatchSuite *VertexCleanupSuite *DurableRemovalSuite *RemovalSuite'`
  Expected: all pass.

- [ ] **Step 7: Update `docs/Design.md` and `Backlog.txt`**

  - Design.md, "Removing a vertex": replace "Batches lock every object they read, so two runners cannot double-apply"
    with this: every batch writes the vertex and each neighbour object it changes at their revisions as read, so two
    runners cannot double-apply. Parts of a neighbour it only reads are not locked, so edge changes elsewhere in a
    busy neighbour do not abort it.
  - Design.md, "Frequent removal of hub vertices": replace "may stall behind busy neighbours" with "may stall behind a
    neighbour whose node holding the edge's copy is changed constantly".
  - Backlog.txt: reduce the item to the remaining case. A batch still aborts when the neighbour's node holding the copy
    (often a hub's head node) changes between its read and its commit. Keep the note that this is a liveness risk only.
    Drop the two notes that this change settles.

- [ ] **Step 8: Commit**

  ```bash
  git add src/main/scala/io/github/aspen_ddp/amoebagraph/impl/removal/CleanupBatch.scala \
    src/test/scala/io/github/aspen_ddp/amoebagraph/impl/removal/CleanupBatchSuite.scala docs/Design.md Backlog.txt
  git commit -m "Cleanup batches no longer lock neighbour objects they only read"
  ```

### Task 2: The byte estimate stops counting locks

**Files:**
- Modify: `src/main/scala/io/github/aspen_ddp/amoebagraph/impl/removal/CleanupPlan.scala` (`Plan.neighbourBytes`
  and its scaladoc, the `Plan.bytes` scaladoc "and each one deleted or locked")
- Test: `src/test/scala/io/github/aspen_ddp/amoebagraph/impl/removal/CleanupBatchSuite.scala`

**Interfaces:**
- Consumes: the Task 1 suite's setup (hub `h` with `e`'s copy outside the head).
- `Plan.neighbourBytes(n: NeighbourRead, removes: Map[Direction, Set[GraphId]], vertex: DataObjectPointer): Bytes`.
  The signature is unchanged. The new rule:
  - `Deleted` costs zero.
  - The vertex counts `rv.state.data.size` only when it may be written. With embedded edges, that is when `removes`
    is non-empty. With lists, it is when some direction has a non-empty set and its nodes read end the list
    (`ns.last.node.next.isEmpty`), since only an emptied list rewrites the vertex. Count it for both `unlinking` and
    `keeping`.
  - A node holding a copy removed counts its size, as today. A node read and not touched counts 0 (today it counts
    `DeletionAllowance`).
  - The `unlinked` term (`DeletionAllowance` plus the predecessor's size, when unlinking) is unchanged.

- [ ] **Step 1: Write the failing test**

  `atest("a neighbour's estimate counts what the batch writes, nothing for what it only reads")`, using Task 1's
  setup without beginning the removal. Read h (`db.reads.readVertex`) and its in-list nodes as `ReadNode`s up to and
  including the node holding `e` (`db.reads.listNodes(head, ns => ns.exists(_.node.edges.exists(_.edgeId == id("e"))))`).
  Build `NeighbourRead.Read(rh, Map(Direction.In -> nodes))`, with `vp` as v's pointer. Then:
  - `Plan.neighbourBytes(read, Map(), vp) shouldBe Bytes.zero`
  - let `k = nodes.last.state.data.size.toLong` and
    `vertexPart = if nodes.last.node.next.isEmpty then rh.state.data.size.toLong else 0L`. Then
    `Plan.neighbourBytes(read, Map(Direction.In -> Set(id("e"))), vp).keeping shouldBe k + vertexPart`.

- [ ] **Step 2: Run it to check that it fails**

  Run: `sbt 'testOnly *CleanupBatchSuite -- -z "estimate"'`
  Expected: FAIL. Today's estimate adds the vertex's size and `DeletionAllowance` for each node before the copy.

- [ ] **Step 3: Implement the rule above in `Plan.neighbourBytes`**, and update its scaladoc and `Plan.bytes`'s.

- [ ] **Step 4: Run the tests to check that they pass**

  Run: `sbt 'testOnly *CleanupBatchSuite *VertexCleanupSuite *DurableRemovalSuite *TransactionBudgetSuite'`
  Expected: all pass. In particular, "a cleanup over the budget takes several batches" and "a removed vertex whose
  edges overflowed" still pass. If a step count there shifts because batches now hold more, recheck the assertion's
  intent before changing it.

- [ ] **Step 5: Run the full suite**

  Run: `sbt test`
  Expected: all pass.

- [ ] **Step 6: Commit**

  ```bash
  git add src/main/scala/io/github/aspen_ddp/amoebagraph/impl/removal/CleanupPlan.scala \
    src/test/scala/io/github/aspen_ddp/amoebagraph/impl/removal/CleanupBatchSuite.scala
  git commit -m "Cleanup estimate: nothing for neighbour objects only read"
  ```
