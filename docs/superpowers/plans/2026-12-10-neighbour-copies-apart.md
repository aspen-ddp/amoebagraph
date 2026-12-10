# Neighbour Copies Apart Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A cleanup step that follows a raced step removes the neighbours' copies of V's edges in small transactions
of their own, each reading its neighbour afresh, then commits the batch with no neighbour object written, so a busy
hub's head no longer starves the cleanup.

**Architecture:** `CleanupBatch` gains `commitApart(p: Prepared)`: for each neighbour of `p.plan.removals`, one at a
time, a small transaction (fresh read, `stageNeighbour` with `unlink = false`, commit), then `commit` of `p` with
`removals` emptied. `run(apart)` picks `commit` or `commitApart`. `VertexCleanup.step` and `VertexCleanupTask.clean`
pass `apart = true` after a raced step; so does the test helper `RemovalTestSupport.cleanUp`.

**Tech Stack:** Scala 3, sbt, Aspen (in-memory test fixtures through `GraphTestSuite`).

**Spec:** `docs/superpowers/specs/2026-12-10-neighbour-copies-apart-design.md`

## Global Constraints

- Every Aspen transaction updates each object at most once, contains a pin, and stores the pointer of every object it
  allocates. A small transaction's pin is its write of a node or the neighbour vertex at its revision as read; it
  allocates nothing. A neighbour needing no write gets no transaction (an empty one would be unpinned).
- Small transactions never unlink a node they empty (`stageNeighbour(..., unlink = false)`); a list emptied whole still
  deletes its nodes and rewrites the vertex, as today.
- The main batch of a step apart is the plan already prepared, not a new `prepare`.
- Steps not following a race are unchanged.
- Quiet-mode Scala 3 syntax, indented if/then/else (CLAUDE.md). `docs/Design.md` updated in the same change.

## Review Focus

- **The copy moved forward between prepare and the small transaction** (a split of the node holding it): the fresh
  read must follow the list until it has found every copy it removes, or its end (Task 1, `readFresh` reads until all
  wanted ids are found, not the first).
- **The neighbour deleted, or already without the copies** (another runner cleared it, or it was removed inline):
  no transaction, no failure (Task 1, test 3).
- **A small transaction racing** (the node changed between its read and commit): it fails the step as a race
  (`TransactionAborted`/`Collided`), and the next step, apart again, finishes (Task 2, the `cleanUp` helper retries
  apart; the existing "two runners" test drives it).
- **A neighbour holding several of the batch's copies** (several edges V -> h in one batch, in different nodes of h's
  list): one small transaction removes them all, reading until it has found every one (Task 1, test 3 has two).
- **The main commit after clearing** still writes V and the entries at their revisions as read, so two runners of one
  cleanup never double-apply (existing "two runners" test).

---

### Task 1: `CleanupBatch.commitApart`

**Files:**
- Modify: `src/main/scala/io/github/aspen_ddp/amoebagraph/impl/removal/CleanupBatch.scala`
- Test: `src/test/scala/io/github/aspen_ddp/amoebagraph/impl/removal/CleanupBatchSuite.scala`

**Interfaces:**
- Produces:
  - `def run(apart: Boolean = false): Future[CleanupProgress]`: `prepare()` then `commit` or `commitApart`, with the
    existing `recoverWith` (`InvalidObject` proving deletion -> `Collided`).
  - `def commitApart(p: Prepared): Future[CleanupProgress]`: `clearNeighbours(p)` then `commit(p.withoutNeighbourWrites)`.
  - `Prepared.withoutNeighbourWrites: Prepared` = `copy(plan = plan.copy(removals = Map()))`. `stageNeighbour` with an
    empty `removes` stages nothing (embedded: `if removes.nonEmpty`; lists: `stageList` returns None), so no other
    change to staging is needed.
  - `private def clearNeighbours(p: Prepared): Future[Unit]`: for each `(id, removes)` of `p.plan.removals` whose
    `p.plan.neighbours(id)` is a `NeighbourRead.Read(rv, _)`, sequentially, `clearNeighbour(rv.pointer, removes)`.
  - `private def clearNeighbour(n: DataObjectPointer, removes: Map[Direction, Set[GraphId]]): Future[Unit]`:
    `readFresh(n, removes)`; on `Deleted`, or when the read holds none of the copies (`removed` finds none), nothing;
    otherwise a new transaction, `stageNeighbour(read, removes, unlink = false)`, commit. A `KeyNotAtRevision` cannot
    arise (no tree writes); failures propagate.
  - `private def readFresh(n: DataObjectPointer, removes: Map[Direction, Set[GraphId]]): Future[NeighbourRead]`: the
    vertex (`optional(reads.readVertex(n))`, None -> `Deleted`); for an overflowed vertex, for each direction in
    `removes`, `reads.listNodes(head, enough)` where `enough(ns)` holds when every id of that direction is among
    `ns`'s copies that are `toV`. (The existing `readNeighbour` stops at the first wanted copy; it is fine to
    generalise it and share it, builder's call.)

- [ ] **Step 1: Write the failing tests** in `CleanupBatchSuite`

Add a helper `headHub()`: like `hub()`, but adds `e` (v -> h) *after* the o -> h rounds, so `e`'s copy is in h's in
head. Assert that in the helper (`nodes.head.edges.map(_.edgeId) should contain(id("e"))`).

```scala
atest("a batch apart commits though an edge is added to the neighbour's head after it read it"):
  // headHub(); v, token, b as in the first test; p <- b.prepare()
  // _ <- commit(db)(_.addEdge(id("late"), "knows", id("o"), id("h")))   // rewrites h's in head, which holds e
  // progress <- b.commitApart(p)
  progress shouldBe CleanupProgress.Done
  ids should contain(id("late")); ids should not contain id("e")       // ids: h's in list edge ids
  entry shouldBe Some(IndexEntry.Removed(token))
  register.entries shouldBe empty

atest("a batch apart leaves a node it empties in the neighbour's list"):
  // setup of "a batch that unlinks the emptied node holding its copies...": before, at, vHead, p
  // progress <- b.commitApart(p) (no concurrent change)
  after.size shouldBe before.size
  after(at).edges shouldBe empty
  after.flatMap(_.edges).map(_.edgeId).toSet shouldBe (0 until 60).map(i => id(s"p-$i")).toSet
  // and reads of h are unaffected:
  RemovalTestSupport.edges(db, id("h"), Direction.In).map(_.map(_.id).toSet) == the same 60 ids

atest("a batch apart clears several copies in one neighbour, and writes nothing for a neighbour already cleared"):
  // v, h, x; e1 and e2 v -> h, e3 v -> x (embedded is enough); beginRemoval(v); b.prepare() = p
  // a first b.commitApart(p) succeeds; a second batch b2 = batch(db, v, token) prepared before the first committed
  // (p2) is committed apart afterwards: its clearNeighbours finds nothing to clear, its main commit races on V
  failure2 should (be(a[TransactionAborted]) or be(a[Collided]))
  // after the first commitApart: h holds neither e1 nor e2, x not e3; after cleanUp: register.entries shouldBe empty
```

- [ ] **Step 2: Run them to verify they fail**

Run: `sbt 'testOnly *CleanupBatchSuite -- -z "apart"'`
Expected: compilation failure, `commitApart` not a member of `CleanupBatch`.

- [ ] **Step 3: Implement the Interfaces above in `CleanupBatch.scala`**

Restate the class scaladoc's last paragraph to add: a step after a race runs apart (`commitApart`), whose small
transactions re-read each neighbour and write only the objects holding V's copies, without unlinking.

- [ ] **Step 4: Run the suite**

Run: `sbt 'testOnly *CleanupBatchSuite'`
Expected: all pass, including the existing ones.

- [ ] **Step 5: Commit**

```bash
git add src/main/scala/io/github/aspen_ddp/amoebagraph/impl/removal/CleanupBatch.scala \
        src/test/scala/io/github/aspen_ddp/amoebagraph/impl/removal/CleanupBatchSuite.scala
git commit -m "Cleanup batch apart: neighbour copies removed in small transactions of their own"
```

### Task 2: Steps apart after a race; docs

**Files:**
- Modify: `src/main/scala/io/github/aspen_ddp/amoebagraph/impl/removal/VertexCleanup.scala`
- Modify: `src/main/scala/io/github/aspen_ddp/amoebagraph/impl/removal/VertexCleanupTask.scala`
- Modify: `src/test/scala/io/github/aspen_ddp/amoebagraph/RemovalTestSupport.scala`
- Modify: `docs/Design.md`, `Backlog.txt`
- Test: `src/test/scala/io/github/aspen_ddp/amoebagraph/impl/removal/VertexCleanupTaskSuite.scala`,
  `src/test/scala/io/github/aspen_ddp/amoebagraph/VertexCleanupSuite.scala`

**Interfaces:**
- Consumes: `CleanupBatch.run(apart: Boolean)` (Task 1).
- Produces:
  - `VertexCleanup.step(db, vertex, token, maxTransactionBytes: Long, apart: Boolean = false)`, passing `apart` to
    `run`. The three-argument overload is unchanged (not apart).
  - `VertexCleanupTask.apartAfter(failure: Option[Throwable]): Boolean` = `failure.exists(isRace)`.
  - `VertexCleanupTask.clean(db, vertex, budget, failures, apart: Boolean)`: `Continuing` -> `apart = false`; a
    failure -> `apart = apartAfter(Some(e))`; `run` starts each vertex with `apart = false`. Its scaladoc and the
    class's mention the step apart.
  - `RemovalTestSupport.cleanUp`: the step after a raced step runs apart, the same rule, so every suite's cleanups
    take the path the task takes.

- [ ] **Step 1: Write the failing tests**

In `VertexCleanupTaskSuite`:

```scala
test("a step after a race runs apart; after a success or another failure it does not"):
  VertexCleanupTask.apartAfter(Some(Collided("raced"))) shouldBe true
  VertexCleanupTask.apartAfter(None) shouldBe false
  VertexCleanupTask.apartAfter(Some(IllegalStateException("bug"))) shouldBe false
```

In `VertexCleanupSuite`, beside "an overflowed neighbour", with the same setup:

```scala
atest("an overflowed neighbour, every step apart"):
  // loop VertexCleanup.step(db, v, token, maxTransactionBytes, apart = true) until Done
  // (retrying races as cleanUp does), then the suite's existing check of a completed cleanup
```

- [ ] **Step 2: Run them to verify they fail**

Run: `sbt 'testOnly *VertexCleanupTaskSuite *VertexCleanupSuite -- -z "apart"'`
Expected: compilation failure, `apartAfter` and the `apart` parameter missing.

- [ ] **Step 3: Implement the Interfaces above**

- [ ] **Step 4: Update the docs**

- `docs/Design.md`, "Removing a vertex": after "A batch that races halves its budget, down to one edge, and grows back
  after a success.", add that the step after a race runs apart: it removes each neighbour's copies in a small
  transaction of its own, re-reading the neighbour and writing only the objects holding them, without unlinking a node
  it empties, then commits the rest; a busy neighbour then delays the cleanup only as much as it delays its own
  writers. Narrow the unsuitable-workloads line on cleanup stalling to a node rewritten faster than one read and one
  commit.
- `Backlog.txt`: replace the top item with a short one, "Cleanup against a node rewritten faster than a read and a
  commit", noting the two alternatives from the spec (writers strip dangling copies from nodes they rewrite, reading
  the register, possibly cached since a stale register is safe for stripping; Aspen appends, after "Appending edges").

- [ ] **Step 5: Run the whole suite**

Run: `sbt test`
Expected: all pass.

- [ ] **Step 6: Commit**

```bash
git add -A src docs/Design.md Backlog.txt docs/superpowers/specs/2026-12-10-neighbour-copies-apart-design.md
git commit -m "Cleanup steps run apart after a race; Design and Backlog"
```
