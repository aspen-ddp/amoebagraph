# Tombstone Cleanup Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Delete index tombstones once no transaction can still rely on them, through a per-process recent-tombstone
queue and a slow periodic sweep, after bounding commit retries in time.

**Architecture:** `CommitLoop` gains a 2-minute deadline after an unknown outcome, which fixes the floor every deletion
waits for. A new package `impl/tombstones` holds the deletion rule and batch (`TombstoneDeletion`), the sweep
(`TombstoneSweep`), the bounded queue (`RecentTombstones`) and the service behind the public `TombstoneCleanup` handle,
started by `GraphDatabase.startTombstoneCleanup`. Commits report the keys they tombstoned to the running service.

**Tech Stack:** Scala 3, sbt, Aspen (TKVL, `BackgroundTaskManager`, `HLCTimestamp`), scribe, scopt, ScalaTest via
Aspen's `IntegrationTestSuite`.

**Spec:** `docs/superpowers/specs/2026-12-09-tombstone-cleanup-design.md`

## Global Constraints

- Every Aspen transaction updates each object at most once, contains a pin, and stores the pointer of every object it
  allocates. A delete through `prepareUpdates(..., deletesAtRevision = ...)` is the pin of a deletion transaction.
- No code under a package `io.github.aspen_ddp.aspen`; `AspenBoundarySuite` must keep passing.
- Scala 3 quiet syntax; indented if/then/else; crash-only (no shutdown step relied on).
- `CommitLoop.UnknownOutcomeDeadline` = 2 minutes, a constant, not a setting.
- Floor = `UnknownOutcomeDeadline` + transaction horizon + `TransactionHorizon.MaxStartLead` (2 min 22 s with
  `TransactionHorizon.Horizon`). No age setting or `--min-age` below it is accepted.
- Settings defaults: `queueDelay` 3 min, `queueCapacity` 100 000, `sweepInterval` 24 h (each delay drawn from
  `[0.5, 1.5] x sweepInterval`, first sweep too), `sweepMinAge` 1 h, `batchSize` 100, `batchPause` 1 s,
  `transactionHorizon` `TransactionHorizon.Horizon`.
- A tombstone is deleted only when: its `ValueState.timestamp.wallTime` is at least the required age before `now()`; its
  token is not the token of any removal register entry; and the delete requires the key at the revision read.
- A commit that removed any vertex durably offers nothing to the queue. Offering never fails or delays a commit.
- A failed deletion batch is dropped, never split or retried. Log races/key changes at debug, other failures at warn
  through `LogRateLimit`, as `VertexCleanupTask` does.
- The service is off unless `startTombstoneCleanup` is called; with it off, commits queue nothing.
- Time in the deadline, the queue and the sweep comes from an injected `now: () => Long` (millis), defaulting to
  `System.currentTimeMillis`. Tests advance it (real time plus an offset) instead of lowering the floor.

## Review Focus

- A tombstone whose timestamp is ahead of the local clock (skew): its age is negative, so it is kept. Pinned in Task 2.
- An empty database, or an index holding no tombstones: a sweep completes with a report of zeros where nothing was met.
  Pinned in Task 3.
- `stop()` then further commits: nothing is queued and no timer fires a deletion after it. Pinned in Task 4.
- A commit that only read, or only set properties: offers nothing. Pinned in Task 4.
- A sweep deleting keys of a tree it is walking, emptying nodes that are then joined: the walk continues from the last
  key seen rather than failing. Pinned in Task 3.

---

### Task 1: A time limit on commit retries after an unknown outcome

**Files:**
- Modify: `src/main/scala/io/github/aspen_ddp/amoebagraph/impl/commit/CommitLoop.scala`
- Modify: `src/main/scala/io/github/aspen_ddp/amoebagraph/GraphTransaction.scala` (the `commit` scaladoc)
- Test: `src/test/scala/io/github/aspen_ddp/amoebagraph/impl/commit/CommitLoopSuite.scala`

**Interfaces:**
- Produces: `CommitLoop.UnknownOutcomeDeadline: FiniteDuration` (2 minutes);
  `CommitLoop.run(maxAttempts: Int, backoff: Int => FiniteDuration, attempt: Boolean => Future[AttemptOutcome],
  deadline: FiniteDuration = UnknownOutcomeDeadline, now: () => Long = () => System.currentTimeMillis())
  (using ExecutionContext): Future[Unit]`. Existing callers compile unchanged.

- [ ] **Step 1: Write the failing tests** in `CommitLoopSuite`, using its scripted attempts and a clock the script
  advances:
  - `"stops retrying past the deadline after an unknown outcome"`: outcomes Unknown, Collision, Collision, ... with the
    clock advanced 61 s per attempt, `maxAttempts` 10: fails `CommitOutcomeUnknown`, and exactly 3 attempts ran (the
    first unknown attempt started at t0; attempts 2 and 3 start before t0 + 120 s; a 4th would start at t0 + 183 s).
  - `"collisions alone have no deadline"`: Collision x 4 then Committed, clock advanced 10 min per attempt: succeeds
    after 5 attempts.
  - `"the deadline counts from the first unknown attempt's start"`: Collision x 2 (clock +10 min each), then Unknown,
    then Committed with +30 s: succeeds.
- [ ] **Step 2: Run** `sbt 'testOnly *CommitLoopSuite'`. Expected: the new tests fail to compile (no `deadline`/`now`).
- [ ] **Step 3: Implement.** Record `now()` before each attempt starts; when an attempt ends `Unknown` and no earlier
  one did, keep its start as t0. Before starting any further attempt (after the backoff), if t0 is set and
  `now() - t0 >= deadline`, fail `CommitOutcomeUnknown("no attempt settled an unknown outcome within <deadline>")`.
  Update `run`'s scaladoc and `GraphTransaction.commit`'s `CommitOutcomeUnknown` bullet to state the 2-minute limit.
- [ ] **Step 4: Run** `sbt 'testOnly *CommitLoopSuite *ConcurrencySuite'`. Expected: PASS.
- [ ] **Step 5: Commit** `git commit -m "Stop commit retries 2 minutes after an unknown outcome"`

### Task 2: The deletion rule and one deletion batch

**Files:**
- Create: `src/main/scala/io/github/aspen_ddp/amoebagraph/TombstoneCleanupSettings.scala`
- Create: `src/main/scala/io/github/aspen_ddp/amoebagraph/impl/tombstones/TombstoneDeletion.scala`
- Test: `src/test/scala/io/github/aspen_ddp/amoebagraph/TombstoneCleanupSettingsSuite.scala`
- Test: `src/test/scala/io/github/aspen_ddp/amoebagraph/impl/tombstones/TombstoneDeletionSuite.scala`

**Interfaces:**
- Consumes: `CommitLoop.UnknownOutcomeDeadline` (Task 1).
- Produces:
  - `final case class TombstoneCleanupSettings(queueDelay, queueCapacity: Int, sweepInterval, sweepMinAge,
    batchSize: Int, batchPause, transactionHorizon)` (durations `FiniteDuration`, defaults as in Global Constraints);
    its constructor throws `IllegalArgumentException` when `queueDelay` or `sweepMinAge` is below
    `floor`, or `queueCapacity`/`batchSize` < 1, or `sweepInterval`/`batchPause` is negative.
    `def floor: FiniteDuration` on the instance.
  - `object TombstoneCleanupSettings: def floor(horizon: FiniteDuration): FiniteDuration`.
  - `object TombstoneDeletion`:
    - `def deletable(state: ValueState, nowMillis: Long, minAge: FiniteDuration, registered: Set[UUID]):
      Option[UUID]`: the tombstone's token when the entry is `IndexEntry.Removed(token)`, `token` is not in
      `registered`, and `nowMillis - state.timestamp.wallTime >= minAge.toMillis`; None otherwise (live entries too).
    - `def deleteBatch(db: GraphDatabase, kind: IndexKind, keys: Vector[(Key, ObjectRevision)]): Future[Boolean]`:
      one Aspen transaction deleting `keys` from `kind`'s tree with `deletesAtRevision`; true if it committed, false
      if it aborted or its outcome was unknown (a key not at its revision included). Other failures fail the future.
      An empty `keys` is true without a transaction.
    - `def registeredTokens(db: GraphDatabase): Future[Set[UUID]]`: the tokens of the removal register's entries.

- [ ] **Step 1: Write the failing tests.**
  - Settings: defaults equal the Global Constraints values; `floor` is `2.minutes + 22.seconds` by default;
    `sweepMinAge = 2.minutes` and `queueDelay = 2.minutes` each throw; `transactionHorizon = 60.seconds` raises
    `floor` to `3.minutes + 2.seconds`.
  - `deletable`: a tombstone older than `minAge` gives its token; younger gives None; a timestamp 5 s ahead of
    `nowMillis` gives None; a registered token gives None; a `Live` entry gives None.
  - `deleteBatch` (in a `GraphTestSuite`): remove a vertex, read its key's `ValueState` from the vertex index, delete
    at that revision: true, and the key is gone; a vertex created again over the tombstone after the read: false, and
    the new live entry survives; after deletion, `newTransaction().addVertex` of the same id commits.
- [ ] **Step 2: Run** `sbt 'testOnly *TombstoneCleanupSettingsSuite *TombstoneDeletionSuite'`. Expected: fail to compile.
- [ ] **Step 3: Implement** both files. `deleteBatch` builds its transaction as other single-purpose transactions do
  (`client.newTransaction()`, stage, `commit()`), recovering `TransactionAborted`, `KeyNotAtRevision` and
  `TransactionOutcomeUnknown` to false.
- [ ] **Step 4: Run** the two suites. Expected: PASS.
- [ ] **Step 5: Commit** `git commit -m "Add the tombstone deletion rule and its batches"`

### Task 3: The sweep

**Files:**
- Create: `src/main/scala/io/github/aspen_ddp/amoebagraph/impl/tombstones/TombstoneSweep.scala`
- Create: `src/main/scala/io/github/aspen_ddp/amoebagraph/SweepReport.scala`
- Modify: `src/main/scala/io/github/aspen_ddp/amoebagraph/GraphDatabase.scala`
- Test: `src/test/scala/io/github/aspen_ddp/amoebagraph/TombstoneSweepSuite.scala`

**Interfaces:**
- Consumes: `TombstoneDeletion.*`, `TombstoneCleanupSettings.floor` (Task 2).
- Produces:
  - `final case class SweepReport(examined: Long, tombstones: Long, deleted: Long, skipped: Long)` with
    `def +(other: SweepReport): SweepReport`. `skipped` = tombstones met and not deleted.
  - `object TombstoneSweep: def run(db: GraphDatabase, minAge: FiniteDuration, batchSize: Int,
    batchPause: FiniteDuration, now: () => Long): Future[SweepReport]`.
  - `GraphDatabase.sweepTombstones(minAge: FiniteDuration = 1.hour, batchSize: Int = 100,
    batchPause: FiniteDuration = 1.second, now: () => Long = () => System.currentTimeMillis()):
    Future[SweepReport]`: fails `IllegalArgumentException` for `minAge` below the default horizon's floor.

- [ ] **Step 1: Write the failing tests** (clock = real time + offset; `batchPause = Duration.Zero` in tests):
  - `"an empty database sweeps to a report of zeros"` except `examined`, which counts the keys read.
  - `"young tombstones are kept, old ones deleted"`: remove 3 vertices and 2 edges; sweep with offset 0 and
    `minAge = 1.hour`: `deleted == 0`, `skipped == 5`; with offset 2 h: `deleted == 5`, and the vertex and edge
    indexes hold no tombstones.
  - `"ids swept can be created again"`: after the sweep above, `addVertex`/`addEdge` of the removed ids commit.
  - `"a durable removal's tombstones wait for its register entry"`: hold a durable removal in progress with the
    helpers of `DurableRemovalSuite`/`RemovalTestSupport`; sweep at offset 2 h: its vertex's tombstone and any edge
    tombstones holding its token remain; let the task finish; sweep again: they are gone.
  - `"racing sweeps delete each tombstone once"`: 250 removed vertices (`batchSize` 100), two sweeps at offset 2 h
    started together: both succeed, the sum of their `deleted` is 250, the index holds no tombstones.
  - `"a sweep survives the nodes it empties being joined"`: with a small `indexNodeSize` from `DatabaseConfig`, so
    the vertex index spans several nodes, remove every vertex and sweep at offset 2 h: succeeds, all deleted.
  - `"reads and walks are unchanged by a sweep"`: `getVertex`, `getEdge`, `foreachVertex`, `foreachEdge` give the
    same results before and after.
  - `"minAge below the floor is refused"`.
- [ ] **Step 2: Run** `sbt 'testOnly *TombstoneSweepSuite'`. Expected: fail to compile.
- [ ] **Step 3: Implement.** Read `registeredTokens` once at the start. Walk the vertex index, then the edge index, with
  `TieredKeyValueList.foreach`, counting every key in `examined`; gather `deletable` keys with their revisions; at
  `batchSize` call `deleteBatch`, add to `deleted` on true and to `skipped` on false, then wait `batchPause`
  (`CommitLoop.delay`). Flush the last partial batch per tree. If the walk fails with `InvalidObject` whose
  `provesDeletion` holds, continue with `foreachFrom` the key after the last one visited. Any other failure fails the
  sweep.
- [ ] **Step 4: Run** `sbt 'testOnly *TombstoneSweepSuite *WalkSuite'`. Expected: PASS.
- [ ] **Step 5: Commit** `git commit -m "Sweep index tombstones past their age"`

### Task 4: The recent-tombstone queue and the cleanup service

**Files:**
- Create: `src/main/scala/io/github/aspen_ddp/amoebagraph/impl/tombstones/RecentTombstones.scala`
- Create: `src/main/scala/io/github/aspen_ddp/amoebagraph/impl/tombstones/CleanupService.scala`
- Create: `src/main/scala/io/github/aspen_ddp/amoebagraph/TombstoneCleanup.scala`
- Modify: `src/main/scala/io/github/aspen_ddp/amoebagraph/impl/commit/CommitAttempt.scala` (report what it tombstoned)
- Modify: `src/main/scala/io/github/aspen_ddp/amoebagraph/GraphTransaction.scala` (offer on success)
- Modify: `src/main/scala/io/github/aspen_ddp/amoebagraph/GraphDatabase.scala`
- Test: `src/test/scala/io/github/aspen_ddp/amoebagraph/impl/tombstones/RecentTombstonesSuite.scala`
- Test: `src/test/scala/io/github/aspen_ddp/amoebagraph/TombstoneCleanupSuite.scala`

**Interfaces:**
- Consumes: Tasks 2 and 3.
- Produces:
  - `final case class QueuedTombstone(kind: IndexKind, id: GraphId, token: UUID, committedAt: Long)`.
  - `class RecentTombstones(capacity: Int)`: `offer(entries: Seq[QueuedTombstone]): Int` (how many were taken; the rest
    dropped, oldest kept), `takeDue(olderThanMillis: Long): Vector[QueuedTombstone]` (removes and returns the head
    entries whose `committedAt <= olderThanMillis`), `dropped: Long`, `size: Int`. Thread-safe.
  - `CommitAttempt`: after staging, `def tombstoned: Vector[(IndexKind, GraphId)]` (the ids written as
    `IndexEntry.Removed(token)`; empty for an attempt that staged nothing) and `def removedDurably: Boolean`.
  - `GraphTransaction.commit`: keeps the union of every attempt's `tombstoned` and whether any attempt
    `removedDurably`; when the loop succeeds and none did, calls `db.offerTombstones(token, keys)`, ignoring any
    failure of it.
  - `GraphDatabase`: `private[amoebagraph] def offerTombstones(token: UUID, keys: Vector[(IndexKind, GraphId)]): Unit`
    (no-op unless the service runs); `def startTombstoneCleanup(settings: TombstoneCleanupSettings =
    TombstoneCleanupSettings(), now: () => Long = () => System.currentTimeMillis()): TombstoneCleanup` (throws
    `IllegalStateException` if one is running on this instance).
  - `trait TombstoneCleanup: def stop(): Unit; def sweepNow(): Future[SweepReport]; def queued: Int;
    def dropped: Long`. After `stop()`, `startTombstoneCleanup` may be called again.
  - `CleanupService` (impl): drains the queue every `queueDelay / 2` with
    `client.backgroundTaskManager.schedulePeriodic`; each drain takes entries due (`now() - queueDelay`), groups them by
    kind into batches of `batchSize`, reads each key, keeps those `deletable` with `minAge = settings.floor` and the
    queued token (registered tokens are not read: queued commits removed nothing durably), and `deleteBatch`es them,
    pausing `batchPause` between batches. Sweeps are scheduled one at a time with `backgroundTaskManager.schedule`,
    each delay drawn uniformly from `[0.5, 1.5] x sweepInterval`, the next scheduled when one ends; they use
    `settings.sweepMinAge`. Overflow logs at most once a minute.

- [ ] **Step 1: Write the failing tests.**
  - `RecentTombstonesSuite`: capacity 3, offer 5 → returns 3, `dropped == 2`; `takeDue` returns only entries at or
    before the cut-off, in offer order, and removes them.
  - `TombstoneCleanupSuite` (clock = real time + an offset the test moves; settings with `batchPause` zero):
    - `"removals are deleted after the queue delay without a sweep"`: start the service, remove 2 vertices and an edge,
      `queued == 3`; move the clock +4 min and wait for the next drain (poll up to a few seconds): the indexes hold no
      tombstones, `queued == 0`.
    - `"nothing is queued while the service is off"`: removals with no service, then start it: `queued == 0`.
    - `"a durable removal's commit queues nothing"`.
    - `"a commit that only reads or sets properties queues nothing"`.
    - `"a full queue drops, and a sweep deletes what was dropped"`: `queueCapacity` 2, remove 4 vertices: `queued == 2`,
      `dropped == 2`; `sweepNow()` at offset 2 h deletes the rest.
    - `"a second start is refused; stop allows a new start"`.
    - `"after stop nothing more is deleted"`: remove a vertex, `stop()`, move the clock +4 min, wait: the tombstone
      remains.
    - `"an add whose outcome was unknown does not come back after removal and cleanup"`: following the pattern of
      `ConcurrencySuite`'s unknown-outcome tests (`CommitLoop.run` with a scripted first attempt), commit an add whose
      first attempt reports Unknown, remove the vertex in another transaction, run the queue's deletion at +4 min, then
      let the first transaction retry: it fails `CommitOutcomeUnknown` or recognises its commit, and `getVertex` is None.
- [ ] **Step 2: Run** `sbt 'testOnly *RecentTombstonesSuite *TombstoneCleanupSuite'`. Expected: fail to compile.
- [ ] **Step 3: Implement** the files listed. `GraphDatabase` holds the running service in an `AtomicReference`.
- [ ] **Step 4: Run** `sbt test`. Expected: every suite passes.
- [ ] **Step 5: Commit** `git commit -m "Delete a process's own tombstones after the floor, and sweep periodically"`

### Task 5: The command and the documents

**Files:**
- Modify: `src/main/scala/io/github/aspen_ddp/amoebagraph/cmdline/Main.scala`, `AmoebagraphArgs.scala`
- Modify: `src/main/scala/io/github/aspen_ddp/amoebagraph/impl/commit/CommitAttempt.scala` (the replay note)
- Modify: `docs/Design.md`, `README.md`, `CLAUDE.md`, `Backlog.txt`
- Test: `src/test/scala/io/github/aspen_ddp/amoebagraph/cmdline/MainSuite.scala`

**Interfaces:**
- Consumes: `GraphDatabase.sweepTombstones` (Task 3), `GraphDatabase.load`.

- [ ] **Step 1: Write the failing tests** in `MainSuite`, following its existing parsing tests:
  `sweep-tombstones g` parses with `minAge` 1 h; `--min-age 2h` parses to 2 h; `--min-age 30s` is rejected with a
  message naming the floor (2 min 22 s).
- [ ] **Step 2: Run** `sbt 'testOnly *MainSuite'`. Expected: fail.
- [ ] **Step 3: Implement** `Command("sweep-tombstones", "Deletes index tombstones older than --min-age", ...)`:
  argument `<name>`, option `--min-age <duration>` (`scala.concurrent.duration.Duration` syntax, e.g. `90m`, `2h`),
  stored as `minAge: FiniteDuration = 1.hour` in `AmoebagraphArgs`. It loads the database, runs `sweepTombstones`,
  and prints the four `SweepReport` counts, one per line.
- [ ] **Step 4: Update the documents.**
  - `CommitAttempt` replay note: tombstones are deleted only past the floor (`TombstoneCleanupSettings.floor`); point
    to `impl/tombstones` instead of Backlog.txt.
  - `docs/Design.md`: the commit retry deadline; tombstone deletion (the rule, the queue, the sweep, the defaults); the
    operational note that frontends start `startTombstoneCleanup`; reword the "id churn and tombstones" unsuitable
    case to what remains (tombstones live at least an hour unless the writer's queue deletes them, one per removed id
    until then).
  - `README.md`: starting the service, `sweepTombstones`, and the `sweep-tombstones` command.
  - `CLAUDE.md`: an `impl/tombstones` row in the layout table.
  - `Backlog.txt`: remove "Sweeping index tombstones".
- [ ] **Step 5: Run** `sbt test`. Expected: every suite passes, no warnings.
- [ ] **Step 6: Commit** `git commit -m "Add the sweep-tombstones command; document tombstone cleanup"`
