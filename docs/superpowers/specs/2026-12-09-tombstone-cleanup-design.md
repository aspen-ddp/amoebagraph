# Tombstone cleanup

Addresses the Backlog item "Sweeping index tombstones".

## Why

Removing a vertex or edge overwrites its entry in the vertex or edge index with a tombstone (`IndexEntry.Removed(token)`)
instead of deleting the key. The tombstone is what makes a create-only transaction safe to replay: its `DoesNotExist`
insert of the id finds the key held and aborts (`CommitAttempt`, the `replaySafe` note). Tombstones are never deleted
today, so the indexes grow by one entry per id ever removed. Each is small, so this is a slow leak rather than an
urgent one. The cleanup must be correspondingly gentle: it must never compete noticeably with the graph's own work.

AmoebaGraph will later get a frontend-facing server, as AmoebaFS has its NFS server. There may be several of them, and
they stay up for long periods. They are where the cleanup runs.

## Goals

- Delete tombstones once no transaction can still replay a create of their id.
- In a long-running process, delete the tombstones it wrote itself soon after the transaction horizon passes, without
  waiting for a sweep.
- A periodic, unhurried sweep of the vertex and edge indexes in each server that catches every other tombstone: those
  written by processes that crashed or did not run the cleanup, those written by durable removals' cleanup tasks on
  the hosts, and those a process dropped from its memory.
- A one-off sweep from the command line.

## Non-goals

- Coordination between servers. Each server sweeps on its own timer; with N servers the total work is about N sweeps
  per period. That was chosen over a shared "last swept" record (no new stored state, no write per sweep).
- Deleting tombstones from reads. Reads stay read-only; the in-memory queue is the lazy part.
- Durability of the in-memory queue. A crash loses it; the sweep picks up what it held.
- Label trees: their entries are deleted outright on removal and leave no tombstones. Empty label trees are a
  separate Backlog item.

## Anti-goals

- A cleanup that deletes a tombstone a replayed create, a commit's recognition (`Recognition`) or a running durable
  removal still relies on. Safety comes before any space saved.
- A cleanup whose memory use grows with a burst of removals. The queue is bounded and drops on overflow.
- A sweep heavy enough to be visible in commit latency or contention: small batches, paced, on a long interval.

## Constraints

- Aspen's invariants: every transaction updates each object at most once, contains a pin, and stores the pointer of
  every object it allocates. A delete of a key at its revision as read is a write to the node holding it; the builder
  confirms against Aspen's root `CLAUDE.md` that it counts as the pin (as overwriting a tombstone at its key's revision
  does in commits). A batch of deletes in one tree goes through one TKVL batch, which updates each node once.
- No code under `io.github.aspen_ddp.aspen`; anything missing from Aspen's public API becomes public there, followed by
  `sbt publishLocal` in `../aspen`.
- Crash-only: no shutdown step is relied on. A stop handle exists for tests and for an orderly process exit only.
- Scala 3 quiet syntax.

## Approaches considered

- **A. A cleanup service in the library, off by default (chosen).** The library owns the queue, the sweep, the safety
  rules and the scheduling; a frontend switches it on for a database it opens. Tests and the command line leave it
  off, so their behaviour is unchanged.
- **B. Building blocks only.** The library offers a sweep pass and a commit hook reporting the tombstones written;
  each frontend builds its own queue, cap and timers. Rejected: every server would re-implement the safety rules (the
  age, deleting at the revision read, sparing registered removals), the parts easiest to get wrong.
- **Sweeping as an Aspen system task on the hosts** was dropped: it does not fit the decision that frontends sweep.

## A time limit on commit retries after an unknown outcome

A deleted tombstone must not let a retry bring back a removed id. Suppose an attempt of transaction T1 adds V and its
outcome is unknown, and while T1 retries, another transaction removes V. T1's retry must meet the tombstone and fail
`CommitOutcomeUnknown` (see the revision rule below; the final review found the retry overwriting it instead). If the
tombstone were deleted first, the retry would insert V under `DoesNotExist` and re-create it. Retries are bounded only by `maxAttempts` today (at the default of 10,
about 4 minutes, since an unknown attempt can take Aspen's client give-up of 22 s), so the window has no fixed bound.

**Decision:** `CommitLoop` stops retrying once `CommitLoop.UnknownOutcomeDeadline` (2 minutes) has passed since the
start of the first attempt whose outcome was unknown. It then fails `CommitOutcomeUnknown`, whatever attempts remain.
No attempt's Aspen transaction is committed past the deadline, and so none is started past it, since Aspen takes a
transaction's start timestamp when it commits: no new attempt starts past the deadline, and an attempt whose reads and
staging carry it past the deadline aborts its transaction just before committing it (`CommitLoop.Deadline`, checked in
`CommitAttempt`). (`GraphDatabase.withRetries` does not retry `CommitOutcomeUnknown`, so it needs no change.) `GraphTransaction.commit`'s documentation states the
limit, and so does `docs/Design.md`.

Why this bounds the window: the removal R saw V, so R started after the attempt that created V started, which is no
earlier than the first unknown attempt's start t0. Every retry's Aspen transaction starts (commits) before t0 + 2 min,
and a transaction can commit only until its start plus the horizon (22 s with the lead). So once R's start is more than
2 min + 22 s in the past, no retry of T1 can still commit.

Within the deadline, a retry must not re-create V over R's tombstone either: the retry overwrites a tombstone at the
key's revision as read, and nothing in the tombstone shows that T1 created V. So the first attempt whose outcome was
unknown hands later attempts the revision it read of each added id's index key (None if absent). A later attempt that
finds the key a tombstone of another transaction at a different revision fails `CommitOutcomeUnknown` without writing;
at the same revision no attempt of T1 can have written the key (the attempts before the first unknown one collided,
so its read precedes any commit of T1's), and the add proceeds. A key absent then and absent now proceeds too: its
tombstone, had there been one, is not deleted before the floor. That is the floor every deletion waits for (rule 1 below).

The deadline is a library constant, not a setting, because the cleanup's floor is derived from it.

## When a tombstone may be deleted

A tombstone for id K, written by the transaction whose token is T, may be deleted when all of these hold:

1. **It is past the floor.** Its age, the key's `ValueState.timestamp` against the local clock, is at least
   `CommitLoop.UnknownOutcomeDeadline` + the horizon + `TransactionHorizon.MaxStartLead` (2 min 22 s with Aspen's
   default horizon). The deadline part covers commit retries (above); the horizon part covers replays, as follows. That timestamp is the
   *start* timestamp of the transaction that wrote the tombstone (or of a TKVL split or join that later moved the key,
   which only makes it look younger). Any create of K committed before the removal started, so it started earlier
   still, and once the removal's start is past the horizon no replay of that create can commit. The clock used is the
   wall clock; the HLC timestamp's physical part is compared with it. The horizon is a setting
   (`transactionHorizon`, defaulting to `TransactionHorizon.Horizon`): a deployment whose hosts run a longer horizon
   must raise it. *(Builder-check call: hosts take the horizon as a parameter, and the client cannot learn it.)*
2. **No running durable removal owns it.** T is not the token of any entry of the removal register. The rule is per
   token: a commit that removed some vertices durably and others inline gives all its tombstones T, and all of them
   wait. *(Builder-check call: the conservative reading, so the queue and the sweep agree.)* A durable removal's
   commit tombstones its vertex's entry, and its cleanup task tombstones its edges' entries batch by batch, all with T;
   they stay until the removal finishes and leaves the register.
3. **It is still the tombstone that was read.** The delete requires the key at its revision as read
   (`TieredKeyValueList.prepareUpdates(..., deletesAtRevision = ...)`; it is a write at a key revision, which counts
   as the transaction's pin). A key that changed since, a create over the tombstone included, makes the
   delete fail; the batch it was in is dropped (see Batches) and that key is left alone.

The two parts apply them with different margins:

- **The queue** deletes only tombstones its own process wrote, after a commit the process knows succeeded, so the
  only rule it waits on is the floor (rule 1). Its delay defaults to 3 minutes, a margin over the floor for clock
  skew between processes.
- **The sweep** deletes any tombstone older than a minimum age defaulting to 1 hour, far beyond the horizon. The margin
  covers clock skew between the writer and the sweeper, and a commit whose outcome was unknown: its retry looks for its
  own tombstone (`Recognition`), and the commit deadline ends those retries within about 2.5 minutes.

Settings may not set either age below the floor; the settings constructor refuses it.

## The service

### Public API (root package)

- `TombstoneCleanupSettings`: a case class with defaults:
  - `queueDelay` = 3 min: how long after its commit a queued tombstone is deleted
  - `transactionHorizon` = `TransactionHorizon.Horizon`: the hosts' horizon, part of the floor
  - `queueCapacity` = 100 000 entries: past it, new entries are dropped (an entry is an index kind, an id and a
    token, about 100 bytes, so the cap is around 10 MB)
  - `sweepInterval` = 24 h: the mean time between sweeps; each next sweep is scheduled at a random point within
    `[0.5, 1.5] x sweepInterval` after the last one ends, so servers started together drift apart. The first sweep is
    scheduled the same way after start, not immediately
  - `sweepMinAge` = 1 h
  - `batchSize` = 100 keys: at most this many deletes per transaction, all in one index tree
  - `batchPause` = 1 s: the pause between a sweep's batches, and between the queue's batches when it drains a backlog
- `GraphDatabase.startTombstoneCleanup(settings: TombstoneCleanupSettings = TombstoneCleanupSettings()):
  TombstoneCleanup`: starts the service for this `GraphDatabase` instance. Starting it twice on one instance is
  refused (`IllegalStateException`).
- `TombstoneCleanup`: the handle. `stop(): Unit` cancels the timers and drops the queue; `sweepNow(): Future[SweepReport]`
  runs a sweep immediately (for tests and the command line).
- `GraphDatabase.sweepTombstones(minAge: FiniteDuration = 1.hour, batchSize: Int = 100, batchPause: FiniteDuration
  = 1.second): Future[SweepReport]`: one sweep without starting the service, for the command line.
- `SweepReport(examined: Long, tombstones: Long, deleted: Long, skipped: Long)`: keys read, tombstones met, tombstones
  deleted, tombstones left (too young, registered, or changed under the delete).

### The recent-tombstone queue

- Fed by commits of this `GraphDatabase` instance, only while the service runs (no memory is used otherwise). After a
  commit succeeds, including one an attempt finds already committed through `Recognition`, every index key the commit
  made a tombstone of is offered: the entries of the vertices and edges removed inline. A commit that removed any
  vertex durably offers nothing (rule 2 holds all its tombstones until its removal finishes; the sweep gets them). The commit path reports these
  keys; it never waits on the queue, and offering never fails a commit.
- Each entry: index kind, id, the transaction's token, and the local time the commit finished. Entries are in commit
  order, so the queue's head is always the oldest.
- A background job runs every `queueDelay / 2` or so. It takes the entries at the head whose time is at least
  `queueDelay` ago, groups them by index kind into batches of `batchSize`, and for each batch: reads each key; keeps
  only keys whose entry is still `IndexEntry.Removed(token)` with that token, and whose `ValueState.timestamp` is past
  rule 1; deletes those at the revisions read. Entries whose key no longer holds the tombstone are dropped.
- Overflow: an offer to a full queue is dropped, counted, and logged at most once per minute (rate-limited, as the
  durable removal task's logging is).
- Failures: a batch that fails (a key changed, a node collision, a network error) is dropped from the queue, not
  retried; the sweep covers it. Logged at debug for a key change or collision, at warn otherwise, rate-limited.

### The sweep

- Walks the vertex index, then the edge index, node by node (as `IndexWalks` walks them, never the whole tree in
  memory). Reads the removal register once at the start of the sweep. A register entry added during the sweep is
  harmless: its tombstones are younger than `sweepMinAge` (an entry's tombstones are written by its commit and its
  task, the task's after the register entry exists, and a task's batch that wrote one more than an hour ago belongs to
  a register entry the sweep's start read).
- For each tombstone whose age is at least `sweepMinAge` and whose token is not in the register, adds the key and its
  revision as read to the current batch. A full batch is deleted in one transaction, then the sweep pauses
  `batchPause` before continuing.
- A batch that fails is dropped and the sweep goes on: another server or a create got there first. A failure to read
  the removal register or an index ends the sweep (logged at warn); the next one is scheduled as usual.
- The walk needs each key's `ValueState` (its timestamp and revision). Aspen's `TieredKeyValueList.foreach` already
  passes it to the callback.

### Batches

A batch is one Aspen transaction holding deletes from one index tree only, at most `batchSize` keys, through one
`prepareUpdates` call with `deletesAtRevision`. Any key not at its revision fails the whole transaction; the batch is
then dropped, not split and retried (the gentle choice: the sweep or a later sweep gets the rest). Deleting keys can
empty a node; the TKVL batch handles the join.

### Scheduling

Through the Aspen client's `BackgroundTaskManager.schedule`, with the random delay computed here
(`scheduleRandomlyWithinWindow` draws from `[0, window)`, not the `[0.5, 1.5] x interval` wanted). One sweep at a time
per service: the next is scheduled only when the last ends. The queue's job and the sweep may overlap; they never touch
a key in a way that matters (the second to delete a key fails at its revision and drops its batch).

## The command line

A `sweep-tombstones <database> [--min-age <duration>]` command runs `GraphDatabase.sweepTombstones` once and prints the
`SweepReport`. `--min-age` defaults to 1 h and is refused below the floor.

## Code layout

- New package `impl/tombstones`: `TombstoneDeletion` (one batch: read check and delete at revision, shared by both
  parts), `RecentTombstones` (the bounded queue and its job), `TombstoneSweep` (one sweep), and the service behind
  `TombstoneCleanup`.
- `CommitLoop`: the deadline.
- `CommitAttempt`/`CommitLoop` report the tombstoned keys of a successful commit to the running service, if any.
- `CommitAttempt`'s replay note: replace "Tombstones may go only past Aspen's transaction horizon: see Backlog.txt"
  with a pointer to this cleanup and the age rule.
- `cmdline`: the new command.

## Documentation to update in the same change

- `docs/Design.md`: tombstones are now deleted; the service, its defaults, and the operational note that frontends run
  it. Remove "id churn and tombstones" from the unsuitable workloads or reword it to the remaining cost.
- `README.md`: how to start the cleanup service, and the command.
- `CLAUDE.md`: the `impl/tombstones` row in the layout table.
- `Backlog.txt`: remove "Sweeping index tombstones".

## Tests

Run against the in-memory Aspen system (`GraphTestSuite`). Waiting out the floor in real time is too slow, so the service,
the sweep and `CommitLoop`'s deadline take a clock (`() => Long`, millis, defaulting to the wall clock); tests advance
it. The floor on settings still holds; tests move time instead of lowering it. The tests that matter:

- Commit: after an unknown outcome, no attempt's Aspen transaction commits past the deadline, even one that started
  before it, and the commit fails `CommitOutcomeUnknown` even with attempts left.
- A retry of an add whose outcome was unknown, after the id was removed, fails rather than re-creating it, with the
  cleanup running.
- A tombstone younger than the age is kept; an older one is deleted; a key re-created over a tombstone after it was
  read is kept (its batch fails, the new entry survives).
- A create-only transaction of a swept id succeeds with `DoesNotExist`; a replay of an old create still fails on a
  tombstone younger than the horizon.
- A durable removal in progress: its vertex's and edges' tombstones survive a sweep until its register entry is gone,
  then go.
- The queue: removals committed with the service on are deleted after `queueDelay` without a sweep; with the service
  off nothing is queued; a full queue drops offers and a later sweep deletes what was dropped.
- Two sweeps racing over the same tombstones leave every tombstone deleted exactly once and fail nothing.
- Walks, `getVertex`/`getEdge` and commits behave the same before and after a sweep.

## Left to the builder

- Whether the horizon setting is checked against anything at start (it cannot be learned from the hosts).
- How the commit path hands the tombstoned keys to the service (a callback field on `GraphDatabase` set by
  `startTombstoneCleanup`, or similar).
- Whether the sweep reads `ValueState`s through a new Aspen walk or re-reads tombstone keys (above).
- The exact log messages and rate limits, following `VertexCleanupTask`.
- Defaults above are the design's; changing one by a small factor needs no new decision.
