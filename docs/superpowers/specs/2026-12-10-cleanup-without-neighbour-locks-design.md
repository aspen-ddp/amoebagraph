# Cleanup batches without locks on neighbours

Backlog item: "Cleanup batches on busy neighbours".

## Intent

A durable removal's cleanup batch (`impl/removal/CleanupBatch`) reads each neighbour as far as the node holding its copy
of the edge, and locks, at their revisions as read, the neighbour objects and overflow nodes it reads and does not
write (`sharedLockRevision`). Any concurrent edge added to or removed from one of them aborts the batch. A neighbour hub
busy enough that no single-edge batch commits keeps V's cleanup, and its register entry, from ever finishing. This is
a liveness risk, not a safety one.

Goal: a batch conflicts with concurrent changes to a neighbour only where they touch what the batch writes.

Non-goals: a batch whose neighbour's node holding the copy is itself busy still aborts on every change to that node.
That is the remaining, smaller risk. The budget halving in `VertexCleanupTask.nextBudget` stays as it is.

## Why the locks are not needed

The batch writes (or deletes) at its revision as read every neighbour object it changes: the node holding the copy,
the predecessor of a node it unlinks, nodes read empty that it unlinks, and the neighbour vertex when a head changes or
the list empties. The locks only guarded objects the batch reads and leaves unchanged. The possible concurrent changes:

- **Copies moving.** Copies move only forward: a node rewritten past its size keeps its first copies and puts the rest
  in new nodes inserted right after it (`EdgeListPlanner`). A head-first walk that reaches the node later still finds
  the copy. A split of the node holding the copy rewrites that node, and the batch's write of it at its revision
  aborts. New heads pushed in front hold no copy of V's edges.
- **Nodes unlinked.** A concurrent unlink deletes the emptied node and rewrites its predecessor. If either is an object
  the batch writes, the revisions collide. A node deleted while the batch walks the list makes the read fail
  (`InvalidObject`, turned into `Collided`). The successor the batch links to when it unlinks a node is the `next` of a
  node it deletes at its revision, so it is consistent.
- **The neighbour vertex.** Its properties, its heads or a conversion of a direction to a list do not affect the nodes
  the batch writes. A neighbour deleted (inline, or by its own cleanup) has its nodes deleted too, which the batch's
  node writes catch. A list emptied deletes its nodes as well.
- **A copy not found.** A neighbour read to the end without V's copy stays without it: no transaction adds a copy whose
  other end is a vertex the register names. Nothing needs guarding.

V's own objects are still written or deleted at their revisions by every batch: the pin, and what makes two runners of
one cleanup conflict, do not change.

## Approaches

- **Drop the locks on everything of a neighbour the batch reads and does not write (chosen).** This is the smallest
  change and removes every abort that does not involve an object the batch writes.
- Drop only the node locks and keep the neighbour vertex lock. This leaves aborts on property writes and new heads of
  the neighbour, and guards nothing, per the above.
- Retry harder, or with smaller batches. This is already done (`nextBudget`), and it does not help a hub whose head
  changes faster than one batch commits.

## The change

- `CleanupBatch.stageNeighbour` and `stageList` stage nothing for a neighbour object or node that is read and not
  written. The `lock` helper goes.
- `CleanupPlan.Plan.neighbourBytes` counts nothing for a node read and not written, and counts the neighbour vertex
  only when it may be written: it holds embedded copies and loses one, or it has lists and a removal from one may empty
  it (a removal never unlinks a head, so only an emptied list rewrites the vertex). A neighbour that loses nothing
  costs nothing. Batches hold more edges for the same budget as a result. The estimate stays an upper bound: when in
  doubt (whether a list empties depends on `unlink` and on reading to its end), count the vertex.
- Scaladoc of `CleanupBatch` ("Every object read is written, deleted or locked at its revision as read") is restated:
  V's objects and every neighbour object changed are written at their revisions as read; neighbour objects only read
  are not guarded, with the reason.
- `docs/Design.md`: the cleanup section and the unsuitable workloads line ("may stall behind busy neighbours") narrow to
  a neighbour whose node holding the copy is busy. `Backlog.txt`: the item is removed, or reduced to that remaining
  case if worth keeping (builder's call; I'd keep a short entry).

## Testing

- Existing `VertexCleanupSuite` tests must keep passing (an overflowed neighbour, two runners, the dangling-copy cases).
- New test: V's copy in a node of a hub's list other than the head. The batch reads, then an edge is inserted into the
  hub's list (rewriting its head), then the batch commits, and it succeeds. The batch needs a seam between reading and
  committing for this. The builder's call is how: for example, splitting `run()` into a read stage that returns what
  it will commit, and the commit, both visible to a test in `impl/removal`.
- New test: a concurrent change to the node holding the copy, between the read and the commit, still aborts the batch
  (`TransactionAborted`/`Collided`), and a later step completes the cleanup.
