# Removing neighbour copies apart from the cleanup batch

Backlog item: "Cleanup batches on a busy neighbour node".

## Intent

A durable removal's cleanup batch (`impl/removal/CleanupBatch`) removes each neighbour's copy of V's edges by writing
the node holding it at its revision as read. For a hub that node is usually its list head, which every edge added to
the hub rewrites. Between its reads and its commit a batch reads V, the edges' index entries, label trees and property
trees: a window longer than the gap between a busy hub's writes. The batch then aborts every time, even at one edge,
and V's cleanup and register entry never finish. Unlinking an emptied node is exposed the same way through its
predecessor. This is a liveness risk, not a safety one: reads already hide dangling edges.

Goal: removing a neighbour's copy contends with the neighbour's writers no more than any one of those writers does, so
the cleanup progresses whenever the hub's own writers do.

Non-goals: guaranteed progress against a node rewritten faster than one read and one commit (no writer to it progresses
either); a cheaper normal path (batches that do not race are unchanged).

## Approaches

- **Remove the neighbour copies in small transactions of their own, then run the batch (chosen).** Removing a
  dangling copy is safe on its own: no transaction adds a copy whose other end is a vertex the register names, reads
  and commits already treat it as absent, and removing it again finds nothing. The batch already handles a neighbour
  without the copy and then writes nothing of it. The change stays in `impl/removal`.
- Writers strip dangling copies from the nodes they rewrite. Guarantees progress, but reverses the rule that only the
  task removes dangling copies (`AttemptPlan.dangling`), and puts a register read and planner changes on the hot
  commit path. Kept in `Backlog.txt` in case a hub starves even the small transactions.
- Append a removal record to the node instead of rewriting it. Needs the "Appending edges" backlog item and an IDA that
  supports appends.

## The design

- **When.** A step that follows a raced step (`VertexCleanupTask.isRace`) runs *apart*: `VertexCleanupTask.clean`
  passes that to `VertexCleanup.step` and the batch. Other steps run as today. My call: always running apart would
  add a transaction per neighbour to every batch, and most batches never race.
- **A step apart.** The batch prepares as today (`prepare`), which gives the neighbours it would write and the edges
  each loses (`Plan.removals`). For each such neighbour, one at a time, a small transaction:
  - reads the neighbour afresh (its vertex, then its list in the copy's direction head first as far as the node
    holding the last of the copies, as `readNeighbour` does), so its window is those reads and one commit;
  - writes, at their revisions as read, only the nodes holding V's copies, without them (the vertex instead, for
    embedded copies; the vertex and every node deleted when the list empties, as `stageNeighbour` does today);
  - does not unlink a node it empties (my call): unlinking rewrites the predecessor, often the busy head. The empty
    node stays in the list, as it already does when a batch takes one copy over its budget without unlinking, and a
    later writer reading through it unlinks it (`EdgeListPlanner.planChange`);
  - is pinned by those writes; it allocates nothing.
  A neighbour found deleted, or without the copies, needs no transaction. A small transaction that fails fails the
  step as a race; what the committed ones removed stays removed, so the next step (apart again) has less to do.
  The batch's works are cleared a run at a time (`CleanupBatch.runs`: consecutive works whose copies are in one
  neighbour). When a small transaction fails, the works of the runs before it are committed first (V and the
  neighbours they cleared lose the copies together), then the step fails: otherwise a later step would find a cleared
  neighbour without the copy V still holds, and read its whole list to prove it (found in the final review).
  Then the batch commits the plan it prepared with no neighbour object written: V, the entries, the trees. It does
  not prepare again: the copies are gone, and a second prepare could take more edges, with neighbours not cleared.
  V, the entries and the trees are still written at their revisions as read. It may still race on V or an index
  node, handled as today by `nextBudget`.
- **Two runners.** Two runners' small transactions on one neighbour write the same node at one revision: one aborts.
  A small transaction against the other runner's batch collides the same way. Nothing is applied twice.
- **Docs.** `docs/Design.md`'s cleanup section and unsuitable workloads line describe the step apart and what is left
  (a node rewritten faster than a read and a commit). `Backlog.txt`: the item is replaced by a short one holding the
  writers-strip and append alternatives.

## Testing

- Existing `VertexCleanupSuite` tests keep passing.
- V's copy in a hub's head node; an edge is inserted into the hub between a normal batch's `prepare` and `commit`: the
  batch races. The next step, apart, with an edge inserted into the hub between its `prepare` and its commit, commits,
  and the cleanup completes with the hub's edges intact and the inserted ones present.
- A small transaction emptying a non-head node leaves it in the list; reads of the hub are unaffected.
- Two runners stepping apart at once: the cleanup completes and each copy is removed once.

## Left to the builder

How the seam between reading and committing a small transaction is exposed to tests; whether small transactions run
one at a time or a few in parallel (one at a time is my default); naming.
