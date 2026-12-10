# Deleting empty label trees

## Why

A label's host object and tree are created by the first transaction to use the label and are kept forever, even when
empty. Databases with many short-lived labels accumulate empty trees (a host, at least one empty tier-0 node, and the
label index entry each).

## Goals, non-goals

- Goal: empty label trees are deleted, with their host and label index entry, without ever losing a label entry a
  concurrent commit adds.
- Non-goal: prompt deletion. Up to a sweep interval (about a day) of empty trees is fine.
- Anti-goal: slowing commits, or making commits of a busy label collide with one another.

## Approaches

1. **In the tombstone sweep (chosen).** The sweep, timed and on demand, also walks both label indexes and deletes the
   trees it finds empty. No commit-path work, no new machinery; empty trees live up to a sweep interval.
2. Lazy, through a queue of labels whose entries a commit removed, checked minutes later. Sooner, but a queue to build,
   and a label emptied and refilled often is deleted and recreated over and over.

## The race and the guard

A commit inserting into an existing label tree reads the host from the label index and writes only the tree node the
entry goes into. A cleanup that deletes the index entry, requires the tree empty and deletes the host would still lose
an insert that read the host before the cleanup and commits after it: the insert writes into a node of a deleted tree.

So **every commit that writes into an existing label tree requires the label's index key at the revision it read**
(a key requirement in the label index batch the commit already stages; the host lookup already returns the revision).
Requirements do not conflict with each other, so writers of one label do not collide. A failed requirement is a
collision (`Collided`), not a `ReadConflict`: the next attempt re-reads the label index, finds the label absent, and
creates a new host. The label key's revision changes only when the cleanup deletes it.

## The cleanup of one label

1. Read the label's index key (host H, revision R) while walking the label index.
2. Read H's tree. If it holds an entry, stop.
3. One Aspen transaction:
   - the label index: delete the label key at revision R (`deletesAtRevision`);
   - the tree: `prepareRequireEmpty`, an empty `FullContentLock` on every tier-0 node, which an insert into any of them
     fails; a false result (an entry arrived) drops the label;
   - delete every node of the tree (tier-0 nodes alongside their lock, upper tiers at their revision) and H
     (`Allocation.deleteTreeHost`, at its revision and its root key's revision).
   It contains a pin (the key deleted at a revision), and allocates nothing.
4. A failed transaction (a race) is dropped and counted as skipped; the next sweep tries again.

Orderings: an insert committing first leaves the tree non-empty, failing the lock; one committing after fails its
label key requirement; one in flight collides with the lock or the key delete. A durable removal's cleanup deleting
label entries only empties trees; one that reads a stale host finds it deleted and treats the entry as gone.

## Readers of a deleted host

A host deleted between the label index read and the tree read (`InvalidObject` proving deletion) means an empty label:

- label walks (`IndexWalks.walkLabel`) yield nothing;
- the durable removal's label lookup (`CleanupBatch.labelEntry`) finds no entry;
- a commit's label batch is a collision; the next attempt re-reads the label index.

Pending finalization actions are readers too. A label emptied just before the sweep may have splits, joins or tail
removals of its tree still pending when the tree is deleted, and each action's first step reads the host through the
root manager it carries; with Aspen's `KVObjectRootManager` that read fails `InvalidObject` on a deleted host, and the
action retries forever.
**Decided** (final review): label trees use `LabelTreeRootManager` (in `impl`, its own fixed type UUID, registered in
`AmoebaGraphTypes`), which shares `DeletableTreeRootManager` with `PropertyTreeRootManager`: on the read paths
(`getRoot`, `getRootNode`, `getFreshRootNode`) a host proven deleted reads as an empty KeyValueObjects tree, so the
pending actions complete without doing anything; writes and `readStoredRoot` still fail. The index hosts keep
`KVObjectRootManager`: they are never deleted. Residual: actions persisted before this change carry
`KVObjectRootManager` and are not covered.

## Reporting

`SweepReport` gains the label counts: label trees examined and deleted (and skipped). `sweep-tombstones` prints them.
Deletions go one label per transaction, with the sweep's batch pause after each deletion.

## Left to the builder

- Whether Aspen accepts a `FullContentLock`-only update together with the refcount set to zero on one object (as
  `deleteTreeHost` pairs an update and a refcount set on the host); if not, tier-0 nodes are deleted in a second
  transaction right after, which is safe since no commit can reach them once the label key is gone.
  **Decided:** Aspen accepts the lock and the refcount change on one object, so the tier-0 nodes are deleted in the
  same transaction as the label key, the upper tiers and the host. There is no second transaction.
- A tree too large to delete in one transaction cannot be empty in practice; cap the nodes deleted per transaction at
  the byte budget and skip a label over it.
  **Decided:** the cap is `LabelDeletion.MaxObjects`, 1000 objects (the host and every node); a tree over it is
  `TooLarge` and counted skipped. Before reading the nodes, a walk of the entries stops at the first: a label holding
  one is kept after a node read or so.
- A label filled between the deletion's read and its transaction (the lock's fresh read finds an entry, and the
  transaction is failed before it commits) is `NotEmpty`, not a race: it is neither deleted nor counted skipped.
- Updates to `docs/Design.md` (indexes, deleting tombstones, open work) and removing the Backlog item.
