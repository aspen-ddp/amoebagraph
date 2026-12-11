# Property indexes, and the switch to shared guards

Date: 2026-12-11. Status: approved design, before planning.
Background: `Backlog.txt`, "Property indexes"; `../Todo.txt` item 2; Aspen's shared key guard
(`../aspen/docs/superpowers/specs/2026-12-11-shared-key-guard-design.md`), published as aspen 0.6-SNAPSHOT.

## Why

The usual way into a graph is a lookup by property value (Gremlin's `g.V().has('person', 'email', x)`). Today the only
way to do one is a scan: through the label's tree, or through every vertex. That is fine for small graphs, but it means
a long scan for each lookup once there are millions of vertices. The TinkerPop frontend (`../amoebagraph-tinkerpop`)
is waiting for this change so it can answer such lookups directly.

This change also fixes two collisions that exist today, now that Aspen has a shared key guard.

- **A label's writers take turns.** A commit into an existing label tree requires the label's key in the label index.
  Aspen locks such a requirement for one holder only, so writers of one label take turns. `Design.md` wrongly says they
  do not collide.
- **Two readers of one vertex collide.** `ReadValidation` requires every index key a transaction read and did not
  write, so two transactions that merely read one vertex collide at commit.

## Goals

- Declared indexes on vertex properties, one per (vertex label, property key), optionally unique.
- Exact and range lookups on `GraphDatabase` and `GraphTransaction`.
- An index is never stale. A commit that changes what an index holds updates the index in the same Aspen transaction:
  - adding a vertex;
  - setting or removing an indexed property;
  - removing a vertex, inline or durably.
- Declaring an index on existing data builds it in the background, as an Aspen system durable task run by the hosts, so
  a build survives any client crash. An index answers lookups only once it is built.
- Commands to declare, list (with build state and progress) and drop indexes.
- Writers of one label never collide on the index definitions. A definition change bounces that label's in-flight
  writers once.
- The label-key requirement and the read-validation requirements become shared guards.

## Non-goals

- Edge property indexes. They come later, on the same machinery.
- Typed values and normalisation. A value is opaque bytes. An exact lookup compares bytes, and a range lookup orders by
  unsigned bytes. The caller encodes equal values identically and, for ranges, in order.
- Composite indexes (several keys), full-text or geo search, and a query language.
- Isolated lookups. Like walks, lookups are not isolated.
- Compatibility. No existing database needs to load. The root gains a required key.

## Anti-goals

These would make the change a failure even if it worked:

- A lookup that returns a partial or wrong answer. An unbuilt or failed index refuses lookups. An oversized value is
  refused, never left out or hashed.
- Build progress or any other frequent write to a label's catalog key. Each such write bounces every writer of that
  label.
- A guard that makes a label's writers, or two readers, collide again.

## Approaches considered

**Where definitions live (decided before this spec).** There is a keyed catalog object per database, with one key per
label. The other places were rejected:

- In the root: every root write would bounce every writer.
- Beside the label key in the label index: the sweep deletes an empty label's key.
- In one catalog object under `SharedRevisionLock`: any definition change would bounce every vertex writer in the
  database.

**Unique-index key layout (decided in brainstorming).** The choice was between:

- **(a) value + id, as for non-unique indexes.** Proving that no other vertex holds the value would need a guard over a
  range of keys. Aspen's guard covers single keys only.
- **(b) the value alone (chosen).** The key is the value, and the entry names its vertex. A new value is claimed under
  `DoesNotExist`, as ids are claimed in the id indexes.

**A build racing a commit (decided in brainstorming).** The choice was between:

- **(a) a shared revision lock on each vertex a build batch indexes (chosen).** A commit that changed one of those
  vertices aborts the batch, which then reads again. The cost is a brief collision between a build batch and writers of
  those vertices. The lock covers only one order, the commit committing inside the batch's window. A shared lock
  writes no revision, so a batch committing inside the commit's window (after the commit read the old value's index
  key, before it commits) does not fail the commit's write of the vertex. For that order the commit binds every old
  value's index key as it read it (ruling R18, found in the final review): it deletes the key at its revision as read,
  or guards it, absent or at its revision. A batch that entered the old value since then fails that requirement, and
  the commit's retry finds the entry as its vertex's own and deletes it. The two collide in either order.
- **(b) commits during a build write tombstones for entries they never saw, and the build inserts under
  `DoesNotExist`.** This was rejected: it is more state, and it leaves more for the sweep to clean up.

**Build progress (decided in brainstorming).** Progress lives in the build task's own state. It is never in the catalog
key.

## The design

### Stored format

**The catalog.** This is a new KeyValue object per database, allocated from the index allocator at create time. The
root holds its pointer under a new required key, `index-catalog`.

- Each label that has at least one definition has a key: the label as UTF-8.
- The key's value is an `IndexDefinitions` record (`amoebagraph.proto`). It is a list of definitions.
- Each definition holds:
  - the property key;
  - `unique`;
  - a UUID naming the index;
  - the pointer of the index tree's host;
  - the state: `Building`, `Ready` or `Failed(reason)`.
- A label with no definitions has no key.

The catalog is one object rather than a tree. A label's definitions are few, and keys are per label. My call: at most
64 indexes per label. The index allocator's KeyValue object limit bounds the catalog's size. My call: `declareIndex`
refuses, with `IndexCatalogFull`, a declaration that would make the encoded catalog exceed it. If that limit ever
binds, the way out is a catalog tree, which Aspen's TKVL guards also support.

**An index tree.** Each index is a KeyValue TKVL rooted under `root` of its own host object, from the index allocator,
with index-sized nodes. It is like a label tree, with a root manager of its own (`IndexTreeRootManager`, on
`DeletableTreeRootManager`), so that the pending finalization actions of a dropped index's tree complete. The host also
holds the build's progress under a `build` key (see the build, below). So progress never touches the catalog key, and
needs no object of its own.

Keys and values depend on the kind of index:

- **Non-unique key:** `escape(value) ++ [0x00, 0x00] ++ id`. In `escape`, each `0x00` byte becomes `0x00 0xFF`. Two
  properties follow, under unsigned byte order:
  - Keys are ordered by value, then by id.
  - No value's entries are a prefix range of another value's.

  A length prefix was rejected because it orders by length first, which breaks range lookups.
- **Non-unique value:** a `LabelEntry`, which holds the vertex's pointer and creating token.
- **Unique key:** the value itself. The order needs no escaping when there is one key per value.
- **Unique value:** a new `UniqueEntry`, which holds the id, the pointer and the creating token.

**No tombstones.** Removing an entry deletes its key, as label trees do. Tombstones in the id indexes exist to make the
replay of a create-only commit fail. The index entries are written in the same transaction as the id index entry,
whose tombstone already does that. So the tombstone sweep, the queue and `Recognition` need no change for index trees.

### Limits

- **A new configuration value, `indexedValueLimit`.** It defaults to 256 bytes and is fixed at creation, like the
  rest of the configuration. It is the largest raw value an index accepts.
- **`Limits.from` checks that index trees can split.** It requires the index node size to be at least
  `indexNodeFloor(2 * indexedValueLimit + 2 + propertyKeyLimit)`, the largest non-unique key. With the defaults
  (`propertyKeyLimit` 16 KiB, 128 KiB nodes), that is about 119 KiB. Values much over 1 KiB need a smaller key limit
  or larger nodes.
- **A value over the limit is refused.** A commit that sets an indexed property to a larger value, or adds a vertex
  with one, fails with `IndexedValueTooLarge(label, key, size, limit)`. This error is new, and a retry cannot fix it.
  It applies while the index is `Building` or `Ready`.
- **Large values never need reading.** `Limits.from` also requires `indexedValueLimit <= embeddedValueLimit`. A value
  stored in its own object is over `embeddedValueLimit`, so it is never indexable. When a commit removes an old value,
  it never needs to read a large value's object.

### Commits

Every commit that does any of the following reads its label's catalog key in each attempt, alongside its other reads:

- adds or removes a vertex;
- sets or removes one of a vertex's properties.

It guards that key with a standalone `SharedKeyGuard`, at the revision it read, or absent if the key was absent. The
catalog is never written by graph commits, so the guard is always the standalone kind. Two rules govern it:

- A guard that fails is a collision. The next attempt reads the key again.
- Edge-only commits do not read or guard the catalog.

For each `Building` or `Ready` index of the vertex's label, the planner works out the vertex's old and new value of the
key.

- The old value comes from the vertex as read. If the properties are in a property tree, the planner reads that key
  from the tree.
- The new value comes from the vertex as planned.

The commit then stages the index writes:

- **Non-unique.** It deletes the old value's key and inserts the new value's key. If the value is unchanged, it writes
  nothing. The planner reads the old value's key: the commit deletes it at its revision as read, or guards it absent
  when it was read absent.
- **Unique.** The commit reads the old value's key. If its entry names this vertex (id and creating token), the
  commit deletes the key at its revision as read. Otherwise it does not write the key, but guards it as read, absent
  or at its revision, as a non-unique old key is bound. This matters during a build: a
  vertex X that is not yet indexed can share a value with an indexed vertex Y, whose entry holds the key, and X's
  change must not delete Y's entry. If X still holds the value when the build reaches it, the build finds the
  duplicate and fails the index. The commit inserts the new value's key under `DoesNotExist`. If that key is found
  held, it reads the entry:
  - another vertex's entry fails with `UniqueValueInUse(label, key)`, a new error that a retry cannot fix;
  - an entry of this vertex's own earlier attempt is recognised, as ids are.
- **Each index tree's writes go in one batch**, counted in the byte budget.

A vertex's property changes are serialised by the object that holds the property, written at its revision as read:

- the vertex object, when the properties are embedded;
- the property tree's leaf node, when the properties are in a tree. `CommitAttempt.stageVertex` leaves the vertex
  object as it is in that case.

That serialises commits, but not a build step, which only shared-locks the object and so changes no revision of it.
Every old value's key is therefore bound as read, deleted at its revision or guarded, whether the index is unique or
not (ruling R18). Earlier drafts said non-unique deletes need no requirement because the key holds the vertex's id;
that argued the race from one order only. A build step that read the vertex before the commit and inserted the old
value's entry after the commit's planner found the key absent would commit inside the commit's window: an unbound
delete of a key absent at staging is dropped by Aspen, and the entry would remain, naming a value the vertex no longer
holds, or a removed vertex. Bound, the key fails the commit (at staging, or as `TransactionAborted` at commit, a
collision), and its retry deletes the entry. A key the batch writes anyway (a value moved between vertices, a vertex
removed and created again with one value) is bound by that write and gets no second requirement.

**Durable removal.** A durably removed vertex has its index entries deleted in the removal's own commit, not by the
task. The commit already reads the vertex, and an indexed value is at most `indexedValueLimit` bytes, so this adds only
key reads from a property tree. Lookups therefore never see a removed vertex.

**Replays.** A replay after an unknown outcome reads afresh and computes the same deletes and inserts. Those are
idempotent, apart from a unique insert, which is handled as above.

### The switch to shared guards

There are two switches:

- **The label key.** `IndexStaging.stageLabels` requires each existing label key at the revision it read. That becomes
  `guardAtRevision` in the label index batch. A label's writers then no longer collide, and `LabelDeletion`'s delete
  of the key still bounces them.
- **Read keys in `ReadValidation.stageBatch`.** Keys read and not written now become `guardAtRevision` or `guardAbsent`
  in the tree's `prepareUpdates` batch:
  - On a node the batch also writes, the guard is a shared item inside the batch's `KeyValueUpdate`.
  - Otherwise the guard is a standalone `SharedKeyGuard`.

  Aspen's TKVL picks the kind, and folds the guards in.

Three details:

- **Failure errors.** `KeyNotAtRevision` and `KeyNotAbsent` keep their meanings for guards, so the error mapping
  (`ReadConflict`, `Collided`) stays.
- **Empty label trees.** Guards on an empty label tree go through `prepareGuardEmpty`. `DeletableTreeRootManager`
  inherits a default that takes an exclusive lock, so it must override that with a shared guard of the root key.
- **Docs.** `Design.md` is corrected: a label's writers did collide, and now do not.

### Lookups

On `GraphDatabase` and `GraphTransaction`:

- `foreachVertexWithValue(label, key, value)(fn: Vertex => Future[Unit])`: every vertex of `label` whose `key` equals
  `value`, in id order.
- `foreachVertexInRange(label, key, from: Option[Bound], to: Option[Bound])(fn)`, where
  `Bound(value, inclusive: Boolean)`. It returns matches in value order, then id order.

A lookup reads the catalog key, then walks the index tree a node at a time, as label walks do. A `Vertex` (id and
label) comes from the entry, without reading the vertex.

The errors are:

- `IndexNotFound(label, key)` when no definition exists;
- `IndexNotReady(label, key, state)` when the index is `Building` or `Failed`.

The read is not recorded in the read set; lookups are not isolated.

In a transaction, the buffered writes are overlaid as `walkVertices` does:

- A vertex the transaction created, or whose value it changed, is shown if its new value matches.
- A vertex it removed, or whose value no longer matches, is hidden.

### Declaring, building, listing, dropping

**`declareIndex(label, key, unique)`** is one Aspen transaction:

- It allocates the index tree's host, empty.
- It writes the label's catalog key with the definition added as `Building`. The write is at the key's revision, or
  `DoesNotExist`, and that is the pin.
- It enrols an `IndexBuildTask`. The task id comes from the index UUID.

A definition that already exists for (label, key) fails with `IndexAlreadyExists`. The catalog write collides with
in-flight guards on the key. Aspen's exclusive-preference window lets it through, and those writers retry once, then
see the definition.

**`IndexBuildTask`** is a new type in `AmoebaGraphTypes`, run by hosts. Its state is fixed when it is enrolled: the
index UUID, the label, the key, the index host, and the host of the label's tree when the build starts. This follows
`VertexCleanupTask`, which keeps its state fixed and its progress in the data.

Progress lives under the index host's `build` key: the last label-tree key done, and the number of vertices indexed.

Each step reads the progress, walks the next batch of the label's tree, then reads each vertex. A vertex that has the
key gets its entry in one transaction. That transaction holds:

- a shared revision lock on each object that holds the value as read:
  - the vertex object;
  - for a vertex whose properties are in a property tree, also the tree's tier-0 node that holds the key. Property
    trees are DataObject trees, which Aspen's key guards do not cover. A split of the node, or a write to it, changes
    its revision.
- the index tree batch:
  - non-unique: plain inserts;
  - unique: `DoesNotExist`, or nothing if the key already holds this vertex's entry;
- a guard on the catalog key at the revision read, so a drop or failure during the build stops it;
- an update of the `build` key at its revision as read. This is the step's pin, so two runners cannot apply the same
  step twice.

Each step ends in one of these ways:

- **A vertex changed since it was read.** The batch aborts. The step reads again, halving the batch, as cleanup does.
- **A value over the limit**, or a unique value held by another vertex: the index becomes `Failed(reason)`. The catalog
  key is written at its revision, and the task ends.
- **The walk is done.** The last step writes the definition `Ready` and ends.
- **The definition is gone or `Failed`.** The task ends.

Commits made during the build maintain the index as they do for a `Ready` one. So an entry the build has not reached is
either absent or already written by a commit, and an insert of the same entry is harmless. A step and a commit of one
vertex collide whichever commits inside the other's window: a commit inside the step's fails the step's lock or
id-key guard; a step inside the commit's fails the commit's binding of the old value's key (above).

**The label tree can be deleted during a build.** If the build finds the label tree's host deleted, its walk ends. The
sweep deletes only an empty tree, and this deletion happened after the declaration. So every vertex in a newer tree of
the label was added after the declaration, and commits maintain its entries.

**Busy vertices can delay a build.** Each step locks whole vertex objects. A vertex rewritten faster than one read and
one commit, such as a hub whose edges are still embedded, can delay the build. The cleanup has the same known liveness
risk. Batches halve, down to one vertex, and are retried forever.

**`listIndexes()`** yields each definition: its label, key, unique flag and state. For a `Building` index it also gives
progress, read from the index host's `build` key.

**`dropIndex(label, key)`** is one transaction:

- It removes the definition from the catalog key at its revision. If it was the last definition, it deletes the key.
- It enrols an `IndexDropTask`, which deletes the index tree's nodes and host in budgeted batches.

Nothing reads a dropped tree, so the deletion can be leisurely. A running build sees the definition gone at its next
step and ends.

**Commands:** `declare-index <db> <label> <key> [--unique]`, `list-indexes <db>`, `drop-index <db> <label> <key>`.

### Errors

The new errors are:

- `IndexedValueTooLarge`
- `UniqueValueInUse`
- `IndexNotFound`
- `IndexNotReady`
- `IndexAlreadyExists`
- `IndexCatalogFull`

`IndexedValueTooLarge` and `UniqueValueInUse` join the errors a commit retry cannot fix, which fail at once.

### Trade-offs to record in Design.md

- A popular value's non-unique entries are contiguous. New ids land among them, so writers of one popular value may
  share an index node and collide until it splits, as for label trees.
- A unique index puts writers claiming one value in contention, which is the intent.
- A definition change bounces that label's in-flight writers once.
- Each property-changing commit reads the catalog key, one small read alongside the vertex reads.
- A build batch briefly collides with writers of the vertices it indexes.

## Constraints

- Every Aspen transaction updates each object at most once, contains a pin, and stores the pointer of every object it
  allocates.
- Guards are not pins.
- The new types (`IndexTreeRootManager`, `IndexBuildTask`, `IndexDropTask`) get fixed type UUIDs in `AmoebaGraphTypes`.
- Persisted records go in `amoebagraph.proto`.
- Before starting, rerun `sbt publishLocal` in `../aspen`. Finish with `sbt publishLocal` here.
- `docs/Design.md`:
  - Add property indexes, the catalog, the new guards and their trade-offs.
  - Remove "property indexes" from "Not included" and from "Rich querying".
  - Remove the Backlog item.

## Left to the builder

- The exact Scala signatures, the batch sizes of the build and drop tasks, and how a lookup's overlay is merged.
- The record field numbers.
- Whether the catalog read is cached between attempts.
- The test layout. Tests must cover:
  - each index write path: add, set, remove property, inline removal, durable removal;
  - unique clashes, including the race of two commits claiming one value;
  - the oversize refusal;
  - lookups, exact and range, including escaping and values that are prefixes of others;
  - the transaction overlay;
  - a build racing commits, a build failing on a duplicate or oversize value, and a drop during a build;
  - writers of one label not colliding;
  - two readers of one vertex not colliding;
  - a definition change bouncing in-flight writers once.
