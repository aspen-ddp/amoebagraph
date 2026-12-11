# AmoebaGraph Design

This document describes AmoebaGraph as it is implemented: how it stores a graph in Aspen, how it commits changes, the
trade-offs behind those choices, the workloads it suits, and the ones it does not. It is kept up to date with the code
(see `CLAUDE.md`). The dated specs in `docs/superpowers/specs/` record how each part was decided; where they and this
document differ, this document and the code are current.

## What it is

AmoebaGraph is a property graph database used as a Scala 3 library, built on Aspen, a distributed transactional object
store. Vertices and edges have caller-supplied ids, a label and properties. Every graph transaction commits as exactly
one Aspen transaction, so readers never see a partial change and a crash never leaves one behind. There is no server of
its own: each process using the library is an Aspen client, and Aspen's hosts store the data (and run AmoebaGraph's
background cleanup, below).

Not included: a query language, property indexes, full-text or geo search, id generation, multi-valued properties or
meta-properties. The TinkerPop frontend is a separate project, `amoebagraph-tinkerpop`.

## Storage model

### Databases

Each database is named, registered in Aspen's registry under `"amoebagraph"`, and has a root KeyValue object holding:
its UUID, its configuration (`DatabaseConfig`, fixed at creation), pointers to the four index hosts and to the removal
register, and, once a user has been added, a pointer to the users tree's host (`users`, below). Two allocators are configured: an index allocator (root, index trees, label hosts, register) and a node
allocator (vertices, overflow nodes, property trees, large values).

A create is one Aspen transaction: the name's registry entry, the index hosts, the register and the root, so no name
resolves to nothing. The registry insert requires the revision of the registry node it goes into, so of two creates
racing for one node only one commits. The other aborts, its allocations never applied, and is tried again (up to 5
attempts): its name check then fails `DatabaseNameInUse` when the winner took the same name. An attempt of unknown
outcome is not retried, as it may still commit; the registry then says whether it did, or whether another create holds
the name (`DatabaseNameInUse`).

### Vertices

A vertex is one DataObject holding a protobuf record: id, label, the creating transaction's token, its properties and
its edges.

- **Properties** are embedded while they fit 128 KiB (default). Beyond that, all of them move into a property tree (an
  Aspen TKVL whose root lives in its own small host object) and stay there.
- **Edges** are embedded as two lists of copies (outgoing and incoming) while the vertex fits the object limit (the
  allocator's `maxObjectSize`, at most 10 MiB). Beyond that, all edges move to two singly linked **overflow lists** of
  DataObjects, one per direction. New copies go into the list head; a full head gets a new head in front of it.

### Edges

An edge is stored twice: a copy in its outgoing vertex and a copy in its incoming vertex. Each copy holds the edge id,
label, the other end's pointer and id, the creating token, and the edge's properties (embedded up to 32 KiB, otherwise
the pointer of a property tree shared by both copies). Property values over 64 KiB are stored in their own objects
(shared by both copies for edges), up to an absolute 10 MiB. Labels and endpoints never change after creation.

So a vertex and its adjacency are read in one object read in the common case, and walking a vertex's neighbours needs
no extra reads.

### Indexes

Four KeyValue TKVLs: vertex id → vertex pointer, edge id → outgoing vertex pointer, vertex label → label host, edge
label → label host (each label host roots a tree of the ids with that label, each id → the same pointer as its index
entry). Every index and label tree entry of a vertex or edge also holds its creating token, the one its record or copies
hold, so an entry tells which vertex or edge it names even after the id has been used again. Databases created before
entries held the token must be recreated. Removing a vertex or edge overwrites its id's entry with a tombstone carrying
the removing transaction's token instead of deleting the key; readers treat a tombstone as absent. Tombstones are
deleted once they are safe to delete (see "Deleting tombstones").

A label's host and tree are created by the first commit to use the label. A label tree left empty is deleted by the
sweep, with its host and its label index entry ("Deleting empty label trees"); a label emptied, deleted and used again
gets a new host. So a commit writing into an existing label tree guards the label's index key at the revision it
read, with an Aspen shared key guard: guards do not collide with one another, so writers of one label do not collide
over its key (an exclusive requirement, used before, made them take turns on it), and a guard that fails (the label
was deleted) is a collision, whose next attempt finds the label absent and creates a new host. A label
host found deleted when read is an empty label: label walks yield nothing, and a commit's label write collides.

### Walks

Walks of every vertex, every edge, or those with a label read their tree one node at a time, never the whole of it.
Vertices come in id order. Edges are read through their outgoing vertex, its outgoing overflow list one node at a time,
and come in no particular order (ids are opaque, so their order means nothing). The walk of every edge walks the vertex
index, not the edge index, and reads each vertex's outgoing list once. A label's edge walk takes the entries of one node
of the label's tree at a time, groups them by outgoing vertex, and reads each vertex's list once, as far as the copies
of every id it wants: a vertex holding many of the label's edges is read once per tree node holding some of them,
rather than once per edge. A node deleted under a walk's read is read again from its vertex, and no edge is yielded
twice. Walks are not isolated: a change committed during a walk may or may not be seen.

### The removal register

One KeyValue object per database naming the vertices whose durable removal (below) is still running. Every read, walk
and commit treats an edge copy whose other end the register names as absent. Such a dangling copy belongs to the
removal's task alone: a commit never removes or rewrites it, even when its id has been used again for a new edge that
the commit removes or whose properties it changes in the same vertex.

### Users

A database's users are a KeyValue TKVL of user name to password credential, rooted, like an index tree, under `root`
of a host object from the index allocator, with index-sized nodes. The root's `users` key holds the host's pointer.
The key is absent until the first user is added, so every database created before users existed reads as one with no
users, unchanged; `DatabaseRoot.decode` treats it as optional, and absent and empty both mean "no users".

- **An entry.** Key: the name as UTF-8. Value: a `UserCredential` record (`amoebagraph.proto`): the hash algorithm's
  name, its iteration count, the salt and the hash, so the algorithm and cost can change later without breaking
  stored entries.
- **Hashing.** PBKDF2-HMAC-SHA256 from the JDK, 600 000 iterations, a random 16-byte salt per user and a 32-byte hash,
  compared in constant time (`MessageDigest.isEqual`). One hash takes about 0.1 s on a recent desktop CPU (measured
  ~95 ms on an i9-12900K), so `putUser` and `checkUser` hash on a fixed daemon pool of their own, one thread per
  processor (`UserStore`), never on the Aspen client's context.
- **No name enumeration by timing.** A check of a name that is not a user's, or one `Credential.nameKey` refuses,
  hashes the password against a dummy credential (`Credential.verifyAbsent`: a random password at the default 600 000
  iterations, created once, when first needed) and then answers false, so it takes as long as a real user's check and
  its time does not tell which names are users. Only an empty or over-long password is refused before hashing, which
  says nothing about names. Both `UserSnapshot.check` and `checkUser` follow this rule.
- **Names and passwords.** A name is 1 to `min(256, propertyKeyLimit)` bytes of UTF-8 with no control characters,
  compared case-sensitively; within the key limit, the users tree's nodes split as the index trees' do. A password is
  1 to 1024 bytes of UTF-8, not normalised. `putUser` refuses others with `InvalidUser` before any I/O.
- **The API**, on `GraphDatabase`: `putUser(name, password)` adds a user or replaces its password, `removeUser(name)`
  yields whether the user existed, `listUsers()` the sorted names, `users()` a `UserSnapshot` of every entry, whose
  `check(name, password)` hashes in memory with no I/O (what a server polls), and `checkUser(name, password)` reads
  one entry. A check is false for an absent user, a refused name or password, and a credential that cannot be
  decoded or checked; it never throws. `users()` leaves out, with a warning, an entry it cannot decode; `listUsers()`
  still shows it, so an operator can remove it.
- **Writes.** Each operation reads the root afresh. The first add is one Aspen transaction: it allocates the host
  already holding the entry and adds the root's `users` key, updating the root at its revision as read (the pin).
  Every later add is a pinned TKVL put (`prepareSetPinned`, checked on the key); a remove deletes the key under its
  revision as read (the pin), and commits nothing when the key is absent. Removing the last user leaves an empty tree
  and the key in place.
- **Concurrent changes.** An aborted write is tried again, reading afresh, up to 5 times with the commit loop's
  randomized backoff; one of unknown outcome fails the call. Of two first adds racing, one wins the root's revision;
  the other's retry finds the key and inserts into the tree. Changes to one user are last-writer-wins: a replace
  racing a remove ends as whichever committed last. User writes are not part of any graph transaction.
- **Commands.** `add-user`, `remove-user` and `list-users` (one word each, as Aspen's toolkit has single-word
  commands) call the API above. `add-user` never takes the password as an argument, where `ps` and the shell history
  show it: it asks twice at a terminal, without echo, or reads one line of standard input when there is none (on JDK
  22 to 24, whose `System.console()` is present without a terminal, `Console.isTerminal` decides). It replaces the
  password of an existing user. `remove-user` of a name that is not a user fails with exit code 1. `list-users`
  prints every stored name, a corrupt entry included.

## Transactions

A `GraphTransaction` buffers writes in memory, reads its own writes, and remembers each object revision it read (the
read set). `commit`:

1. Reads every object the buffered operations touch, and the register.
2. Plans each object's single new state with pure planners (`impl/plan`): property spills, overflow moves, new list
   heads, unlinking emptied nodes.
3. Stages one Aspen transaction: one update per object at the revision read, allocations with their pointers stored,
   one batch per index or tree, deletions. It always contains a pin, and is held to the byte budget. The read set is
   checked in it: each object read and not written gets a shared lock at its revision as read, and each index or
   label tree key read and not written a shared key guard, at its revision or absent, as does the root key of each
   property tree read empty; so transactions that read the same vertex do not collide over it.
4. On a collision, re-reads and replays the buffered operations (up to 10 attempts, randomized backoff), unless a
   read-set object changed, which fails `ReadConflict` so the caller reruns its logic (`withRetries` does that).
   A collision is an attempt that lost a race on what it only writes: its Aspen transaction aborted at commit; an
   index entry or a label's first use changed since it was read, or a label tree was deleted since; an object read
   through an index or list was deleted since; or a tree it read empty, such as an index of a new database, had its
   first node created by another transaction before its own staging created it (Aspen's `InitialNodeAlreadyExists`,
   which `DeletableTreeRootManager` raises too). The next attempt reads afresh and writes past it.
5. After an unknown outcome, a retry recognises its own commit by its token (in a created copy or a tombstone) rather
   than doing the work twice or reporting it as a conflict. A retry that finds an id it adds now a tombstone of another
   transaction, at a revision other than the one the first unknown attempt read, fails `CommitOutcomeUnknown` rather
   than re-creating what may be its own vertex or edge, since removed. Retries after an unknown outcome stop 2 minutes
   (`CommitLoop.UnknownOutcomeDeadline`) after the start of the first attempt that ended unknown: no attempt's Aspen
   transaction commits (and so starts) past it, an attempt reaching its commit late aborting instead, and the commit
   fails `CommitOutcomeUnknown`. The bound is what lets tombstones be deleted, below.

Errors a retry cannot fix fail at once: `IdAlreadyInUse`, `VertexNotFound`, `EdgeNotFound`, size limits,
`TransactionTooLarge`, `TooManyRemovalsInProgress`, `IndexedValueTooLarge`, `UniqueValueInUse`.

### The byte budget

An Aspen store silently drops a transaction larger than its CRL accepts (about half a CRL stream, so 32 MiB with
default stream sizes); the client sees only an unknown outcome. Every commit therefore sums what it writes (whole
objects regardless of IDA, index and tree batches, a fixed allowance per object touched) and must stay within
`maxTransactionBytes`, 24 MiB by default. The fallbacks, in order:

1. Plan normally.
2. Re-plan without unlinking emptied overflow nodes (an empty node may stay in a list; a later commit with room
   unlinks it).
3. If any vertex removal was inline, re-plan with every removed vertex durable.
4. Fail `TransactionTooLarge`; the caller splits the transaction.

The budget must be at least two largest objects plus four index nodes, which is what one edge operation may write, so a
single-edge change always fits.

### Removing a vertex

A vertex removal is **inline** when it touches at most 1000 objects and the plan fits the budget: its edges' copies in
every neighbour, their index and label entries, property trees and large values, and the vertex's own objects all go in
the one transaction.

Otherwise it is **durable**. The commit tombstones the vertex's index entry, removes its label entry, adds it to the
register (from which point its edges disappear from every read and commit) and enrolls one Aspen system durable task for
all the vertices the commit removes durably. The task id comes from the token and the vertices' object pointers, so a
retry after an unknown outcome never enrolls twice. Hosts run the task (`VertexCleanupTask`): in budgeted batches it
removes each edge's copy from the neighbour, the edge's entries and tree, then rewrites the vertex so its lists record
the progress. An entry is removed only while it holds the creating token of the vertex's copy: an id used again for a
new edge meanwhile keeps that edge's entries. A neighbour is read only as far as the node holding its copy, and a
neighbour itself being removed durably is not read at all: its own task deletes its copy. The last batch deletes the
vertex's objects and its register entry. Every batch writes the vertex, and each neighbour object it changes, at their
revisions as read, so two runners cannot double-apply. What it only reads of a neighbour is not locked, so changes to a
busy neighbour abort it only when they touch an object it writes: the node holding the copy, or a node it unlinks and
that node's predecessor. A batch that races halves its budget, down to one edge, and grows back after a success.
The step after a race also runs apart: each neighbour loses its copies first in a small transaction of its own, which
reads the neighbour afresh and writes only the objects holding them (the nodes holding them, without unlinking one it
empties, as that rewrites its predecessor, often a busy head; or the vertex, and every node deleted, when the list
empties), and the batch then commits the rest with no neighbour object written. Removing a dangling copy on its own is
safe, since no transaction adds a copy whose other end the register names, so a busy neighbour delays the cleanup no
more than it delays its own writers. The batch's edges are cleared a run at a time, a run's copies in one neighbour;
when a small transaction fails, the edges of the runs before it are committed before the step fails, so V and the
neighbour lose a copy together. Only the batch's own commit failing after its neighbours were cleared (it writes V and
the edges' index and label keys, which nothing else writes) leaves a neighbour without a copy V still holds; the next
step then reads that neighbour's list to its end to find the copy gone.
Failures are retried forever: races logged at debug, anything else at warn (rate-limited).

### Deleting tombstones

A tombstone is what makes a replay of a create-only commit fail: the replay's `DoesNotExist` insert of the id finds the
key held. So a tombstone may go only when no transaction that could replay or retry that create can still commit. A
transaction commits for at most the transaction horizon after its start (Aspen's `TransactionHorizon`, 20 s) plus the
lead its start timestamp may have (`MaxStartLead`, 2 s), and a graph commit retries for at most 2 minutes after an
unknown outcome. Their sum is the **floor**, 2 minutes 22 seconds with Aspen's default horizon
(`TombstoneCleanupSettings.floor`). A tombstone is deleted only when:

1. Its age, its key's timestamp against the local clock, is at least the floor. A timestamp ahead of the clock is a
   negative age, so the tombstone is kept.
2. No removal in the register holds it: a tombstone carrying the token of a registered removal belongs to a durable
   removal still running, whose cleanup needs it.
3. The key is still at the revision read. The delete is a write at that revision, so a create that has since replaced
   the tombstone is never deleted.

Two parts delete, with different margins:

- **The queue** (`impl/tombstones`). While `GraphDatabase.startTombstoneCleanup` runs, each commit of that instance
  that succeeded, and removed no vertex durably, queues the index keys it tombstoned (at most 100000 entries; an
  overflow is counted, logged once a minute, and left to the sweep). Every `queueDelay / 2` (the delay defaults to 3
  minutes, a margin over the floor for clock skew) the entries at least `queueDelay` old are read again and those still
  holding that commit's tombstone and past the floor are deleted. No register read is needed, as such commits have no
  removal in progress.
- **The sweep**. About every `sweepInterval` (24 hours, each delay drawn from 0.5 to 1.5 times it, so servers drift
  apart) a sweep reads the register once, then walks the vertex index and the edge index a node at a time, and deletes
  the tombstones at least `sweepMinAge` old (1 hour) that no registered removal holds. It catches what the queue does
  not: tombstones of other processes and crashed ones, of durable removals and their cleanup tasks, and those a
  full queue dropped. There is no coordination between servers: each sweeps on its own timer.

Deletions go in batches of at most 100, each one Aspen transaction on one index, with a pause of 1 second after it, so
the cleanup stays out of the way of commits. A batch that fails (a key changed, a collision, the network) is dropped,
not split or retried; the sweep counts its keys as skipped and a later one gets them. Only a failure to read the removal
register or an index ends a sweep. Neither queue delay nor sweep age may be set below the floor, and the floor assumes Aspen's default
transaction horizon unless `transactionHorizon` is set: a deployment whose hosts run a longer horizon must say so.

`GraphDatabase.sweepTombstones` runs one sweep on demand (the `sweep-tombstones` command), and returns what it did:
the keys examined, the tombstones among them, the deleted and the skipped, and the label counts below.

#### Deleting empty label trees

After the tombstones, each sweep walks the vertex label index, then the edge label index, and deletes each label whose
tree is empty (`impl/tombstones/LabelSweep`, `LabelDeletion`), one label at a time. For each label key it reads (its
value names the tree's host H; R is the key's revision) it walks the tree's entries up to the first; a label holding one
is kept, at the cost of a node read or so. A tree that looks empty has its nodes read (at most 1000 objects with the
host; a larger one is skipped, logged at info, on every sweep until it is smaller), then one Aspen transaction:

- deletes the label key at its revision R, so no commit that read the label before it, and guards the key, commits
  after it;
- requires the tree empty (`prepareRequireEmpty`: an empty `FullContentLock` on every tier-0 node, read afresh), which
  an insert committed or in flight fails. An entry that arrived since the read keeps the label: nothing is deleted;
- deletes every node of the tree, the tier-0 nodes alongside their lock, and H at H's own revision and its root key's
  revision, both as read.

The key's deletion is the pin; nothing is allocated. A deletion that races (the key, the host or a node changed, an
unknown outcome) is dropped and counted skipped; a later sweep tries again. A deletion that committed or raced
(`Deleted` or `Raced`) is followed by the batch pause; a label found holding an entry, or too large, is not. A sweep
reports the label keys read and the label trees deleted and skipped; a failure to walk a label index ends it. The
tombstone pass's counts are logged, at info, before the label pass starts, so a label pass that fails does not lose
them.

A tree may be deleted while finalization actions of earlier writes to it (splits, joins, tail removals) are still
pending, as when its label was emptied just before the sweep. Those actions carry the tree's root manager, and label
trees use AmoebaGraph's `LabelTreeRootManager` (as property trees use `PropertyTreeRootManager`, both following Aspen's
`KVObjectRootManager`): on their read paths a host proven deleted reads as an empty tree, so the pending actions
complete without doing anything instead of retrying forever; writes and `readStoredRoot` still fail on it. Actions
persisted before label trees used it carry `KVObjectRootManager` and are not covered: one of them pending on a tree
the sweep deletes retries forever, and its hosts never forget the transaction.

## Key trade-offs

| Choice | Gain | Cost |
|---|---|---|
| Whole-object rewrite of vertices and list heads | Simple; works on every IDA; one read for a vertex and its edges | Every edge insert rewrites up to 10 MiB per end; hub vertices are write hot spots |
| Both copies of every edge stored in its endpoints | Adjacency in either direction without index reads | Two objects written per edge change; edge properties embedded in both copies |
| Edge index points at the outgoing vertex, not the copy | Copies can move freely between nodes | Finding an edge by id scans the outgoing vertex's overflow list |
| One graph transaction = one Aspen transaction | Atomic, crash-safe, no partial state | Size is capped by the byte budget; large changes must be split |
| Optimistic validation with replay of blind writes | No locks; writes to unread objects retry automatically | Hot objects collide; bounded attempts end in `TooManyCollisions` |
| Tombstones in the id indexes | Create-only commits stay replay-safe without pins | A tombstone lives until the queue or a sweep deletes it, and a process that does not run the cleanup leaves its own to the sweeps of others |
| Durable removal of large vertices through a host task | Any vertex can be removed; the commit stays small | Cleanup is asynchronous; hosts need the jar; any transaction that read edges conflicts while a removal starts or ends |
| Commits into an existing label tree guard its label key | A label's empty tree can be deleted (by the sweep) without losing a racing insert | Every commit adding or removing a labelled vertex or edge in an existing label tree also stages a shared guard on the label index node holding the label key; guards do not collide with one another, so writers of one label do not collide over it, though the sweep's deletion of the key collides with them |
| One register object for removals in progress | One small extra read per edge scan | Bounded capacity; register changes conflict with every edge-reading transaction |
| Configuration fixed at creation | Stored objects always match the limits | Limits can't be tuned later |

## Ideal use cases

- Large graphs, distributed across an Aspen cluster, where most transactions touch a few vertices and edges.
- Workloads where collisions are uncommon: writes spread across many vertices rather than concentrated on a few.
- Read-heavy traversal: neighbour expansion reads one object per vertex for vertices with embedded edges, and lists of
  copies (with the other end's id) for larger ones.
- Applications that need strict atomicity and crash safety for multi-element changes without running a separate
  database server.
- Vertices of modest degree (up to tens of thousands of edges, depending on copy size) and properties of modest size.

## Where it is not appropriate

- **Hub vertices with heavy write traffic.** Every edge added to or removed from a vertex rewrites its object or list
  head (up to 10 MiB), and concurrent writers to one vertex collide. Celebrity accounts, popular tags or global counters
  modelled as vertices become bottlenecks and see `TooManyCollisions`. Appending instead of rewriting is a Backlog item.
- **Heavy contention in general.** Concurrency control is optimistic: contended transactions retry and eventually fail
  rather than queue. Workloads where many writers update the same vertex, edge or property need to be restructured.
- **Very large vertices and edges.** A vertex with millions of edges spans many 10 MiB overflow nodes; finding one of
  its edges by id scans them, and removing it runs as a long background task. Properties are capped at 10 MiB per value;
  each object at 10 MiB. Large blobs belong elsewhere, referenced by id.
- **Frequent removal of hub vertices.** Durable removal is the rare path: it is slow, holds a register slot until done,
  stalls behind a neighbour whose node holding the edge's copy is rewritten faster than one read and one commit (when
  that neighbour's own writers barely progress), and its start and end conflict
  with every concurrent edge-reading transaction.
- **Large bulk transactions.** A transaction must fit the byte budget (24 MiB by default). Bulk loads and mass
  deletions must be split into many transactions.
- **Analytical whole-graph scans.** Walks are not isolated snapshots, and run one element at a time through the
  client. A walk of all edges reads every vertex and its outgoing list once, which is fine for occasional scans but not
  for analytics. Export to an analytics system instead.
- **Rich querying.** There are no property indexes or query language; lookups are by id or label only.
- **Workloads with constant id churn.** A removed id leaves a tombstone, one index entry, until the writer's queue
  deletes it (minutes) or a sweep does, which is at least an hour after the removal. Ids removed faster than the
  cleanup deletes them, or by processes that do not run it, accumulate until the next sweep.

## Operational requirements

- Every client registers `GraphDatabase.typeFactories`; every Aspen host loads AmoebaGraph's jar, or durable removals
  and property-tree and label-tree finalization actions never run.
- `maxTransactionBytes` must stay below what the cluster's smallest CRL accepts (half a CRL stream), and at least two
  object limits plus four index nodes.
- At least one frontend per database starts `startTombstoneCleanup`, or tombstones stay until someone runs the
  `sweep-tombstones` command. Every instance that runs it queues its own commits' tombstones; each also sweeps.
- Databases created before the removal register existed cannot be loaded and must be recreated.

## Open work

`Backlog.txt` lists what is known and not yet done: cleanup against a node rewritten faster than a read and a commit,
concurrent creation of one name, an index into overflow lists, changing limits after creation, and
appending edges.
