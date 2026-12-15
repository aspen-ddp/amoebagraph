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

Not included: a query language, composite indexes, full-text or geo search, typed property values, id generation,
multi-valued properties or meta-properties. Vertex and edge properties can be indexed ("Property indexes"). The
TinkerPop frontend is a separate project, `amoebagraph-tinkerpop`.

## Storage model

### Databases

Each database is named, registered in Aspen's registry under `"amoebagraph"`, and has a root KeyValue object holding:
its UUID, its configuration (`DatabaseConfig`, fixed at creation), pointers to the four index hosts, to the removal
register and to the index catalog (`index-catalog`, required; "Property indexes"), and, once a user has been added, a
pointer to the users tree's host (`users`, below). Two allocators are configured: an index allocator (root, index
trees, label hosts, register, index catalog, property index trees) and a node allocator (vertices, overflow nodes,
property trees, large values).

A create is one Aspen transaction: the name's registry entry, the index hosts, the register, the index catalog and the
root, so no name resolves to nothing. The registry insert requires the revision of the registry node it goes into, so
of two creates racing for one node only one commits. The other aborts, its allocations never applied, and is tried
again (up to 5 attempts): its name check then fails `DatabaseNameInUse` when the winner took the same name. An attempt
of unknown outcome is not retried, as it may still commit; the registry then says whether it did, or whether another
create holds the name (`DatabaseNameInUse`).

### Vertices

A vertex is one DataObject holding a protobuf record: id, label, the creating transaction's token, its properties and
its edges.

- **Properties** are embedded while they fit 128 KiB (default). Beyond that, all of them move into a property tree (an
  Aspen TKVL whose root lives in its own small host object) and stay there.
- **Edges** are embedded as two lists of copies (outgoing and incoming) while the vertex fits the object limit (the
  allocator's `maxObjectSize`, at most Aspen's 8 MiB object cap). Beyond that, all edges move to two singly linked **overflow lists** of
  DataObjects, one per direction. New copies go into the list head; a full head gets a new head in front of it.

### Edges

An edge is stored twice: a copy in its outgoing vertex and a copy in its incoming vertex. Each copy holds the edge id,
label, the other end's pointer and id, the creating token, and the edge's properties (embedded up to 32 KiB, otherwise
the pointer of a property tree shared by both copies). Property values over 64 KiB are stored in their own objects
(shared by both copies for edges), up to an absolute 8 MiB (Aspen's object cap). Labels and endpoints never change after creation.

So a vertex and its adjacency are read in one object read in the common case, and walking a vertex's neighbours needs
no extra reads.

### Indexes

Four KeyValue TKVLs: vertex id → vertex pointer, edge id → outgoing vertex pointer, vertex label → label host, edge
label → label host (each label host roots a tree of the ids with that label, each id → the same pointer as its index
entry). Every index and label tree entry of a vertex or edge also holds its creating token, the one its record or copies
hold, so an entry tells which vertex or edge it names even after the id has been used again. Databases created before
entries held the token must be recreated. Removing a vertex or edge overwrites its id's entry with a tombstone carrying
the removing transaction's token instead of deleting the key; readers treat a tombstone as absent. Tombstones are
deleted once they are safe to delete (see "Deleting tombstones"). Property indexes are trees of their own ("Property
indexes").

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

`foreachVertexLabel` and `foreachEdgeLabel` list the labels, each once, in unsigned UTF-8 byte order (the order of the
label index's keys), one label at a time. They walk the label index, so a label whose tree is empty and not yet swept
may be listed. In a transaction the listing also holds each label of a vertex (edge) the transaction creates that the
committed listing lacks, merged in order. They record nothing in the read set: a transaction that commits after another
adds a new label does not conflict.

### The removal register

One KeyValue object per database naming the vertices whose durable removal (below) is still running. Every read, walk
and commit treats an edge copy whose other end the register names as absent, and every edge index lookup skips an
entry naming such an end. Such a dangling copy belongs to the removal's task alone: a commit never removes or rewrites
it, even when its id has been used again for a new edge that the commit removes or whose properties it changes in the
same vertex.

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
   which `DeletableTreeRootManager` raises too); the catalog key of a label whose property indexes it maintains
   changed since it was read (a definition changed); or a unique index key it read changed. The next attempt reads
   afresh and writes past it.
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

Aspen rejects, when it builds a transaction, any that would send one store more than 32 MiB (63 bytes, the serialized
transaction description and each object update plus 30 bytes), failing `TransactionSizeLimitExceeded`; stores no longer
drop such a transaction silently. Every commit sums what it writes (whole objects regardless of IDA, index and tree
batches, a fixed allowance per object touched) and must stay within `maxTransactionBytes`, 24 MiB by default, which keeps
it under that limit and drives the fallbacks. The sum does not count the transaction description or the 30 bytes per
update, so `maxTransactionBytes` may not exceed 24 MiB (`Limits.MaxTransactionBytesLimit`): 32 MiB less an 8 MiB reserve
(one object cap), which covers the description of tens of thousands of objects. `create` refuses a larger budget with
`InvalidConfig`. If Aspen still refuses a commit with `TransactionSizeLimitExceeded` it reaches the caller as that error
and is not retried. The fallbacks, in order:

1. Plan normally.
2. Re-plan without unlinking emptied overflow nodes (an empty node may stay in a list; a later commit with room
   unlinks it).
3. If any vertex removal was inline, re-plan with every removed vertex durable.
4. Fail `TransactionTooLarge`; the caller splits the transaction.

The budget must be at least two largest objects plus four index nodes, which is what one edge operation may write, so a
single-edge change always fits.

### Removing a vertex

A vertex removal is **inline** when it touches at most 1000 objects (`AttemptPlanner.removalSize`) and the plan fits
the budget: its edges' copies in every neighbour, their index and label entries, their property index entries (each
counted as one object), property trees and large values, and the vertex's own objects all go in the one transaction.

Otherwise it is **durable**. The commit tombstones the vertex's index entry, removes its label entry, adds it to the
register (from which point its edges disappear from every read and commit) and enrolls one Aspen system durable task for
all the vertices the commit removes durably. The task id comes from the token and the vertices' object pointers, so a
retry after an unknown outcome never enrolls twice. Hosts run the task (`VertexCleanupTask`): in budgeted batches it
removes each edge's copy from the neighbour, the edge's entries and tree, then rewrites the vertex so its lists record
the progress. An entry is removed only while it holds the creating token of the vertex's copy: an id used again for a
new edge meanwhile keeps that edge's entries. The edge's entries include those of the property indexes of its label
that commits maintain: a batch reads the edge catalog key of each label among the copies it may take (one read of the
catalog) and guards that of each label it takes, shared, at its revision as read or absent, so a definition change
makes it race. For each such index it reads the key of the edge's value (from the vertex's copy, or the property tree
it reads whole to delete) and deletes it at its revision as read when the entry names the edge (id and creating
token); any other key it read is guarded as read, absent or at its revision, as a commit binds an old value's key,
so a build step entering the edge after the batch's read fails the batch. A unique value a commit claimed from the
dangling edge meanwhile names another edge, and stays. The deletes and guards count in the batch's byte estimate.
A neighbour is read only as far as the node holding its copy, and a neighbour itself being removed durably is not read
at all: its own task deletes its copy. The last batch deletes the vertex's objects and its register entry.
Every batch writes the vertex, and each neighbour object it changes, at their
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

## Property indexes

A property index maps the values of one property key of one vertex label, or of one edge label, to the vertices or
edges holding them, so a lookup by value walks the index instead of scanning the label. Indexes are declared, one per
(label, property key) of each kind, unique or not, at most 64 per label of each kind
(`IndexCatalog.MaxIndexesPerLabel`); an index's kind is its `IndexedElement`, `Vertex` or `Edge`. Vertex labels and
edge labels are apart: a vertex label and an edge label of one name are unrelated. A value is opaque bytes: an exact
lookup compares bytes and a range lookup orders by unsigned bytes, so the caller encodes equal values identically and,
for ranges, in order.

An index is never stale: a commit that changes what an index holds changes the index in its own Aspen transaction.
Adding or removing an edge, setting or removing an indexed property of one, and removing a vertex inline (its edges go
with it) all maintain the edge indexes of the edges' labels. The one exception is a durable vertex removal, whose commit
stays small however many edges the vertex has: its edges' entries stay until the removal's cleanup task deletes them.
Those edges dangle (their end is in the removal register, "The removal register"), and every edge lookup reads the
register and skips an entry naming a registered end, so no lookup yields them. For this an edge's entry carries
everything a lookup yields and both ends' pointers, so a lookup builds an `Edge` from the entry alone, reading neither
end. Edges are otherwise indexed as vertices are; the sections below say where they differ.

### The catalog

The definitions live in the index catalog, one KeyValue object per database from the index allocator, created with the
database; the root names it under its required `index-catalog` key. Its keys have namespaces:

- `0x00` (`IndexCatalog.GenerationKey`) is the generation, an 8-byte counter created with the catalog.
- A vertex label with at least one definition has the key `0x01` followed by the label's UTF-8 bytes; an edge label,
  `0x02` followed by its bytes (`IndexCatalog.labelKey`). The value is an `IndexDefinitions` record
  (`amoebagraph.proto`), the same for both: for each index, the property key, `unique`, a UUID naming the index, the
  pointer of its tree's host, and its state, `Building`, `Ready` or `Failed(reason)`. A label with no definitions has
  no key. As every label key starts with `0x01` or `0x02`, no label can be mistaken for the generation, nor a vertex
  label for an edge label.

Every catalog write (a declaration, a drop, a build writing `Ready` or `Failed`) writes the label's key at its revision
as read, or `DoesNotExist` when it was absent, and in the same update rewrites the generation key, advanced by one,
under a `KeyRevision` requirement at its revision as read. That requirement is the transaction's pin. The label key's
own requirement cannot be one when the key was absent (`DoesNotExist` is no pin): without the generation, the replay
of a label's first declaration after a drop of it could commit again and bring the dropped definition back. It also
serialises catalog writes of every label: two writes from one generation cannot both commit. They are rare
administrative operations.

Graph commits never write the catalog; they guard the keys of the labels they touch (below), and any number of guards
of one key go together. So writers of one label never collide over its definitions, and a change of a definition
bounces the label's in-flight writers once: their guards fail, and their next attempt reads the new definitions. A key
per label in one object was chosen over the alternatives: definitions in the root would bounce every writer at each
root write, definitions beside the label's key in the label index would go when the sweep deletes an empty label, and
one object locked whole would bounce every vertex writer of the database at any change. The catalog holds at most what
the index allocator's KeyValue nodes do (`NodeAllocator.nodeSizeLimit`, else the allocator's `maxObjectSize`); a
declaration that would exceed that, or give a label more than 64 indexes, fails `IndexCatalogFull`. Should that bind,
the way out is a catalog tree, which Aspen's key guards also cover.

### Index trees and their keys

Each index is a KeyValue TKVL of index-sized nodes in unsigned byte order (`ByteArrayKeyOrdering`), rooted under `root`
of its own host object from the index allocator, with a root manager of its own, `IndexTreeRootManager` (on
`DeletableTreeRootManager`, so that pending finalization actions of a dropped index's tree complete). The declaration
creates the host with the tree's first node already in place, empty, and with the build's progress under the host's
`build` key. Inserts into a tree that has a node go into its nodes, so neither a commit's nor a build step's index
batch writes the host object, and a build step can update the `build` key, its pin, in the same transaction as its
batch (an Aspen transaction updates each object at most once).

- **Non-unique key:** `escape(value) ++ 00 00 ++ id`, where `escape` turns each `0x00` byte into `0x00 0xFF`. The
  terminator `00 00` never occurs inside an escaped value and sorts below every continuation of it, so under unsigned
  byte order the keys are ordered by value, then by id, and no value's entries are a prefix range of another value's.
  A length prefix was rejected: it orders by length first, which breaks range lookups. A vertex index's value is a
  `LabelEntry`: the vertex's pointer and creating token.
- **Unique key:** the value itself, which needs no escaping with one key per value. A vertex index's value is a
  `UniqueEntry`: the vertex's id, pointer and creating token. Value and id, as for non-unique indexes, was rejected:
  proving that no other vertex holds a value would need a guard over a range of keys, and Aspen's guards cover single
  keys. Keyed by the value alone, a new value is claimed under `DoesNotExist`, as ids are in the id indexes.
- **Edge entries:** an edge index's keys are the same, with the edge's id; its value, unique or not, is an
  `EdgeIndexEntry`: the edge's id (needed in a unique entry, kept in both for one record), its out vertex's id and
  pointer, its in vertex's id and pointer, and its creating token. The label is the index's. A lookup builds
  `Edge(id, label, outId, inId)` from it and tests both pointers against the removal register.

An entry always holds the vertex's or edge's creating token, the one in its record or copies, whichever commit or build
wrote it.

There are no tombstones in index trees: removing an entry deletes its key. Tombstones in the id indexes make the replay
of a create-only commit fail; index entries are written in the same transaction as the id index entry, whose tombstone
already does that. So the tombstone sweep, the queue and `Recognition` leave index trees alone.

### Limits

`DatabaseConfig.indexedValueLimit`, 256 bytes by default and fixed at creation, is the largest value an index holds.
`Limits.from` requires it to be at most `embeddedValueLimit`, so a value stored in its own object is never indexed and
no commit reads a large value's object to remove an entry; and it requires the index node size to be at least
`indexNodeFloor` of the largest non-unique key, `2 * indexedValueLimit + 2 + propertyKeyLimit` bytes (a value whose
every byte is escaped, the terminator, the longest id), holding the largest edge index entry (three ids of up to
`propertyKeyLimit` bytes, two pointers and a token; `Limits.requiredIndexNodeFloor`). The defaults fit the 256 KiB
default nodes; values much over 1 KiB need a smaller key limit or larger nodes. The default node size is 256 KiB
because the floor must cover the largest edge index entry at the default 16 KiB key limit.

A commit that gives an indexed property of a `Building` or `Ready` index a larger value, by setting it or by adding a
vertex with it, fails `IndexedValueTooLarge`: an index never leaves a value out or hashes it, and no retry fixes this.
An old value over the limit (a large one included), stored before the index was declared on a vertex its build has not
reached, has no entry: commits treat it as unindexed, and the build fails the index when it reaches it.

### Commits

Each attempt of a commit that adds or removes a vertex, or sets or removes a vertex's property, reads the catalog key of
each such vertex's label (the label it is created with, or the label read), once per label. Likewise a commit that adds
an edge, removes one (directly, or with a vertex it removes inline), or sets or removes an edge's property reads the
edge catalog key of each such edge's label. The keys come from one read of the catalog; a commit with none of these
operations reads none. For each `Building` or `Ready` index of the label the planner works out the vertex's (or
edge's) old and new value, and plans a change only where they differ. Edges are maintained as vertices are, below,
with "vertex" read as "edge", but for the differences noted:

- The old value comes from the vertex as read, and from its property tree as read when its properties are in one: the
  whole tree for an inline removal, the changed keys for a property change. A large value, or one over the limit,
  counts as no value. An edge's comes from its copy as read (the copy the commit rewrites, or the removed vertex's
  copy for an edge removed with it), or from its property tree as read: whole for a removal, the changed keys for a
  property change.
- The new value comes from the operations.

The commit then stages, beside its other writes:

- **A guard of each catalog key read**, a standalone shared `SharedKeyGuard` at the key's revision as read, or absent
  (`IndexCatalog.guard`). A guard that fails is a collision, not a `ReadConflict`, as the catalog is no part of what
  the caller read: the next attempt reads the definitions again and maintains the indexes it then finds.
- **One batch per index tree**, counted in the byte budget. A non-unique index deletes the old value's key and
  inserts the new value's key. The planner reads the old value's key, and the commit binds it as read: it deletes it
  at its revision as read, or guards it absent (shared) when it was read absent. The vertex's property changes are
  serialised by the object holding the property (the vertex, or the property tree node), written at its revision as
  read, but that alone does not cover the index: a build step only shared-locks that object, which leaves its
  revision as it was. A step that read the vertex before the commit and entered the old value after the planner read
  its key would commit inside the commit's window, and an unbound delete (Aspen drops a delete of a key absent at
  staging) would leave its entry behind, naming a value the vertex no longer holds or a removed vertex. Bound, the key
  makes the two collide whichever commits first (see "A build racing a commit" below). A vertex removed and created
  again in one transaction, under one label with one value, deletes nothing: the insert overwrites its entry, and the
  key gets no other requirement. Each key gets one requirement per transaction. Unique indexes are below. An edge's
  entry is an `EdgeIndexEntry`: its id, its ends' ids and pointers (the commit's for a vertex it creates or changes,
  otherwise as the edge was read) and its creating token. An edge's property changes are serialised by both its
  copies, or by its property tree node, as the build step's locks assume.
- **A guard of the vertex's id-index key**, for an existing vertex the commit does not remove whose indexed values it
  changes: shared, at the key's revision as read, in the vertex index batch (a key the batch writes is covered by
  that write). A durable removal tombstones the key but writes neither the vertex nor its property tree, so without
  the guard a commit that read the vertex before the removal could insert an entry of a removed vertex after it.
  Likewise **a guard of the edge's id-index key**, for an existing edge the commit does not remove whose indexed
  values it changes, in the edge index batch: the edge's removal and the durable cleanup of an end both tombstone it.
- **For a vertex removed durably**, its entries are deleted in the removal's own commit, not by the cleanup task, so
  lookups never see a removed vertex. The commit reads each indexed key's value from the vertex, or from the property
  tree node holding it (or where it would go), and shared-locks the vertex and each such node at its revision as read;
  for a property tree with no node it guards the tree's root key instead. An object the transaction already writes or
  checks for its read set is left to that. A change of an indexed value racing the removal therefore collides with it
  whichever commits first: the removal's lock fails if the change committed first, the change's id-key guard fails
  if the removal did. An inline removal needs no locks: it deletes the objects the values were read from, at their
  revisions as read. A durable removal plans no change of its edges' entries: those edges dangle, hidden from
  lookups, and the cleanup task deletes their entries with their other entries ("Removing a vertex"). The edges the
  operations name, which the commit removes inline beside the durable removal, have their entries deleted in the
  commit, as it tombstones their id-index keys.

A replay after an unknown outcome reads afresh and computes the same deletes and inserts, which are idempotent, but for
a unique insert, below.

### Unique indexes

The planner reads the keys of a change's old and new values. The rules below hold for edges too, "this vertex" read as
"this edge" (same id, same creating token); an edge's entry is an `EdgeIndexEntry` there as well.

- **The old value's key** is deleted, at its revision as read, only when its entry names this vertex: the same id and
  the same creating token. Otherwise it is not written, but guarded as read (shared): absent, or at its revision when
  another vertex's entry holds it, as a non-unique old key is bound, and for the same reason. Not deleting matters
  during a build: a vertex not yet indexed may share a value with an indexed one, whose entry must stay; if it still
  holds the value when the build reaches it, the build finds the duplicate and fails the index. A key the commit
  writes anyway (a value moved between vertices) is bound by that write and not guarded too.
- **The new value's key**, read absent, is inserted under `DoesNotExist`. Read held, it is inserted at its revision as
  read when its entry is this vertex's own (an earlier attempt of unknown outcome wrote it), or when another change of
  the same commit deletes it: a value moved between vertices in one transaction is one insert at the key's revision,
  not a delete and an insert. **A value held by a dangling edge is free**: a key whose entry names an edge with an end
  the removal register (as the attempt read it) names is inserted at its revision as read too. Such an edge is absent
  to every read and lookup, and may stay so for as long as its vertex's cleanup takes; the write at the key's revision
  makes a later delete of the key by that cleanup, at the revision it read, fail. Any other holder, or two changes of
  the commit claiming one value, fails `UniqueValueInUse` at once, before anything is staged.
- At staging, a new key taken since it was read is read again: another vertex's entry, or a live edge's, fails
  `UniqueValueInUse`; anything else, like a key changed since it was read or an edge's that dangles in the register
  read afresh, is a collision, whose retry claims a dangling edge's value.

Writes at a key's revision as read and inserts under `DoesNotExist` serialise the writers of one value. No retry fixes
`UniqueValueInUse`. As with `IdAlreadyInUse`, it becomes `ReadConflict` when the caller's reads are no longer current
(the caller decided on a state that is gone), and `CommitOutcomeUnknown` after an attempt of unknown outcome, as the
value may be one that attempt gave up, another transaction taking it since. `IndexedValueTooLarge` becomes
`CommitOutcomeUnknown` too after such an attempt: the value may be one that attempt stored before the index was
declared.

### Declaring and building

`declareIndex(label, key, unique, element)` declares an index on a vertex label (`element` `Vertex`, the default) or an
edge label (`Edge`); the two namespaces are apart, so a vertex label and an edge label of one name are unrelated. It
refuses a label or key over `propertyKeyLimit` before any I/O, then is one Aspen transaction: it allocates the index
tree's host, writes the label's catalog key with the definition added as `Building` (the generation pin, above), and
enrols an `IndexBuildTask` whose task id is the index's UUID. It fails
`IndexAlreadyExists` if the label has an index on the key, and `IndexCatalogFull` as above. An aborted attempt is tried
again, reading afresh, up to 5 times; one of unknown outcome fails `CommitOutcomeUnknown`.

`IndexBuildTask` is an Aspen system durable task, run by the hosts. Its state, fixed at enrolment, names the database,
the label, the key, the index and the element kind. Its progress is a `BuildProgress` record under the index host's
`build` key: whether the build started, the host of the label's tree, the last label tree key done, and the number of
vertices or edges indexed. The
catalog key is never written for progress, as that would bounce the label's writers. The first step reads the label's
tree host as it is then and stores it in the progress (a label with no tree has nothing to index: the index becomes
`Ready`). Each later step reads the catalog key (a definition gone, `Ready` or `Failed` ends the task), the progress,
and the next batch of up to 100 entries of the label's tree, then each entry's vertex. A vertex deleted, of another
creating token than its entry, or whose id-index key, read after it, no longer names it, is skipped; so is one without
the key. The value is read from the vertex or from the property tree node holding it. Then one transaction:

- shared-locks each vertex, and each property tree node holding a value, at its revision as read, so it commits only
  if the values are still those read (property trees are DataObject trees, which key guards do not cover);
- guards each vertex's id-index key at its revision as read, shared, as a durable removal tombstones that key and
  writes nothing else the step locks;
- guards the label's catalog key, so a drop or a failure of the index stops it;
- inserts the entries: plain inserts for a non-unique index; for a unique one, under `DoesNotExist`, but none for a key
  already holding this vertex's entry;
- updates the `build` key at its revision as read: the pin, so two runners never apply one step twice.

A step that races (a vertex changed since it was read) aborts and is run again with half the batch, down to one vertex,
and the full batch again after a success. Failures are retried forever: races logged at debug, anything else at warn
(rate-limited).

A value over the limit, two vertices of a unique index's batch with one value, or a unique key held by another vertex
that, read afresh, still holds the value, makes the index `Failed(reason)`, and the task ends. That write is a
transaction of its own (the catalog write and its generation pin) that also shared-locks the objects holding the
offending values at their revisions as read: a value changed since aborts it, and the step runs again. A unique key
held otherwise (the entry gone, or its vertex no longer holding the value) is a race. When the walk is done the last
step writes the definition `Ready`, in a transaction of its own, and the task ends.

Commits made during the build maintain the index as they do a `Ready` one, so an entry the build has not reached is
either absent or already written by a commit, and the build writing it again writes the same entry.

**A build racing a commit** that changes or removes a vertex the step enters collides with it in either order:

- *The commit commits inside the step's window* (after the step read the vertex, before it commits). The commit
  writes the vertex or its property tree node at the revision both read, or, removing it durably, tombstones its
  id-index key: the step's shared lock or key guard fails, and the step runs again, reading the new state.
- *The step commits inside the commit's window* (after the commit's planner read the old value's index key, before
  it commits). The step's lock writes no revision of the vertex, so the commit's own write of it still succeeds; but
  the step wrote the old value's key, which the commit binds as read (deleted at its revision, or guarded absent or
  at its revision). The commit fails, at staging or as `TransactionAborted` at commit, a collision, and its retry
  reads the step's entry as this vertex's own and deletes it.

Neither order leaves an entry of a value the vertex no longer holds, or of a removed vertex.

**The label tree can be deleted during a build.** A build that finds the host of the label's tree deleted ends its
walk. The sweep deletes only an empty tree, and the host was read after the declaration, so the tree was emptied after
the declaration: every vertex in a newer tree of the label was added since, and commits maintained its entries.

**Busy vertices can delay a build.** Each step locks whole vertex objects. A vertex rewritten faster than one read and
one commit, such as a hub whose edges are still embedded, can delay it, the liveness risk the durable removal's cleanup
has too.

**Building an edge index** (`EdgeBuildStep`) walks the edge label's tree the same way, and reads the removal register
after the progress. For each entry it reads the outgoing vertex the entry names and finds the edge's out copy of the
entry's creating token, embedded or along the out overflow list from its head as far as the node holding it. An edge
with no such copy, whose edge id-index key no longer names it (live, of that vertex and token), with an end the
register names (dangling: lookups hide it, and its cleanup may already have passed), or without the key is skipped.
The entry is an `EdgeIndexEntry` (edge id, out id and pointer, in id and pointer, token). The step's transaction
shared-locks the object holding each out copy (the vertex or the overflow node; once each, a step that read one at two
revisions raced) and each property tree node holding a value: every change of an edge's embedded properties, and its
removal, rewrites both copies; a change in its tree rewrites the node; a copy moved between overflow nodes rewrites the
node it leaves. It guards each edge's id-index key at its revision as read, shared, and the edge catalog key, and
updates the `build` key, its pin. In a unique index a key held by a dangling edge is overwritten at its revision as
read, as a commit claims it; a key held by a live edge that, read afresh with the register read afresh, holds the value
fails the index. Commits maintain edge indexes, unique ones included, while they build (above, "Commits"), so an
entry the build meets names an edge that holds its value or one that dangles, and a step does not keep racing on it.
A step racing a durable cleanup of an edge it enters never leaves the edge's entry behind: a cleanup batch committing
inside the step's window tombstones the edge's id-index key (and rewrites the object holding its out copy), so the
step fails; a step committing inside the batch's window writes a key the batch bound as read, so the batch fails and
its next run deletes the entry; a step committing before the batch reads is read and deleted.

`listIndexes()` yields each definition's element kind, label, key, unique flag and state, vertex indexes first, and for
a `Building` index the vertices or edges indexed so far, read from its host (none if the host was deleted under the
read: the index was dropped).

### Dropping

`dropIndex(label, key, element)` is one Aspen transaction, retried as a declaration is: it removes the definition from
the label's catalog key at its revision (deleting the key if it was the last), with the generation pin, and enrols an
`IndexDropTask` whose task id is derived from the index's UUID (not the UUID itself, as the build's task may still
exist). It fails `IndexNotFound` if the label has no index on the key. A running build finds the definition gone at
its next step, or its catalog guard fails, and ends; commits in flight collide on their guards, and their next attempt
leaves the index alone.

`IndexDropTask` deletes the tree in steps of up to 100 nodes. Its state, fixed at enrolment, names the database, the
index's host and the element kind. Its progress is a `DropProgress` record under the host's `drop` key: the leftmost
node of every tier, the tier being deleted and its next node. The first step finds the leftmost nodes by descending from
the root. Deletion runs tier by tier along the right links from each tier's leftmost node, tier 0 first, then each tier
upward, and the host last. The links of tier 0 reach every node there is, a node split off but not yet entered in the
tier above (its finalization action still pending) included, which a walk down from the root would leak; and no step
reads a tier again to find another's nodes. A join deletes a node by merging it into its left neighbour, which the drop
has deleted already, or, if the join committed first, the links the drop reads skip it.

Each step deletes its nodes at their revisions as read and writes the next position under `drop` at the key's
revision as read (absent at the first step): that write is the step's pin, so two runners never apply one step twice,
and a racing write of a node aborts one transaction or the other. A tree that grew a tier since the position was stored
(a pending split made a new root) has the new tiers added to the position. The step that deletes the last nodes
deletes the host too, at its revision, its root key's revision and the `drop` key's, all as read, so a tree growing
after that read fails it. Only a read of the host that proves its deletion finishes the task: a node found deleted
anywhere else is a race, and the step is run again from the stored position. Nothing reads a dropped tree but pending
finalization actions, which `IndexTreeRootManager` lets complete on a deleted tree.

### Lookups

`GraphDatabase` and `GraphTransaction` offer:

- `foreachVertexWithValue(label, key, value)(fn)`: each vertex of `label` whose `key` is `value`, in id order;
- `foreachVertexInRange(label, key, from, to)(fn)`, with `Bound(value, inclusive)` bounds and `None` for an open side:
  each vertex whose value is within them, in value order, then id order.

`fn` runs on one vertex after the previous one's future completes. A lookup reads the label's catalog key, fails
`IndexNotFound` when the label has no index on the key and `IndexNotReady` when it is `Building` or `Failed`, then walks
the index tree between the keys of its bounds a node at a time, as label walks do. Each `Vertex` (id and label) comes
from the entry, without reading the vertex. An index dropped during the walk, its tree deleted by the drop task
before the walk reads a node, fails the lookup `IndexNotFound` (the catalog, read again, no longer holds it), as it
would have once the drop committed.

`foreachEdgeWithValue(label, key, value)(fn)` and `foreachEdgeInRange(label, key, from, to)(fn)` look up the edges of an
edge label the same way, in the same orders, reading the label's edge catalog key. Each `Edge` (id, label, out and in
ids) comes from its `EdgeIndexEntry`, reading neither end. Before its walk the lookup reads the removal register once,
and skips each entry whose out or in pointer it names: the entries of a durably removed vertex's edges, which stay
until its cleanup deletes them. A vertex registered after that read is one whose removal committed during the lookup,
which, not isolated, may or may not see it.

A lookup records nothing in the read set, and is not isolated: a change committed during it may or may not be seen. In
a transaction the buffered writes are overlaid, as `walkVertices` does: each vertex the transaction adds, removes, or
whose properties it changes is shown only if, as the transaction leaves it, it has the label and a value within the
bounds, at its place in the index's order; it is hidden wherever the committed lookup had it otherwise. The buffered
operations are expanded afresh for each lookup, the vertex removals' expansion included, and those vertices read, with
reads that record nothing, so a lookup never adds to what the commit validates nor makes it fail `ReadConflict`. A
vertex whose operations would fail `commit` fails the lookup; one they would fail as not found is absent. A vertex's
value is taken as the commit indexes it (`IndexKeys.indexable`, `checkIndexed`): a committed value no index holds,
large or over `indexedValueLimit`, is no value, and a value the transaction gives the key over that limit, on a
vertex of the lookup's label, fails the lookup `IndexedValueTooLarge`, as the commit would. Until its
commit fails, a transaction may show two vertices with one value of a unique index.

Edge lookups in a transaction (`foreachEdgeWithValue`, `foreachEdgeInRange`) overlay its writes the same way, with one
merge shared with vertex lookups: each edge it adds, removes (directly, or with a vertex it removes, whose edges the
expansion lists), or whose properties it changes is shown, with its out and in ids, only if, as the transaction leaves
it, it has the label and a value within the bounds. Such an edge is read outside the transaction as every edge read is,
so one whose out or in vertex the removal register names reads as absent and stays hidden. Only the edge's own
operations are applied (`EdgeChange`), as `getEdge` and the walks apply them: an id added twice (`IdAlreadyInUse`)
fails the lookup and an edge they would fail as not found is absent, but the endpoints are not checked, so an edge added
to a vertex that does not exist, or is being removed durably, is shown and its failure (`VertexNotFound`) surfaces at
`commit`.

### Errors and commands

The new errors are `IndexedValueTooLarge` and `UniqueValueInUse` from commits, both failing at once as no retry can
fix them; `IndexNotFound` and `IndexNotReady` from lookups (`IndexNotFound` from a drop as well); and
`IndexAlreadyExists` and `IndexCatalogFull` from declarations.

The commands `declare-index <database> <label> <key> [--unique] [--edge]`, `list-indexes <database>` (each index's
kind, `vertex` or `edge`, then its label, key, uniqueness and state, with a build's progress) and
`drop-index <database> <label> <key> [--edge]` call the API above; `--edge` names an edge index, else the index is a
vertex index.

## Key trade-offs

| Choice | Gain | Cost |
|---|---|---|
| Whole-object rewrite of vertices and list heads | Simple; works on every IDA; one read for a vertex and its edges | Every edge insert rewrites up to 8 MiB per end; hub vertices are write hot spots |
| Both copies of every edge stored in its endpoints | Adjacency in either direction without index reads | Two objects written per edge change; edge properties embedded in both copies |
| Edge index points at the outgoing vertex, not the copy | Copies can move freely between nodes | Finding an edge by id scans the outgoing vertex's overflow list |
| One graph transaction = one Aspen transaction | Atomic, crash-safe, no partial state | Size is capped by the byte budget; large changes must be split |
| Optimistic validation with replay of blind writes | No locks; writes to unread objects retry automatically | Hot objects collide; bounded attempts end in `TooManyCollisions` |
| Tombstones in the id indexes | Create-only commits stay replay-safe without pins | A tombstone lives until the queue or a sweep deletes it, and a process that does not run the cleanup leaves its own to the sweeps of others |
| Durable removal of large vertices through a host task | Any vertex can be removed; the commit stays small | Cleanup is asynchronous; hosts need the jar; any transaction that read edges conflicts while a removal starts or ends |
| Commits into an existing label tree guard its label key | A label's empty tree can be deleted (by the sweep) without losing a racing insert | Every commit adding or removing a labelled vertex or edge in an existing label tree also stages a shared guard on the label index node holding the label key; guards do not collide with one another, so writers of one label do not collide over it, though the sweep's deletion of the key collides with them |
| One register object for removals in progress | One small extra read per edge scan | Bounded capacity; register changes conflict with every edge-reading transaction |
| Configuration fixed at creation | Stored objects always match the limits | Limits can't be tuned later |
| Index definitions in a catalog object, a key per label, which commits guard and never write | Writers of one label never collide over its definitions | A definition change (declaring, dropping, a build's `Ready` or `Failed`) bounces that label's in-flight writers once; each commit adding, removing or changing the properties of a vertex or edge reads its label's catalog key, one small read beside the vertex reads; catalog writes of every label serialise on the generation key |
| Non-unique index keys of value, then id | Exact and range lookups in one ordered walk | A popular value's entries are contiguous and new ids land among them, so writers of one popular value may share an index node and collide until it splits, as for label trees |
| Unique index keys of the value alone, claimed under `DoesNotExist` | Uniqueness checked by single-key requirements | Writers claiming one value contend, which is the intent |
| Values over `indexedValueLimit` refused, never left out or hashed | A lookup never gives a partial or wrong answer | Indexed values are small (256 bytes by default); larger ones need larger index nodes |
| Builds lock the vertices of each batch (for an edge index, the objects holding the edges' out copies) | A build never misses or undoes a change committed during it | A build batch briefly collides with writers of the vertices it indexes; a vertex rewritten faster than a read and a commit delays the build |
| Edge index entries carry both ends' ids and pointers | A lookup yields each `Edge` from its entry, reading no vertex | Larger entries (three ids, two pointers, a token), so a larger index node floor (256 KiB default nodes) |
| A durable vertex removal leaves its edges' index entries to its cleanup | The removal's commit stays small however many indexed edges the vertex has | Those entries linger until the cleanup task deletes them, hidden by one read of the removal register per edge lookup; the cleanup batch reads the edge catalog and writes into index trees; a unique value such an edge held is free to claim, so claims and builds overwrite its key |

## Ideal use cases

- Large graphs, distributed across an Aspen cluster, where most transactions touch a few vertices and edges.
- Workloads where collisions are uncommon: writes spread across many vertices rather than concentrated on a few.
- Read-heavy traversal: neighbour expansion reads one object per vertex for vertices with embedded edges, and lists of
  copies (with the other end's id) for larger ones.
- Applications that need strict atomicity and crash safety for multi-element changes without running a separate
  database server.
- Vertices of modest degree (up to tens of thousands of edges, depending on copy size) and properties of modest size.
- Finding vertices or edges by the value of a declared property, exactly or by range, such as a person by email
  address, or the `follows` edges created in a given week.

## Where it is not appropriate

- **Hub vertices with heavy write traffic.** Every edge added to or removed from a vertex rewrites its object or list
  head (up to 8 MiB), and concurrent writers to one vertex collide. Celebrity accounts, popular tags or global counters
  modelled as vertices become bottlenecks and see `TooManyCollisions`. Appending instead of rewriting is a Backlog item.
- **Heavy contention in general.** Concurrency control is optimistic: contended transactions retry and eventually fail
  rather than queue. Workloads where many writers update the same vertex, edge or property need to be restructured.
- **Very large vertices and edges.** A vertex with millions of edges spans many 8 MiB overflow nodes; finding one of
  its edges by id scans them, and removing it runs as a long background task. Properties are capped at 8 MiB per value;
  each object at 8 MiB. Large blobs belong elsewhere, referenced by id.
- **Frequent removal of hub vertices.** Durable removal is the rare path: it is slow, holds a register slot until done,
  stalls behind a neighbour whose node holding the edge's copy is rewritten faster than one read and one commit (when
  that neighbour's own writers barely progress), and its start and end conflict
  with every concurrent edge-reading transaction.
- **Large bulk transactions.** A transaction must fit the byte budget (24 MiB by default). Bulk loads and mass
  deletions must be split into many transactions.
- **Analytical whole-graph scans.** Walks are not isolated snapshots, and run one element at a time through the
  client. A walk of all edges reads every vertex and its outgoing list once, which is fine for occasional scans but not
  for analytics. Export to an analytics system instead.
- **Rich querying.** Vertices and edges can be looked up by the value of a declared property, exactly or by range,
  but there is no query language, no index of several keys, no lookup across labels, and no typed values: the caller
  encodes values so that their bytes compare as wanted.
- **Workloads with constant id churn.** A removed id leaves a tombstone, one index entry, until the writer's queue
  deletes it (minutes) or a sweep does, which is at least an hour after the removal. Ids removed faster than the
  cleanup deletes them, or by processes that do not run it, accumulate until the next sweep.

## Operational requirements

- Every client registers `GraphDatabase.typeFactories`; every Aspen host loads AmoebaGraph's jar, or durable removals,
  index builds and drops (`VertexCleanupTask`, `IndexBuildTask`, `IndexDropTask`) and the finalization actions of
  property, label and property index trees never run.
- `maxTransactionBytes` must be at least two object limits plus four index nodes, and at most 24 MiB (Aspen's per-store
  transaction cap less a reserve); `create` checks both.
- At least one frontend per database starts `startTombstoneCleanup`, or tombstones stay until someone runs the
  `sweep-tombstones` command. Every instance that runs it queues its own commits' tombstones; each also sweeps.
- Databases created before the removal register existed cannot be loaded and must be recreated.

## Open work

`Backlog.txt` lists what is known and not yet done: cleanup against a node rewritten faster than a read and a commit,
an index into overflow lists, changing limits after creation, and appending edges.
