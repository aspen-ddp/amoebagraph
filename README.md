# AmoebaGraph

AmoebaGraph is a graph database library written in Scala 3, built on [Aspen](https://github.com/aspen-ddp/aspen), a
distributed data platform. Vertices and edges carry properties and are stored in Aspen objects, and every change commits
as an Aspen transaction.

AmoebaGraph is primarily intended to be the storage backend for an easier-to-use frontend, such as
[Apache TinkerPop](https://tinkerpop.apache.org/), rather than to be used directly by applications. Its API is low-level:
transactions, typed identifiers and explicit index management. **Most end users will want
[amoebagraph-tinkerpop](https://github.com/aspen-ddp/amoebagraph-tinkerpop)**, a TinkerPop graph provider over this
library. It runs Gremlin traversals either embedded in a JVM application or through Gremlin Server, for clients in any
language with a TinkerPop driver.

## Building

Aspen is not published to a public repository yet. Run `sbt publishLocal` in an Aspen checkout first (and again after
any Aspen change), then:

    sbt test

The design is described in `docs/Design.md`; open work is in `Backlog.txt`.

## Using the library

### Registering AmoebaGraph's types

Aspen decodes some of AmoebaGraph's types by UUID: the finalization actions of property tree writes carry
AmoebaGraph's root manager, and the removal of a large vertex and the build and drop of a property index run as
AmoebaGraph's durable tasks (below). Both sides that run them must know the types:

- **Clients.** Every `AspenClient` used with a database registers `GraphDatabase.typeFactories` as its
  `userTypeFactories` (Aspen's `ClientSession.createAspenClient(session, userTypeFactories = ...)`, or the
  `userTypeFactories` argument of `SimpleAspenClient`).
- **Hosts.** Every Aspen host loads AmoebaGraph's jar: copy it (and any library it needs that Aspen does not include)
  to `<host-dir>/jars/<version>/` and start the host with `aspen host <host-dir> --load-jars=<version>`. The jar names
  its `AspenTypeProvider` in `META-INF/services`, which is how the host finds the types; see "Loading Your Types into
  Hosts" in Aspen's `docs/UsageGuide.md`.

### Creating and loading a database

```scala
import io.github.aspen_ddp.amoebagraph.{DatabaseConfig, GraphDatabase}

// One allocator (a storage pool or allocation group) for the index trees and one for vertices, edges and properties
val config = DatabaseConfig(indexAllocator = indexAllocatorId, nodeAllocator = nodeAllocatorId)

val created: Future[GraphDatabase] = GraphDatabase.create(client, "social", config)
val loaded: Future[GraphDatabase] = GraphDatabase.load(client, "social")
val names: Future[List[String]] = GraphDatabase.list(client)
```

`create` fails `InvalidConfig` when the allocators cannot hold what the configuration asks for, and
`DatabaseNameInUse` when the name is taken; `load` fails `NoSuchDatabase`. The configuration is fixed at creation.

`maxTransactionBytes`, the most one commit may write, must be at least twice the node allocator's object limit (at
most Aspen's 8 MiB object cap) plus four index tree nodes (`indexTreeNodeSize`): what a single edge operation may
write. It must also be at most 24 MiB, Aspen's 32 MiB per-store transaction cap less an 8 MiB reserve for the
transaction description, so that a commit within the budget is never refused by Aspen. With an 8 MiB object limit the
24 MiB default stops meeting the minimum once `indexTreeNodeSize` reaches about 2 MiB, and `create` then fails
`InvalidConfig`.

### Transactions

Writes are buffered in a `GraphTransaction` and committed together as one Aspen transaction. Its reads see its own
writes, and `commit` checks that everything the transaction read is still current. Ids are `GraphId`s (bytes; `TypedId`
builds them from ints, longs, strings, UUIDs and the like), and property values are bytes.

```scala
import com.google.protobuf.ByteString
import io.github.aspen_ddp.amoebagraph.{Direction, TypedId}

val alice = TypedId.StringId("alice").toGraphId
val bob = TypedId.StringId("bob").toGraphId

val tx = db.newTransaction()
tx.addVertex(alice, "person", Map("name" -> ByteString.copyFromUtf8("Alice")))
tx.addVertex(bob, "person")
tx.addEdge(TypedId.LongId(1).toGraphId, "knows", alice, bob)
tx.commit()   // a Future[Unit]; call it once per transaction

db.foreachEdge(alice, Direction.Out)(edge => Future.successful(println(edge)))
```

The database and a transaction offer the same reads (`GraphReads`): vertices, edges and their properties by id, a
vertex's edges by direction and label, and walks of every vertex or edge, or of those with a label.

`commit` fails:

- `ReadConflict` when something the transaction read changed before it committed. Nothing was committed; run the
  transaction's logic again in a new transaction.
- `TooManyCollisions` when every attempt collided with other transactions. Nothing was committed.
- `CommitOutcomeUnknown` when Aspen could not tell whether an attempt committed and no later attempt settled it. The
  transaction may have committed: check what is stored before doing its work again.
- `IdAlreadyInUse`, `VertexNotFound` or `EdgeNotFound` for writes the stored graph refuses.
- `TransactionTooLarge` when it would write more in one Aspen transaction than the database's byte budget
  (`DatabaseConfig.maxTransactionBytes`). Nothing was committed; split the transaction.
- `TooManyRemovalsInProgress` when it removes a large vertex while too many such removals are running. Nothing was
  committed; try again later.
- `IndexedValueTooLarge` when it gives a property that an index of the vertex's or edge's label covers a value longer
  than the database's `indexedValueLimit`. Nothing was committed.
- `UniqueValueInUse` when it gives a property that a unique index of the vertex's or edge's label covers a value
  another vertex or edge holds. Nothing was committed.

`removeVertex` removes a vertex of any size. One too large to remove in one Aspen transaction (more than 1000 objects
touched, or over the byte budget) is removed durably: the commit removes it
from the indexes, its edges disappear from every read and commit at once, and an Aspen system task removes them and the
vertex's objects afterwards. Aspen hosts run that task, which is one more reason every host must load AmoebaGraph's jar.

Writes over a size limit (`IdTooLarge`, `LabelTooLarge`, `PropertyKeyTooLarge`, `PropertyValueTooLarge`) fail the call
that buffers them, at once.

### Retrying conflicts

`withRetries` runs a function on a new transaction and commits it, running it again on another new transaction when it
or the commit fails `ReadConflict`, up to `maxAttempts` runs; then it fails `TooManyCollisions`. Any other failure,
`CommitOutcomeUnknown` included, fails at once. The function must do its work through the transaction alone, as it may
run more than once.

```scala
db.withRetries(): tx =>
  tx.vertexProperty(alice, "visits").map: current =>
    val n = current.fold(0)(_.toStringUtf8.toInt) + 1
    tx.setVertexProperty(alice, "visits", ByteString.copyFromUtf8(n.toString))
```

### Property indexes

A vertex or edge property can be indexed, one index per (label, property key) of each kind, unique or not, so that
vertices or edges are found by its value without a scan. Values are bytes: an exact lookup compares them, and a range
lookup orders them as unsigned bytes, so encode equal values identically and, for ranges, so that their bytes sort in
value order.

```scala
import io.github.aspen_ddp.amoebagraph.{Bound, IndexedElement}

db.declareIndex("person", "email", unique = true)   // Building until its build completes; listIndexes() shows it

db.foreachVertexWithValue("person", "email", ByteString.copyFromUtf8("alice@example.com")): v =>
  Future.successful(println(v.id))
// Ages stored as 4-byte big-endian ints, whose unsigned byte order is their order when not negative
val thirty = ByteString.copyFrom(java.nio.ByteBuffer.allocate(4).putInt(30).array())
db.foreachVertexInRange("person", "age", Some(Bound(thirty, inclusive = true)), None)(v => Future.unit)

// An edge index: edge labels have their own namespace, so "person" above and an edge label of that name are unrelated
db.declareIndex("knows", "since", element = IndexedElement.Edge)
db.foreachEdgeWithValue("knows", "since", ByteString.copyFromUtf8("2020")): e =>
  Future.successful(println(s"${e.id}: ${e.outId} -> ${e.inId}"))
```

`declareIndex` returns once the index is declared; an Aspen system task run by the hosts then indexes the vertices (or
edges) the label already has, while commits keep the index current. An edge lookup yields each `Edge` (id, label, both
ends' ids) from its index entry, without reading the edge's vertices; `foreachEdgeInRange` takes bounds as
`foreachVertexInRange` does. The edges of a vertex being removed in the background are never yielded, though their
entries stay until its removal finishes, and a unique value such an edge held is free for another edge to take. A lookup
fails `IndexNotReady` until the index is `Ready` (or after its build failed it, on a value over
`DatabaseConfig.indexedValueLimit`, 256 bytes by default, or a unique value two vertices or edges hold), and
`IndexNotFound` when there is no such index. Lookups are not isolated; a transaction's lookups show its own writes and
add nothing to what its commit checks. `dropIndex` removes an index, and a host task deletes its tree. `declareIndex`
and `dropIndex` take `element` (`IndexedElement.Vertex`, the default, or `Edge`). `declareIndex` fails
`IndexAlreadyExists` or `IndexCatalogFull` (64 indexes per label of each kind).

### Deleting tombstones

Removing a vertex or edge leaves a tombstone in the id index, which is deleted once it is safe to delete (see "Deleting
tombstones" in `docs/Design.md`). A long-running process starts the cleanup once per `GraphDatabase` instance:

```scala
val cleanup = db.startTombstoneCleanup()   // TombstoneCleanupSettings() unless given
// ... later
cleanup.stop()
```

It deletes the tombstones this instance's commits write a few minutes after each commit, and sweeps both indexes about
once a day (each delay is random, so servers drift apart) for the rest. `cleanup.sweepNow()` runs a sweep at once, and
`cleanup.queued` and `cleanup.dropped` count the tombstones waiting and those a full queue dropped. Starting a second
cleanup on a running instance fails `IllegalStateException`. Neither age in the settings may be below the floor, 2
minutes 22 seconds with Aspen's default transaction horizon (`TombstoneCleanupSettings.floor`).

A sweep also deletes each vertex or edge label no vertex or edge holds any longer: its tree, and its entry in the label
index. `db.sweepTombstones(minAge = 1.hour)` runs one sweep and yields a `SweepReport`: the keys examined, the
tombstones among them, and those deleted and skipped; then the labels read, and the empty labels deleted and skipped. It
fails `IllegalArgumentException` for a `minAge` below the floor.

## Command line

The `amoebagraph` program creates and lists databases, sweeps their tombstones, and manages their users and property
indexes. Each command finds the Aspen client config the way Aspen's own CLI does: `--config <file>` or
`--system <name>`, else the `ASPEN_CLIENT_CONFIG` or `ASPEN_SYSTEM` environment variable, else
`aspen-client-config.yaml` in the current directory or a parent (see "Selecting a system" in Aspen's
`docs/Operation.md`).

In a checkout, the `./amoebagraph` script runs it. It finds `java` through `JAVA_HOME` or the `PATH`, and caches the
runtime classpath from sbt under `target/`. It does that again when the build files change, after `sbt clean`, or when
`sbt publishLocal` replaces Aspen's jar. It does not compile: run `sbt compile` after editing, or set `ASPEN_COMPILE=1`.
The script may be linked onto the `PATH`, and relative paths in its arguments are read from the directory it is run in.

    amoebagraph create [options] <name> <allocator>
    amoebagraph list
    amoebagraph sweep-tombstones [--min-age <duration>] <name>
    amoebagraph add-user <database> <user>
    amoebagraph remove-user <database> <user>
    amoebagraph list-users <database>
    amoebagraph declare-index [--unique] [--edge] <database> <label> <key>
    amoebagraph list-indexes <database>
    amoebagraph drop-index [--edge] <database> <label> <key>

`<allocator>` is the name or UUID of a storage pool or allocation group. It holds the database's index trees and its
vertex, edge and property tree nodes, unless `--index <allocator>` or `--node <allocator>` names another for either.
A name already in use, an unknown allocator, and a configuration the allocators cannot hold each fail with a one-line
error.

The limits keep the library's defaults unless given, in bytes: `--vertex-embedded`, `--edge-embedded`,
`--property-tree-node`, `--index-node`, `--key-limit`, `--embedded-value` and `--absolute-value`. For example:

    amoebagraph create client.yaml --node bulk --key-limit 4096 social fast

`sweep-tombstones` deletes the database's index tombstones at least `--min-age` old (`90m`, `2h`; default 1 hour, at
least the floor above), and its empty label trees, and prints how many keys it examined, how many tombstones it met, and
how many it deleted and skipped, then how many labels it read, and how many empty ones it deleted and skipped. It may
run for as long as the indexes are large.

`add-user` adds a user to a database, or replaces the password of one already there. It reads the password from the
terminal, asking twice without echo, or from one line of standard input when there is no terminal, such as
`echo "$PASSWORD" | amoebagraph add-user client.yaml social alice`; there is no password argument, which `ps` and the
shell history would show. A running server sees the user within 10 seconds. `remove-user` removes one, and fails with
exit code 1 for a name that is not a user. `list-users` prints the names, one a line, or `No users`.

`declare-index` declares an index on property `<key>` of the vertices of `<label>`, or with `--edge` of the edges of
`<label>`, and `drop-index` drops one (`--edge` for an edge index; a vertex and an edge index may share a label and
key). `list-indexes` prints one index a line: its kind (`vertex` or `edge`), label, key, `unique` or `non-unique`, and
state (`Building` with the vertices or edges indexed so far, `Ready`, or `Failed` with the reason), separated by tabs.
