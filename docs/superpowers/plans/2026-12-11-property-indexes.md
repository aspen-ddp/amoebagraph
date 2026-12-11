# Property Indexes Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** add declared, never-stale vertex property indexes to AmoebaGraph, with exact and range lookups, background
builds, and commands. Also switch the label-key requirement and read validation to Aspen's shared key guards.

**Architecture:**
- Each index definition lives in a per-database KeyValue catalog object, with one key per label. Every vertex-changing
  commit guards its label's key with a shared `SharedKeyGuard`.
- Each index is a KeyValue TKVL under its own host. Its keys are order-preserving encodings of the value: escaped value,
  then id, for non-unique indexes; the raw value for unique ones.
- Commits update index entries in the same Aspen transaction as the data.
- A new Aspen system task builds an index over existing data. Another deletes a dropped index's tree.

**Tech Stack:** Scala 3, Aspen 0.6-SNAPSHOT (TKVL, `SharedKeyGuard`, durable tasks), protobuf, ScalaTest on Aspen's
`IntegrationTestSuite`.

**Spec:** `docs/superpowers/specs/2026-12-11-property-indexes-design.md`. Read it before any task. It is the authority;
this plan argues from it.

## Global Constraints

### Aspen rules
- Every Aspen transaction updates each object at most once, contains a pin, and stores the pointer of every object it
  allocates.
- Guards (`SharedKeyGuard`, `guardAtRevision`/`guardAbsent`) are not pins.
- A transaction can enrol only one system task.
- AmoebaGraph uses only Aspen's public API. No code goes under `io.github.aspen_ddp.aspen`. `AspenBoundarySuite`
  enforces this.

### Storage and limits
- Values are opaque bytes. An exact lookup compares bytes; a range orders by unsigned bytes. There are no typed values
  and no normalisation.
- `indexedValueLimit`: default 256 bytes, fixed at creation. It must be `<= embeddedValueLimit`.
- The index node size must be at least `Limits.indexNodeFloor(2 * indexedValueLimit + 2 + propertyKeyLimit)`.
- At most 64 indexes per label. A declaration whose encoded catalog would exceed the index allocator's KeyValue object
  limit fails `IndexCatalogFull`.
- Non-unique key: `escape(value) ++ [0x00, 0x00] ++ idBytes`. `escape` turns each `0x00` into `0x00 0xFF`. The value is a
  `LabelEntry` (pointer, creating token).
- Unique key: the raw value. The value is a `UniqueEntry` (id, pointer, creating token).
- Removing an entry deletes its key. Index trees have no tombstones.
- Progress lives under the `build` key of the index host. It is never written to the catalog key.

### Persistence and types
- Persisted records go in `src/main/protobuf/amoebagraph.proto`, which must not import Aspen's `codec.proto`.
- New Aspen types are registered in `impl/AmoebaGraphTypes` with fixed type UUIDs, which never change:
  - `IndexTreeRootManager`: `5b0f6f9e-3c0a-4f3e-9d6e-2a7c1e4b8d10`
  - `IndexBuildTask`: `9a4d2c71-6e8b-4b52-a1f3-0c5e7d9b2f64`
  - `IndexDropTask`: `e3c19b58-2f74-4d0a-8b6e-71a4c5d0f3b2`
- No existing database needs to load. The root's `index-catalog` key is required.

### Code style and process
- Scala 3 quiet syntax, indented if/then/else.
- Keep `docs/Design.md` current. Task 11 does the full rewrite; Task 1 corrects the label-guard text.
- Commit messages end with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- Tests must not be flaky. Run a full `sbt test` with a 100 s timeout per suite run as a sanity bound. Correctness comes
  first, then reliability, then speed.

## Review Focus

These are the failure modes that would most hurt a user if missed, with the expected behaviour and the task that pins
each one.

1. **A value that is a prefix of another, or contains `0x00` bytes.** An exact lookup of `"ab"` must not return `"ab\0"`
   or `"abc"`. A range must order `"ab" < "ab\0" < "ab\x01" < "abc"`. Pinned in Task 2 (key encoding) and Task 5
   (lookups).
2. **A vertex whose properties are in a property tree** (spilled past 128 KiB). Setting, removing or durably removing
   an indexed property must update the index exactly as for embedded properties, and a build must lock the tree node.
   Pinned in Tasks 6 and 8.
3. **A transaction that sets an indexed property and then removes the vertex**, or that sets the same key twice. Only
   the net result may reach the index. Pinned in Task 6.
4. **A unique value moved from one vertex to another in one transaction** (A: x→y, B: →x). This must commit and not fail
   `UniqueValueInUse`. Pinned in Task 7.
5. **Declaring an index on a label with no vertices yet, or one whose tree the sweep deletes mid-build.** The index must
   become Ready and stay exact. Pinned in Tasks 3 and 8.

---

### Task 0: Build against the current Aspen

**Files:** none changed.

- [ ] **Step 1:** Run `cd ../aspen && git log --oneline -1 && sbt publishLocal`.
  Expected: `[success]`, with HEAD at 86411baa or later.
- [ ] **Step 2:** Run `cd ../amoebagraph && sbt test`. Expected: all tests pass. This is the baseline; record the count
  in the ledger.

---

### Task 1: Shared guards for label keys and read validation

**Files:**
- Modify: `impl/DeletableTreeRootManager.scala`. Add the `prepareGuardEmpty` override.
- Modify: `impl/commit/ReadSet.scala`. In `ReadValidation.stageBatch`, read keys become guards.
- Modify: `impl/commit/IndexStaging.scala`. In `stageLabels`, the label key becomes a guard.
- Modify: `docs/Design.md`.
  - Correct the "Indexes" paragraph and the trade-off row: a label's writers collided before this change; with the
    guard they do not.
  - In "Transactions" step 4, the collision list stays.
- Test: `src/test/scala/io/github/aspen_ddp/amoebagraph/ConcurrencySuite.scala` and `LabelTreeRootManagerSuite.scala`.

**Interfaces:**
- Consumes: Aspen `TieredKeyValueList.prepareUpdates(..., guardAtRevision: List[(Key, ObjectRevision)],
  guardAbsent: List[Key])`; `Transaction.guardKeys(pointer, within: Option[KeyOrdering], items:
  List[SharedKeyGuard.Item])`; and `KVObjectRootManager.prepareGuardEmpty` in Aspen, as the model to copy.
- Produces: `DeletableTreeRootManager.prepareGuardEmpty()(using Transaction): Future[Boolean]`. It is shared, and is
  used by every guard on an empty label, property or index tree.

- [ ] **Step 1: Write the failing tests** in `ConcurrencySuite`, using the existing `commitRacing` and attempt counters.
  - `atest("concurrent commits adding vertices to one existing label all commit at their first attempt")`.
    1. Create label `person` with one vertex.
    2. Start 6 commits together, each adding one new `person` vertex.
    3. Count attempts per commit.
    4. Assert every count is `1`, and that `foreachVertexWithLabel("person")` yields 7.
  - `atest("two transactions that read one vertex, then each write another, both commit at their first attempt")`.
    Both read `a` with `getVertex(a)`. Each then sets a property on its own vertex (`b`, `c`). Commit both concurrently.
    Assert attempts `1` and `1`, and no `ReadConflict`.
  - Keep the existing `ReadConflict` tests unchanged: a key read and then changed must still fail.
- [ ] **Step 2:** Run `sbt 'testOnly *ConcurrencySuite -- -z "first attempt"'`. Expected: FAIL, with some attempt count
  above 1. If the tests pass before the change, the overlap is not exercised: make the commits overlap in flight (for
  example a `beforeCommit` barrier that releases every attempt together) until they fail on `main`'s code.
- [ ] **Step 3: Implement.**
  - **Read validation.** In `ReadValidation.stageBatch`, read keys the batch does not write move to guards:
    - `atRevision` (the read set's `unwritten` keys) goes to `guardAtRevision`.
    - `requireAbsent` (the `unwritten` absent keys) goes to `guardAbsent`.
    - `absentDeletes` stay `requireAbsent`, since the batch deletes them: a guard may not name a key the batch writes.
  - **Label key.** In `IndexStaging.stageLabels`, the caller's `requireAtRevision` for existing label keys goes to
    `guardAtRevision`. Add a `guardAtRevision: List[(Key, ObjectRevision)]` parameter to `stageBatch` beside
    `requireAtRevision`, and filter it like `requireAtRevision` against keys already read or written.
  - **Error mapping.** `KeyNotAtRevision`/`KeyNotAbsent` keep their mapping (`ReadConflict` for a read key, `Collided`
    via `TreeDeleted` for the label key).
  - **Empty trees.** Override `prepareGuardEmpty` in `DeletableTreeRootManager`, modelled on
    `KVObjectRootManager.prepareGuardEmpty`:
    - Read fresh (`readState(fresh = true, tolerateDeletion = false)`).
    - If the tree has a node, return `false`.
    - Otherwise call `tx.guardKeys(host, None, List(SharedKeyGuard.Item.Present(treeKey, rd.revision)))` inside
      `RootManager.updateInitialRoot` if that is how `prepareRequireEmpty` stages it, and return `true`.
    - Abort on `ConflictingRequirements`, as Aspen does.
- [ ] **Step 4: Add a test in `LabelTreeRootManagerSuite`.**
  `atest("prepareGuardEmpty guards an empty label tree without excluding another guard")`: two transactions each
  `prepareGuardEmpty` the same empty label tree, plus a pin of their own. Both commit.
- [ ] **Step 5:** Run `sbt test`. Expected: all tests pass, including the new ones.
- [ ] **Step 6:** Commit with the message `Shared key guards for label keys and read validation`.

---

### Task 2: Configuration, records, key encoding, the catalog object

**Files:**
- Modify: `DatabaseConfig.scala` and its proto message. Add `indexedValueLimit: Int = 256`.
- Modify: `impl/Limits.scala`. Add the checks.
- Modify: `src/main/protobuf/amoebagraph.proto`. Add the records below.
- Modify: `impl/records/RecordCodec.scala`. Add encode/decode for the new records.
- Modify: `impl/DatabaseRoot.scala`. Add the required `IndexCatalogKey = Key("index-catalog")`, and
  `indexCatalog: KeyValueObjectPointer`.
- Modify: `GraphDatabase.scala`.
  - `create` allocates the empty catalog object from the index allocator, in the create transaction.
  - Expose `private[amoebagraph] def indexCatalog: KeyValueObjectPointer`.
- Create: `IndexState.scala` in the root package (public).
- Create: `Bound.scala` in the root package (public).
- Create: `PropertyIndex.scala` in the root package (public).
- Create: `error/IndexedValueTooLarge.scala`, `UniqueValueInUse.scala`, `IndexNotFound.scala`, `IndexNotReady.scala`,
  `IndexAlreadyExists.scala`, `IndexCatalogFull.scala`.
- Create: `impl/index/IndexKeys.scala`.
- Create: `impl/index/IndexCatalog.scala`.
- Test: `DatabaseConfigSuite`, `impl/NodeFloorSuite` (or a new `impl/LimitsSuite`), new `impl/index/IndexKeysSuite`,
  new `impl/index/IndexCatalogSuite`, and `GraphDatabaseSuite`.

**Interfaces (Produces):**
```scala
// root package
enum IndexState:
  case Building, Ready
  case Failed(reason: String)
final case class Bound(value: ByteString, inclusive: Boolean)
/** @param indexed vertices indexed so far by the build; None unless Building */
final case class PropertyIndex(label: String, key: String, unique: Boolean, state: IndexState, indexed: Option[Long])

// error package, each `extends Exception` with a message naming its fields
class IndexedValueTooLarge(val label: String, val key: String, val size: Int, val limit: Int)
class UniqueValueInUse(val label: String, val key: String)
class IndexNotFound(val label: String, val key: String)
class IndexNotReady(val label: String, val key: String, val state: IndexState)
class IndexAlreadyExists(val label: String, val key: String)
class IndexCatalogFull(val size: Int, val limit: Int)

// impl/index/IndexKeys.scala
object IndexKeys:
  def entryKey(value: ByteString, id: GraphId): Key          // non-unique
  def uniqueKey(value: ByteString): Key
  def idOf(entryKey: Key): GraphId                            // non-unique key -> id
  /** First key at or after which a lookup from `from` starts */
  def lowerKey(from: Bound, unique: Boolean): Key
  /** Key strictly before which a lookup up to `to` stops */
  def upperKey(to: Bound, unique: Boolean): Key
  /** The key range of an exact lookup of `value`: (lowerKey(Bound(value, true)), upperKey(Bound(value, true))) */
  def exact(value: ByteString, unique: Boolean): (Key, Key)

// impl/index/IndexCatalog.scala
final case class IndexDefinition(propertyKey: String, unique: Boolean, uuid: UUID, host: KeyValueObjectPointer,
                                 state: IndexState)
/** A label's definitions as read, with the catalog key's revision (None: the key was absent) */
final case class LabelIndexes(label: String, definitions: Vector[IndexDefinition], revision: Option[ObjectRevision]):
  /** Definitions commits maintain: Building or Ready */
  def maintained: Vector[IndexDefinition]
  def find(propertyKey: String): Option[IndexDefinition]
object IndexCatalog:
  val MaxIndexesPerLabel: Int = 64
  def labelKey(label: String): Key                      // UTF-8 bytes
  def read(client: AspenClient, catalog: KeyValueObjectPointer, label: String): Future[LabelIndexes]
  def readAll(client: AspenClient, catalog: KeyValueObjectPointer): Future[Vector[LabelIndexes]]
  /** Guards the label's key at its revision as read, or absent (a standalone SharedKeyGuard; within = None) */
  def guard(catalog: KeyValueObjectPointer, read: LabelIndexes)(using Transaction): Unit
  /** Writes the label's definitions at the key's revision as read (DoesNotExist if absent); an empty vector deletes
    * the key. Pins the transaction */
  def stageWrite(catalog: KeyValueObjectPointer, read: LabelIndexes, definitions: Vector[IndexDefinition])
                (using Transaction): Unit
```

**Records** in `amoebagraph.proto`. The field numbers are a free choice.
- `IndexDefinition`: `property_key`, `unique`, `uuid`, `host`, `state` (enum BUILDING/READY/FAILED), `failure`.
- `IndexDefinitions`: `repeated IndexDefinition`.
- `UniqueEntry`: `id`, `pointer`, `token`.
- `BuildProgress`: `bool started`, `bytes label_host` (empty = no label tree), `bytes last_key` and `bool has_last_key`,
  `uint64 indexed`.

- [ ] **Step 1: Write the failing tests.**
  - **`IndexKeysSuite`:**
    - `entryKey(v, id)` ordering. For values `"" , "a", "a\0", "a\0\0", "a\1", "ab", "b"` and ids `"x","y"`, sorting
      the keys with unsigned byte order gives value order first (that list's order), then id.
    - `exact("a", false)` contains `entryKey("a", id)` for any id, and excludes `"a\0"`, `"ab"` and `""` entries.
    - `idOf(entryKey(v, id)) == id` for those values.
    - Bounds, non-unique. `lowerKey(Bound("a", false))` excludes every `"a"` entry and includes `"a\0"`.
      `upperKey(Bound("b", true))` includes every `"b"` entry and excludes `"b\0"`.
    - Unique: the same four bound cases over the raw values.
  - **`DatabaseConfigSuite`:**
    - `indexedValueLimit` defaults to 256 and round-trips through the config encoding.
    - `Limits.from` refuses `indexedValueLimit > embeddedValueLimit` with `InvalidConfig`.
    - It refuses an index node size below `indexNodeFloor(2*256+2+propertyKeyLimit)`.
    - It accepts the defaults.
  - **`IndexCatalogSuite`** (integration):
    - `read` of an absent label gives no definitions and `revision None`.
    - `stageWrite` then `read` round-trips two definitions with each state, `Failed("x")` included.
    - `stageWrite` with an empty vector deletes the key.
    - A `stageWrite` against a stale revision aborts.
  - **`GraphDatabaseSuite`:** a new database's root holds `index-catalog`, and `GraphDatabase.load` decodes it.
- [ ] **Step 2:** Run `sbt 'testOnly *IndexKeysSuite *IndexCatalogSuite *DatabaseConfigSuite *GraphDatabaseSuite'`.
  Expected: compile failure or FAIL.
- [ ] **Step 3: Implement** the interfaces above.
  - `IndexKeys`: apply `escape` to the raw value, then the terminator `0x00 0x00`, then the id's bytes
    (`ObjectReads.idKey(id).bytes`). Bound keys for non-unique indexes:
    - lower inclusive `x`: `escape(x) ++ 00 00`;
    - lower exclusive `x`: `escape(x) ++ 00 01`;
    - upper inclusive `x`: `escape(x) ++ 00 01`;
    - upper exclusive `x`: `escape(x) ++ 00 00`.

    Unique bounds:
    - lower inclusive `x`: `x`;
    - lower exclusive `x`: `x ++ 00`;
    - upper inclusive `x`: `x ++ 00`;
    - upper exclusive `x`: `x`.
  - `Limits.from` adds both checks with `InvalidConfig` messages that name the setting.
- [ ] **Step 4:** Run the same command. Expected: PASS. Then run `sbt test`. Expected: all tests pass.
- [ ] **Step 5:** Commit with the message `Index records, key encoding, catalog object and indexedValueLimit`.

---

### Task 3: Declaring, building and listing indexes

**Files:**
- Create: `impl/index/IndexTreeRootManager.scala`. It extends `DeletableTreeRootManager`, following
  `LabelTreeRootManager`, with type UUID `5b0f6f9e-3c0a-4f3e-9d6e-2a7c1e4b8d10`.
- Create: `impl/index/IndexTrees.scala`.
  - Opens an index tree: `def tree(client, host): Future[TieredKeyValueList]`.
  - Allocates a new host: `def newHost(client, indexAllocator, nodeSize)(using Transaction)`, through
    `Indexes.newTreeHost` with an empty map and `IndexTreeRootManager`.
  - Holds `BuildKey = Key("build")` and the `BuildProgress` read/write helpers.
- Create: `impl/index/IndexBuild.scala`, with one build step, described below.
- Create: `impl/index/IndexBuildTask.scala`. It is a `DurableTaskFactory` plus a `DurableTask`, following
  `VertexCleanupTask`, with type UUID `9a4d2c71-6e8b-4b52-a1f3-0c5e7d9b2f64`.
- Create: `impl/index/IndexAdmin.scala`, holding `declare`, `list` and `drop` (`drop` comes in Task 4).
- Modify: `impl/AmoebaGraphTypes.scala`. Register the two new types.
- Modify: `GraphDatabase.scala`. Add the public API.
- Test: new `IndexBuildSuite`, and `TypeProviderSuite`.

**Interfaces:**
- Consumes (from Task 2): `IndexCatalog`, `IndexDefinition`, `LabelIndexes`, `IndexKeys`, `IndexState`,
  `PropertyIndex`, and the errors.
- Produces:
```scala
// GraphDatabase
def declareIndex(label: String, key: String, unique: Boolean = false): Future[Unit]
def listIndexes(): Future[Vector[PropertyIndex]]      // sorted by (label, key)
// impl/index/IndexBuild.scala
enum BuildOutcome:
  case Continue, Finished          // Finished: Ready, Failed, or definition gone
object IndexBuild:
  /** One step of the build of index `uuid` of (label, key) in database `db`, indexing at most `batch` vertices */
  def step(db: GraphDatabase, label: String, key: String, uuid: UUID, batch: Int): Future[BuildOutcome]
// IndexBuildTask
object IndexBuildTask extends DurableTaskFactory:
  val typeUUID: UUID
  def initialState(database: UUID, label: String, key: String, index: UUID): Map[Key, Array[Byte]]
  def taskId(index: UUID): UUID = index
```

**Declaring.** `declareIndex` behaves as follows.
- **Validation:** label and key sizes as the existing limits require (`LabelTooLarge`, `PropertyKeyTooLarge`).
- **One transaction, retried up to 5 times on abort** with `CommitLoop`'s backoff, as `UserStore` does; an unknown
  outcome fails. The transaction:
  - reads the label's catalog key;
  - fails `IndexAlreadyExists` if (label, key) is present;
  - fails `IndexCatalogFull` if there would be 65 definitions, or if the encoded catalog content would exceed the index
    allocator's KeyValue object limit;
  - allocates the host with the `build` key holding `BuildProgress(started = false)`;
  - stages `IndexCatalog.stageWrite` with the new definition `Building` (this is the pin);
  - enrols `IndexBuildTask` with task id equal to the index UUID.

**A build step.** `IndexBuild.step` does the following.
1. Read the label's catalog entry. If the definition named `uuid` is absent or `Failed`, return `Finished`.
2. Read the `build` key and its revision.
3. If the build has not started, read the vertex label index's host for the label (`reads.labelHostRead`). Write
   `BuildProgress(started = true, labelHost = that host or empty)` at the key's revision, guarded by the catalog key,
   and return `Continue`. If there is no label host, write `Ready` instead and return `Finished`.
4. Otherwise walk the label tree from after `lastKey` and take up to `batch` entries. A label tree host found deleted
   ends the walk.
5. For each entry, read the vertex. Skip it if the vertex is deleted or the creating token differs. Read the key's
   stored value:
   - for embedded properties, from the record;
   - for a property tree, through `reads.storedValues`, and also find the tier-0 node that holds the key, with its
     revision.

   Use a node lookup of the property tree's TKVL if Aspen offers a public one for DataObject trees. Otherwise use
   `ObjectReads.treeLeaves` and pick the leaf whose key range holds the key.
6. A value over `indexedValueLimit`, or held as a large value, makes the step write the definition
   `Failed("value of N bytes over the limit")` at the catalog key's revision, and return `Finished`.
7. Otherwise stage one transaction:
   - `sharedLockRevision` on each vertex at its revision, and on each tree node at its revision;
   - the index tree's `prepareUpdates` with the inserts:
     - non-unique: `TKVLInsert(entryKey, LabelEntry)`;
     - unique: `TKVLInsert(uniqueKey, UniqueEntry, requireDoesNotExist = true)`, skipping a key whose current entry
       already names this vertex (id and token);
   - `IndexCatalog.guard` of the label key at its revision;
   - the `build` key's update at its revision, with the new `lastKey` and `indexed`. This is the pin.
8. A `KeyAlreadyExists` on a unique key whose entry names another vertex writes `Failed("duplicate value")`, and
   returns `Finished`.
9. When the walk reaches the end, the step writes the definition `Ready` at the catalog revision, and returns
   `Finished`.

**The task.** `IndexBuildTask` runs `step` until `Finished`. It starts with a batch of 100. A race (`TransactionAborted`,
`TransactionOutcomeUnknown`, `Collided`, `KeyNotAtRevision`) halves the batch, down to 1. A success restores it. Every
failure is retried forever after a random wait of up to 1 s. Log a race at debug; log anything else at warn, at most once
a minute, as `VertexCleanupTask` does.

**Listing.** `listIndexes` calls `IndexCatalog.readAll`. For each `Building` definition it reads the host's `build` key
and fills in `indexed`.

- [ ] **Step 1: Write the failing tests** in `IndexBuildSuite` (a `GraphTestSuite`). Add a helper
  `awaitState(db, label, key, state)` that polls `listIndexes` until the state matches, for at most 30 s.
  - `atest("declaring an index on existing vertices builds it to Ready, one entry per vertex with the key")`.
    1. Add 250 `person` vertices. 200 of them have `email` set to unique bytes; 50 have none. Also add a `city` vertex
       with `email`.
    2. Declare (`person`, `email`).
    3. Await `Ready`.
    4. Read the index tree directly through `IndexTrees.tree`. It must hold exactly the 200 keys
       `entryKey(email, id)`, each with a `LabelEntry` whose pointer is the vertex's.
  - `atest("an index declared on a label with no vertices is Ready at once")`, after the task's first step.
  - `atest("a unique index over distinct values builds to Ready")`: its keys are the raw values, and each entry names
    its id.
  - `atest("a unique index over a duplicated value fails the index")`: the state is `Failed`, with a reason containing
    `duplicate`.
  - `atest("an existing value over indexedValueLimit fails the index")`: a 300-byte value gives `Failed`, with a reason
    containing `300`.
  - `atest("declaring an index twice fails IndexAlreadyExists")`.
  - `atest("the 65th index of a label fails IndexCatalogFull")`.
  - `atest("listIndexes shows Building with progress, then Ready")`. Use a build with batch 10 over 50 vertices, check
    `indexed` mid-way, and stop the hosts' task progress with the existing test hooks if needed.
  - In `TypeProviderSuite`, the provider lists `IndexTreeRootManager` and `IndexBuildTask` with the UUIDs above.
- [ ] **Step 2:** Run `sbt 'testOnly *IndexBuildSuite *TypeProviderSuite'`. Expected: FAIL.
- [ ] **Step 3: Implement**, as described above.
- [ ] **Step 4:** Run the same command, then `sbt test`. Expected: PASS, and all tests pass.
- [ ] **Step 5:** Commit with the message `Declare, build and list property indexes`.

---

### Task 4: Dropping indexes

**Files:**
- Create: `impl/index/IndexDropTask.scala`, with type UUID `e3c19b58-2f74-4d0a-8b6e-71a4c5d0f3b2`. Its state is the
  database UUID and the index host. Task id: `UUID.nameUUIDFromBytes("drop" ++ index uuid bytes)`.
- Modify: `impl/index/IndexAdmin.scala`, `GraphDatabase.scala` and `impl/AmoebaGraphTypes.scala`.
- Test: `IndexBuildSuite`. Add a new `IndexDropSuite` if it grows.

**Interfaces:**
- Produces: `GraphDatabase.dropIndex(label: String, key: String): Future[Unit]`. It fails `IndexNotFound` when no
  definition exists.

**Dropping.** `dropIndex` is one transaction, retried as `declare` is:
- `IndexCatalog.stageWrite` without the definition. This is the pin; an empty vector deletes the key.
- Enrol `IndexDropTask`.

**The drop task.** It deletes the tree in steps. Each step deletes up to 100 nodes, deepest tier first, then left to
right. Each deletion is at the node's revision as read. The last step deletes the host at its revision. A host already
deleted means the task is done. Races are retried as in the build task.

- [ ] **Step 1: Write the failing tests.**
  - `atest("dropping a Ready index removes its definition and deletes its tree and host")`. After the drop,
    `listIndexes` lacks it. Await (poll up to 30 s) the host's read failing with deletion proof.
  - `atest("dropping a Building index stops its build")`. Declare over 500 vertices, then drop at once. The build task
    ends (`listIndexes` lacks it), the host is deleted eventually, and no task keeps running. Check the system task
    list through the existing helper if there is one; otherwise check that the host stays deleted for 2 s.
  - `atest("dropping an index that does not exist fails IndexNotFound")`.
  - `atest("an index declared again after a drop builds afresh")`.
- [ ] **Step 2:** Run the tests. Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4:** Run the tests, then `sbt test`. Expected: PASS.
- [ ] **Step 5:** Commit with the message `Drop property indexes`.

---

### Task 5: Committed lookups

**Files:**
- Create: `impl/index/IndexLookups.scala`.
- Modify: `GraphDatabase.scala`.
- Test: new `IndexLookupSuite`.

**Interfaces:**
- Consumes: `IndexKeys.exact/lowerKey/upperKey`, `IndexCatalog.read`, `IndexTrees.tree`.
- Produces (on `GraphDatabase`):
```scala
def foreachVertexWithValue(label: String, key: String, value: ByteString)(fn: Vertex => Future[Unit]): Future[Unit]
def foreachVertexInRange(label: String, key: String, from: Option[Bound], to: Option[Bound])
                        (fn: Vertex => Future[Unit]): Future[Unit]
```

**Behaviour.**
- **Errors:** `IndexNotFound` when there is no definition; `IndexNotReady(label, key, state)` when the index is Building
  or Failed.
- **The walk:** use the TKVL range walk (`foreachInRange`/`foreachFrom`) between the keys, one node at a time, and stop
  at the upper key.
- **Each vertex:**
  - non-unique: `Vertex(IndexKeys.idOf(key), label)`;
  - unique: `Vertex(UniqueEntry.id, label)`.
- **The read set:** nothing is recorded in it.
- **Order:** exact lookups yield id order. Ranges yield value order, then id order.

- [ ] **Step 1: Write the failing tests.** Build each index on data and await Ready.
  - `atest("an exact lookup yields every vertex with the value and no other")`. Use values `"ab"`, `"ab\0"`, `"abc"`,
    `"a"`, two vertices each. A lookup of `"ab"` yields exactly those two, in id order.
  - `atest("range lookups honour inclusive and exclusive bounds, in value then id order")`. Over values
    `0x00, 0x01, 0x7f, 0x80, 0xff` (one byte each, unsigned order), check all four bound combinations and the open
    ends (`None`).
  - `atest("a unique index's exact and range lookups")`.
  - `atest("a lookup on an undeclared index fails IndexNotFound; on a Building or Failed one IndexNotReady")`.
  - `atest("a lookup on a label with other labels' vertices holding the key yields only that label's")`.
- [ ] **Step 2:** Run the tests. Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4:** Run the tests, then `sbt test`. Expected: PASS.
- [ ] **Step 5:** Commit with the message `Property index lookups`.

---

### Task 6: Commits maintain non-unique indexes

**Files:**
- Modify: `impl/commit/AttemptPlanner.scala`.
  - For each label of a vertex the plan adds, removes (inline or durably) or whose properties change, read
    `IndexCatalog.read` once per label per attempt.
  - Put the reads in `AttemptPlan.catalog: Map[String, LabelIndexes]`.
  - For each maintained definition, work out the old and new value of the key, and record an `IndexChange` per
    (vertex, definition).
- Modify: `impl/commit/AttemptPlan.scala`. Add the fields below.
- Create: `impl/commit/PropertyIndexStaging.scala`. It stages each index tree's batch, and the catalog guards.
- Modify: `impl/commit/CommitAttempt.scala`, in `stage`. After `stageLabels`, call `PropertyIndexStaging.stage(plan)`.
  Count the bytes in `StagedBytes`.
- Test: new `IndexMaintenanceSuite`.

**Interfaces:**
```scala
// AttemptPlan.scala
/** One vertex's change in one index. old/new are the raw values; None: the vertex did not / will not hold the key */
final case class IndexChange(definition: IndexDefinition, label: String, id: GraphId,
                             oldValue: Option[ByteString], newValue: Option[ByteString])
// AttemptPlan gains:
//   catalog: Map[String, LabelIndexes] = Map()      // labels read, guarded by the commit
//   indexChanges: Vector[IndexChange] = Vector()    // only those with oldValue != newValue
// impl/commit/PropertyIndexStaging.scala
private[commit] class PropertyIndexStaging(db: GraphDatabase, bytes: StagedBytes):
  def stage(plan: AttemptPlan, pointers: Map[GraphId, DataObjectPointer], token: UUID)
           (using Transaction): Future[Unit]
```

**Rules.** These follow the spec's "Commits" section.
- **Old value:**
  - from the vertex as read, through `reads.storedValues(props, keys)`, which covers property trees;
  - `None` for a vertex the transaction creates;
  - a stored `Large` value can never be in an index (`indexedValueLimit <= embeddedValueLimit`), so treat it as
    unindexed.
- **New value:**
  - from `VertexChange.properties` over the old;
  - `None` for a vertex removed, inline or durably.
- **Oversize:** a new value over `indexedValueLimit` fails the plan with
  `IndexedValueTooLarge(label, key, size, limit)` before staging. The error is not retried.
- **Staging, non-unique:** a delete of `entryKey(old, id)` with no requirement, and an insert of
  `entryKey(new, id) -> LabelEntry(pointer, token)`. Each index tree gets one `prepareUpdates` batch, through
  `IndexTrees.tree(def.host)`.
- **Unique definitions are staged in Task 7.** Until then, stage them as non-unique, so that tests of unique indexes
  stay pending.
- **Catalog guards:** every label in `plan.catalog` gets `IndexCatalog.guard`. A guard failure (`KeyNotAtRevision` or
  `KeyNotAbsent` on the catalog object, or `TransactionAborted` at commit) is a collision. The commit loop already
  re-plans, which reads the catalog again.
- **No reads for edge-only commits:** commits whose operations touch no vertex properties, adds or removes do not read
  the catalog.
- **Errors:** add `IndexedValueTooLarge` to the errors that fail at once (`CommitLoop`).

- [ ] **Step 1: Write the failing tests** in `IndexMaintenanceSuite`. Use a Ready non-unique index on
  (`person`, `email`) over an empty label. After each commit, compare the index tree's contents with an expected set
  of `(value, id)`.
  - `atest("adding a vertex with the key adds its entry; without it adds none")`.
  - `atest("setting the key moves the entry; setting the same value writes nothing")`. For the second part, the index
    tree host's revision and all its node revisions stay unchanged.
  - `atest("removing the key deletes the entry")`.
  - `atest("removing a vertex inline deletes its entry")`.
  - `atest("removing a vertex durably deletes its entry in the removal's commit")`.
    1. Remove the vertex with `durable` forced.
    2. Before the cleanup task runs (or with the task held), the entry is already gone.
  - `atest("a vertex whose properties are in a property tree is maintained like an embedded one")`.
    1. Spill the properties past `vertexEmbeddedPropertiesLimit` with a big other property.
    2. Set `email`, change it, remove it, then remove the vertex.
    3. Check after each step.
  - `atest("set then remove of the vertex in one transaction leaves no entry")`, and
    `atest("setting the key twice in one transaction indexes only the last value")`. These cover Review Focus 3.
  - `atest("an indexed value over indexedValueLimit fails IndexedValueTooLarge and commits nothing")`, for add and for
    set.
  - `atest("an index in Failed state is not maintained and does not refuse large values")`.
  - `atest("a definition declared between a commit's plan and its staging bounces it once, then it maintains the new index")`.
    1. Use `commitRacing` with the declaration as the race.
    2. Expect attempts `2`, and the vertex's entry present once the index is Ready.
  - `atest("an edge-only commit does not read the catalog")`. Count catalog reads by spying through a test hook, or
    assert that an edge add commits at its first attempt while a declaration races it.
- [ ] **Step 2:** Run the tests. Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4:** Run the tests, then `sbt test`. Expected: PASS.
- [ ] **Step 5:** Commit with the message `Commits maintain non-unique property indexes`.

---

### Task 7: Unique index maintenance

**Files:**
- Modify: `impl/commit/AttemptPlanner.scala`. For unique changes, read the old value's key and the new value's key in
  the index tree, and keep them in `IndexChange`.
- Modify: `impl/commit/PropertyIndexStaging.scala`.
- Modify: `impl/commit/AttemptPlan.scala`. Add `IndexChange.oldEntry: Option[(UniqueEntry, ObjectRevision)]` and
  `newEntry: Option[UniqueEntry]`, as read.
- Modify: `impl/commit/CommitLoop.scala`. `UniqueValueInUse` fails at once.
- Test: `IndexMaintenanceSuite`.

**Rules.**
- **The old key** is deleted at its revision as read (`deletesAtRevision`) only when its entry names this vertex (id
  and creating token). Otherwise nothing is staged for it.
- **The new key** is inserted under `requireDoesNotExist = true`, holding `UniqueEntry(id, pointer, token)`.
- **A key held as read:**
  - by this vertex's own entry with this commit's token (an earlier attempt of unknown outcome): staged as an insert
    at its revision, which is recognised and idempotent;
  - by an entry that another change of this same transaction deletes (a value moved between two vertices): the delete
    and the insert become one insert at the key's revision;
  - by another vertex, and not freed by this transaction: fails `UniqueValueInUse(label, key)` before staging.
- **A `KeyAlreadyExists` at staging** on a new unique key: read the entry. If it names another vertex, fail
  `UniqueValueInUse`; otherwise it is a `Collided`.

- [ ] **Step 1: Write the failing tests.**
  - `atest("a unique index refuses a value another vertex holds with UniqueValueInUse, committing nothing")`, for add
    and for set.
  - `atest("two concurrent commits claiming one unique value: one commits, the other fails UniqueValueInUse")`.
  - `atest("a unique value moved from one vertex to another in one transaction commits")` (Review Focus 4). Also the
    swap A:x→y, B:y→x in one transaction.
  - `atest("a vertex not yet indexed changing a value an indexed vertex holds does not delete that vertex's entry")`
    (the spec's Building case).
    1. Write a unique definition as `Building` directly through `IndexCatalog.stageWrite`, with no task enrolled.
    2. Give Y value x through a commit: Y's entry is written.
    3. Write X's value x into its record without index maintenance. Use a commit made while the definition is absent,
       then restore the definition.
    4. Change X to z.
    5. Y's entry for x remains.
  - `atest("a retry after an unknown outcome recognises its own unique entry")`, using the existing unknown-outcome
    hooks of `ConcurrencySuite`.
- [ ] **Step 2:** Run the tests. Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4:** Run the tests, then `sbt test`. Expected: PASS.
- [ ] **Step 5:** Commit with the message `Unique property index maintenance`.

---

### Task 8: Builds racing commits

**Files:**
- Modify: `impl/index/IndexBuild.scala`, only if the tests find a gap.
- Test: `IndexBuildSuite`.

`IndexBuild.step` takes an optional `beforeCommit: () => Future[Unit]` test hook, which `IndexBuildTask` leaves as a
no-op. Each test below drives a step with `IndexBuild.step` directly, using that hook, and then checks that the index is
exact. Exact means it equals the set computed by scanning every vertex of the label, through `foreachVertexWithLabel`
and `vertexProperty`.

- [ ] **Step 1: Write the tests.**
  - `atest("a commit changing an embedded value between a build step's read and commit aborts the step; the retry indexes the new value")`.
  - `atest("a commit changing a value in a property tree between a build step's read and commit aborts the step")`.
    This is the spec's property-tree case.
  - `atest("a commit adding a vertex to the label during a build is indexed exactly once")`.
  - `atest("a vertex removed during a build leaves no entry")`.
  - `atest("the label's tree deleted by the sweep during a build ends the walk and the index is Ready and exact")`
    (Review Focus 5):
    1. Remove every vertex.
    2. Run `sweepTombstones`.
    3. Add new vertices.
    4. Resume the build.
  - `atest("a drop during a build step ends the build without writing entries")`.
- [ ] **Step 2:** Run the tests. Expected: PASS if Task 3 locks as specified. If a test fails, fix `IndexBuild` and
  record the fix in the commit message.
- [ ] **Step 3:** Run `sbt test`, then rerun `IndexBuildSuite` 5 times. Expected: all pass, every time.
- [ ] **Step 4:** Commit with the message `Tests: builds racing commits`.

---

### Task 9: Lookups in a transaction

**Files:**
- Modify: `GraphTransaction.scala`.
- Test: `IndexLookupSuite`.

**Interfaces:**
- Produces: `GraphTransaction.foreachVertexWithValue` and `foreachVertexInRange`, with the same signatures as on
  `GraphDatabase`.

**Behaviour.**
- **Merging:** merge the committed lookup with the transaction's buffered vertex changes, in the lookup's order.
  - A committed vertex with own operations is shown only if its value, as the transaction leaves it, still matches.
  - Vertices the transaction creates, or whose value it changes into the range, are merged in at their (value, id)
    position.
  - Vertices it removes are hidden.

  Reuse `VertexChange` and the expansion, as `walkVertices` does. `walkApplying` cannot be used as it is, because its
  unreached elements come last in id order: write a variant that merges in key order. Each vertex's value under the
  transaction comes from `view(id)`.
- **The read set:** nothing is recorded in it.
- **Errors:** as for committed lookups.

- [ ] **Step 1: Write the failing tests.**
  - `atest("a transaction's lookup shows its created vertex, hides its removed one, and moves a changed one")`.
  - `atest("a transaction's range lookup merges its own vertices in value then id order")`.
  - `atest("a transaction's lookup records nothing in its read set")`. A concurrent change to a looked-up vertex does
    not fail the commit with `ReadConflict`.
- [ ] **Step 2:** Run the tests. Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4:** Run the tests, then `sbt test`. Expected: PASS.
- [ ] **Step 5:** Commit with the message `Property index lookups in a transaction`.

---

### Task 10: Commands

**Files:**
- Modify: `cmdline/Main.scala` and `cmdline/AmoebagraphArgs.scala`.
- Test: `cmdline/MainSuite.scala`.

**Commands**, following `add-user`/`list-users`:
- `declare-index <database> <label> <key> [--unique]`: declares the index and prints nothing. `IndexAlreadyExists`
  exits with code 1.
- `list-indexes <database>`: one line per index, `label<TAB>key<TAB>unique|non-unique<TAB>state`. A `Building` index
  ends `Building (N indexed)`; a `Failed` one ends `Failed: reason`.
- `drop-index <database> <label> <key>`: `IndexNotFound` exits with code 1.

Labels and keys are UTF-8 strings.

- [ ] **Step 1: Write the failing tests** in `MainSuite`. Follow the existing command tests: declare, list (shows
  `Building` or `Ready`), drop, list (empty). Also cover the duplicate declare and the drop of a missing index, each
  with exit code 1.
- [ ] **Step 2:** Run the tests. Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4:** Run the tests, then `sbt test`. Expected: PASS.
- [ ] **Step 5:** Commit with the message `Commands: declare-index, list-indexes, drop-index`.

---

### Task 11: Documentation and publish

**Files:**
- Modify: `docs/Design.md`.
  - Add a "Property indexes" section covering:
    - the catalog;
    - the key layouts and why (escaping, not a length prefix; value-only unique keys);
    - commits' guards and writes;
    - unique semantics;
    - builds, with locks, progress in the host and the deleted-label argument;
    - drops;
    - lookups;
    - the limits;
    - the new errors.
  - Add the spec's trade-offs to the table.
  - Remove "property indexes" from "Not included".
  - Change "Rich querying" to say lookups by declared property value exist, but there is no query language.
  - Add `IndexBuildTask` and `IndexDropTask` to the operational requirements: hosts need the jar.
  - Update "Open work".
- Modify: `Backlog.txt`. Remove the "Property indexes" item.
- Modify: `CLAUDE.md`.
  - Add the `impl/index` row to the Layout table.
  - Name the new public types in the root row.
  - Add the new types to the type-factory paragraph.
- Modify: `README.md`. Add a short "Property indexes" usage paragraph, if the README documents the API.

- [ ] **Step 1:** Make the edits.
- [ ] **Step 2:** Run `sbt test`. Expected: all tests pass. Record the count.
- [ ] **Step 3:** Commit with the message `Design: property indexes`.
- [ ] **Step 4:** Run `sbt publishLocal`. Expected: `[success]`.
