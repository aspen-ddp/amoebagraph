# Bounded Commits and Durable Vertex Removal Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Every commit is held to a byte budget with a clear error, and a vertex of any size can be removed: inline when
it fits, otherwise through a durable task run by Aspen hosts, with readers and commits treating its edges as absent
meanwhile.

**Architecture:** `CommitAttempt` counts the bytes it stages and falls back (no unlinking, then durable removals)
before failing `TransactionTooLarge`. A durable removal tombstones the vertex, removes its label entry, adds its
pointer to a per-database removal register and enrolls an Aspen system task (`VertexCleanupTask`), which removes the
edges in budgeted batches (`VertexCleanup.step`). Every read path and the planner consult the register.

**Tech Stack:** Scala 3, sbt, Aspen (client, TKVL, compute/system tasks), ScalaTest via Aspen's `IntegrationTestSuite`.

**Spec:** `docs/superpowers/specs/2026-12-09-bounded-and-durable-vertex-removal-design.md`

## Global Constraints

- Read `CLAUDE.md`, then Aspen's root `CLAUDE.md`, `client/CLAUDE.md`, `client/tkvl/CLAUDE.md` before starting
- Every Aspen transaction updates each object at most once, contains a pin, and stores the pointer of every object it
  allocates
- No code under `io.github.aspen_ddp.aspen`; anything `private[aspen]` that is needed becomes public API in Aspen
  (then `sbt publishLocal` in `../aspen`). No Aspen change is expected
- Persisted formats live in `src/main/protobuf/amoebagraph.proto`; field numbers never reused
- A type UUID never changes once used; new types go in `AmoebaGraphTypes.factories`
- Default `maxTransactionBytes`: 24 MiB (`24 * 1024 * 1024`). Object limit stays `Limits.DefaultObjectLimit` (10 MiB)
- `MaxObjectsPerRemoval` stays 1000; above it a removal goes durable instead of failing
- Scala 3 quiet syntax, indented if/then/else
- Run single tests with `sbt 'testOnly *SuiteName -- -z "substring"'`; whole suite `sbt test`

## Review Focus

1. A cleanup batch whose transaction aborts or ends unknown, run again (or by a second host at once): nothing is
   removed twice, nothing new is removed (Task 7 test "two runners")
2. An edge id reused, with the same outgoing vertex, while the old edge dangles: the task leaves the new edge's index
   and label entries alone (Task 7 test "reused edge id")
3. Both ends of an edge durably removed at once: both tasks finish, the shared index entry and tree are removed once
   (Task 7 test "both ends removed")
4. A neighbour whose copy sits deep in an overflow list: the task finds it and removes it (Task 7 test "overflowed
   neighbour")
5. A client without `GraphDatabase.typeFactories` removing a vertex that must go durable: the commit fails, nothing is
   written (Task 8 test "enrolment needs the type")

---

### Task 1: The byte budget setting

**Files:**
- Modify: `src/main/protobuf/amoebagraph.proto` (message `DatabaseConfig`)
- Modify: `src/main/scala/io/github/aspen_ddp/amoebagraph/DatabaseConfig.scala`
- Modify: `src/main/scala/io/github/aspen_ddp/amoebagraph/impl/Limits.scala`
- Test: `src/test/scala/io/github/aspen_ddp/amoebagraph/DatabaseConfigSuite.scala`

**Interfaces:**
- Produces: `DatabaseConfig.maxTransactionBytes: Int = 24 * 1024 * 1024`;
  `Limits.minTransactionBytes(objectLimit: Int, indexNodeSize: Int): Long` = `2L * objectLimit + 4L * indexNodeSize`
  (two of the largest objects, plus an index and a label tree batch that may each split a node)

- [ ] **Step 1: Write the failing tests** in `DatabaseConfigSuite`

```scala
test("maxTransactionBytes defaults to 24 MiB and survives encoding"):
  val cfg = DatabaseConfig(pool, pool)
  cfg.maxTransactionBytes shouldBe 24 * 1024 * 1024
  DatabaseConfig.decode(cfg.copy(maxTransactionBytes = 50 * 1024 * 1024).encode()).maxTransactionBytes shouldBe
    50 * 1024 * 1024

test("a config encoded without maxTransactionBytes decodes to the default"):
  // proto3 leaves an absent field at 0
  val bytes = codec.DatabaseConfig.parseFrom(DatabaseConfig(pool, pool).encode()).copy(maxTransactionBytes = 0).toByteArray
  DatabaseConfig.decode(bytes).maxTransactionBytes shouldBe 24 * 1024 * 1024

test("a budget below two objects and four index nodes is refused"):
  val floor = Limits.minTransactionBytes(4 * 1024 * 1024, 128 * 1024)
  floor shouldBe 2L * 4 * 1024 * 1024 + 4L * 128 * 1024
  Limits.from(DatabaseConfig(pool, pool, maxTransactionBytes = (floor - 1).toInt), Some(4 * 1024 * 1024), None)
    .left.toOption.get shouldBe a[InvalidConfig]
  Limits.from(DatabaseConfig(pool, pool, maxTransactionBytes = floor.toInt), Some(4 * 1024 * 1024), None) shouldBe
    a[Right[?, ?]]
```

(Use the suite's existing pool id value in place of `pool`.)

- [ ] **Step 2: Run** `sbt 'testOnly *DatabaseConfigSuite'` — expected: compile failure on `maxTransactionBytes`
- [ ] **Step 3: Implement.** Proto field `uint32 max_transaction_bytes = 10;`. `DatabaseConfig` gets the field last,
  encodes it, and `decode` maps 0 to the default. `Limits.from` adds `"maxTransactionBytes"` to `positive`, and after
  the index node size is known refuses a budget below `minTransactionBytes(objectLimit, indexNodeSize)` with
  `InvalidConfig("maxTransactionBytes of X bytes is below the Y bytes one edge operation may write")`
- [ ] **Step 4: Run** `sbt 'testOnly *DatabaseConfigSuite'` then `sbt test` — all pass (existing test configs are
  above the floor; if one is not, raise its budget in the test, never lower the floor)
- [ ] **Step 5: Commit** `git commit -m "Add the maxTransactionBytes setting"`

---

### Task 2: Counting staged bytes; TransactionTooLarge

**Files:**
- Create: `src/main/scala/io/github/aspen_ddp/amoebagraph/error/TransactionTooLarge.scala`
- Create: `src/main/scala/io/github/aspen_ddp/amoebagraph/impl/commit/StagedBytes.scala`
- Modify: `src/main/scala/io/github/aspen_ddp/amoebagraph/impl/commit/CommitAttempt.scala`, `IndexStaging.scala`
- Modify: `src/main/scala/io/github/aspen_ddp/amoebagraph/GraphTransaction.scala` (commit docs)
- Test: `src/test/scala/io/github/aspen_ddp/amoebagraph/TransactionBudgetSuite.scala` (new, extends `GraphTestSuite`)

**Interfaces:**
- Produces: `class TransactionTooLarge(val bytes: Long, val limit: Long) extends Exception`;
  `final class StagedBytes { def add(n: Long): Unit; def total: Long }` with
  `StagedBytes.DeletionAllowance: Int = 128` (one deleted or version-bumped object, its descriptor entry);
  `CommitAttempt(..., maxTransactionBytes: Long = <db.limits.config.maxTransactionBytes>)` (new last parameter; tests
  lower it)

What counts (an upper estimate of what a store receives, whole objects regardless of IDA):
- every `tx.overwrite` and every allocated DataObject: its content length
- every property tree batch (`prepareUpdates` on a DataObject tree): `propertyTreeNodeSize` per changed key, and a new
  tree's nodes (`PropertyTree.newHost`): their content
- every KeyValue index or label tree insert: key + value + `Limits.PairOverhead`; each delete or requirement: the key
- every allocated KeyValue object (label hosts, tree hosts): its content
- every deletion or `setRefcount`: `DeletionAllowance`

- [ ] **Step 1: Write the failing tests**

```scala
atest("a commit over the budget fails TransactionTooLarge and writes nothing"):
  // five vertices each with a 1500-byte value (a large value under smallLimits' 512-byte embedded limit): ~8 KiB
  // staged against a 4 KiB budget, passed straight to CommitAttempt (the Limits floor applies to the setting only)
  for
    db <- newDatabase(config = smallLimits)
    ops = (1 to 5).toVector.map(i => Operation.AddVertex(id(s"v$i"), "person", Map("p" -> filled(1500, i))))
    err <- new CommitAttempt(db, ops, UUID.randomUUID(), false, maxTransactionBytes = 4 * 1024).run().failed
    v1 <- db.getVertex(id("v1"))
  yield
    err shouldBe a[TransactionTooLarge]
    err.asInstanceOf[TransactionTooLarge].limit shouldBe 4 * 1024
    err.asInstanceOf[TransactionTooLarge].bytes should be > 4L * 1024
    v1 shouldBe None

atest("a commit within the budget commits"):
  // the same ops through CommitAttempt with maxTransactionBytes = 64 * 1024
  outcome shouldBe AttemptOutcome.Committed
  // and db.getVertex(id("v1")) is Some(Vertex(id("v1"), "person"))
```

Use `override def testPoolMaxSliceSize = Some(8 * 1024)` and the small limits of `OverflowSuite`.

- [ ] **Step 2: Run** `sbt 'testOnly *TransactionBudgetSuite'` — expected: compile failure
- [ ] **Step 3: Implement.** `CommitAttempt` creates one `StagedBytes` per staging pass and adds at each call site
  listed above (`IndexStaging` takes it as a constructor parameter). After `stage(...)`, before
  `validateObjects`, if `total > maxTransactionBytes` the attempt aborts the Aspen transaction and fails
  `TransactionTooLarge(total, maxTransactionBytes)` (Task 3 adds the fallbacks before this failure).
  `TransactionTooLarge` is not retried by `CommitLoop` and is listed with the domain errors in
  `GraphTransaction.commit`'s docs; in `CommitAttempt.plan`'s `recoverWith` it is not turned into `ReadConflict`
  (the size depends on what was read only through the caller's own writes)
- [ ] **Step 4: Run** `sbt 'testOnly *TransactionBudgetSuite'` then `sbt test` — all pass
- [ ] **Step 5: Commit** `git commit -m "Hold every commit to the byte budget"`

---

### Task 3: Unlinking emptied nodes only within the budget

**Files:**
- Modify: `src/main/scala/io/github/aspen_ddp/amoebagraph/impl/plan/EdgeListPlanner.scala`
- Modify: `src/main/scala/io/github/aspen_ddp/amoebagraph/impl/commit/CommitAttempt.scala` (`stageList`, `commit`)
- Test: `src/test/scala/io/github/aspen_ddp/amoebagraph/impl/plan/EdgeListPlannerSuite.scala`,
  `src/test/scala/io/github/aspen_ddp/amoebagraph/OverflowSuite.scala`

**Interfaces:**
- Produces: `EdgeListPlanner.planListChange(nodes, rewrite, remove, adds, objectLimit: Int, unlink: Boolean = true)`.
  With `unlink = false`, a non-head node the removals empty is rewritten empty (`NodeRewrite(Vector(), Vector())`) and
  stays linked; `unlinked` is empty. With `unlink = true`, every non-head node read that is empty after the change,
  including one already empty as read, is unlinked (so a later change cleans up what an earlier one left). `emptied`
  (the whole list gone) is unchanged by `unlink`: it rewrites only the small vertex
- `CommitAttempt` stages with `unlink = true` first; when the staged bytes exceed the budget and the staging unlinked
  any node, it aborts that Aspen transaction and stages the same plan again, in a new one, with `unlink = false`. Only
  if that is still over does it go on (Task 8 adds durable removals) to `TransactionTooLarge`

- [ ] **Step 1: Write the failing planner tests** in `EdgeListPlannerSuite`

```scala
test("without unlinking, an emptied non-head node is rewritten empty"):
  // nodes: head [a], middle [b], tail [c]; remove b
  val change = EdgeListPlanner.planListChange(Vector(head, middle, tail), _ => None, Set(b), Vector(), limit,
    unlink = false)
  change.unlinked shouldBe empty
  change.rewrites shouldBe Map(1 -> NodeRewrite(Vector(), Vector()))

test("an already empty non-head node is unlinked by a later change"):
  // nodes: head [a], middle [] (empty as read), tail [c]; remove nothing, add d
  val change = EdgeListPlanner.planListChange(Vector(head, emptyMiddle, tail), _ => None, Set(), Vector(d), limit)
  change.unlinked shouldBe Set(1)
  change.rewrites.keySet should contain(0)
```

- [ ] **Step 2: Write the failing integration test** in `OverflowSuite`

```scala
atest("a removal over the budget with unlinking leaves the emptied node, and a later change unlinks it"):
  // Build a list head -> X -> Y where X holds only edge e and Y is nearly full (8 KiB objects).
  // Remove e with a budget that fits rewriting X (small) and the far end, but not also Y (nearly 8 KiB):
  //   new CommitAttempt(db, Vector(Operation.RemoveEdge(e)), token, false, maxTransactionBytes = <X + far end + 2 KiB>)
  // Expect Committed; the list still has 3 nodes, X empty; edges(db, v, Out) excludes e and keeps every other edge.
  // Then a default-budget commit removing another edge of v: the list has 2 nodes, no empty node.
```

Pick sizes from the suite's existing helpers (`heads`, `nodes`); assert node counts and `edgeIds` sets.

- [ ] **Step 3: Run** both suites — expected: FAIL
- [ ] **Step 4: Implement** `unlink` in the planner and the restage in `CommitAttempt.commit`
- [ ] **Step 5: Run** `sbt 'testOnly *EdgeListPlannerSuite *OverflowSuite'` then `sbt test` — all pass
- [ ] **Step 6: Commit** `git commit -m "Unlink emptied overflow nodes only within the byte budget"`

---

### Task 4: The removal register

**Files:**
- Create: `src/main/scala/io/github/aspen_ddp/amoebagraph/impl/RemovalRegister.scala`
- Modify: `src/main/scala/io/github/aspen_ddp/amoebagraph/impl/DatabaseRoot.scala`
- Modify: `src/main/scala/io/github/aspen_ddp/amoebagraph/GraphDatabase.scala` (`create`, `load`, constructor)
- Modify: `src/main/scala/io/github/aspen_ddp/amoebagraph/impl/ObjectReads.scala` (constructor, `removals()`)
- Test: `src/test/scala/io/github/aspen_ddp/amoebagraph/impl/RemovalRegisterSuite.scala` (new, extends
  `GraphTestSuite`)

**Interfaces:**
- Produces:

```scala
/** A vertex whose durable removal is running: its pointer, and the removing graph transaction's token */
final case class RemovalEntry(vertex: DataObjectPointer, token: UUID)

/** The register as read: the KeyValue object's pointer and revision, and its entries by vertex object id */
final case class RemovalRegister(pointer: KeyValueObjectPointer, revision: ObjectRevision,
                                 entries: Map[ObjectId, RemovalEntry]):
  def names(vertex: DataObjectPointer): Boolean
  /** The copy's other end is being removed */
  def dangling(copy: EdgeCopy): Boolean = names(copy.other)
  /** Encoded bytes of the entries: what the capacity check compares */
  def contentSize: Int

object RemovalRegister:
  def key(vertex: DataObjectPointer): Key            // Key(vertex.toArray)
  def entrySize(vertex: DataObjectPointer): Int      // key + 16-byte token + Limits.PairOverhead
  def read(client: AspenClient, pointer: KeyValueObjectPointer)(using ExecutionContext): Future[RemovalRegister]
  /** Adds an entry, requiring the object at `r.revision` (a pin) */
  def stageAdd(r: RemovalRegister, entry: RemovalEntry)(using Transaction): Unit
  /** Removes an entry, requiring the object at `r.revision` */
  def stageRemove(r: RemovalRegister, vertex: DataObjectPointer)(using Transaction): Unit
```

- `DatabaseRoot(uuid, config, indexHosts, removalRegister: KeyValueObjectPointer)`, key `Key("removal-register")`.
  `decode` of a root without the key fails `IllegalStateException("the database predates the removal register; create
  it again")`
- `GraphDatabase` constructor gains `private[amoebagraph] val removalRegister: KeyValueObjectPointer`;
  `create` allocates an empty KeyValue object from the index allocator in the same transaction, before the root
- `ObjectReads(client, indexes, removalRegister: KeyValueObjectPointer, afterNodeRead = ...)` with
  `def removals(): Future[RemovalRegister]`
- `GraphDatabase.loadByUuid(client: AspenClient, uuid: UUID): Future[GraphDatabase]` (`private[amoebagraph]`), shared
  by `load` after the name lookup: the task (Task 8) loads by UUID
- Capacity: a register may hold entries while `contentSize + entrySize(new) <= db.limits.indexNodeSize`

- [ ] **Step 1: Write the failing tests**

```scala
atest("a new database has an empty register, and a loaded one finds it"):
  for
    db <- newDatabase()
    r <- db.reads.removals()
    loaded <- GraphDatabase.load(client, "g")
    r2 <- loaded.reads.removals()
  yield
    r.entries shouldBe empty
    r2.pointer.id shouldBe r.pointer.id

atest("entries added and removed are read back"):
  // stageAdd an entry for some allocated vertex pointer in a client.transact, read: names(p) true, token kept;
  // stageRemove at the new revision, read: entries empty
```

- [ ] **Step 2: Run** `sbt 'testOnly *RemovalRegisterSuite'` — expected: compile failure
- [ ] **Step 3: Implement** as in Interfaces
- [ ] **Step 4: Run** `sbt 'testOnly *RemovalRegisterSuite'` then `sbt test` — all pass
- [ ] **Step 5: Commit** `git commit -m "Add the removal register"`

---

### Task 5: Reads treat dangling edges as absent

**Files:**
- Modify: `src/main/scala/io/github/aspen_ddp/amoebagraph/impl/ObjectReads.scala` (`edges`, `edge`, `edgeAt`)
- Modify: `src/main/scala/io/github/aspen_ddp/amoebagraph/impl/IndexWalks.scala`
- Modify: `src/main/scala/io/github/aspen_ddp/amoebagraph/impl/TransactionReads.scala`
- Modify: `src/main/scala/io/github/aspen_ddp/amoebagraph/GraphTransaction.scala` (only where it filters copies it gets
  from `TransactionReads`)
- Test: `src/test/scala/io/github/aspen_ddp/amoebagraph/DanglingReadsSuite.scala` (new)

**Interfaces:**
- Consumes: `RemovalRegister` (Task 4)
- Produces: `TransactionReads.removals(): Future[RemovalRegister]`, read once per transaction on first need and
  recorded with `readSet.recordObject(r.pointer, r.revision)`. Read only by edge reads (`edge`, `edgeCopies`), never by
  vertex or property reads
- Rules, everywhere: a copy whose `other` the register names is absent. An edge found through the edge index or a
  label tree is absent when the outgoing pointer the entry holds is named, or when the outgoing copy found is dangling.
  `ObjectReads.edges`/`edge`/`edgeAt` read the register once per call

- [ ] **Step 1: Write the failing tests.** Test helper `beginRemoval(db, v): Future[UUID]` in the suite simulates the
  start of a durable removal in one `client.transact`: tombstone `v`'s vertex index entry at its revision (token
  fresh), delete its vertex-label entry, `RemovalRegister.stageAdd` its pointer. Graph: `a -e1-> v`, `v -e2-> b`,
  labels `knows`/`likes`.

```scala
atest("scans, getEdge and walks hide the edges of a vertex being removed"):
  for
    db <- ...; _ <- beginRemoval(db, id("v"))
    aOut <- edges(db, id("a"), Direction.Out); bIn <- edges(db, id("b"), Direction.In)
    e1 <- db.getEdge(id("e1")); e2 <- db.getEdge(id("e2"))
    all <- collectEdges(db.foreachEdge); knows <- collectEdges(db.foreachEdgeWithLabel("knows"))
    v <- db.getVertex(id("v"))
  yield
    aOut shouldBe empty; bIn shouldBe empty
    e1 shouldBe None; e2 shouldBe None          // e1: v is the in end; e2: v is the out end
    all shouldBe empty; knows shouldBe empty; v shouldBe None

atest("a transaction's reads hide them too"):
  // tx.getEdge(e1) None, edges(tx, a, Out) empty after beginRemoval

atest("a transaction that read edges conflicts when a removal starts before its commit"):
  // tx reads edges(tx, a, Out) (sees e1), tx.setVertexProperty(a, ...), beginRemoval(db, v), tx.commit() fails
  // ReadConflict

atest("a transaction that read no edges does not read the register"):
  // tx.getVertex(a), tx.setVertexProperty(a, ...), beginRemoval(db, v), tx.commit() succeeds
```

- [ ] **Step 2: Run** `sbt 'testOnly *DanglingReadsSuite'` — expected: FAIL (edges still listed)
- [ ] **Step 3: Implement** the rules
- [ ] **Step 4: Run** `sbt 'testOnly *DanglingReadsSuite'` then `sbt test` — all pass
- [ ] **Step 5: Commit** `git commit -m "Hide the edges of vertices being removed from every read"`

---

### Task 6: The planner treats dangling edges as absent

**Files:**
- Modify: `src/main/scala/io/github/aspen_ddp/amoebagraph/impl/commit/AttemptPlanner.scala`
- Modify: `src/main/scala/io/github/aspen_ddp/amoebagraph/impl/commit/AttemptPlan.scala` (if a field is needed)
- Test: `src/test/scala/io/github/aspen_ddp/amoebagraph/DanglingReadsSuite.scala` (same helper)

**Interfaces:**
- Consumes: `db.reads.removals()`; read once per attempt, only when some operation names an edge or removes a vertex.
  The attempt does not lock it (the task's batches would otherwise conflict with every commit); the register revision
  matters to a commit only through the caller's read set (Task 5)
- Rules: an edge whose index entry names a register vertex, or whose outgoing copy is dangling, does not exist for
  `readEdges` (`NamedEdge(index, None)`), so `addEdge` over its id overwrites the live entry at its revision as read
  and `removeEdge`/`setEdgeProperty` fail `EdgeNotFound`. A removed vertex's dangling copies are left out of its
  `ends`, out of `removalSize`, and out of the edges expanded for it: its objects are deleted with the copies in them,
  and the dangling edges' index entries, label entries and trees are not touched

- [ ] **Step 1: Write the failing tests** (same graph and `beginRemoval`)

```scala
atest("removing an edge of a vertex being removed fails EdgeNotFound"):
  // removeEdge(e1) -> EdgeNotFound; setEdgeProperty(e2, ...) -> EdgeNotFound

atest("an edge id of a dangling edge can be used again"):
  // addEdge(e1, "likes", a, b) commits; db.getEdge(e1) is the new edge; edges(db, a, Out) is exactly the new e1

atest("removing a neighbour leaves the dangling edge's entries to the task"):
  // removeVertex(a) commits; a gone; e1's edge index entry is still Live (read with db.reads.indexEntry)
```

- [ ] **Step 2: Run** — expected: FAIL (Collided loops end `TooManyCollisions`, or the entry is tombstoned)
- [ ] **Step 3: Implement** the rules
- [ ] **Step 4: Run** `sbt 'testOnly *DanglingReadsSuite'` then `sbt test` — all pass
- [ ] **Step 5: Commit** `git commit -m "Plan commits around the edges of vertices being removed"`

---

### Task 7: Cleanup batches

**Files:**
- Create: `src/main/scala/io/github/aspen_ddp/amoebagraph/impl/removal/VertexCleanup.scala`
- Test: `src/test/scala/io/github/aspen_ddp/amoebagraph/VertexCleanupSuite.scala` (new; `beginRemoval` helper as in
  Task 5, moved to a shared test helper object `RemovalTestSupport` if two suites use it)

**Interfaces:**
- Consumes: `RemovalRegister`, `EdgeListPlanner.planListChange(..., unlink)`, `StagedBytes`, `Allocation`,
  `ObjectReads.readTree`, `Indexes`
- Produces:

```scala
enum CleanupProgress:
  case Continuing, Done

object VertexCleanup:
  /** One batch of the cleanup of the vertex at `vertex`, removed by the graph transaction `token`, committed as one
    * Aspen transaction of at most `maxTransactionBytes`. Done once the vertex object is deleted and the register no
    * longer names it. Fails (TransactionAborted, TransactionOutcomeUnknown, Collided) when a batch raced; the caller
    * runs it again
    */
  def step(db: GraphDatabase, vertex: DataObjectPointer, token: UUID,
           maxTransactionBytes: Long = db.limits.config.maxTransactionBytes): Future[CleanupProgress]
```

A batch (spec, "The task"):
1. Read the register; if it does not name `vertex`, `Done`. Read the vertex object; if deleted, remove the register
   entry (in a transaction of its own) and `Done`
2. Take the copies of V's first non-empty place: embedded out, embedded in, else the out list's head node, else the
   in list's head node. An empty head node: unlink it (rewrite V to its `next`, delete it) and continue next step
3. For each copy, in order, while the staged bytes stay within the budget (always at least one): group by neighbour
   object. A neighbour that the register names, or that is deleted, is skipped. Otherwise find its copy of the edge
   (embedded, or its list read as far as the copy) and remove it, the node rewritten through `planListChange` with
   `unlink` as Task 3 decides it (first try `true`, restage with `false` when over)
4. Per edge: its edge index entry, if Live and naming this edge (Live pointer = V, or = the neighbour and the
   neighbour's copy found has `other` = V), becomes `IndexEntry.Removed(token)` at its revision; its edge-label tree
   entry is deleted at its revision under the same naming rule; its property tree and large values (from V's copy) are
   deleted if they still exist. A self-loop's entries once
5. Remove the batch's copies from V's place: rewrite V (embedded) or the node; an emptied head node is unlinked by
   rewriting V. When V is left with no copy anywhere: delete V, its overflow nodes, property tree and large values, and
   `stageRemove` the register entry, in the same transaction: `Done` after that commit
6. Every object read is written or locked at its revision as read (`sharedLockRevision` for the neighbours' nodes read
   but not written), so two runners conflict instead of double-applying. The transaction's pin is V's rewrite

- [ ] **Step 1: Write the failing tests.** Run the task to completion with a helper
  `cleanUp(db, v, token, budget)` looping `step` until `Done` (retrying a failed step).

```scala
atest("a cleanup removes every edge copy, index entry, label entry and tree, then the vertex and its entry"):
  // v with 3 out edges (one with properties in a tree: smallLimits, 5 properties) and 2 in edges, a self-loop
  // beginRemoval, cleanUp
  // neighbours' edges(...) empty of v's edges as stored (read records: db.reads.edgeCopies on each neighbour)
  // each edge's indexEntry is Removed(token); label tree entries gone; the tree host deleted; v's object deleted;
  // register empty

atest("a cleanup over the budget takes several batches"):
  // 30 neighbours, budget = Limits.minTransactionBytes(objectLimit, indexNodeSize); count steps until Done > 1

atest("an overflowed neighbour"):
  // a neighbour with enough edges to overflow (OverflowSuite sizes), v's copy deep in its list; cleanUp; the
  // neighbour's list no longer holds it, every other copy kept

atest("two runners"):
  // run cleanUp twice concurrently (Future.sequence of two loops); both end Done; result as in the first test;
  // every other edge in the graph intact

atest("reused edge id"):
  // a -e1-> v; beginRemoval(v); addEdge(e1, "knows", a, b) commits; cleanUp(v)
  // getEdge(e1) is the new edge; e1's label entry (knows) still names a; edges(db, a, Out) is the new e1

atest("both ends removed"):
  // a -e-> b, e with a property tree; beginRemoval(a); beginRemoval(b); cleanUp both concurrently
  // both Done; e's index entry Removed; tree host deleted; a, b deleted; register empty

atest("a neighbour removed inline during the cleanup"):
  // a -e1-> v; beginRemoval(v); removeVertex(a) commits; cleanUp(v) Done; e1's index entry Removed(token)
```

- [ ] **Step 2: Run** `sbt 'testOnly *VertexCleanupSuite'` — expected: compile failure
- [ ] **Step 3: Implement** `VertexCleanup.step`
- [ ] **Step 4: Run** `sbt 'testOnly *VertexCleanupSuite'` then `sbt test` — all pass
- [ ] **Step 5: Commit** `git commit -m "Clean up a removed vertex's edges in budgeted batches"`

---

### Task 8: Durable removal in commits, the task, and the docs

**Files:**
- Create: `src/main/scala/io/github/aspen_ddp/amoebagraph/impl/removal/VertexCleanupTask.scala`
- Create: `src/main/scala/io/github/aspen_ddp/amoebagraph/error/TooManyRemovalsInProgress.scala`
- Delete: `src/main/scala/io/github/aspen_ddp/amoebagraph/error/VertexTooLargeToDelete.scala`
- Modify: `impl/AmoebaGraphTypes.scala`, `impl/commit/AttemptPlanner.scala`, `impl/commit/AttemptPlan.scala`,
  `impl/commit/CommitAttempt.scala`, `GraphTransaction.scala`, `README.md`, `CLAUDE.md` (Layout: `impl/removal`),
  `Backlog.txt`, `docs/superpowers/specs/2026-12-09-amoebagraph-foundation-design.md` ("Removing a vertex")
- Test: `src/test/scala/io/github/aspen_ddp/amoebagraph/RemovalSuite.scala` (replace the `VertexTooLargeToDelete`
  test), `src/test/scala/io/github/aspen_ddp/amoebagraph/DurableRemovalSuite.scala` (new),
  `TypeProviderSuite.scala`

**Interfaces:**
- Consumes: Tasks 2–7
- Produces:

```scala
object VertexCleanupTask extends DurableTaskFactory:
  val typeUUID: UUID   // a new fixed random UUID, written once in the source
  val DatabaseKey: Key = Key(1); val VertexKey: Key = Key(2); val TokenKey: Key = Key(3)
  def initialState(database: UUID, vertex: DataObjectPointer, token: UUID): Map[Key, Array[Byte]]
  /** The task id of one graph transaction's removal of one vertex: the same in every attempt */
  def taskId(token: UUID, vertexId: GraphId): UUID   // UUID.nameUUIDFromBytes(token bytes ++ id bytes)
  def createTask(...): DurableTask                   // new VertexCleanupTask(...)

class VertexCleanupTask(...) extends DurableTask
  // loads the database (GraphDatabase.loadByUuid with its own client), loops VertexCleanup.step until Done,
  // retrying a failed step after CommitLoop.defaultBackoff-like delays (capped at 1 s; no attempt limit);
  // completes `completed` with None when Done, fails it with TaskStopped when stopped

class TooManyRemovalsInProgress(val limit: Int) extends Exception
```

- `AttemptPlanner(db, ops, maxObjectsPerRemoval, durable: Set[GraphId], afterEdgeReads)`. A removed vertex is durable
  when in `durable` or when `readRemoved`'s bound passes `maxObjectsPerRemoval` (it stops reading then).
  `VertexPlan.removal` becomes `Option[VertexRemoval]` for inline and a new `durable: Option[DurableRemoval]` with
  `final case class DurableRemoval(read: ReadVertex, index: ReadIndexEntry)`; `AttemptPlan` gains
  `register: Option[RemovalRegister]` (read when any removal is durable)
- `CommitAttempt(..., removalCapacity: Int = db.limits.indexNodeSize)` (tests lower it). Fallbacks after Task 3's: if
  still over the budget and some vertex removal was inline, plan again with every removed vertex durable and stage
  with `unlink = false`; then `TransactionTooLarge`
- Staging a durable removal: vertex index tombstone `Removed(token)` (existing path), its vertex-label entry deleted
  (existing path), `RemovalRegister.stageAdd(register, RemovalEntry(pointer, token))` (fails
  `TooManyRemovalsInProgress(removalCapacity)` when `contentSize + entrySize > removalCapacity`),
  `client.prepareSystemDurableTask(VertexCleanupTask.typeUUID, initialState(db.uuid, pointer, token), pinned = false,
  taskId = Some(VertexCleanupTask.taskId(token, id)))`. V's objects are not deleted. Edges the operations name that
  `readEdges` read and that the removal expands are removed inline whole, V's copies included (V's object or node
  rewritten); the rest are the task's
- `TooManyRemovalsInProgress` fails the commit (not retried by `CommitLoop`, not rerun by `withRetries`)
- Remove `VertexTooLargeToDelete` everywhere (`CommitAttempt`, `AttemptPlanner.checkRemovalSizes` becomes the durable
  decision, docs)

- [ ] **Step 1: Write the failing tests.** In `DurableRemovalSuite` (with `SystemTaskExecutorService` added to
  `userTypeFactories`, and an executor and `SystemTaskRunner` set up as in Aspen's `SystemTaskExecutorServiceSuite`):

```scala
atest("a removal over the object limit goes durable and the task finishes it"):
  // v with 4 neighbours; CommitAttempt(... RemoveVertex(v) ..., maxObjectsPerRemoval = 5).run() is Committed
  // right after: getVertex(v) None; neighbours' edges hide v's edges; register names v; v's object exists
  // drive the system task until the register is empty (timeout 20 s)
  // then: v's object deleted; every edge's index entry Removed(token); neighbours' stored copies gone

atest("a removal over the byte budget goes durable"):
  // neighbours with ~1.5 KiB properties so rewriting them all exceeds a budget of minTransactionBytes; Committed;
  // register names v

atest("an explicitly removed edge of a durable vertex is removed inline"):
  // ops: RemoveEdge(e1), RemoveVertex(v), maxObjectsPerRemoval = 1; Committed; before any task runs:
  // e1's index entry Removed(token) and v's stored copies no longer include e1

atest("a full register fails TooManyRemovalsInProgress"):
  // removalCapacity = one entry's size; two durable removals in two commits: the second fails
  // TooManyRemovalsInProgress; its vertex is still there

atest("enrolment needs the type"):
  // a second AspenClient without GraphDatabase.typeFactories (Aspen's fixtures give a way to make one; if none,
  // GraphDatabase built over a client whose registry lacks VertexCleanupTask) removing v durably: the commit
  // fails; v is still there, the register empty

atest("a retry after an unknown outcome recognises the durable removal"):
  // CommitAttempt with mayHaveCommitted = true after a committed durable removal: Committed, no second register
  // entry, one enrolment (SystemTaskServiceState.scan holds one task with the fixed task id)
```

In `RemovalSuite` replace the `VertexTooLargeToDelete` test by an assertion that the same removal now commits. In
`TypeProviderSuite` assert `VertexCleanupTask` is among `GraphDatabase.typeFactories`.

- [ ] **Step 2: Run** `sbt 'testOnly *DurableRemovalSuite *RemovalSuite *TypeProviderSuite'` — expected: FAIL
- [ ] **Step 3: Implement** the task, the durable planning and staging, the error, and remove
  `VertexTooLargeToDelete`
- [ ] **Step 4: Update the docs.** `GraphTransaction.removeVertex` and `commit` docs (durable removal, the new errors);
  README (removal at any size; hosts need the jar for it too); `CLAUDE.md` Layout row for `impl/removal`; foundation
  design "Removing a vertex" points to the new spec; `Backlog.txt`: delete the two items, and add to "Sweeping index
  tombstones" that a running cleanup writes tombstones with the removal's token and that sweeping must leave the
  entries the register's vertices still own
- [ ] **Step 5: Run** `sbt test` — all pass
- [ ] **Step 6: Commit** `git commit -m "Remove vertices too large for one transaction with a durable task"`
