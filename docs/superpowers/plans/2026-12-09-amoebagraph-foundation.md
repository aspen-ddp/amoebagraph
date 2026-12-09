# AmoebaGraph Foundation Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A native graph database library on Aspen: named databases, vertices and edges stored in DataObjects with
spill-over to property trees and edge overflow lists, four indexes, and buffered transactions that commit as one
Aspen transaction.

**Architecture:** One sbt project mirroring `../amoebafs`. Pure planning functions decide sizes, spills and overflow
lists; a commit engine reads every touched object, applies the buffered operations per object, and stages one Aspen
transaction with one update per object. A commit loop replays blind writes on collisions, fails `ReadConflict` when
anything the caller read changed, and recognises its own commit after an unknown outcome.

**Tech Stack:** Scala 3.7.3, sbt 1.11.6, Aspen 0.6-SNAPSHOT (`sbt publishLocal` in `../aspen`), ScalaPB 0.11.17 via
sbt-protoc 1.0.7, ScalaTest 3.2.18.

**Spec:** `docs/superpowers/specs/2026-12-09-amoebagraph-foundation-design.md` (read it first; this plan argues from it)

## Global Constraints

- Package root `io.github.aspen_ddp.amoebagraph`; nothing in a package under `io.github.aspen_ddp.aspen`; no use of
  Aspen's `server` package or its `Main`/`AspenArgs` (enforced by `AspenBoundarySuite`)
- Every persisted format is in `src/main/protobuf/amoebagraph.proto`, which must not import Aspen's `codec.proto`.
  Aspen values (pointers, TKVL roots, allocator ids) are `bytes` in Aspen's own encodings
- Every Aspen transaction: each object updated at most once; contains a pin; every allocated object's pointer stored
  in another object of the same transaction
- Effective object limit: the allocator's `maxObjectSize` when it has one, otherwise 10 MiB (`10 * 1024 * 1024`)
- Defaults: vertex embedded properties 128 KiB, edge embedded properties 32 KiB, property TKVL node 256 KiB, index and
  label TKVL node 64 KiB (capped at the index allocator's KeyValue node limit), property key 16 KiB, embedded value
  64 KiB, absolute value 10 MiB. Ids and labels are limited to the property key limit (16 KiB)
- Registry namespace for database names: `"amoebagraph"`
- Collision retries: default 10 attempts with randomized backoff, then `TooManyCollisions`
- Scala 3 quiet syntax (braces where they clearly help); indented if/then/else; crash-only, no shutdown logic
- Commit messages end with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`

## Review Focus

1. Self-loop added in a transaction that also sets a property on the same vertex: the vertex is written once and holds
   both copies and the property (test in Task 9)
2. An edge between two vertices both created in the same transaction: each copy holds the other's real pointer
   (pointer-first allocation; test in Task 9)
3. Operations on a vertex removed earlier in the same transaction fail `VertexNotFound`, and a removed-then-re-added
   id in one transaction works (test in Task 11)
4. Two transactions concurrently being the first to use the same new label both commit, with one label host
   (test in Task 12)
5. Values and keys exactly at a limit are accepted, one byte over is not (embedded value 64 KiB stays inline, 64 KiB
   + 1 goes to a large-value object; key of 16 KiB accepted, 16 KiB + 1 fails `PropertyKeyTooLarge`; test in Task 5)

---

## File Structure

```
build.sbt, project/{build.properties,plugins.sbt,protoc.sbt}, .gitignore, CLAUDE.md, README.md
src/main/protobuf/amoebagraph.proto
src/main/scala/io/github/aspen_ddp/amoebagraph/
  GraphId.scala            GraphId, TypedId
  DatabaseConfig.scala     DatabaseConfig and its validation
  Direction.scala          Direction enum
  Vertex.scala, Edge.scala public read views
  GraphReads.scala         read API shared by database and transaction
  GraphDatabase.scala      create/load/list, reads outside a transaction, withRetries
  GraphTransaction.scala   buffered writes, read set, commit()
  error/                   one file per error (as AmoebaFS)
  impl/Limits.scala        effective limits
  impl/records/            VertexRecord, EdgeCopy, OverflowNode, PropertySet, StoredValue, RecordCodec
  impl/plan/               PropertyPlanner, EdgeListPlanner (pure)
  impl/DatabaseRoot.scala  root object layout, index hosts, label hosts
  impl/Indexes.scala       the four index trees and per-label trees
  impl/Allocation.scala    pointer-first allocation, deletion helpers
  impl/ObjectReads.scala   reads of vertices, overflow lists, property sets
  impl/commit/             Operation, ReadSet, CommitAttempt, CommitLoop
  cmdline/                 Main, CreateCommand
src/test/scala/io/github/aspen_ddp/amoebagraph/  mirrors main; GraphTestSuite base
```

---

### Task 1: Project scaffold and boundary suite

**Files:**
- Create: `build.sbt`, `project/build.properties`, `project/plugins.sbt`, `project/protoc.sbt`, `.gitignore`,
  `CLAUDE.md`, `README.md`, `src/main/protobuf/amoebagraph.proto`, `src/main/scala/io/github/aspen_ddp/amoebagraph/Direction.scala`
- Test: `src/test/scala/io/github/aspen_ddp/amoebagraph/AspenBoundarySuite.scala`

**Interfaces:**
- Produces: `enum Direction { case Out, In, Both }`; proto package `io.github.aspen_ddp.amoebagraph.codec`

- [ ] **Step 1:** Run `sbt publishLocal` in `../aspen`. Expected: `[success]`.
- [ ] **Step 2:** Copy `../amoebafs/project/*` (build.properties, plugins.sbt, protoc.sbt) unchanged. Write
  `build.sbt` from `../amoebafs/build.sbt` with name `amoebagraph`, homepage
  `https://github.com/aspen-ddp/amoebagraph`, no dCache/Oracle resolvers and no nfs4j. Proto file holds only the
  `syntax`, `package io.github.aspen_ddp.amoebagraph.codec;`, `option java_multiple_files = true;` header and the
  comment that it imports nothing from Aspen. `.gitignore`: `target/`, `project/target/`, `project/project/`, `.bsp/`, `.idea/`.
- [ ] **Step 3:** Copy `AspenBoundarySuite` from `../amoebafs/src/test/.../AspenBoundarySuite.scala`, changing the
  package and the `amoebafs` example in the third assertion block to `amoebagraph`.
- [ ] **Step 4:** Run `sbt test`. Expected: 3 tests pass.
- [ ] **Step 5:** Write `CLAUDE.md` modelled on `../amoebafs/CLAUDE.md` (Aspen-as-library rules, layout table from
  File Structure above, build/test commands, development rules, the proto rule, pointer to the spec and `Backlog.txt`),
  and a short `README.md` saying what the project is and how to build it.
- [ ] **Step 6:** Commit: `git add -A && git commit -m "Scaffold AmoebaGraph project"`.

### Task 2: Ids

**Files:**
- Create: `GraphId.scala`; Modify: `amoebagraph.proto` (message `TypedId`)
- Test: `GraphIdSuite.scala`

**Interfaces:**
- Produces:
  - `final case class GraphId(bytes: com.google.protobuf.ByteString)` with `def size: Int` and
    `given Ordering[GraphId]` (unsigned byte-wise, the same as Aspen's `ByteArrayKeyOrdering`)
  - `enum TypedId { case IntId(v: Int); case LongId(v: Long); case FloatId(v: Float); case DoubleId(v: Double); case StringId(v: String); case UuidId(v: java.util.UUID) }`
    with `def toGraphId: GraphId` and `object TypedId { def decode(id: GraphId): Option[TypedId] }`

- [ ] **Step 1: Failing tests**

```scala
test("every type round-trips"):
  val all = List(IntId(-7), LongId(Long.MaxValue), FloatId(1.5f), DoubleId(-2.25), StringId("é"), UuidId(UUID.randomUUID()))
  all.foreach(t => TypedId.decode(t.toGraphId) shouldBe Some(t))
test("equal values give equal bytes and distinct types give distinct bytes"):
  IntId(1).toGraphId shouldBe IntId(1).toGraphId
  IntId(1).toGraphId should not be LongId(1).toGraphId
test("negative zero and NaN normalise"):
  DoubleId(-0.0).toGraphId shouldBe DoubleId(0.0).toGraphId
  FloatId(-0.0f).toGraphId shouldBe FloatId(0.0f).toGraphId
  DoubleId(java.lang.Double.longBitsToDouble(0x7ff8000000000001L)).toGraphId shouldBe DoubleId(Double.NaN).toGraphId
test("bytes that are not a TypedId decode to None"):
  TypedId.decode(GraphId(ByteString.copyFrom(Array[Byte](-1, -1, -1)))) shouldBe None
```

- [ ] **Step 2:** Run `sbt 'testOnly *GraphIdSuite'`. Expected: compile failure.
- [ ] **Step 3:** Add `message TypedId { oneof value { int32 int_id; int64 long_id; float float_id; double double_id; string string_id; bytes uuid_id; } }`.
  `toGraphId` normalises -0.0 to 0.0 and every NaN to the canonical `Double.NaN`/`Float.NaN`, then serializes
  (ScalaPB's `toByteString`, deterministic for a single-field message). `decode` returns `None` on a parse failure or
  an unset oneof.
- [ ] **Step 4:** Run the suite. Expected: PASS.
- [ ] **Step 5:** Commit `"Add GraphId and TypedId"`.

### Task 3: Configuration and limits

**Files:**
- Create: `DatabaseConfig.scala`, `impl/Limits.scala`, `error/InvalidConfig.scala`; Modify: proto (`DatabaseConfig`)
- Test: `DatabaseConfigSuite.scala`

**Interfaces:**
- Produces:
  - `final case class DatabaseConfig(indexAllocator: ObjectAllocatorId, nodeAllocator: ObjectAllocatorId, vertexEmbeddedPropertiesLimit: Int = 128 * 1024, edgeEmbeddedPropertiesLimit: Int = 32 * 1024, propertyTreeNodeSize: Int = 256 * 1024, indexTreeNodeSize: Int = 64 * 1024, propertyKeyLimit: Int = 16 * 1024, embeddedValueLimit: Int = 64 * 1024, absoluteValueLimit: Int = 10 * 1024 * 1024)`
    with `def encode(): Array[Byte]` and `object DatabaseConfig { def decode(a: Array[Byte]): DatabaseConfig }`
  - `final case class Limits(config: DatabaseConfig, objectLimit: Int, indexNodeSize: Int)`; `objectLimit` is the
    effective per-object limit of the node allocator
  - `object Limits { val DefaultObjectLimit: Int = 10 * 1024 * 1024; def from(config: DatabaseConfig, nodeMaxObjectSize: Option[Int], indexKvNodeLimit: Option[Int]): Either[InvalidConfig, Limits] }`
  - `class InvalidConfig(message: String) extends Exception(message)`

- [ ] **Step 1: Failing tests**

```scala
test("defaults with unlimited allocators"):
  val l = Limits.from(cfg, None, None).toOption.get
  l.objectLimit shouldBe 10 * 1024 * 1024
  l.indexNodeSize shouldBe 64 * 1024
test("allocator maxObjectSize below 10 MiB takes precedence"):
  Limits.from(cfg, Some(4 * 1024 * 1024), None).toOption.get.objectLimit shouldBe 4 * 1024 * 1024
test("index node size is capped by the index allocator's KV node limit"):
  Limits.from(cfg, None, Some(32 * 1024)).toOption.get.indexNodeSize shouldBe 32 * 1024
test("absolute value limit is capped at the object limit"):
  Limits.from(cfg, Some(1024 * 1024), None).toOption.get.config.absoluteValueLimit shouldBe 1024 * 1024
test("refusals"):
  Limits.from(cfg, Some(64 * 1024), None).isLeft shouldBe true          // vertex embedded 128 KiB cannot fit
  Limits.from(cfg.copy(embeddedValueLimit = 0), None, None).isLeft shouldBe true
  Limits.from(cfg.copy(propertyTreeNodeSize = 20 * 1024 * 1024), None, None).isLeft shouldBe true
test("config round-trips through protobuf"):
  DatabaseConfig.decode(cfg.encode()) shouldBe cfg
```

  (`cfg = DatabaseConfig(PoolObjectAllocatorId(PoolId(UUID.randomUUID())), PoolObjectAllocatorId(PoolId(UUID.randomUUID())))`)
- [ ] **Step 2:** Run; expect compile failure.
- [ ] **Step 3:** Implement. `from` refuses (Left) any non-positive setting, and any of vertex embedded, edge embedded,
  embedded value or property tree node size larger than `objectLimit`. It caps `absoluteValueLimit` at `objectLimit`
  and `indexTreeNodeSize` with `NodeAllocator.fittingNodeSize(indexTreeNodeSize, indexKvNodeLimit)`.
- [ ] **Step 4:** Run; PASS. **Step 5:** Commit `"Add database configuration and limits"`.

### Task 4: Stored records and their codec

**Files:**
- Create: `impl/records/{StoredValue,PropertySet,EdgeCopy,EdgeSet,VertexRecord,OverflowNode,RecordCodec}.scala`;
  Modify: proto (messages `StoredValue`, `PropertySet`, `EdgeCopy`, `Vertex`, `OverflowNode`; shapes and numbering are
  the builder's)
- Test: `impl/records/RecordCodecSuite.scala`

**Interfaces:**
- Produces:
  - `enum StoredValue { case Inline(bytes: ByteString); case Large(pointer: DataObjectPointer, size: Int) }`
  - `enum PropertySet { case Embedded(entries: Map[String, StoredValue]); case Tree(host: KeyValueObjectPointer) }`
  - `final case class EdgeCopy(edgeId: GraphId, label: String, other: DataObjectPointer, otherId: GraphId, properties: PropertySet, token: UUID)`
  - `enum EdgeSet { case Embedded(out: Vector[EdgeCopy], in: Vector[EdgeCopy]); case Overflow(outHead: Option[DataObjectPointer], inHead: Option[DataObjectPointer]) }`
  - `final case class VertexRecord(id: GraphId, label: String, properties: PropertySet, edges: EdgeSet, token: UUID)`
  - `final case class OverflowNode(edges: Vector[EdgeCopy], next: Option[DataObjectPointer])`
  - `object RecordCodec` with `encode(v: VertexRecord): Array[Byte]`, `decodeVertex(a: Array[Byte]): VertexRecord`,
    `encode(n: OverflowNode): Array[Byte]`, `decodeOverflowNode(a: Array[Byte]): OverflowNode`,
    `encode(entries: Map[String, StoredValue]): Array[Byte]` / `decodeEntries` (a property tree value is one
    `StoredValue`: `encodeValue(v: StoredValue): Array[Byte]`, `decodeValue`), and `encodedSize` of each
  - `val NewPointerReserve: Int = 128`: bytes the planners count for a pointer not yet allocated

- [ ] **Step 1: Failing tests:** round-trip a vertex in each of the four `PropertySet` × `EdgeSet` forms with inline and
  large values and self-loop copies; round-trip an `OverflowNode` with and without `next`; `encodedSize(x) shouldBe encode(x).length`
  for each; `NewPointerReserve` is at least the encoded size of a pointer from a test pool (build one with
  `DataObjectPointer(ObjectId(UUID.randomUUID()), PoolId(UUID.randomUUID()), None, Replication(3, 2), Array.fill(3)(StorePointer(…)))`
  as in Aspen's own codec tests).
- [ ] **Step 2:** Run; compile failure. **Step 3:** Implement with the ScalaPB messages; pointers as `pointer.toArray`
  bytes and `DataObjectPointer(bytes)` / `KeyValueObjectPointer(bytes)` back. **Step 4:** PASS.
- [ ] **Step 5:** Commit `"Add stored record encodings"`.

### Task 5: Property planner (pure)

**Files:**
- Create: `impl/plan/PropertyPlanner.scala`, `error/{PropertyKeyTooLarge,PropertyValueTooLarge}.scala`
- Test: `impl/plan/PropertyPlannerSuite.scala`

**Interfaces:**
- Consumes: `Limits`, `StoredValue`, `PropertySet`, `RecordCodec`
- Produces:
  - `enum ValueDecision { case Keep(v: StoredValue); case Inline(bytes: ByteString); case NewLarge(bytes: ByteString) }`
  - `final case class PropertyPlan(entries: Map[String, ValueDecision], toTree: Boolean, freedLarge: List[DataObjectPointer])`
    — `toTree` true means the final entries go to a (new or existing) property tree instead of the record
  - `object PropertyPlanner { def plan(current: Map[String, StoredValue], inTree: Boolean, changes: Map[String, Option[ByteString]], embeddedLimit: Int, limits: Limits): Either[Exception, PropertyPlan] }`
    — `changes` value `None` removes the key; `embeddedLimit` is the vertex or edge embedded properties limit;
    `current` holds only the entries the caller read (for a tree, the changed keys' current values)

- [ ] **Step 1: Failing tests (exact limits)**

```scala
// plan(current, inTree, changes, embeddedLimit) = PropertyPlanner.plan(..., defaultLimits) with .toOption.get / .left.get as used;
// large(p) = StoredValue.Large(p, 1024 * 1024)
val k = "k"; def bytes(n: Int) = ByteString.copyFrom(Array.fill(n)(1.toByte))
test("value at the embedded value limit stays inline, one byte over goes large"):
  plan(Map(), false, Map(k -> Some(bytes(64 * 1024))), 128 * 1024).entries(k) shouldBe a [ValueDecision.Inline]
  plan(Map(), false, Map(k -> Some(bytes(64 * 1024 + 1))), 128 * 1024).entries(k) shouldBe a [ValueDecision.NewLarge]
test("value over the absolute limit is refused"):
  plan(Map(), false, Map(k -> Some(bytes(10 * 1024 * 1024 + 1))), 128 * 1024).left.get shouldBe a [PropertyValueTooLarge]
test("key at 16 KiB accepted, one byte over refused"):
  plan(Map(), false, Map("a" * (16 * 1024) -> Some(bytes(1))), 128 * 1024).isRight shouldBe true
  plan(Map(), false, Map("a" * (16 * 1024 + 1) -> Some(bytes(1))), 128 * 1024).left.get shouldBe a [PropertyKeyTooLarge]
test("embedded set over the embedded limit moves to a tree"):
  val p = plan(Map(), false, (1 to 3).map(i => s"k$i" -> Some(bytes(60 * 1024))).toMap, 128 * 1024).toOption.get
  p.toTree shouldBe true
test("edge limit 32 KiB: one 40 KiB value stays inline but the set moves to a tree"):
  val p = plan(Map(), false, Map(k -> Some(bytes(40 * 1024))), 32 * 1024).toOption.get
  (p.toTree, p.entries(k).isInstanceOf[ValueDecision.Inline]) shouldBe (true, true)
test("once in a tree, stays in a tree even when small"):
  plan(Map(), true, Map(k -> Some(bytes(1))), 128 * 1024).toOption.get.toTree shouldBe true
test("overwriting or removing a large value frees its object"):
  plan(Map(k -> large(p1)), false, Map(k -> None), 128 * 1024).toOption.get.freedLarge shouldBe List(p1)
test("randomized: embedded result always encodes within the embedded limit"):  // 2,000 random change sets
```

- [ ] **Step 2:** Run; fail. **Step 3:** Implement; sizes via `RecordCodec`, counting `NewPointerReserve` for each
  `NewLarge`. Key size is UTF-8 bytes. **Step 4:** PASS. **Step 5:** Commit `"Add property planner"`.

### Task 6: Edge list planner (pure)

**Files:**
- Create: `impl/plan/EdgeListPlanner.scala`
- Test: `impl/plan/EdgeListPlannerSuite.scala`

**Interfaces:**
- Consumes: `VertexRecord`, `EdgeCopy`, `OverflowNode`, `RecordCodec`, `Limits`
- Produces:
  - `final case class EdgeChanges(addOut: Vector[EdgeCopy], addIn: Vector[EdgeCopy], removeOut: Set[GraphId], removeIn: Set[GraphId])`
  - `enum EmbeddedPlan { case StayEmbedded(out: Vector[EdgeCopy], in: Vector[EdgeCopy]); case MoveToOverflow(out: Vector[Vector[EdgeCopy]], in: Vector[Vector[EdgeCopy]]) }`
    — `MoveToOverflow` gives each direction's new list as node contents, head first
  - `object EdgeListPlanner { def planEmbedded(vertexWithoutEdges: VertexRecord, out: Vector[EdgeCopy], in: Vector[EdgeCopy], changes: EdgeChanges, objectLimit: Int): EmbeddedPlan }`
  - `enum ListPlan { case Unchanged; case RewriteHead(edges: Vector[EdgeCopy]); case PushHeads(oldHead: Vector[EdgeCopy], newHeads: Vector[Vector[EdgeCopy]]) }`
    and `def planHeadInsert(head: Option[OverflowNode], adds: Vector[EdgeCopy], objectLimit: Int): ListPlan`
    (`newHeads` head first; the last of them links to the old head)
  - `final case class NodeRemoval(index: Int, remaining: Vector[EdgeCopy], unlink: Boolean)` and
    `def planRemovals(nodes: Vector[OverflowNode], remove: Set[GraphId]): Vector[NodeRemoval]` — `nodes` is the list
    as scanned head first; `unlink` is true for an emptied non-head node (its predecessor is rewritten to skip it); an
    emptied head is kept as an empty head (my call from the spec's builder note) unless the whole list is empty, which
    the caller turns into `Overflow(None, …)`

- [ ] **Step 1: Failing tests**
  - adding edges that keep the encoded vertex ≤ `objectLimit` gives `StayEmbedded`; the edge that would exceed it gives
    `MoveToOverflow` with every edge (old and new) in the lists, none left in the vertex
  - a self-loop (one out and one in copy of the same edge id) lands in both directions
  - `planHeadInsert(None, adds, limit)` → `PushHeads(Vector(), …)` holding all adds; with room in the head →
    `RewriteHead`; adds exceeding one node → several `newHeads`, each encoding (with `NewPointerReserve` for `next`) ≤ limit
  - `planRemovals`: removing the only copy in a middle node unlinks it; in the head leaves an empty head; ids not found
    produce no entry
  - randomized: 2,000 random sequences of adds/removes on a modelled list; the multiset of edge ids always equals the
    model and every node fits the limit
- [ ] **Step 2:** fail. **Step 3:** Implement. **Step 4:** PASS. **Step 5:** Commit `"Add edge list planner"`.

### Task 7: Databases, roots and indexes

**Files:**
- Create: `GraphDatabase.scala` (create/load/list only in this task), `impl/DatabaseRoot.scala`, `impl/Indexes.scala`,
  `impl/Allocation.scala`, `error/{DatabaseNameInUse,NoSuchDatabase}.scala`
- Test: `GraphTestSuite.scala` (base), `GraphDatabaseSuite.scala`, `impl/AllocationSuite.scala`

**Interfaces:**
- Consumes: `DatabaseConfig`, `Limits`
- Produces:
  - `object GraphDatabase { val RegistryNamespace = "amoebagraph"; def create(client: AspenClient, name: String, config: DatabaseConfig): Future[GraphDatabase]; def load(client: AspenClient, name: String): Future[GraphDatabase]; def list(client: AspenClient): Future[List[String]] }`
  - `class GraphDatabase(val client: AspenClient, val uuid: UUID, val config: DatabaseConfig, private[amoebagraph] val limits: Limits, private[amoebagraph] val indexes: Indexes, private[amoebagraph] val nodeAllocator: ObjectAllocator, private[amoebagraph] val indexAllocator: ObjectAllocator)`
  - `enum IndexKind { case Vertex, Edge, VertexLabel, EdgeLabel }`
  - `class Indexes(client, hosts: Map[IndexKind, KeyValueObjectPointer], indexAllocator, nodeSize)` with
    `def tree(kind: IndexKind): Future[TieredKeyValueList]` (a `KVObjectRootManager(client, Indexes.RootKey, host)`),
    `def labelTree(host: KeyValueObjectPointer): Future[TieredKeyValueList]`,
    `def newLabelHost(entries: Map[Key, Value])(using Transaction): Future[KeyValueObjectPointer]` (allocates the host
    with its root already holding `entries`: `Root.create` then `allocateKeyValueObject(Map(RootKey -> root))`, so the
    host is not updated twice), `val RootKey: Key = Key("root")`
  - `object Allocation { def allocateFirst(alloc: ObjectAllocator)(using Transaction): Future[DataObjectPointer]; def writeAllocated(ptr: DataObjectPointer, content: Array[Byte])(using Transaction): Unit; def delete(ptr: ObjectPointer, refcount: ObjectRefcount)(using Transaction): Unit }`
    — `allocateFirst` is `alloc.allocateDataObject()`; `writeAllocated` is `tx.overwrite(ptr, ObjectRevision.Allocating, DataBuffer(content))`
    plus `tx.setRefcount(ptr, ObjectRefcount.Allocating, ObjectRefcount(0, 1))`, the public form of what
    `ObjectAllocator.stageDataObjectAllocation` does; `delete` sets the count to 0 from the refcount read
  - Database root KV object keys: `"uuid"`, `"config"`, `"vertex-index"`, `"edge-index"`, `"vertex-label-index"`,
    `"edge-label-index"` (each index value the host pointer)
- `GraphTestSuite extends IntegrationTestSuite` with `def newDatabase(name: String = "g", config: DatabaseConfig => DatabaseConfig = identity): Future[GraphDatabase]`
  using `PoolObjectAllocatorId(radicle.poolId)` for both allocators, and calling `waitForTransactionsToComplete()` after
  create (as AmoebaFS's suites do)

- [ ] **Step 1: Failing tests**
  - `AllocationSuite`: in one transaction, `allocateFirst` two objects, write each holding the other's pointer bytes,
    store one pointer in a KV object; after commit both read back holding the other's pointer (proves pointer-first
    allocation works through the public API before anything depends on it)
  - create then load by name: same uuid and config; `list` contains the name
  - creating an existing name fails `DatabaseNameInUse` (wrap Aspen's `KeyAlreadyExists` from `prepareRegisterId`)
  - loading an unknown name fails `NoSuchDatabase`
  - an invalid config fails `InvalidConfig` before any allocation (no name registered afterwards)
  - all four index trees start empty (`tree(k).flatMap(_.get(Key(Array[Byte](1))))` is `None`)
- [ ] **Step 2:** fail. **Step 3:** Implement following `SimpleFileSystem.create/load` in `../amoebafs` (single attempt
  for create; name registration first; the four hosts each allocated holding `RootKey -> Root(0, ByteArrayKeyOrdering, None, NodeAllocator(indexAllocatorId -> indexNodeSize))`).
  Allocators come from `client.getAllocator(id)`. **Step 4:** PASS. **Step 5:** Commit `"Add database create, load and list"`.

### Task 8: Transactions with vertices and vertex properties

**Files:**
- Create: `GraphReads.scala`, `Vertex.scala`, `GraphTransaction.scala`, `impl/ObjectReads.scala`,
  `impl/commit/{Operation,CommitAttempt,CommitLoop}.scala`, `error/{IdAlreadyInUse,VertexNotFound,IdTooLarge,LabelTooLarge,TooManyCollisions}.scala`;
  Modify: `GraphDatabase.scala`
- Test: `VertexSuite.scala`, `impl/commit/CommitLoopSuite.scala`

**Interfaces:**
- Consumes: Tasks 2–7
- Produces:
  - `final case class Vertex(id: GraphId, label: String)`
  - `trait GraphReads { def getVertex(id: GraphId): Future[Option[Vertex]]; def vertexProperty(id: GraphId, key: String): Future[Option[ByteString]]; def vertexProperties(id: GraphId): Future[Map[String, ByteString]] }`
    (missing vertex: `None` / `VertexNotFound` for the property calls)
  - `GraphDatabase extends GraphReads`; `def newTransaction(): GraphTransaction`
  - `class GraphTransaction(db: GraphDatabase) extends GraphReads` with `val token: UUID`,
    `def addVertex(id: GraphId, label: String, properties: Map[String, ByteString] = Map()): Unit`,
    `def setVertexProperty(id: GraphId, key: String, value: ByteString): Unit`,
    `def removeVertexProperty(id: GraphId, key: String): Unit`,
    `def commit(maxAttempts: Int = 10): Future[Unit]`. Writes are buffered (`Operation` list); size and
    id/label length checks that need no reads fail the call at once (`IdTooLarge`, `LabelTooLarge`, `PropertyKeyTooLarge`);
    reads in the transaction overlay the buffered operations on what was read (read-your-own-writes) by running the
    same per-object application the commit uses
  - `enum AttemptOutcome { case Committed; case Collision; case Unknown }` and
    `object CommitLoop { def run(maxAttempts: Int, backoff: Int => FiniteDuration, attempt: Boolean => Future[AttemptOutcome])(using ExecutionContext): Future[Unit] }`
    — `attempt(mayHaveCommitted)`; `Collision` (a `TransactionAborted`, or `KeyAlreadyExists` from a label index insert)
    retries; `Unknown` (`TransactionOutcomeUnknown`) retries with `mayHaveCommitted = true` from then on; other failures
    propagate; exhausting attempts fails `TooManyCollisions`
  - `class CommitAttempt(db, ops: Vector[Operation], token: UUID, mayHaveCommitted: Boolean)` with
    `def run(): Future[AttemptOutcome]`: reads every touched object fresh (vertex index entries, vertices, property
    trees, label index entries), applies operations per object, plans with Tasks 5–6, allocates pointer-first, stages
    one update per object (vertex `overwrite` at the revision read), one `prepareUpdates` per tree, commits

- [ ] **Step 1: Failing tests**
  - `CommitLoopSuite` (pure, fake attempts): Committed first try → success after 1 call; Collision ×2 then Committed →
    3 calls; Collision ×10 with `maxAttempts = 10` → `TooManyCollisions`; Unknown then Committed → the second call got
    `mayHaveCommitted = true`; a `VertexNotFound` failure is not retried (1 call)
  - `VertexSuite`: add a vertex with properties, commit, read back in a new transaction and from the database; label
    index holds it (`indexes.labelTree` for the label contains the id); a property set/remove commit is visible;
    a 200 KiB property set (four 50 KiB values) moves to a property tree and still reads back whole; a 1 MiB value is a
    large-value object (reads back equal) and overwriting it deletes the old object (`readOptional` of the old pointer
    is `None`); adding an existing id fails `IdAlreadyInUse` without retries; `setVertexProperty` on a missing vertex
    fails `VertexNotFound`; reading inside the transaction sees its own buffered vertex and properties before commit;
    two vertices with a new label in one transaction create one label host
- [ ] **Step 2:** fail. **Step 3:** Implement. Property trees: a KV host holding `Indexes.RootKey` → a
  `TreeKind.DataObjects` root with `LexicalKeyOrdering` and node size `propertyTreeNodeSize`, created with its initial
  entries in the host allocation (as `Indexes.newLabelHost`); opened with `DataObjectTKVL.open(client, new KVObjectRootManager(client, RootKey, host))`.
  A first use of a label inserts label → new host with `requireDoesNotExist`; that `KeyAlreadyExists` is a `Collision`,
  while one from the vertex index is `IdAlreadyInUse`. Backoff: random in `[0, 10ms * 2^attempt)` capped at 1 s (my call).
- [ ] **Step 4:** Run `sbt test`; all PASS. **Step 5:** Commit `"Add graph transactions for vertices"`.

### Task 9: Edges

**Files:**
- Create: `Edge.scala`, `error/EdgeNotFound.scala`; Modify: `GraphReads.scala`, `GraphTransaction.scala`,
  `impl/ObjectReads.scala`, `impl/commit/*`
- Test: `EdgeSuite.scala`

**Interfaces:**
- Produces:
  - `final case class Edge(id: GraphId, label: String, outId: GraphId, inId: GraphId)`
  - `GraphReads` gains `getEdge(id: GraphId): Future[Option[Edge]]`, `edgeProperty(id: GraphId, key: String): Future[Option[ByteString]]`,
    `edgeProperties(id: GraphId): Future[Map[String, ByteString]]`,
    `foreachEdge(vertexId: GraphId, direction: Direction, labels: Set[String] = Set())(fn: Edge => Future[Unit]): Future[Unit]`
    (empty `labels` = all)
  - `GraphTransaction` gains `addEdge(id: GraphId, label: String, outId: GraphId, inId: GraphId, properties: Map[String, ByteString] = Map()): Unit`,
    `setEdgeProperty(id: GraphId, key: String, value: ByteString): Unit`, `removeEdgeProperty(id: GraphId, key: String): Unit`

- [ ] **Step 1: Failing tests**
  - an edge between two existing vertices: both copies present (`foreachEdge(out, Out)` and `foreachEdge(in, In)`),
    `getEdge` returns it, edge index and edge label index hold it
  - **Review Focus 2:** an edge between two vertices created in the same transaction; after commit each copy's `other`
    pointer equals the other vertex's pointer in the vertex index
  - **Review Focus 1:** a self-loop plus `setVertexProperty` on that vertex in one transaction commits (one update of
    the vertex) and the vertex has the out copy, the in copy and the property; `foreachEdge(v, Both)` yields the edge twice
  - edge properties: embedded change rewrites both copies (both endpoints' copies show the new value); 40 KiB of
    properties moves to a shared tree whose host pointer is the same in both copies; a later property change on it
    leaves both vertex objects' revisions unchanged (`readMetadata`)
  - a 1 MiB edge value is one large-value object referenced by both copies
  - `addEdge` with a missing endpoint fails `VertexNotFound`; an existing edge id fails `IdAlreadyInUse`;
    `setEdgeProperty` on a missing edge fails `EdgeNotFound`
  - label filter: edges with labels a, b, c; `foreachEdge(v, Out, Set("a","c"))` yields exactly those two
- [ ] **Step 2:** fail. **Step 3:** Implement. All operations touching one vertex object merge into its single update
  (self-loops add both copies to the same record). **Step 4:** PASS. **Step 5:** Commit `"Add edges"`.

### Task 10: Edge overflow lists

**Files:**
- Modify: `impl/ObjectReads.scala`, `impl/commit/*`
- Test: `OverflowSuite.scala` (its pool small enough that a few edges overflow: override `testPoolMaxSliceSize`, or
  give the test config an edge-heavy load; builder picks the cheaper way and documents it in the suite)

**Interfaces:**
- Consumes: `EdgeListPlanner` (Task 6), `Allocation` (Task 7)

- [ ] **Step 1: Failing tests**
  - adding edges until the vertex would exceed the object limit moves all of its edges to overflow lists: the vertex
    record holds `EdgeSet.Overflow` and only a few KiB; every edge is still returned by `foreachEdge` in both directions
  - further edges go into the head; when it is full a new head is allocated and the vertex points to it; `getEdge` finds
    an edge in the deepest node
  - a property change on an overflowed vertex leaves the head node's revision unchanged
  - adding 500 edges to one vertex across 50 transactions: all 500 returned, each node within the limit
- [ ] **Step 2:** fail. **Step 3:** Implement. **Step 4:** PASS. **Step 5:** Commit `"Add edge overflow lists"`.

### Task 11: Removing edges and vertices

**Files:**
- Create: `error/VertexTooLargeToDelete.scala`; Modify: `GraphTransaction.scala`, `impl/commit/*`
- Test: `RemovalSuite.scala`

**Interfaces:**
- Produces: `GraphTransaction.removeEdge(id: GraphId): Unit`, `GraphTransaction.removeVertex(id: GraphId): Unit`;
  `object CommitAttempt { val MaxObjectsPerRemoval: Int = 1000 }` (my call: objects touched by one vertex removal)

- [ ] **Step 1: Failing tests**
  - removing an edge removes both copies, its edge and edge-label index entries, its shared property tree and large
    values (`readOptional` of each pointer is `None`)
  - removing an edge in a middle overflow node unlinks and deletes that node when it empties
  - removing a vertex with edges to three neighbours removes the vertex, its index entries, every copy in the neighbours,
    the edges' index entries, its property tree and large values; a self-loop on it is handled
  - **Review Focus 3:** `removeVertex(v)` then `setVertexProperty(v, …)` in the same transaction fails `VertexNotFound`
    at commit; `removeVertex(v)` then `addVertex(v, …)` in one transaction commits a fresh vertex with no edges
  - a vertex whose removal would touch more than `MaxObjectsPerRemoval` objects fails `VertexTooLargeToDelete` and
    changes nothing (test with the constant overridable: `private[amoebagraph] var` or a parameter, builder's call)
  - removing a missing edge/vertex fails `EdgeNotFound` / `VertexNotFound`
- [ ] **Step 2:** fail. **Step 3:** Implement. **Step 4:** PASS. **Step 5:** Commit `"Add edge and vertex removal"`.

### Task 12: Read set, conflicts and unknown outcomes

**Files:**
- Create: `impl/commit/ReadSet.scala`, `error/ReadConflict.scala`; Modify: `GraphTransaction.scala`,
  `GraphDatabase.scala`, `impl/commit/*`
- Test: `ConcurrencySuite.scala`

**Interfaces:**
- Produces:
  - `final class ReadSet` recording `objects: Map[ObjectId, (ObjectPointer, ObjectRevision)]` and
    `keys: Map[(IndexRef, Key), Option[ObjectRevision]]` (`None` = read absent; `IndexRef` names an index or a label tree host)
  - `GraphDatabase.withRetries[T](maxAttempts: Int = 10)(fn: GraphTransaction => Future[T]): Future[T]` — runs `fn` on
    a new transaction, commits, and on `ReadConflict` runs `fn` again on another new one; after `maxAttempts` fails
    `TooManyCollisions`
  - Validation rule (from the spec, made concrete): every read through a `GraphTransaction` that reaches Aspen records
    its object revisions and index key revisions; reads served from the transaction's own buffered writes record
    nothing. In each attempt, after staging all writes, the attempt reads the metadata of every read-set object; a
    revision differing from the recorded one fails `ReadConflict` (revisions never repeat, so an equal revision read
    after the writes' own reads proves those reads saw it too). Objects the transaction does not update
    (`tx.updates(ptr)` false) get `tx.sharedLockRevision(ptr, rev)`. Read index keys go into that tree's batch: not
    written → `requireAtRevision` / `requireAbsent`; deleted → `deletesAtRevision`; read absent and inserted → the
    insert's `requireDoesNotExist` already holds it
  - Unknown-outcome recognition, with `mayHaveCommitted`: an add whose id is held by a vertex or edge copy carrying this
    transaction's `token` is skipped as applied; a remove whose target is missing is skipped as applied; property sets
    and removes are replayed (idempotent). If nothing is left to stage (`tx.isEmpty`), the attempt returns `Committed`
    without committing

- [ ] **Step 1: Failing tests**
  - two transactions each add an edge to the same hub vertex and commit concurrently: both succeed, the hub has both
  - tx1 reads vertex A's property; tx2 sets it and commits; tx1 sets a property on B and commits → `ReadConflict`, B unchanged
  - tx1 reads that vertex id X is absent (`getVertex` = None); tx2 adds X; tx1 adds Y and commits → `ReadConflict`
  - `withRetries` reruns the closure after a `ReadConflict` and then commits
  - **Review Focus 4:** two transactions adding vertices with the same new label commit concurrently: both succeed,
    the label index holds one host and its tree both ids
  - recognition: commit a transaction adding V and edge E; then run a `CommitAttempt` with the same operations and
    token and `mayHaveCommitted = true`: it returns `Committed`, and nothing changed (vertex revision unchanged); the
    same with a different token returns failure `IdAlreadyInUse`
- [ ] **Step 2:** fail. **Step 3:** Implement. **Step 4:** PASS. **Step 5:** Commit `"Add read-set validation and unknown-outcome recognition"`.

### Task 13: Walks

**Files:**
- Modify: `GraphReads.scala`, `GraphDatabase.scala`, `GraphTransaction.scala`
- Test: `WalkSuite.scala`

**Interfaces:**
- Produces on `GraphReads`: `foreachVertex(fn: Vertex => Future[Unit]): Future[Unit]`,
  `foreachEdge(fn: Edge => Future[Unit]): Future[Unit]`, `foreachVertexWithLabel(label: String)(fn: Vertex => Future[Unit]): Future[Unit]`,
  `foreachEdgeWithLabel(label: String)(fn: Edge => Future[Unit]): Future[Unit]`. Each walks its index with
  `TieredKeyValueList.foreach` (node by node, never the whole index in memory) and reads each element. Inside a
  transaction, walks also yield the transaction's buffered additions and skip its buffered removals; walks record no
  read-set entries (my call: a walk is not a decision on any one element; documented in the scaladoc)

- [ ] **Step 1: Failing tests:** 300 vertices over three labels and 200 edges over two labels; each walk yields
  exactly the expected id sets; a label with no elements yields nothing; inside a transaction with a buffered add and a
  buffered removal, `foreachVertex` reflects both
- [ ] **Step 2:** fail. **Step 3:** Implement. **Step 4:** PASS. **Step 5:** Commit `"Add index walks"`.

### Task 14: Command line program

**Files:**
- Create: `cmdline/{Main,AmoebagraphArgs,CreateCommand}.scala`
- Test: `cmdline/CreateCommandSuite.scala`

**Interfaces:**
- Consumes: Aspen's `CommandLineProgram`, `ClientSession.createAspenClient`, `CommandSupport.{awaitAndReport, list_entries}`
  (as `../amoebafs/.../cmdline/Main.scala` uses them)
- Produces: program `amoebagraph` with commands `create <name> --allocator <a> [--index <a>] [--node <a>] [--vertex-embedded <bytes>] [--edge-embedded <bytes>] [--property-tree-node <bytes>] [--index-node <bytes>] [--key-limit <bytes>] [--embedded-value <bytes>] [--absolute-value <bytes>]`
  and `list`; `object CreateCommand { def create(client: AspenClient, name: String, allocator: String, index: Option[String], node: Option[String], sizes: Map[String, Int]): Future[UUID] }`.
  Allocators are named as `amoebafs create` names them (follow its `CreateCommand` resolution); errors become one-line
  `ConfigError`s

- [ ] **Step 1: Failing tests** (modelled on `../amoebafs/.../CreateCommandSuite.scala`): create with one allocator
  sets both; separate `--index`/`--node` are honoured; a size option overrides its default; an unknown allocator and a
  taken name each fail with a one-line `ConfigError`; `list` output contains the created name
- [ ] **Step 2:** fail. **Step 3:** Implement. **Step 4:** `sbt test` — the whole suite passes.
- [ ] **Step 5:** Commit `"Add amoebagraph command line program"`.
