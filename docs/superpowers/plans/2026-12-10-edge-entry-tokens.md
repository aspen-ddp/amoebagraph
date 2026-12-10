# Creating Tokens in Entries, and Removals that Spare Dangling Copies: Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** No label or index entry of a dangling edge is left behind when its id is used again, and the durable
removal's cleanup decides which entries belong to the old edge by token, without reading a neighbour's whole list.

**Architecture:** (A) Ordinary commits stop touching dangling copies: removing or rewriting copies by edge id skips
copies the removal register calls dangling. (B) Index entries and label tree values store the creating token beside the
pointer; the cleanup compares that token with V's copy's token, reads a neighbour only as far as its copy, and never
reads a neighbour the register names.

**Tech Stack:** Scala 3, ScalaPB, Aspen (TKVL, transactions), ScalaTest with Aspen's in-memory fixtures.

**Spec:** `docs/superpowers/specs/2026-12-10-edge-entry-tokens-design.md`

## Global Constraints

- Every Aspen transaction updates each object at most once, contains a pin, and stores the pointer of every object it
  allocates
- `amoebagraph.proto` must not import Aspen's `codec.proto`; Aspen values are bytes in Aspen's encodings
- No compatibility with databases stored in the old format (none exist outside tests)
- Every change to the stored format, commit behaviour or cleanup updates `docs/Design.md` in the same commit
- Quiet Scala 3 syntax; indented if/then/else
- Builder's call recorded here, deviating from the spec's wording: (A) matches removed copies by "id, and not dangling"
  rather than by token. The register as read is already in the attempt's read set, and the same predicate also stops
  property rewrites (`CommitAttempt.stageVertex`'s `rewritten`) from touching dangling copies, which a token
  would need extra plumbing through `VertexChange` for

## Review Focus

1. Property change on the new edge reusing a dangling id: the dangling copy keeps its own property set (Task 1 test)
2. Removing and re-adding the reused id in one transaction: the dangling copy stays, the new edge is live (Task 1 test)
3. Overflowed neighbour holding both copies of one id in different nodes: the cleanup removes only the old one and
   writes only that node (Task 3 test)
4. An entry whose token matches but whose pointer is neither V nor the neighbour cannot happen; the cleanup still
   requires the token alone, and a retry never writes a second copy with the same token (Recognition finds the
   dangling copy's token: `DanglingReadsSuite` "a retry recognises its own edge, though the edge's other end is being
   removed since" must keep passing)
5. Node floor and budget arithmetic after the index value grows: `DatabaseConfigSuite` and `NodeFloorSuite` keep
   passing with the new `IndexValueAllowance`

---

### Task 1: Ordinary commits spare dangling copies

**Files:**
- Modify: `src/main/scala/io/github/aspen_ddp/amoebagraph/impl/plan/EdgeListPlanner.scala` (`EdgeChanges`,
  `planEmbedded`, `planListChange`)
- Modify: `src/main/scala/io/github/aspen_ddp/amoebagraph/impl/commit/AttemptPlan.scala` (`AttemptPlan.register`)
- Modify: `src/main/scala/io/github/aspen_ddp/amoebagraph/impl/commit/AttemptPlanner.scala:123-124`
- Modify: `src/main/scala/io/github/aspen_ddp/amoebagraph/impl/commit/CommitAttempt.scala` (`stageVertex`,
  `stageList`, `stageDurableCopies`)
- Modify: `docs/Design.md` (the ordinary removal's treatment of dangling copies)
- Test: `src/test/scala/io/github/aspen_ddp/amoebagraph/VertexCleanupSuite.scala`,
  `src/test/scala/io/github/aspen_ddp/amoebagraph/impl/plan/EdgeListPlannerSuite.scala`

**Interfaces:**
- Produces: `EdgeChanges(addOut: Vector[EdgeCopy], addIn: Vector[EdgeCopy], removeOut: EdgeCopy => Boolean,
  removeIn: EdgeCopy => Boolean)`; `EdgeListPlanner.planListChange(nodes, rewrite, remove: EdgeCopy => Boolean, adds,
  objectLimit, unlink)`; `AttemptPlan.register` is the register as the attempt read it (Some whenever it was read), and
  `AttemptPlan.dangling(c: EdgeCopy): Boolean = register.exists(_.dangling(c))`

- [ ] **Step 1: Write the failing tests** in `VertexCleanupSuite`, next to "reused edge id":

```scala
  atest("reused edge id under another label, the new edge removed before the cleanup"):
    // For each (newFrom, newTo) in Seq("a" -> "b", "a" -> "a"), a database of its own (name s"g$i"):
    // a, v, b; e1 "knows" a -> v; beginRemoval(v); add e1 "likes" newFrom -> newTo; then removeEdge(e1).
    // Before the cleanup:
    aStoredOut.filter(_.edgeId == id("e1")).map(_.otherId) shouldBe Vector(id("v"))   // the old copy stays
    // After cleanUp(db, v, token):
    labelEntry(db, "knows", id("e1")) shouldBe None
    labelEntry(db, "likes", id("e1")) shouldBe None
    indexEntry(db, id("e1")).map(_.isInstanceOf[IndexEntry.Removed]) shouldBe Some(true)
    storedCopies(db, id("a")) has no copy of e1, out or in

  atest("a property change on an edge reusing a dangling id leaves the dangling copy's properties"):
    // a, v, b; e1 "knows" a -> v with Map("p" -> 1 byte); beginRemoval(v); add e1 "knows" a -> b;
    // setEdgeProperty(e1, "q", 1 byte) in a later transaction
    oldCopy.properties shouldBe the old copy's properties as stored before the change
    newCopy.properties holds "q" and not "p"
    // then cleanUp: getEdge(e1) is the new edge, its properties Map("q" -> ...), and labelEntry "knows" names a

  atest("removing and adding a reused id in one transaction keeps the dangling copy"):
    // a, v, b; e1 a -> v; beginRemoval(v); add e1 a -> b; then one transaction: removeEdge(e1), addEdge(e1, a -> b)
    a's stored out copies of e1: the old (to v) and one new (to b); after cleanUp only the new, and getEdge(e1) is it
```

In `EdgeListPlannerSuite`, update the existing `EdgeChanges`/`planListChange` calls to pass predicates
(`c => ids.contains(c.edgeId)`), and add: `planEmbedded` with two out copies of one id, `removeOut` true for only one
of them by `other`, keeps the other.

- [ ] **Step 2: Run them and see the first two fail**

Run: `sbt 'testOnly *VertexCleanupSuite -- -z "reused" -z "dangling"'`
Expected: "reused edge id under another label, ..." fails on the old copy (gone) and the leaked "knows" entry
(this reproduces the Backlog leak); the property test fails on the dangling copy's properties. `EdgeListPlannerSuite`
does not compile yet.

- [ ] **Step 3: Implement**

- `EdgeListPlanner`: `EdgeChanges.removeOut/removeIn` and `planListChange`'s `remove` become `EdgeCopy => Boolean`;
  `planEmbedded` filters with them
- `AttemptPlanner`: pass `removals.register` to `AttemptPlan` always (not only with durable vertices).
  `stageDurableRemovals` keeps throwing when durables exist without a register
- `AttemptPlan`: document `register` as the register as read; add `dangling`
- `CommitAttempt`: every copy predicate built from a set of ids (`v.change.removeOut/In` in `stageVertex`,
  `stageDurableCopies`'s `removeOut/In`, and `rewritten`/`copyProps.contains` for rewrites) also requires
  `!plan.dangling(c)`. `stageVertex` and `stageDurableCopies` receive the predicate (or the plan); `stageList` takes
  `remove: EdgeCopy => Boolean`
- `docs/Design.md`: where removal is described, a sentence that an ordinary commit never removes or rewrites a dangling
  copy, even one sharing its id with the edge it changes: dangling copies belong to the removal task

- [ ] **Step 4: Run the tests**

Run: `sbt 'testOnly *VertexCleanupSuite *EdgeListPlannerSuite *DanglingReadsSuite *RemovalSuite *EdgeSuite'`
Expected: all pass.

- [ ] **Step 5: Commit**

```bash
git add -A src docs/Design.md
git commit -m "Spare dangling copies when a commit removes or rewrites copies by edge id"
```

### Task 2: Index entries and label tree values carry the creating token

**Files:**
- Modify: `src/main/protobuf/amoebagraph.proto` (`IndexEntry`, new `LabelEntry`)
- Modify: `src/main/scala/io/github/aspen_ddp/amoebagraph/impl/records/IndexEntry.scala`
- Create: `src/main/scala/io/github/aspen_ddp/amoebagraph/impl/records/LabelEntry.scala`
- Modify: `src/main/scala/io/github/aspen_ddp/amoebagraph/impl/records/RecordCodec.scala`
- Modify: `src/main/scala/io/github/aspen_ddp/amoebagraph/impl/Limits.scala:30-33` (`IndexValueAllowance`)
- Modify: `src/main/scala/io/github/aspen_ddp/amoebagraph/impl/ObjectReads.scala:292` (`labelEntryPointer`)
- Modify: `src/main/scala/io/github/aspen_ddp/amoebagraph/impl/IndexWalks.scala:45,53`
- Modify: `src/main/scala/io/github/aspen_ddp/amoebagraph/impl/commit/CommitAttempt.scala:303-313`
- Modify: `src/main/scala/io/github/aspen_ddp/amoebagraph/impl/commit/IndexStaging.scala` (`stageLabels`)
- Modify: `src/main/scala/io/github/aspen_ddp/amoebagraph/impl/removal/CleanupBatch.scala:177` (decode only; logic is
  Task 3)
- Modify: `docs/Design.md` (Indexes section: entry values)
- Test: `src/test/scala/io/github/aspen_ddp/amoebagraph/impl/records/RecordCodecSuite.scala`,
  `src/test/scala/io/github/aspen_ddp/amoebagraph/EdgeSuite.scala` (or `VertexSuite`), and the tests that build or
  decode entries: `TombstoneDeletionSuite`, `VertexCleanupSuite.labelEntry`, `NodeFloorSuite`

**Interfaces:**
- Produces:
  - proto: `message IndexEntry { message Live { bytes pointer = 1; bytes token = 2; } message Removed {...}
    oneof value { Live live = 3; Removed removed = 2; } reserved 1; }` and
    `message LabelEntry { bytes pointer = 1; bytes token = 2; }` (tokens: UUID as 16 bytes)
  - `IndexEntry.Live(pointer: DataObjectPointer, token: UUID)`; `IndexEntry.live: Option[DataObjectPointer]` unchanged
  - `final case class LabelEntry(pointer: DataObjectPointer, token: UUID)` in `impl.records`
  - `RecordCodec.encode(e: LabelEntry): Array[Byte]`, `RecordCodec.decodeLabelEntry(a: Array[Byte]): LabelEntry`
  - `ObjectReads.labelEntry(value: Value): LabelEntry` replacing `labelEntryPointer`
  - `IndexStaging.stageLabels(kind, hosts, inserts: Vector[(String, GraphId, LabelEntry)], deletes)`
  - `Limits.IndexValueAllowance = PointerAllowance + 24` (a pointer, a 16-byte token, and their protobuf framing)

- [ ] **Step 1: Write the failing tests**

```scala
  // RecordCodecSuite
  test("index and label entries round-trip with their tokens"):
    val p = DataObjectPointer(...)   // as the suite's other pointers
    val t = UUID.randomUUID()
    RecordCodec.decodeIndexEntry(RecordCodec.encode(IndexEntry.Live(p, t))) shouldBe IndexEntry.Live(p, t)
    RecordCodec.decodeIndexEntry(RecordCodec.encode(IndexEntry.Removed(t))) shouldBe IndexEntry.Removed(t)
    RecordCodec.decodeLabelEntry(RecordCodec.encode(LabelEntry(p, t))) shouldBe LabelEntry(p, t)
    RecordCodec.encode(IndexEntry.Live(p, t)).length should be <= Limits.IndexValueAllowance

  // EdgeSuite
  atest("an edge's index and label entries hold its creating token, as its copies do"):
    // add a, b and e1 "knows" a -> b; read a's stored out copy of e1
    indexEntry(e1) shouldBe Some(IndexEntry.Live(aPointer, copy.token))
    label "knows" entry of e1 shouldBe LabelEntry(aPointer, copy.token)
    vertex index entry of a shouldBe IndexEntry.Live(aPointer, aRecord.token)
    vertex label "person" entry of a shouldBe LabelEntry(aPointer, aRecord.token)
```

- [ ] **Step 2: Run them to see them fail to compile**

Run: `sbt 'testOnly *RecordCodecSuite'`
Expected: compile errors (`IndexEntry.Live` takes one argument; no `LabelEntry`).

- [ ] **Step 3: Implement**

Proto, records and codec as in Interfaces; `CommitAttempt` writes `IndexEntry.Live(pointer, token)` and passes
`LabelEntry(pointer, token)` to `stageLabels` (the attempt's token, the same one `newCopy` and new vertex records
carry); `IndexStaging` encodes them; `IndexWalks` and `CleanupBatch.labelEntry` read `ObjectReads.labelEntry(v).pointer`.
Update the tests that construct `Live` or decode label values. `docs/Design.md`'s Indexes section: index entries hold
the pointer and the creating token, or a tombstone; label tree values hold the pointer and the creating token.

- [ ] **Step 4: Run the full suite**

Run: `sbt test`
Expected: all pass (floors in `DatabaseConfigSuite`/`NodeFloorSuite` follow from `IndexValueAllowance`; if one pins
an exact floor value, update the value, not the rule).

- [ ] **Step 5: Commit**

```bash
git add -A src docs/Design.md
git commit -m "Store the creating token in index entries and label tree values"
```

### Task 3: The cleanup decides by token and reads neighbours only as far as their copy

**Files:**
- Modify: `src/main/scala/io/github/aspen_ddp/amoebagraph/impl/removal/CleanupBatch.scala` (`add`, `readNeighbour`,
  `labelEntry`, the class doc)
- Modify: `src/main/scala/io/github/aspen_ddp/amoebagraph/impl/removal/CleanupPlan.scala` (`LabelEntry` →
  `LabelRead(host: KeyValueObjectPointer, key: Key, entry: records.LabelEntry, revision: ObjectRevision)`)
- Modify: `docs/Design.md` (durable removal's cleanup), `Backlog.txt`
- Test: `src/test/scala/io/github/aspen_ddp/amoebagraph/VertexCleanupSuite.scala`

**Interfaces:**
- Consumes: `IndexEntry.Live(pointer, token)`, `LabelEntry(pointer, token)`, `ObjectReads.labelEntry` (Task 2)
- Produces: nothing new outside `impl.removal`

- [ ] **Step 1: Write the failing tests**

```scala
  atest("the cleanup removes an old edge's entries by token, though the neighbour no longer holds its copy"):
    // a, v; e1 "knows" a -> v; beginRemoval(v); then rewrite a's vertex object without its copy of e1, with a raw
    // Aspen transaction at a's revision as read (a test helper: read a, encode the record without the copy,
    // tx.overwrite, commit)
    // cleanUp(db, v, token):
    labelEntry(db, "knows", id("e1")) shouldBe None
    indexEntry(db, id("e1")) shouldBe Some(IndexEntry.Removed(token))

  atest("an overflowed neighbour holding the old and the new copy of one id"):
    // a with enough out edges to overflow (as "an overflowed neighbour" does), e1 "knows" a -> v among the earliest;
    // beginRemoval(v); add e1 "knows" a -> b (the new copy goes to the head node); cleanUp:
    a's stored out copies of e1 shouldBe only the new one (to b)
    labelEntry(db, "knows", id("e1")).map(_.id) shouldBe Some(a.id)
    getEdge(e1) shouldBe Some(Edge(e1, "knows", a, b))
```

The first fails today: `namesOld` needs the old copy in the neighbour.

- [ ] **Step 2: Run them**

Run: `sbt 'testOnly *VertexCleanupSuite -- -z "by token" -z "old and the new copy"'`
Expected: the first fails (entries left), the second passes already (it guards the rewrite).

- [ ] **Step 3: Implement**

In `CleanupBatch.add`: an index entry is the old edge's iff it is `IndexEntry.Live(_, t)` with `t == c.token`; a label
entry iff `entry.token == c.token`. Remove `namesOld`. `readsNeighbour = !toV(c) && !register.names(n)` (a neighbour
the register names is never read: its own cleanup deletes its copy, and the entries no longer need it). `readNeighbour`
loses `whole`: it reads as far as the node holding a copy `old` holds for, or to the list's end when there is none.
Update the class doc (no more reading copies to tell old entries from new) and `CleanupPlan`'s `LabelRead`.

`docs/Design.md`: the cleanup tells an old edge's entries from a new edge's by the creating token they hold.

`Backlog.txt`: delete "Stale label entries after id reuse". Rewrite "Cleanup batches on busy neighbours" to what
remains: a batch reads each neighbour as far as the node holding its copy and locks, at their revisions, the nodes it
read and does not write (those before that node, and the neighbour object when only nodes change); an edge change in
any of them aborts the batch, and a busy hub can still starve a cleanup (liveness, not safety). Keep the note that the
node holding the copy is written at its revision regardless. Replace the token note with the remaining option: drop
the locks on nodes read and not written, if `planListRemoval`'s relinking does not depend on them (check before
dropping: unlinking an emptied node rewrites its predecessor).

- [ ] **Step 4: Run the full suite**

Run: `sbt test`
Expected: all pass.

- [ ] **Step 5: Commit**

```bash
git add -A src docs/Design.md Backlog.txt
git commit -m "Tell a dangling edge's entries by their token in the cleanup; read neighbours only to their copy"
```
