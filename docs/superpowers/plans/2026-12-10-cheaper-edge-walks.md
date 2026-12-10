# Cheaper Edge Walks Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Edge walks read each outgoing overflow list once instead of once per edge.

**Architecture:** A new `ObjectReads.walkOutgoing` reads a vertex's outgoing copies one node at a time and survives
nodes deleted mid-read. `IndexWalks.edges` walks the vertex index and uses it for every vertex. `IndexWalks.edgesWithLabel`
groups each label-tree node's entries by outgoing vertex and uses it once per group.

**Tech Stack:** Scala 3, Aspen (TKVL, `AspenClient`), ScalaTest through `GraphTestSuite`.

**Spec:** `docs/superpowers/specs/2026-12-10-cheaper-edge-walks-design.md`

## Global Constraints

- Edge walks no longer promise id order. Vertex walks keep it.
- At most one overflow node is held in memory per vertex. A label walk holds one label-tree node's entries.
- `fn` runs on one edge at a time, each after the previous one's future completes. A failing `fn` fails the walk with
  `fn`'s own exception, unwrapped, and `fn` is not called again.
- Removal filtering is as today: the register is read once at the walk's start. A vertex it names yields nothing, and
  dangling copies (`register.dangling`) are passed over.
- At most `ObjectReads.MaxRereads` reads of a vertex for deleted nodes. Past that, fail `IllegalStateException`, as
  `fromVertex` does.
- Project rules (CLAUDE.md): quiet syntax, no code under `io.github.aspen_ddp.aspen`. `docs/Design.md` is updated in
  the same change.

## Review Focus

- `fn` itself fails with an `InvalidObject` that proves deletion. The walk must fail with it, not mistake it for a
  deleted vertex or node and skip or re-read. Test in Task 2.
- A node deleted after some of its vertex's copies were yielded. No copy may be yielded twice, and live copies in later
  nodes must still be yielded. Tests in Tasks 1 and 2.
- A label entry whose id's first non-dangling copy has another label (an id reused since). Nothing is yielded for it.
  This is covered by the existing `foreachEdgeWithLabel` tests, which must stay green.
- A label tree whose host is deleted mid-walk (`walkLabel`'s recovery). The walk ends without failing and without
  processing the buffered group. Covered by `LabelDeletionSuite`, which must stay green.
- One outgoing vertex has entries spread over several label-tree nodes. It is read once per tree node, and every edge
  is yielded once. Test in Task 3.

---

### Task 1: `ObjectReads.walkOutgoing`

**Files:**
- Modify: `src/main/scala/io/github/aspen_ddp/amoebagraph/impl/ObjectReads.scala` (near `findEdge` and `fromVertex`)
- Test: `src/test/scala/io/github/aspen_ddp/amoebagraph/OverflowSuite.scala`

**Interfaces:**
- Produces:
  ```scala
  /** Runs `fn` on the vertex's outgoing copies, a batch at a time: the embedded copies in one batch, or each overflow
    * node's copies in list order, each node read only after `fn` on the previous batch completes. Stops after a batch
    * once `enough()` holds. A node deleted under the read: the vertex is read again and its list walked from the
    * head, passing over copies (by edge id and token) already handed to `fn`, at most `MaxRereads` reads in all
    * (`fromVertex`'s rule and failure). `fn` receives the vertex as last read. A failure of `fn` ends the walk with
    * that failure as is, never taken for a deleted node. Fails `InvalidObject` if the vertex itself is deleted.
    */
  def walkOutgoing(vertex: ReadVertex, enough: () => Boolean = () => false)
                  (fn: (ReadVertex, Vector[EdgeCopy]) => Future[Unit]): Future[Unit]
  ```
  Copies are unfiltered: dangling copies are passed to `fn`, and the caller filters. Run `afterNodeRead` after each
  node read, as `listNodes` does, so tests can count reads and change the list. Keep `fn`'s failures apart from read
  failures with a private wrapper that is unwrapped on exit.

- [ ] **Step 1: Write the failing tests** in `OverflowSuite`, next to the "unlinked by an unrelated removal" tests:

  ```scala
  atest("walkOutgoing hands every outgoing copy once, a node at a time, reading each node once"):
    // targetBehindNodes(db) -> list; count afterNodeRead calls with a counting ObjectReads
    // walkOutgoing(rv)((_, cs) => collect cs)
    collected.map(_.edgeId) shouldBe list.flatMap(_._2.edges).map(_.edgeId)   // list order, no duplicates
    batches shouldBe list.size
    nodeReads shouldBe list.size

  atest("walkOutgoing past a node unlinked under it hands each live copy once, the later nodes' included"):
    // reads = unlinkingSecond(db, list); walk h's outgoing copies with it
    ids.distinct shouldBe ids
    ids.toSet shouldBe now.map(_.id).toSet ++ list.head._2.edges.map(_.edgeId)   // now = edges(db, h, Out) after
    ids should contain(id("target"))

  atest("walkOutgoing stops after the batch for which enough holds"):
    // enough = () => seen.contains(id("target")); target is in node >= 2
    nodeReads shouldBe (list.indexWhere(_._2.edges.exists(_.edgeId == id("target"))) + 1)
  ```

- [ ] **Step 2: Run them and check that they fail to compile**

  Run: `sbt 'testOnly *OverflowSuite -- -z walkOutgoing'`
  Expected: compile error, `walkOutgoing` is not a member of `ObjectReads`.

- [ ] **Step 3: Implement `walkOutgoing`** with the signature above. Keep the set of handed `(edgeId, token)` pairs
  for this call only.

- [ ] **Step 4: Run them and check that they pass**

  Run: `sbt 'testOnly *OverflowSuite'`
  Expected: all pass.

- [ ] **Step 5: Commit** with the message `ObjectReads.walkOutgoing: a vertex's outgoing copies a node at a time`.

### Task 2: `IndexWalks.edges` by vertex

**Files:**
- Modify: `src/main/scala/io/github/aspen_ddp/amoebagraph/impl/IndexWalks.scala` (`edges`, the class doc, `walk`)
- Modify: `src/main/scala/io/github/aspen_ddp/amoebagraph/GraphReads.scala:34-36` (walk comment: id order is for
  vertex walks only; edges come in no particular order)
- Test: `src/test/scala/io/github/aspen_ddp/amoebagraph/WalkSuite.scala`,
  `src/test/scala/io/github/aspen_ddp/amoebagraph/OverflowSuite.scala`

**Interfaces:**
- Consumes: `ObjectReads.walkOutgoing` (Task 1).
- Produces: `IndexWalks.edges(fn: ReadEdge => Future[Unit]): Future[Unit]` (signature unchanged), and the user-`fn`
  wrapping rule below, which Task 3 reuses.

`edges` reads the register, then walks `IndexKind.Vertex`. For each live entry's pointer:
- skip it if `register.names(ptr)`;
- otherwise read the vertex and run `walkOutgoing`, calling `fn(ReadEdge(rv, c))` in turn on each copy with
  `!register.dangling(c)`;
- a vertex or node read proving deletion (`unlessRemoved`) skips the rest of that vertex.

Wrap `fn`'s failures in `IndexWalks.VisitFailed` before they reach `walkOutgoing` or `unlessRemoved`. Make `walk`
unwrap `VisitFailed` (one layer, or every layer) so the caller sees `fn`'s own exception.

- [ ] **Step 1: Change and add the tests**
  - `WalkSuite`: rename the first test to "walks yield every vertex and edge, and those of each label, across many
    index nodes; vertices in id order". Edge results are compared as sets with equal sizes (`es.toSet`, `es.size`;
    `byEdgeLabel` values `.toSet`). Do the same in the "skip removed" and "removed after it read" tests.
  - `WalkSuite`, new test:
    ```scala
    atest("an edge walk fails with its function's own InvalidObject, calling it no more"):
      // db.foreachEdge(_ => Future.failed(InvalidObject(somePointer, provesDeletion = true)))
      err shouldBe theSameInstanceAs(thrown); calls shouldBe 1
    ```
  - `OverflowSuite`, new tests:
    ```scala
    atest("a walk of every edge reads each overflow node of a hub's outgoing list once"):
      // targetBehindNodes; counting ObjectReads; new IndexWalks(db.client, db.indexes, reads).edges(collect)
      nodeReads shouldBe list.size
      found.map(_.id).toSet shouldBe list.flatMap(_._2.edges).map(_.edgeId).toSet

    atest("a walk of every edge whose overflow node is unlinked by an unrelated removal yields each live edge once"):
      // unlinkingSecond(db, list); IndexWalks.edges
      ids.distinct shouldBe ids; ids should contain(id("target"))
      ids.toSet.intersect(list(1)._2.edges.map(_.edgeId).toSet) shouldBe empty
    ```

- [ ] **Step 2: Run them and check that the new ones fail**

  Run: `sbt 'testOnly *OverflowSuite *WalkSuite'`
  Expected: "reads each overflow node ... once" fails (`nodeReads` is greater than `list.size`). The `InvalidObject`
  test fails (the walk succeeds, skipping).

- [ ] **Step 3: Implement `edges` as described.** Update the `IndexWalks` class doc (edge walk goes by vertex; label
  walks group, as of Task 3) and the `GraphReads` comment.

- [ ] **Step 4: Run them and check that they pass**

  Run: `sbt 'testOnly *OverflowSuite *WalkSuite *EdgeSuite *ConcurrencySuite *Removal*'`
  Expected: all pass. Check that `EdgeSuite` and `ConcurrencySuite` (each with "Every edge `foreachEdge` yields, in
  order") compare `foreachEdge` results as sets; change any that rely on id order.

- [ ] **Step 5: Commit** with the message `Edge walk by vertex: each outgoing list read once`.

### Task 3: Label edge walk grouped per tree node, docs

**Files:**
- Modify: `src/main/scala/io/github/aspen_ddp/amoebagraph/impl/IndexWalks.scala` (`edgesWithLabel`, `walkLabel`,
  `walk`)
- Modify: `docs/Design.md` (the "Analytical whole-graph scans" bullet near line 252, any description of how walks
  read, and the backlog summary near line 272)
- Modify: `Backlog.txt` (remove the "Cheaper whole-graph edge walks" item)
- Test: `src/test/scala/io/github/aspen_ddp/amoebagraph/OverflowSuite.scala`

**Interfaces:**
- Consumes: `walkOutgoing` (Task 1), the `VisitFailed` wrapping (Task 2).
- `walk` and `walkLabel` pass the tier-0 `KeyValueListNode` to `visit`:
  `visit: (KeyValueListNode, Key, Value) => Future[Unit]`. `TieredKeyValueList.foreach` already supplies it.

`edgesWithLabel` buffers `(id, outPointer)` from each entry while the entries come from the same node (compare node
pointer ids). When the node changes, and once after the walk completes normally, it processes the buffer. If the walk
ends through `walkLabel`'s deleted-host recovery, the buffer is not processed. To process a buffer, group it by
`outPointer.id`, groups in order of first appearance. For each group with wanted ids `W`:
- skip the group if `register.names(ptr)`;
- otherwise read the vertex (`unlessRemoved`) and run `walkOutgoing` with `enough = all of W found`;
- for each copy with `W(c.edgeId)`, not already found, and `!register.dangling(c)`: mark it found, and call
  `fn(ReadEdge(rv, c))` if `c.label == label`.

- [ ] **Step 1: Write the failing test** in `OverflowSuite`:

  ```scala
  atest("a label walk reads a hub's outgoing list once per label-tree node, yielding each edge once"):
    // targetBehindNodes: every "knows" edge is h→o; counting ObjectReads; edgesWithLabel("knows")
    // labelNodes = tier-0 node count of the "knows" label tree (db.reads.labelHost + indexes.labelTree + foreachNode)
    nodeReads should be <= (labelNodes * list.size)
    nodeReads should be < knowsEdges.size      // today: one partial list read per edge
    found.map(_.id).distinct shouldBe found.map(_.id)
    found.map(_.id).toSet shouldBe knowsEdges.toSet
  ```

  Also add a test where the label tree spans several nodes, using a config with `indexTreeNodeSize = 1024` merged
  into `smallLimits`. Check that every edge is yielded exactly once and `nodeReads <= labelNodes * list.size`.

- [ ] **Step 2: Run it and check that it fails**

  Run: `sbt 'testOnly *OverflowSuite -- -z "label walk reads"'`
  Expected: FAIL on `nodeReads should be < knowsEdges.size`.

- [ ] **Step 3: Implement `edgesWithLabel` as described.** Remove the now-unused `edgeAt` helper from `IndexWalks`.
  `ObjectReads.edgeAt` stays, since `edge(id)` uses it.

- [ ] **Step 4: Update `docs/Design.md` and `Backlog.txt`.** In Design: a walk of all edges goes vertex by vertex and
  reads each outgoing list once. A label walk reads a vertex's list once per label-tree node holding its edges. Edge
  walks have no order. Keep the "not isolated" point, and drop the re-reading cost from the bullet. Remove the item
  from Backlog, and its mention in Design's backlog summary.

- [ ] **Step 5: Run the whole suite**

  Run: `sbt test`
  Expected: all pass.

- [ ] **Step 6: Commit** with the message `Label edge walk groups each tree node's entries by vertex; Design and
  Backlog`.
