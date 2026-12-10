package io.github.aspen_ddp.amoebagraph

import com.google.protobuf.ByteString
import io.github.aspen_ddp.amoebagraph.error.{EdgeNotFound, IdAlreadyInUse, VertexNotFound}
import io.github.aspen_ddp.amoebagraph.impl.{IndexKind, ObjectReads}
import io.github.aspen_ddp.amoebagraph.impl.commit.{AttemptOutcome, CommitAttempt, Operation}
import io.github.aspen_ddp.amoebagraph.impl.records.{EdgeCopy, EdgeSet, IndexEntry, LabelEntry, PropertySet, RecordCodec, StoredValue}
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, Key, KeyValueObjectPointer}

import java.util.UUID
import scala.concurrent.{ExecutionContext, Future}

class EdgeSuite extends GraphTestSuite:

  private def id(s: String): GraphId = GraphId(ByteString.copyFromUtf8(s))
  private def str(s: String): ByteString = ByteString.copyFromUtf8(s)
  private def filled(size: Int, b: Int): ByteString = ByteString.copyFrom(Array.fill[Byte](size)(b.toByte))
  private def key(g: GraphId): Key = Key(g.bytes.toByteArray)

  /** Commits `ops` in a new transaction and waits for it to settle */
  private def commit(db: GraphDatabase)(ops: GraphTransaction => Unit)(using ExecutionContext): Future[Unit] =
    val tx = db.newTransaction()
    ops(tx)
    tx.commit().flatMap(_ => waitForTransactionsToComplete())

  /** Every edge `foreachEdge` yields, in order */
  private def edges(r: GraphReads, v: GraphId, d: Direction, labels: Set[String] = Set())
                   (using ExecutionContext): Future[Vector[Edge]] =
    var found = Vector.empty[Edge]
    r.foreachEdge(v, d, labels)(e => Future.successful { found :+= e }).map(_ => found)

  /** The stored out and in copies of a vertex */
  private def copies(db: GraphDatabase, v: GraphId)(using ExecutionContext): Future[(Vector[EdgeCopy], Vector[EdgeCopy])] =
    db.reads.vertex(v).map: rv =>
      rv.get.record.edges match
        case EdgeSet.Embedded(out, in) => (out, in)
        case other => fail(s"not embedded: $other")

  private def vertexPointer(db: GraphDatabase, v: GraphId)(using ExecutionContext): Future[DataObjectPointer] =
    db.reads.vertexPointer(v).map(_.get)

  /** The pointer held for `id` in a KeyValue tree, as bytes */
  private def entry(db: GraphDatabase, kind: IndexKind, k: Key)(using ExecutionContext): Future[Option[List[Byte]]] =
    db.indexes.tree(kind).flatMap(_.get(k)).map(_.map(_.value.bytes.toList))

  private def twoVertices(db: GraphDatabase)(using ExecutionContext): Future[Unit] =
    commit(db): tx =>
      tx.addVertex(id("a"), "person")
      tx.addVertex(id("b"), "person")

  atest("an edge between two existing vertices is stored in both, and in the edge and edge label indexes"):
    given ExecutionContext = executionContext
    val e = Edge(id("e"), "knows", id("a"), id("b"))
    for
      db <- newDatabase()
      _ <- twoVertices(db)
      _ <- commit(db)(_.addEdge(id("e"), "knows", id("a"), id("b")))
      fromA <- edges(db, id("a"), Direction.Out)
      fromB <- edges(db, id("b"), Direction.In)
      intoA <- edges(db, id("a"), Direction.In)
      got <- db.getEdge(id("e"))
      missing <- db.getEdge(id("nothing"))
      aPtr <- vertexPointer(db, id("a"))
      edgeEntry <- entry(db, IndexKind.Edge, key(id("e")))
      labelHost <- db.indexes.tree(IndexKind.EdgeLabel).flatMap(_.get(Key("knows")))
      labelEntry <- db.indexes.labelTree(KeyValueObjectPointer(labelHost.get.value.bytes))
        .flatMap(_.get(key(id("e")))).map(_.map(_.value.bytes.toList))
      inVertexIndex <- entry(db, IndexKind.Vertex, key(id("e")))
    yield
      fromA should be(Vector(e))
      fromB should be(Vector(e))
      intoA should be(Vector())
      got should be(Some(e))
      missing should be(None)
      edgeEntry.map(b => RecordCodec.decodeIndexEntry(b.toArray).live.get.toArray.toList) should
        be(Some(aPtr.toArray.toList))
      labelEntry.map(b => RecordCodec.decodeLabelEntry(b.toArray).pointer.toArray.toList) should
        be(Some(aPtr.toArray.toList))
      inVertexIndex should be(None)

  atest("an edge between two vertices created in its transaction holds each vertex's real pointer"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      _ <- commit(db): tx =>
        tx.addVertex(id("a"), "person")
        tx.addVertex(id("b"), "person")
        tx.addEdge(id("e"), "knows", id("a"), id("b"))
      aPtr <- vertexPointer(db, id("a"))
      bPtr <- vertexPointer(db, id("b"))
      (aOut, _) <- copies(db, id("a"))
      (_, bIn) <- copies(db, id("b"))
    yield
      aOut.map(_.other.toArray.toList) should be(Vector(bPtr.toArray.toList))
      bIn.map(_.other.toArray.toList) should be(Vector(aPtr.toArray.toList))
      aOut.map(_.otherId) should be(Vector(id("b")))
      bIn.map(_.otherId) should be(Vector(id("a")))

  atest("a self-loop and a property set on its vertex in one transaction write the vertex once with both"):
    given ExecutionContext = executionContext
    val e = Edge(id("loop"), "self", id("a"), id("a"))
    for
      db <- newDatabase()
      _ <- commit(db)(_.addVertex(id("a"), "person"))
      _ <- commit(db): tx =>
        tx.addEdge(id("loop"), "self", id("a"), id("a"))
        tx.setVertexProperty(id("a"), "x", str("1"))
      (out, in) <- copies(db, id("a"))
      x <- db.vertexProperty(id("a"), "x")
      both <- edges(db, id("a"), Direction.Both)
    yield
      out.map(_.edgeId) should be(Vector(id("loop")))
      in.map(_.edgeId) should be(Vector(id("loop")))
      x should be(Some(str("1")))
      both should be(Vector(e, e))

  atest("a change to embedded edge properties rewrites both copies"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      _ <- twoVertices(db)
      _ <- commit(db)(_.addEdge(id("e"), "knows", id("a"), id("b"), Map("since" -> str("2001"))))
      _ <- commit(db): tx =>
        tx.setEdgeProperty(id("e"), "since", str("2002"))
        tx.setEdgeProperty(id("e"), "how", str("work"))
      (aOut, _) <- copies(db, id("a"))
      (_, bIn) <- copies(db, id("b"))
      props <- db.edgeProperties(id("e"))
      _ <- commit(db)(_.removeEdgeProperty(id("e"), "how"))
      how <- db.edgeProperty(id("e"), "how")
      (aOut2, _) <- copies(db, id("a"))
      (_, bIn2) <- copies(db, id("b"))
    yield
      val expected = PropertySet.Embedded(Map("since" -> StoredValue.Inline(str("2002")),
        "how" -> StoredValue.Inline(str("work"))))
      aOut.map(_.properties) should be(Vector(expected))
      bIn.map(_.properties) should be(Vector(expected))
      props should be(Map("since" -> str("2002"), "how" -> str("work")))
      how should be(None)
      aOut2.map(_.properties) should be(Vector(PropertySet.Embedded(Map("since" -> StoredValue.Inline(str("2002"))))))
      bIn2.map(_.properties) should be(aOut2.map(_.properties))

  atest("40 KiB of edge properties move to one tree shared by both copies, changed without writing the vertices"):
    given ExecutionContext = executionContext
    val values = (1 to 4).map(i => s"k$i" -> filled(10 * 1024, i)).toMap
    for
      db <- newDatabase()
      _ <- twoVertices(db)
      _ <- commit(db)(_.addEdge(id("e"), "knows", id("a"), id("b"), Map("k1" -> values("k1"))))
      _ <- commit(db): tx =>
        tx.setEdgeProperty(id("e"), "k2", values("k2"))
        tx.setEdgeProperty(id("e"), "k3", values("k3"))
        tx.setEdgeProperty(id("e"), "k4", values("k4"))
      (aOut, _) <- copies(db, id("a"))
      (_, bIn) <- copies(db, id("b"))
      moved <- db.edgeProperties(id("e"))
      aPtr <- vertexPointer(db, id("a"))
      bPtr <- vertexPointer(db, id("b"))
      aBefore <- client.readMetadata(aPtr)
      bBefore <- client.readMetadata(bPtr)
      _ <- commit(db): tx =>
        tx.setEdgeProperty(id("e"), "k5", str("five"))
        tx.removeEdgeProperty(id("e"), "k1")
      aAfter <- client.readMetadata(aPtr)
      bAfter <- client.readMetadata(bPtr)
      after <- db.edgeProperties(id("e"))
    yield
      aOut.head.properties shouldBe a[PropertySet.Tree]
      bIn.head.properties should be(aOut.head.properties)
      moved should be(values)
      aAfter.revision should be(aBefore.revision)
      bAfter.revision should be(bBefore.revision)
      after should be(values - "k1" + ("k5" -> str("five")))

  atest("a large value set in a shared edge tree between plan and staging is not orphaned"):
    given ExecutionContext = executionContext
    val treeProps = (1 to 4).map(i => s"k$i" -> filled(10 * 1024, i)).toMap
    val ops = Vector(Operation.SetEdgeProperty(id("e"), "blob", str("small")))
    def storedBlob(db: GraphDatabase): Future[Option[StoredValue]] =
      db.reads.edge(id("e")).flatMap(re => db.reads.storedValues(re.get.copy.properties, Set("blob"))).map(_.get("blob"))
    for
      db <- newDatabase()
      _ <- twoVertices(db)
      _ <- commit(db)(_.addEdge(id("e"), "knows", id("a"), id("b"), treeProps))
      // The plan reads "blob" absent; the racing commit makes it a large value
      outcome <- new CommitAttempt(db, ops, UUID.randomUUID(), false,
        () => commit(db)(_.setEdgeProperty(id("e"), "blob", filled(1024 * 1024, 9)))).run()
      _ <- waitForTransactionsToComplete()
      raced <- storedBlob(db)
      racedPtr = raced match
        case Some(StoredValue.Large(p, _)) => p
        case other => fail(s"not a large value: $other")
      // A fresh attempt plans against the large value and frees it
      retried <- new CommitAttempt(db, ops, UUID.randomUUID(), false).run()
      _ <- waitForTransactionsToComplete()
      gone <- client.readOptional(racedPtr)
      now <- db.edgeProperty(id("e"), "blob")
    yield
      outcome should be(AttemptOutcome.Collision)
      retried should be(AttemptOutcome.Committed)
      gone should be(None)
      now should be(Some(str("small")))

  atest("two edges out of one vertex plan from one read of it, so a racing edge change is not lost"):
    given ExecutionContext = executionContext
    val big = filled(1024 * 1024, 5)
    val ops = Vector(Operation.SetEdgeProperty(id("e1"), "x", str("mine")),
      Operation.SetEdgeProperty(id("e2"), "x", str("mine")))
    for
      db <- newDatabase()
      _ <- twoVertices(db)
      _ <- commit(db): tx =>
        tx.addEdge(id("e1"), "knows", id("a"), id("b"), Map("x" -> str("1")))
        tx.addEdge(id("e2"), "knows", id("a"), id("b"), Map("x" -> str("1")))
      // Once the edges are read from a, a racing commit changes e1 in both a and b
      outcome <- new CommitAttempt(db, ops, UUID.randomUUID(), false,
        afterEdgeReads = () => commit(db)(_.setEdgeProperty(id("e1"), "y", big))).run()
      _ <- waitForTransactionsToComplete()
      raced <- db.edgeProperties(id("e1"))
      retried <- new CommitAttempt(db, ops, UUID.randomUUID(), false).run()
      _ <- waitForTransactionsToComplete()
      e1 <- db.edgeProperties(id("e1"))
      e2 <- db.edgeProperties(id("e2"))
      (aOut, _) <- copies(db, id("a"))
      (_, bIn) <- copies(db, id("b"))
    yield
      outcome should be(AttemptOutcome.Collision)
      raced should be(Map("x" -> str("1"), "y" -> big))
      retried should be(AttemptOutcome.Committed)
      e1 should be(Map("x" -> str("mine"), "y" -> big))
      e2 should be(Map("x" -> str("mine")))
      aOut.map(_.properties) should be(bIn.map(_.properties))

  atest("a 1 MiB edge value is one large-value object referenced by both copies"):
    given ExecutionContext = executionContext
    val big = filled(1024 * 1024, 3)
    for
      db <- newDatabase()
      _ <- twoVertices(db)
      _ <- commit(db)(_.addEdge(id("e"), "knows", id("a"), id("b"), Map("blob" -> big)))
      (aOut, _) <- copies(db, id("a"))
      (_, bIn) <- copies(db, id("b"))
      blob <- db.edgeProperty(id("e"), "blob")
    yield
      def large(c: EdgeCopy): DataObjectPointer = c.properties match
        case PropertySet.Embedded(entries) =>
          entries("blob") match
            case StoredValue.Large(p, _) => p
            case other => fail(s"not large: $other")
        case other => fail(s"not embedded: $other")
      large(aOut.head).toArray.toList should be(large(bIn.head).toArray.toList)
      blob should be(Some(big))

  atest("a missing endpoint fails VertexNotFound, an edge id in use IdAlreadyInUse, a missing edge EdgeNotFound"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      _ <- twoVertices(db)
      _ <- commit(db)(_.addEdge(id("e"), "knows", id("a"), id("b")))
      noEndpoint <- db.newTransaction().tap(_.addEdge(id("f"), "knows", id("a"), id("nobody"))).commit().failed
      inUse <- db.newTransaction().tap(_.addEdge(id("e"), "likes", id("b"), id("a"))).commit().failed
      noEdge <- db.newTransaction().tap(_.setEdgeProperty(id("nothing"), "x", str("1"))).commit().failed
      readErr <- db.edgeProperties(id("nothing")).failed
      f <- db.getEdge(id("f"))
      eNow <- db.getEdge(id("e"))
    yield
      noEndpoint shouldBe a[VertexNotFound]
      inUse shouldBe a[IdAlreadyInUse]
      noEdge shouldBe a[EdgeNotFound]
      readErr shouldBe a[EdgeNotFound]
      f should be(None)
      eNow should be(Some(Edge(id("e"), "knows", id("a"), id("b"))))

  atest("foreachEdge yields only the edges with the given labels"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      _ <- twoVertices(db)
      _ <- commit(db): tx =>
        tx.addEdge(id("ea"), "a", id("a"), id("b"))
        tx.addEdge(id("eb"), "b", id("a"), id("b"))
        tx.addEdge(id("ec"), "c", id("a"), id("b"))
      ac <- edges(db, id("a"), Direction.Out, Set("a", "c"))
      all <- edges(db, id("a"), Direction.Out)
    yield
      ac.map(_.id) should be(Vector(id("ea"), id("ec")))
      all.map(_.id) should be(Vector(id("ea"), id("eb"), id("ec")))

  atest("reads inside a transaction see its own buffered edges and edge properties"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      _ <- twoVertices(db)
      _ <- commit(db)(_.addEdge(id("old"), "knows", id("a"), id("b"), Map("x" -> str("1"), "y" -> str("2"))))
      tx = db.newTransaction()
      _ = tx.addVertex(id("c"), "person")
      _ = tx.addEdge(id("new"), "likes", id("a"), id("c"), Map("p" -> str("q")))
      _ = tx.setEdgeProperty(id("old"), "x", str("changed"))
      _ = tx.removeEdgeProperty(id("old"), "y")
      newEdge <- tx.getEdge(id("new"))
      newProps <- tx.edgeProperties(id("new"))
      oldX <- tx.edgeProperty(id("old"), "x")
      oldProps <- tx.edgeProperties(id("old"))
      fromA <- edges(tx, id("a"), Direction.Out)
      intoC <- edges(tx, id("c"), Direction.In)
      outside <- db.getEdge(id("new"))
      outsideX <- db.edgeProperty(id("old"), "x")
    yield
      newEdge should be(Some(Edge(id("new"), "likes", id("a"), id("c"))))
      newProps should be(Map("p" -> str("q")))
      oldX should be(Some(str("changed")))
      oldProps should be(Map("x" -> str("changed")))
      fromA.map(_.id) should be(Vector(id("old"), id("new")))
      intoC should be(Vector(Edge(id("new"), "likes", id("a"), id("c"))))
      outside should be(None)
      outsideX should be(Some(str("1")))

  extension (tx: GraphTransaction)
    private def tap(f: GraphTransaction => Unit): GraphTransaction =
      f(tx)
      tx

  atest("index and label entries hold the creating token, as the vertex record and edge copies do"):
    given ExecutionContext = executionContext
    def labelEntry(db: GraphDatabase, kind: IndexKind, label: String, x: GraphId) =
      db.reads.labelHost(kind, label).flatMap: host =>
        db.indexes.labelTree(host.get).flatMap(_.get(key(x))).map(_.map(vs => ObjectReads.labelEntry(vs.value)))
    for
      db <- newDatabase()
      _ <- commit(db): tx =>
        tx.addVertex(id("a"), "person")
        tx.addVertex(id("b"), "person")
        tx.addEdge(id("e1"), "knows", id("a"), id("b"))
      a <- vertexPointer(db, id("a"))
      aRead <- db.reads.vertex(id("a"))
      (aOut, _) <- copies(db, id("a"))
      edgeEntry <- db.reads.indexEntry(IndexKind.Edge, id("e1"))
      vertexEntry <- db.reads.indexEntry(IndexKind.Vertex, id("a"))
      edgeLabel <- labelEntry(db, IndexKind.EdgeLabel, "knows", id("e1"))
      vertexLabel <- labelEntry(db, IndexKind.VertexLabel, "person", id("a"))
    yield
      val copyToken = aOut.head.token
      val vertexToken = aRead.get.record.token
      edgeEntry.map(_.entry) shouldBe Some(IndexEntry.Live(a, copyToken))
      edgeLabel shouldBe Some(LabelEntry(a, copyToken))
      vertexEntry.map(_.entry) shouldBe Some(IndexEntry.Live(a, vertexToken))
      vertexLabel shouldBe Some(LabelEntry(a, vertexToken))
