package io.github.aspen_ddp.amoebagraph

import com.google.protobuf.ByteString
import io.github.aspen_ddp.amoebagraph.error.{EdgeNotFound, VertexNotFound, VertexTooLargeToDelete}
import io.github.aspen_ddp.amoebagraph.impl.{IndexKind, Indexes, ObjectReads}
import io.github.aspen_ddp.amoebagraph.impl.commit.{AttemptOutcome, CommitAttempt, Operation}
import io.github.aspen_ddp.amoebagraph.impl.records.{EdgeSet, IndexEntry, OverflowNode, PropertySet, RecordCodec, StoredValue}
import io.github.aspen_ddp.aspen.client.tkvl.{DataObjectNodeEncoding, ListNode, Root}
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, Key, KeyValueObjectPointer, ObjectPointer}

import java.util.UUID
import scala.concurrent.{ExecutionContext, Future}

/** Removing edges and vertices.
  *
  * As in OverflowSuite, the bootstrap pool has an 8 KiB slice size, and the database's limits are lowered with it, so
  * that some tens of edges overflow a vertex, a few hundred bytes of properties spill to a tree, and values over 512
  * bytes are large-value objects.
  */
class RemovalSuite extends GraphTestSuite:

  override def testPoolMaxSliceSize: Option[Int] = Some(8 * 1024)

  private def smallLimits(c: DatabaseConfig): DatabaseConfig =
    c.copy(vertexEmbeddedPropertiesLimit = 2 * 1024, edgeEmbeddedPropertiesLimit = 1024,
      propertyTreeNodeSize = 4 * 1024, embeddedValueLimit = 512, propertyKeyLimit = 1024)

  private def id(s: String): GraphId = GraphId(ByteString.copyFromUtf8(s))
  private def str(s: String): ByteString = ByteString.copyFromUtf8(s)
  private def filled(size: Int, b: Int): ByteString = ByteString.copyFrom(Array.fill[Byte](size)(b.toByte))

  /** Properties that spill to a tree, under the small limits: an edge's from 4, a vertex's from 7 */
  private def treeProps(b: Int, n: Int = 6): Map[String, ByteString] =
    (1 to n).map(i => s"t$i" -> filled(300, b + i)).toMap

  private def commit(db: GraphDatabase)(ops: GraphTransaction => Unit)(using ExecutionContext): Future[Unit] =
    val tx = db.newTransaction()
    ops(tx)
    tx.commit().flatMap(_ => waitForTransactionsToComplete())

  private def edges(r: GraphReads, v: GraphId, d: Direction)(using ExecutionContext): Future[Vector[Edge]] =
    var found = Vector.empty[Edge]
    r.foreachEdge(v, d)(e => Future.successful { found :+= e }).map(_ => found)

  private def edgeIds(es: Vector[Edge]): Set[GraphId] = es.map(_.id).toSet

  private def exists(p: ObjectPointer)(using ExecutionContext): Future[Boolean] =
    client.readMetadataOptional(p).map(_.isDefined)

  private def allExist(ps: Vector[ObjectPointer])(using ExecutionContext): Future[Vector[Boolean]] =
    Future.sequence(ps.map(exists))

  /** The raw entry of the vertex or edge index for `id` */
  private def indexEntry(db: GraphDatabase, kind: IndexKind, id: GraphId)
                        (using ExecutionContext): Future[Option[IndexEntry]] =
    db.indexes.tree(kind).flatMap(_.get(ObjectReads.idKey(id))).map(_.map(vs => RecordCodec.decodeIndexEntry(vs.value.bytes)))

  /** The entry of `id` in the tree of `label`, from the vertex or edge label index */
  private def labelEntry(db: GraphDatabase, kind: IndexKind, label: String, id: GraphId)
                        (using ExecutionContext): Future[Option[DataObjectPointer]] =
    db.reads.labelHost(kind, label).flatMap: host =>
      db.indexes.labelTree(host.get).flatMap(_.get(ObjectReads.idKey(id))).map(_.map(v => DataObjectPointer(v.value.bytes)))

  /** The host and every node, in every tier, of the property tree hosted at `host` */
  private def treeObjects(host: KeyValueObjectPointer)(using ExecutionContext): Future[Vector[ObjectPointer]] =
    def read(p: ObjectPointer, root: Root): Future[ListNode] =
      DataObjectNodeEncoding.read(client, p, Key.AbsoluteMinimum, root.ordering, "test")
    def tier(node: ListNode, root: Root): Future[Vector[ListNode]] =
      node.link match
        case None => Future.successful(Vector(node))
        case Some(l) => read(l.pointer, root).flatMap(tier(_, root)).map(node +: _)
    def tiers(leftmost: ListNode, level: Int, root: Root): Future[Vector[ListNode]] =
      tier(leftmost, root).flatMap: nodes =>
        if level == 0 then Future.successful(nodes)
        else
          read(ObjectPointer(leftmost.get(Key.AbsoluteMinimum).get.bytes), root)
            .flatMap(tiers(_, level - 1, root)).map(nodes ++ _)
    for
      kvos <- client.read(host)
      root = Root(client, kvos.contents(Indexes.RootKey).value.bytes)
      nodes <- root.orootObject match
        case None => Future.successful(Vector())
        case Some(p) => read(p, root).flatMap(tiers(_, root.tier, root))
    yield
      host +: nodes.map(_.pointer)

  /** Every object a property set holds: its tree's objects and its large values */
  private def propertyObjects(db: GraphDatabase, props: PropertySet)(using ExecutionContext): Future[Vector[ObjectPointer]] =
    for
      tree <- props match
        case PropertySet.Tree(host) => treeObjects(host)
        case PropertySet.Embedded(_) => Future.successful(Vector())
      values <- db.reads.allStoredValues(props)
    yield
      tree ++ values.values.collect { case StoredValue.Large(p, _) => p }

  private def edgeObjects(db: GraphDatabase, e: GraphId)(using ExecutionContext): Future[Vector[ObjectPointer]] =
    db.reads.edge(e).flatMap(re => propertyObjects(db, re.get.copy.properties))

  /** The nodes of a list, head first */
  private def listNodes(head: Option[DataObjectPointer])(using ExecutionContext)
      : Future[Vector[(DataObjectPointer, OverflowNode)]] =
    head match
      case None => Future.successful(Vector())
      case Some(p) =>
        client.read(p).flatMap: state =>
          val node = RecordCodec.decodeOverflowNode(state.data.getByteArray)
          listNodes(node.next).map((p, node) +: _)

  private def edgeSet(db: GraphDatabase, v: GraphId)(using ExecutionContext): Future[EdgeSet] =
    db.reads.vertex(v).map(_.get.record.edges)

  private def outHead(db: GraphDatabase, v: GraphId)(using ExecutionContext): Future[Option[DataObjectPointer]] =
    edgeSet(db, v).map:
      case EdgeSet.Overflow(out, _) => out
      case other => fail(s"not overflowed: $other")

  /** Vertices h and o, and edges h→o added twenty a transaction until h's outgoing list has at least `nodes` nodes */
  private def hub(db: GraphDatabase, nodes: Int)(using ExecutionContext): Future[Vector[Edge]] =
    def round(n: Int, added: Vector[Edge]): Future[Vector[Edge]] =
      val batch = (0 until 20).map(i => Edge(id(f"e${n * 20 + i}%04d"), "knows", id("h"), id("o"))).toVector
      for
        _ <- commit(db)(tx => batch.foreach(e => tx.addEdge(e.id, e.label, e.outId, e.inId)))
        set <- edgeSet(db, id("h"))
        count <- set match
          case EdgeSet.Overflow(out, _) => listNodes(out).map(_.size)
          case _ => Future.successful(0)
        all <- if count >= nodes then Future.successful(added ++ batch) else round(n + 1, added ++ batch)
      yield all
    commit(db): tx =>
      tx.addVertex(id("h"), "hub")
      tx.addVertex(id("o"), "other")
    .flatMap(_ => round(0, Vector()))

  atest("removing an edge removes both copies, its index entries, its shared property tree and its large values"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase(config = smallLimits)
      _ <- commit(db): tx =>
        tx.addVertex(id("a"), "person")
        tx.addVertex(id("b"), "person")
      _ <- commit(db): tx =>
        tx.addEdge(id("e"), "knows", id("a"), id("b"), treeProps(0) + ("big" -> filled(2000, 1)))
        tx.addEdge(id("f"), "likes", id("a"), id("b"), Map("big" -> filled(2000, 2)))
        tx.addEdge(id("g"), "knows", id("a"), id("b"))
      // Grow e's tree past one node
      _ <- (1 to 4).foldLeft(Future.unit): (acc, i) =>
        acc.flatMap(_ => commit(db)(tx => (1 to 5).foreach(j => tx.setEdgeProperty(id("e"), s"m$i-$j", filled(300, j)))))
      eObjects <- edgeObjects(db, id("e"))
      fObjects <- edgeObjects(db, id("f"))
      _ <- commit(db): tx =>
        tx.removeEdge(id("e"))
        tx.removeEdge(id("f"))
      fromA <- edges(db, id("a"), Direction.Both)
      fromB <- edges(db, id("b"), Direction.Both)
      getE <- db.getEdge(id("e"))
      eIndex <- indexEntry(db, IndexKind.Edge, id("e"))
      fIndex <- indexEntry(db, IndexKind.Edge, id("f"))
      eLabel <- labelEntry(db, IndexKind.EdgeLabel, "knows", id("e"))
      fLabel <- labelEntry(db, IndexKind.EdgeLabel, "likes", id("f"))
      gLabel <- labelEntry(db, IndexKind.EdgeLabel, "knows", id("g"))
      eLeft <- allExist(eObjects)
      fLeft <- allExist(fObjects)
    yield
      // the host, at least two tree nodes and the large value
      eObjects.size should be >= 4
      fObjects.size should be(1)
      fromA.map(_.id) should be(Vector(id("g")))
      fromB.map(_.id) should be(Vector(id("g")))
      getE should be(None)
      eIndex.get.shouldBe(a[IndexEntry.Removed])
      fIndex.get.shouldBe(a[IndexEntry.Removed])
      eLabel should be(None)
      fLabel should be(None)
      gLabel should not be None
      eLeft.toSet should be(Set(false))
      fLeft.toSet should be(Set(false))

  atest("removing every edge of a middle overflow node unlinks and deletes the node"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase(config = smallLimits)
      added <- hub(db, 3)
      head <- outHead(db, id("h"))
      before <- listNodes(head)
      middle = before(1)
      removed = middle._2.edges.map(_.edgeId).toSet
      _ <- commit(db)(tx => removed.foreach(tx.removeEdge))
      after <- outHead(db, id("h")).flatMap(listNodes)
      middleExists <- exists(middle._1)
      outOfH <- edges(db, id("h"), Direction.Out)
      intoO <- edges(db, id("o"), Direction.In)
    yield
      removed should not be empty
      after.map(_._1.id) should be(before.patch(1, Nil, 1).map(_._1.id))
      middleExists should be(false)
      edgeIds(outOfH) should be(edgeIds(added) -- removed)
      edgeIds(intoO) should be(edgeIds(added) -- removed)

  atest("removing every edge of an overflowed vertex deletes its list nodes and its edges go back to embedded"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase(config = smallLimits)
      added <- hub(db, 2)
      hNodes <- outHead(db, id("h")).flatMap(listNodes)
      _ <- commit(db)(tx => added.foreach(e => tx.removeEdge(e.id)))
      hEdges <- edgeSet(db, id("h"))
      oEdges <- edgeSet(db, id("o"))
      nodesLeft <- allExist(hNodes.map(_._1))
    yield
      hEdges should be(EdgeSet.Embedded(Vector(), Vector()))
      oEdges should be(EdgeSet.Embedded(Vector(), Vector()))
      nodesLeft.toSet should be(Set(false))

  atest("removing a vertex removes its edges from three neighbours, its index entries, properties and self-loop"):
    given ExecutionContext = executionContext
    val v = id("v")
    val edgeLabels = Map(id("e1") -> "knows", id("e2") -> "likes", id("e3") -> "knows", id("loop") -> "self")
    for
      db <- newDatabase(config = smallLimits)
      _ <- commit(db): tx =>
        tx.addVertex(v, "person", treeProps(10, 8))
        Seq("n1", "n2", "n3").foreach(n => tx.addVertex(id(n), "person"))
      _ <- commit(db)(_.setVertexProperty(v, "big", filled(2000, 3)))
      _ <- commit(db): tx =>
        tx.addEdge(id("e1"), "knows", v, id("n1"), treeProps(20))
        tx.addEdge(id("e2"), "likes", id("n2"), v, Map("big" -> filled(2000, 4)))
        tx.addEdge(id("e3"), "knows", v, id("n3"))
        tx.addEdge(id("loop"), "self", v, v)
        tx.addEdge(id("other"), "knows", id("n1"), id("n2"))
      rv <- db.reads.vertex(v)
      vObjects <- propertyObjects(db, rv.get.record.properties).map(rv.get.pointer +: _)
      e1Objects <- edgeObjects(db, id("e1"))
      e2Objects <- edgeObjects(db, id("e2"))
      _ <- commit(db)(_.removeVertex(v))
      getV <- db.getVertex(v)
      vIndex <- indexEntry(db, IndexKind.Vertex, v)
      vLabel <- labelEntry(db, IndexKind.VertexLabel, "person", v)
      n1Label <- labelEntry(db, IndexKind.VertexLabel, "person", id("n1"))
      gone <- Future.sequence(edgeLabels.toVector.map: (e, label) =>
        for
          get <- db.getEdge(e)
          entry <- indexEntry(db, IndexKind.Edge, e)
          labelled <- labelEntry(db, IndexKind.EdgeLabel, label, e)
        yield (get, entry.map(_.isInstanceOf[IndexEntry.Removed]), labelled))
      n1 <- edges(db, id("n1"), Direction.Both)
      n2 <- edges(db, id("n2"), Direction.Both)
      n3 <- edges(db, id("n3"), Direction.Both)
      left <- allExist(vObjects ++ e1Objects ++ e2Objects)
    yield
      vObjects.size should be >= 3
      e1Objects.size should be >= 2
      e2Objects.size should be(1)
      getV should be(None)
      vIndex.get.shouldBe(a[IndexEntry.Removed])
      vLabel should be(None)
      n1Label should not be None
      gone.toSet should be(Set((None, Some(true), None)))
      n1.map(_.id) should be(Vector(id("other")))
      n2.map(_.id) should be(Vector(id("other")))
      n3 should be(Vector())
      left.toSet should be(Set(false))

  atest("removing an overflowed vertex deletes its list nodes and its copies in the neighbour's list"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase(config = smallLimits)
      _ <- hub(db, 2)
      hPointer <- db.reads.vertexPointer(id("h"))
      hNodes <- outHead(db, id("h")).flatMap(listNodes)
      oNodes <- edgeSet(db, id("o")).flatMap:
        case EdgeSet.Overflow(_, in) => listNodes(in)
        case _ => Future.successful(Vector())
      _ <- commit(db)(_.removeVertex(id("h")))
      getH <- db.getVertex(id("h"))
      oEdges <- edgeSet(db, id("o"))
      left <- allExist((hPointer.get +: (hNodes ++ oNodes).map(_._1)))
    yield
      getH should be(None)
      oNodes should not be empty
      oEdges should be(EdgeSet.Embedded(Vector(), Vector()))
      left.toSet should be(Set(false))

  atest("a vertex removed earlier in a transaction is not found, and re-adding it commits a fresh vertex"):
    given ExecutionContext = executionContext
    val v = id("v")
    for
      db <- newDatabase(config = smallLimits)
      _ <- commit(db): tx =>
        tx.addVertex(v, "person", Map("k" -> str("old")))
        tx.addVertex(id("n"), "person")
      _ <- commit(db)(_.addEdge(id("e"), "knows", v, id("n")))
      notFound <- db.newTransaction().tap: tx =>
        tx.removeVertex(v)
        tx.setVertexProperty(v, "k", str("x"))
      .commit().failed
      stillThere <- db.getVertex(v)
      oldPointer <- db.reads.vertexPointer(v)
      _ <- commit(db): tx =>
        tx.removeVertex(v)
        tx.addVertex(v, "robot", Map("k" -> str("new")))
        tx.addEdge(id("e2"), "knows", v, id("n"))
      newVertex <- db.getVertex(v)
      newPointer <- db.reads.vertexPointer(v)
      oldExists <- exists(oldPointer.get)
      props <- db.vertexProperties(v)
      vEdges <- edges(db, v, Direction.Both)
      nEdges <- edges(db, id("n"), Direction.Both)
      getE <- db.getEdge(id("e"))
      personEntry <- labelEntry(db, IndexKind.VertexLabel, "person", v)
      robotEntry <- labelEntry(db, IndexKind.VertexLabel, "robot", v)
    yield
      notFound shouldBe a[VertexNotFound]
      stillThere should be(Some(Vertex(v, "person")))
      newVertex should be(Some(Vertex(v, "robot")))
      newPointer.get.id should not be oldPointer.get.id
      oldExists should be(false)
      props should be(Map("k" -> str("new")))
      vEdges should be(Vector(Edge(id("e2"), "knows", v, id("n"))))
      nEdges should be(Vector(Edge(id("e2"), "knows", v, id("n"))))
      getE should be(None)
      personEntry should be(None)
      robotEntry.map(_.id) should be(newPointer.map(_.id))

  atest("a vertex whose removal would touch more objects than the limit fails VertexTooLargeToDelete"):
    given ExecutionContext = executionContext
    val v = id("v")
    val ops = Vector(Operation.RemoveVertex(v))
    for
      db <- newDatabase(config = smallLimits)
      _ <- commit(db): tx =>
        tx.addVertex(v, "person")
        Seq("n1", "n2", "n3").foreach(n => tx.addVertex(id(n), "person"))
      _ <- commit(db)(tx => Seq("n1", "n2", "n3").foreach(n => tx.addEdge(id(s"e-$n"), "knows", v, id(n))))
      tooLarge <- new CommitAttempt(db, ops, UUID.randomUUID(), false, maxObjectsPerRemoval = 5).run().failed
      _ <- waitForTransactionsToComplete()
      vAfter <- db.getVertex(v)
      vEdges <- edges(db, v, Direction.Out)
      n1Edges <- edges(db, id("n1"), Direction.In)
      committed <- new CommitAttempt(db, ops, UUID.randomUUID(), false, maxObjectsPerRemoval = 100).run()
    yield
      tooLarge shouldBe a[VertexTooLargeToDelete]
      vAfter should be(Some(Vertex(v, "person")))
      vEdges.size should be(3)
      n1Edges.size should be(1)
      committed should be(AttemptOutcome.Committed)

  atest("removing a missing edge or vertex fails EdgeNotFound or VertexNotFound"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase(config = smallLimits)
      _ <- commit(db): tx =>
        tx.addVertex(id("a"), "person")
        tx.addVertex(id("b"), "person")
      _ <- commit(db)(_.addEdge(id("e"), "knows", id("a"), id("b")))
      noEdge <- db.newTransaction().tap(_.removeEdge(id("nothing"))).commit().failed
      noVertex <- db.newTransaction().tap(_.removeVertex(id("nobody"))).commit().failed
      twice <- db.newTransaction().tap: tx =>
        tx.removeEdge(id("e"))
        tx.removeEdge(id("e"))
      .commit().failed
      withVertex <- db.newTransaction().tap: tx =>
        tx.removeVertex(id("a"))
        tx.removeEdge(id("e"))
      .commit().failed
      e <- db.getEdge(id("e"))
    yield
      noEdge shouldBe a[EdgeNotFound]
      noVertex shouldBe a[VertexNotFound]
      twice shouldBe a[EdgeNotFound]
      withVertex shouldBe a[EdgeNotFound]
      e should be(Some(Edge(id("e"), "knows", id("a"), id("b"))))

  atest("ids removed in earlier transactions can be created again, and reads in a transaction see its removals"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase(config = smallLimits)
      _ <- commit(db): tx =>
        tx.addVertex(id("a"), "person")
        tx.addVertex(id("b"), "person")
        tx.addVertex(id("c"), "person")
      _ <- commit(db): tx =>
        tx.addEdge(id("ab"), "knows", id("a"), id("b"))
        tx.addEdge(id("ac"), "knows", id("a"), id("c"))
        tx.addEdge(id("ca"), "knows", id("c"), id("a"))
      tx = db.newTransaction()
      _ = tx.removeEdge(id("ab"))
      _ = tx.removeVertex(id("c"))
      inTxAb <- tx.getEdge(id("ab"))
      inTxAc <- tx.getEdge(id("ac"))
      inTxC <- tx.getVertex(id("c"))
      inTxA <- edges(tx, id("a"), Direction.Both)
      outside <- edges(db, id("a"), Direction.Both)
      _ <- tx.commit().flatMap(_ => waitForTransactionsToComplete())
      // Only creates, over the ids' tombstones
      _ <- commit(db)(_.addVertex(id("c"), "person"))
      _ <- commit(db): tx =>
        tx.addEdge(id("ab"), "likes", id("b"), id("a"))
        tx.addEdge(id("ac"), "knows", id("a"), id("c"))
      c <- db.getVertex(id("c"))
      ab <- db.getEdge(id("ab"))
      fromA <- edges(db, id("a"), Direction.Both)
    yield
      inTxAb should be(None)
      inTxAc should be(None)
      inTxC should be(None)
      inTxA should be(Vector())
      edgeIds(outside) should be(Set(id("ab"), id("ac"), id("ca")))
      c should be(Some(Vertex(id("c"), "person")))
      ab should be(Some(Edge(id("ab"), "likes", id("b"), id("a"))))
      edgeIds(fromA) should be(Set(id("ab"), id("ac")))

  extension (tx: GraphTransaction)
    private def tap(f: GraphTransaction => Unit): GraphTransaction =
      f(tx)
      tx
