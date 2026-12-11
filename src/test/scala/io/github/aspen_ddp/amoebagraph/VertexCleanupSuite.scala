package io.github.aspen_ddp.amoebagraph

import com.google.protobuf.ByteString
import io.github.aspen_ddp.amoebagraph.impl.{IndexKind, Limits, ObjectReads}
import io.github.aspen_ddp.amoebagraph.impl.records.{EdgeCopy, EdgeSet, IndexEntry, OverflowNode, PropertySet, RecordCodec, StoredValue}
import io.github.aspen_ddp.amoebagraph.impl.removal.{CleanupProgress, VertexCleanup}
import io.github.aspen_ddp.aspen.common.DataBuffer
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, ObjectPointer}

import java.util.UUID
import scala.concurrent.{ExecutionContext, Future}

/** The batches of a durable removal's cleanup (`VertexCleanup.step`), run to completion by
  * `RemovalTestSupport.cleanUp`.
  *
  * As in RemovalSuite, the bootstrap pool has an 8 KiB slice size and the database's limits are lowered with it, so
  * that some tens of edges overflow a vertex, a few hundred bytes of properties spill to a tree, and values over 512
  * bytes are large-value objects.
  */
class VertexCleanupSuite extends GraphTestSuite:

  import RemovalTestSupport.{beginRemoval, cleanUp, edges}

  private given GraphTestSuite = this

  override def testPoolMaxSliceSize: Option[Int] = Some(8 * 1024)

  private def smallLimits(c: DatabaseConfig): DatabaseConfig =
    c.copy(vertexEmbeddedPropertiesLimit = 2 * 1024, edgeEmbeddedPropertiesLimit = 1024,
      propertyTreeNodeSize = 4 * 1024, embeddedValueLimit = 512, propertyKeyLimit = 256,
      indexedValueLimit = 8)

  private def id(s: String): GraphId = GraphId(ByteString.copyFromUtf8(s))
  private def filled(size: Int, b: Int): ByteString = ByteString.copyFrom(Array.fill[Byte](size)(b.toByte))

  /** Properties that spill to a tree under the small limits */
  private def treeProps(b: Int, n: Int): Map[String, ByteString] =
    (1 to n).map(i => s"t$i" -> filled(300, b + i)).toMap

  private def commit(db: GraphDatabase)(ops: GraphTransaction => Unit)(using ExecutionContext): Future[Unit] =
    val tx = db.newTransaction()
    ops(tx)
    tx.commit().flatMap(_ => waitForTransactionsToComplete())

  private def pointer(db: GraphDatabase, v: GraphId)(using ExecutionContext): Future[DataObjectPointer] =
    db.reads.vertexPointer(v).map(_.getOrElse(fail(s"no vertex $v")))

  private def exists(p: ObjectPointer)(using ExecutionContext): Future[Boolean] =
    client.readMetadataOptional(p).map(_.isDefined)

  /** The vertex's copies as stored, out and in, dangling ones included */
  private def storedCopies(db: GraphDatabase, v: GraphId)(using ExecutionContext)
      : Future[(Vector[EdgeCopy], Vector[EdgeCopy])] =
    pointer(db, v).flatMap(db.reads.readVertex).flatMap(rv => db.reads.edgeCopies(rv.record))

  private def indexEntry(db: GraphDatabase, e: GraphId)(using ExecutionContext): Future[Option[IndexEntry]] =
    db.reads.indexEntry(IndexKind.Edge, e).map(_.map(_.entry))

  /** The pointer the edge label tree of `label` holds for `e` */
  private def labelEntry(db: GraphDatabase, label: String, e: GraphId)
                        (using ExecutionContext): Future[Option[DataObjectPointer]] =
    db.reads.labelHost(IndexKind.EdgeLabel, label).flatMap: host =>
      db.indexes.labelTree(host.get).flatMap(_.get(ObjectReads.idKey(e)))
        .map(_.map(vs => ObjectReads.labelEntry(vs.value).pointer))

  /** The objects a property set holds: its tree's host and its large values */
  private def ownedObjects(db: GraphDatabase, props: PropertySet)
                          (using ExecutionContext): Future[Vector[ObjectPointer]] =
    db.reads.allStoredValues(props).map: values =>
      val host = props match
        case PropertySet.Tree(h) => Vector(h)
        case PropertySet.Embedded(_) => Vector()
      host ++ values.values.collect { case StoredValue.Large(p, _) => p }

  private val neighbours = Vector("n1", "n2", "n3", "n4", "n5")

  /** v with three out edges, two in edges and a self-loop; `c` from n1 to n2 does not touch v. e1 has properties in a
    * tree, e2 a large value, and v itself a property tree
    */
  private def graph()(using ExecutionContext): Future[GraphDatabase] =
    for
      db <- newDatabase(config = smallLimits)
      _ <- commit(db): tx =>
        tx.addVertex(id("v"), "person", treeProps(10, 8))
        neighbours.foreach(n => tx.addVertex(id(n), "person"))
        tx.addEdge(id("e1"), "knows", id("v"), id("n1"), treeProps(20, 5))
        tx.addEdge(id("e2"), "likes", id("v"), id("n2"), Map("big" -> filled(600, 3)))
        tx.addEdge(id("e3"), "knows", id("v"), id("n3"))
        tx.addEdge(id("e4"), "knows", id("n4"), id("v"))
        tx.addEdge(id("e5"), "likes", id("n5"), id("v"))
        tx.addEdge(id("e6"), "self", id("v"), id("v"))
        tx.addEdge(id("c"), "knows", id("n1"), id("n2"))
    yield
      db

  private val vEdges = Vector("e1" -> "knows", "e2" -> "likes", "e3" -> "knows", "e4" -> "knows", "e5" -> "likes",
    "e6" -> "self")

  /** What `graph()`'s cleanup must leave, given what v held before: its pointer and the objects it and its edges own */
  private def checkCleanedUp(db: GraphDatabase, v: DataObjectPointer, token: UUID, owned: Vector[ObjectPointer])
                            (using ExecutionContext): Future[Unit] =
    for
      copies <- Future.sequence(neighbours.map(n => storedCopies(db, id(n))))
      entries <- Future.sequence(vEdges.map((e, _) => indexEntry(db, id(e))))
      labels <- Future.sequence(vEdges.map((e, l) => labelEntry(db, l, id(e))))
      ownedLeft <- Future.sequence(owned.map(exists))
      vLeft <- exists(v)
      register <- db.reads.removals()
      control <- db.getEdge(id("c"))
      n1Out <- edges(db, id("n1"), Direction.Out)
      n2In <- edges(db, id("n2"), Direction.In)
    yield
      copies.flatMap((out, in) => out ++ in).filter(_.other.id == v.id) shouldBe empty
      all(entries) shouldBe Some(IndexEntry.Removed(token))
      all(labels) shouldBe None
      owned should not be empty
      all(ownedLeft) shouldBe false
      vLeft shouldBe false
      register.entries shouldBe empty
      val c = Edge(id("c"), "knows", id("n1"), id("n2"))
      control shouldBe Some(c)
      n1Out shouldBe Vector(c)
      n2In shouldBe Vector(c)

  /** The objects v and its edges own */
  private def ownedByV(db: GraphDatabase)(using ExecutionContext): Future[Vector[ObjectPointer]] =
    for
      ptr <- pointer(db, id("v"))
      rv <- db.reads.readVertex(ptr)
      (out, in) <- db.reads.edgeCopies(rv.record)
      vOwned <- ownedObjects(db, rv.record.properties)
      edgeOwned <- Future.sequence((out ++ in).map(c => ownedObjects(db, c.properties)))
    yield
      (vOwned ++ edgeOwned.flatten).distinct

  atest("a cleanup removes every edge copy, index entry, label entry and tree, then the vertex and its entry"):
    given ExecutionContext = executionContext
    for
      db <- graph()
      v <- pointer(db, id("v"))
      owned <- ownedByV(db)
      token <- beginRemoval(db, id("v"))
      _ <- cleanUp(db, v, token)
      _ <- checkCleanedUp(db, v, token, owned)
    yield
      // v's tree, e1's tree and e2's large value
      owned.size shouldBe 3

  atest("a cleanup with every step apart removes every edge copy, entry and tree, then the vertex and its entry"):
    given ExecutionContext = executionContext
    for
      db <- graph()
      v <- pointer(db, id("v"))
      owned <- ownedByV(db)
      token <- beginRemoval(db, id("v"))
      _ <- cleanUp(db, v, token, everyStepApart = true)
      _ <- checkCleanedUp(db, v, token, owned)
    yield
      owned.size shouldBe 3

  atest("a cleanup over the budget takes several batches"):
    given ExecutionContext = executionContext
    val ns = (1 to 30).map(i => s"n$i").toVector
    for
      db <- newDatabase(config = smallLimits)
      _ <- commit(db): tx =>
        tx.addVertex(id("v"), "person")
        ns.foreach(n => tx.addVertex(id(n), "person", Map("p" -> filled(400, 1), "q" -> filled(400, 2))))
      _ <- commit(db)(tx => ns.foreach(n => tx.addEdge(id(s"e-$n"), "knows", id("v"), id(n))))
      v <- pointer(db, id("v"))
      token <- beginRemoval(db, id("v"))
      steps <- cleanUp(db, v, token, Some(Limits.minTransactionBytes(db.limits.objectLimit, db.limits.indexNodeSize)))
      copies <- Future.sequence(ns.map(n => storedCopies(db, id(n))))
      entries <- Future.sequence(ns.map(n => indexEntry(db, id(s"e-$n"))))
      vLeft <- exists(v)
      register <- db.reads.removals()
    yield
      steps should be > 1
      copies.flatMap((out, in) => out ++ in) shouldBe empty
      all(entries) shouldBe Some(IndexEntry.Removed(token))
      vLeft shouldBe false
      register.entries shouldBe empty

  /** The nodes of a list, head first, with their pointers */
  private def listed(head: Option[DataObjectPointer])(using ExecutionContext)
      : Future[Vector[(DataObjectPointer, OverflowNode)]] =
    head match
      case None => Future.successful(Vector())
      case Some(p) =>
        client.read(p).flatMap: state =>
          val node = RecordCodec.decodeOverflowNode(state.data.getByteArray)
          listed(node.next).map((p, node) +: _)

  private def listNodes(head: Option[DataObjectPointer])(using ExecutionContext): Future[Vector[OverflowNode]] =
    listed(head).map(_.map(_._2))

  private def inList(db: GraphDatabase, v: GraphId)(using ExecutionContext): Future[Vector[OverflowNode]] =
    pointer(db, v).flatMap(db.reads.readVertex).flatMap: rv =>
      rv.record.edges match
        case EdgeSet.Overflow(_, in) => listNodes(in)
        case EdgeSet.Embedded(_, _) => Future.successful(Vector())

  atest("an overflowed neighbour"):
    given ExecutionContext = executionContext
    // Edges o -> h, twenty a transaction, until h's in list has at least three nodes
    def round(db: GraphDatabase, n: Int): Future[Vector[OverflowNode]] =
      commit(db)(tx => (0 until 20).foreach(i => tx.addEdge(id(s"f-$n-$i"), "knows", id("o"), id("h"))))
        .flatMap(_ => inList(db, id("h")))
        .flatMap(nodes => if nodes.size >= 3 then Future.successful(nodes) else round(db, n + 1))
    for
      db <- newDatabase(config = smallLimits)
      _ <- commit(db): tx =>
        Seq("v", "h", "o").foreach(x => tx.addVertex(id(x), "person"))
        tx.addEdge(id("e"), "knows", id("v"), id("h"))
      before <- round(db, 0)
      v <- pointer(db, id("v"))
      token <- beginRemoval(db, id("v"))
      _ <- cleanUp(db, v, token)
      after <- inList(db, id("h"))
      entry <- indexEntry(db, id("e"))
    yield
      before.head.edges.map(_.edgeId) should not contain id("e")
      before.flatMap(_.edges).map(_.edgeId) should contain(id("e"))
      after.flatMap(_.edges) shouldBe before.flatMap(_.edges).filterNot(_.edgeId == id("e"))
      entry shouldBe Some(IndexEntry.Removed(token))

  private def outList(db: GraphDatabase, v: GraphId)(using ExecutionContext)
      : Future[Vector[(DataObjectPointer, OverflowNode)]] =
    pointer(db, v).flatMap(db.reads.readVertex).flatMap: rv =>
      rv.record.edges match
        case EdgeSet.Overflow(out, _) => listed(out)
        case EdgeSet.Embedded(_, _) => Future.successful(Vector())

  atest("a removed vertex whose edges overflowed, its lists taken a head node at a time"):
    given ExecutionContext = executionContext
    // Edges v -> o, twenty a transaction, until v's out list has at least three nodes
    def round(db: GraphDatabase, n: Int): Future[Vector[(DataObjectPointer, OverflowNode)]] =
      commit(db)(tx => (0 until 20).foreach(i => tx.addEdge(id(s"f-$n-$i"), "knows", id("v"), id("o"))))
        .flatMap(_ => outList(db, id("v")))
        .flatMap(nodes => if nodes.size >= 3 then Future.successful(nodes) else round(db, n + 1))
    for
      db <- newDatabase(config = smallLimits)
      _ <- commit(db): tx =>
        Seq("v", "o", "i").foreach(x => tx.addVertex(id(x), "person"))
        tx.addEdge(id("in"), "likes", id("i"), id("v"))
      nodes <- round(db, 0)
      edgeIds = nodes.flatMap(_._2.edges).map(_.edgeId) :+ id("in")
      v <- pointer(db, id("v"))
      token <- beginRemoval(db, id("v"))
      steps <- cleanUp(db, v, token, Some(Limits.minTransactionBytes(db.limits.objectLimit, db.limits.indexNodeSize)))
      oCopies <- storedCopies(db, id("o"))
      iCopies <- storedCopies(db, id("i"))
      entries <- Future.sequence(edgeIds.map(e => indexEntry(db, e)))
      vLeft <- exists(v)
      nodesLeft <- Future.sequence(nodes.map((p, _) => exists(p)))
      register <- db.reads.removals()
    yield
      steps should be >= 4
      (oCopies._1 ++ oCopies._2 ++ iCopies._1 ++ iCopies._2) shouldBe empty
      all(entries) shouldBe Some(IndexEntry.Removed(token))
      vLeft shouldBe false
      all(nodesLeft) shouldBe false
      register.entries shouldBe empty

  atest("two runners"):
    given ExecutionContext = executionContext
    for
      db <- graph()
      v <- pointer(db, id("v"))
      owned <- ownedByV(db)
      token <- beginRemoval(db, id("v"))
      _ <- Future.sequence(Seq(cleanUp(db, v, token), cleanUp(db, v, token)))
      _ <- checkCleanedUp(db, v, token, owned)
    yield
      succeed

  atest("a step for another removal's token is done at once and writes nothing"):
    given ExecutionContext = executionContext
    for
      db <- graph()
      v <- pointer(db, id("v"))
      token <- beginRemoval(db, id("v"))
      before <- storedCopies(db, id("n1"))
      progress <- VertexCleanup.step(db, v, UUID.randomUUID())
      _ <- waitForTransactionsToComplete()
      vLeft <- exists(v)
      register <- db.reads.removals()
      after <- storedCopies(db, id("n1"))
    yield
      progress shouldBe CleanupProgress.Done
      vLeft shouldBe true
      register.entries.values.map(_.token) shouldBe Iterable(token)
      after shouldBe before

  /** The copies of `e` the vertex `x` stores, out and in, dangling ones included */
  private def storedOf(db: GraphDatabase, x: String, e: GraphId)(using ExecutionContext)
      : Future[(Vector[EdgeCopy], Vector[EdgeCopy])] =
    storedCopies(db, id(x)).map((out, in) => (out.filter(_.edgeId == e), in.filter(_.edgeId == e)))

  atest("reused edge id under another label, the new edge removed before the cleanup"):
    given ExecutionContext = executionContext
    def scenario(i: Int, newFrom: String, newTo: String) =
      for
        db <- newDatabase(name = s"g$i", config = smallLimits)
        _ <- commit(db): tx =>
          Seq("a", "v", "b").foreach(x => tx.addVertex(id(x), "person"))
          tx.addEdge(id("e1"), "knows", id("a"), id("v"))
        v <- pointer(db, id("v"))
        token <- beginRemoval(db, id("v"))
        _ <- commit(db)(_.addEdge(id("e1"), "likes", id(newFrom), id(newTo)))
        _ <- commit(db)(_.removeEdge(id("e1")))
        (aOutBefore, _) <- storedOf(db, "a", id("e1"))
        _ <- cleanUp(db, v, token)
        knows <- labelEntry(db, "knows", id("e1"))
        likes <- labelEntry(db, "likes", id("e1"))
        index <- indexEntry(db, id("e1"))
        (aOut, aIn) <- storedOf(db, "a", id("e1"))
      yield
        withClue(s"$newFrom -> $newTo: "):
          // The removal of the new edge leaves the old, dangling copy to the cleanup
          aOutBefore.map(_.otherId) shouldBe Vector(id("v"))
          knows shouldBe None
          likes shouldBe None
          index.map(_.isInstanceOf[IndexEntry.Removed]) shouldBe Some(true)
          aOut shouldBe empty
          aIn shouldBe empty
    for
      _ <- scenario(0, "a", "b")
      _ <- scenario(1, "a", "a")
    yield succeed

  atest("a property change on an edge reusing a dangling id leaves the dangling copy's properties"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase(config = smallLimits)
      _ <- commit(db): tx =>
        Seq("a", "v", "b").foreach(x => tx.addVertex(id(x), "person"))
        tx.addEdge(id("e1"), "knows", id("a"), id("v"), Map("p" -> filled(1, 1)))
      v <- pointer(db, id("v"))
      a <- pointer(db, id("a"))
      (oldBefore, _) <- storedOf(db, "a", id("e1"))
      token <- beginRemoval(db, id("v"))
      _ <- commit(db)(_.addEdge(id("e1"), "knows", id("a"), id("b")))
      _ <- commit(db)(_.setEdgeProperty(id("e1"), "q", filled(1, 2)))
      (aOut, _) <- storedOf(db, "a", id("e1"))
      _ <- cleanUp(db, v, token)
      e1 <- db.getEdge(id("e1"))
      props <- db.edgeProperties(id("e1"))
      label <- labelEntry(db, "knows", id("e1"))
    yield
      val (oldCopy, newCopy) = aOut.partition(_.otherId == id("v"))
      oldCopy shouldBe oldBefore
      newCopy.map(_.properties) shouldBe Vector(PropertySet.Embedded(Map("q" -> StoredValue.Inline(filled(1, 2)))))
      e1 shouldBe Some(Edge(id("e1"), "knows", id("a"), id("b")))
      props shouldBe Map("q" -> filled(1, 2))
      label.map(_.id) shouldBe Some(a.id)

  atest("removing and adding a reused id in one transaction keeps the dangling copy"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase(config = smallLimits)
      _ <- commit(db): tx =>
        Seq("a", "v", "b").foreach(x => tx.addVertex(id(x), "person"))
        tx.addEdge(id("e1"), "knows", id("a"), id("v"))
      v <- pointer(db, id("v"))
      token <- beginRemoval(db, id("v"))
      _ <- commit(db)(_.addEdge(id("e1"), "knows", id("a"), id("b")))
      _ <- commit(db): tx =>
        tx.removeEdge(id("e1"))
        tx.addEdge(id("e1"), "knows", id("a"), id("b"))
      (aOutBefore, _) <- storedOf(db, "a", id("e1"))
      _ <- cleanUp(db, v, token)
      (aOut, _) <- storedOf(db, "a", id("e1"))
      e1 <- db.getEdge(id("e1"))
    yield
      aOutBefore.map(_.otherId).toSet shouldBe Set(id("b"), id("v"))
      aOutBefore.size shouldBe 2
      aOut.map(_.otherId) shouldBe Vector(id("b"))
      e1 shouldBe Some(Edge(id("e1"), "knows", id("a"), id("b")))

  /** Rewrites the vertex `x`, its copies embedded, without its copies of `e`, behind the database's back */
  private def dropCopies(db: GraphDatabase, x: String, e: GraphId)(using ExecutionContext): Future[Unit] =
    for
      ptr <- pointer(db, id(x))
      rv <- db.reads.readVertex(ptr)
      _ <- rv.record.edges match
        case EdgeSet.Embedded(out, in) =>
          val tx = client.newTransaction()
          val edges = EdgeSet.Embedded(out.filterNot(_.edgeId == e), in.filterNot(_.edgeId == e))
          tx.overwrite(ptr, rv.state.revision, DataBuffer(RecordCodec.encode(rv.record.copy(edges = edges))))
          tx.commit().flatMap(_ => waitForTransactionsToComplete())
        case other => fail(s"not embedded: $other")
    yield ()

  atest("the cleanup removes an old edge's entries by token, though the neighbour no longer holds its copy"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase(config = smallLimits)
      _ <- commit(db): tx =>
        Seq("a", "v").foreach(x => tx.addVertex(id(x), "person"))
        tx.addEdge(id("e1"), "knows", id("a"), id("v"))
      v <- pointer(db, id("v"))
      token <- beginRemoval(db, id("v"))
      _ <- dropCopies(db, "a", id("e1"))
      _ <- cleanUp(db, v, token)
      label <- labelEntry(db, "knows", id("e1"))
      index <- indexEntry(db, id("e1"))
      vLeft <- exists(v)
    yield
      label shouldBe None
      index shouldBe Some(IndexEntry.Removed(token))
      vLeft shouldBe false

  atest("an overflowed neighbour holding the old and the new copy of one id"):
    given ExecutionContext = executionContext
    // Edges a -> o, twenty a transaction, until a's out list has at least three nodes
    def round(db: GraphDatabase, n: Int): Future[Unit] =
      commit(db)(tx => (0 until 20).foreach(i => tx.addEdge(id(s"f-$n-$i"), "knows", id("a"), id("o"))))
        .flatMap(_ => outList(db, id("a")))
        .flatMap(nodes => if nodes.size >= 3 then Future.unit else round(db, n + 1))
    for
      db <- newDatabase(config = smallLimits)
      _ <- commit(db): tx =>
        Seq("a", "v", "b", "o").foreach(x => tx.addVertex(id(x), "person"))
        tx.addEdge(id("e1"), "knows", id("a"), id("v"))
      _ <- round(db, 0)
      a <- pointer(db, id("a"))
      v <- pointer(db, id("v"))
      token <- beginRemoval(db, id("v"))
      _ <- commit(db)(_.addEdge(id("e1"), "knows", id("a"), id("b")))
      before <- outList(db, id("a"))
      headBefore <- db.reads.readNode(before.head._1)
      _ <- cleanUp(db, v, token)
      after <- outList(db, id("a"))
      headAfter <- db.reads.readNode(before.head._1)
      label <- labelEntry(db, "knows", id("e1"))
      e1 <- db.getEdge(id("e1"))
    yield
      // The new copy is in the head, the old one further on
      before.head._2.edges.filter(_.edgeId == id("e1")).map(_.otherId) shouldBe Vector(id("b"))
      // Only the node holding the old copy is written: the head, holding the new one, is not
      headAfter.state.revision shouldBe headBefore.state.revision
      before.drop(1).flatMap(_._2.edges).filter(_.edgeId == id("e1")).map(_.otherId) shouldBe Vector(id("v"))
      after.flatMap(_._2.edges).filter(_.edgeId == id("e1")).map(_.otherId) shouldBe Vector(id("b"))
      label.map(_.id) shouldBe Some(a.id)
      e1 shouldBe Some(Edge(id("e1"), "knows", id("a"), id("b")))

  atest("an overflowed vertex: changing and removing an edge reusing a dangling id leaves the dangling copy"):
    given ExecutionContext = executionContext
    // Edges a -> o, twenty a transaction, until a's out list has at least three nodes
    def round(db: GraphDatabase, n: Int): Future[Unit] =
      commit(db)(tx => (0 until 20).foreach(i => tx.addEdge(id(s"f-$n-$i"), "knows", id("a"), id("o"))))
        .flatMap(_ => outList(db, id("a")))
        .flatMap(nodes => if nodes.size >= 3 then Future.unit else round(db, n + 1))
    def oldCopies(db: GraphDatabase) =
      outList(db, id("a")).map(_.flatMap(_._2.edges).filter(c => c.edgeId == id("e1") && c.otherId == id("v")))
    for
      db <- newDatabase(config = smallLimits)
      _ <- commit(db): tx =>
        Seq("a", "v", "b", "o").foreach(x => tx.addVertex(id(x), "person"))
        tx.addEdge(id("e1"), "knows", id("a"), id("v"), Map("p" -> filled(1, 1)))
      _ <- round(db, 0)
      v <- pointer(db, id("v"))
      oldBefore <- oldCopies(db)
      token <- beginRemoval(db, id("v"))
      _ <- commit(db)(_.addEdge(id("e1"), "likes", id("a"), id("b")))
      _ <- commit(db)(_.setEdgeProperty(id("e1"), "q", filled(1, 2)))
      oldAfterChange <- oldCopies(db)
      _ <- commit(db)(_.removeEdge(id("e1")))
      oldAfterRemoval <- oldCopies(db)
      _ <- cleanUp(db, v, token)
      knows <- labelEntry(db, "knows", id("e1"))
      likes <- labelEntry(db, "likes", id("e1"))
      left <- outList(db, id("a"))
    yield
      oldBefore.size shouldBe 1
      oldAfterChange shouldBe oldBefore
      oldAfterRemoval shouldBe oldBefore
      knows shouldBe None
      likes shouldBe None
      left.flatMap(_._2.edges).filter(_.edgeId == id("e1")) shouldBe empty

  atest("removing inline the other end of an edge reusing a dangling id leaves the dangling copy"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase(config = smallLimits)
      _ <- commit(db): tx =>
        Seq("a", "v", "b").foreach(x => tx.addVertex(id(x), "person"))
        tx.addEdge(id("e1"), "knows", id("a"), id("v"))
      v <- pointer(db, id("v"))
      token <- beginRemoval(db, id("v"))
      _ <- commit(db)(_.addEdge(id("e1"), "likes", id("a"), id("b")))
      _ <- commit(db)(_.removeVertex(id("b")))
      (aOutBefore, _) <- storedOf(db, "a", id("e1"))
      _ <- cleanUp(db, v, token)
      knows <- labelEntry(db, "knows", id("e1"))
      likes <- labelEntry(db, "likes", id("e1"))
      (aOut, _) <- storedOf(db, "a", id("e1"))
    yield
      aOutBefore.map(_.otherId) shouldBe Vector(id("v"))
      knows shouldBe None
      likes shouldBe None
      aOut shouldBe empty

  atest("reused edge id"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase(config = smallLimits)
      _ <- commit(db): tx =>
        Seq("a", "v", "b").foreach(x => tx.addVertex(id(x), "person"))
        tx.addEdge(id("e1"), "knows", id("a"), id("v"))
      v <- pointer(db, id("v"))
      a <- pointer(db, id("a"))
      token <- beginRemoval(db, id("v"))
      _ <- commit(db)(_.addEdge(id("e1"), "knows", id("a"), id("b")))
      _ <- cleanUp(db, v, token)
      e1 <- db.getEdge(id("e1"))
      label <- labelEntry(db, "knows", id("e1"))
      aOut <- edges(db, id("a"), Direction.Out)
      (aStoredOut, _) <- storedCopies(db, id("a"))
      vLeft <- exists(v)
    yield
      val newE1 = Edge(id("e1"), "knows", id("a"), id("b"))
      e1 shouldBe Some(newE1)
      label.map(_.id) shouldBe Some(a.id)
      aOut shouldBe Vector(newE1)
      aStoredOut.map(_.otherId) shouldBe Vector(id("b"))
      vLeft shouldBe false

  atest("reused edge id, the removed vertex its out end: only the old copy goes"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase(config = smallLimits)
      _ <- commit(db): tx =>
        Seq("a", "v", "b").foreach(x => tx.addVertex(id(x), "person"))
        tx.addEdge(id("e1"), "knows", id("v"), id("a"))
      v <- pointer(db, id("v"))
      b <- pointer(db, id("b"))
      token <- beginRemoval(db, id("v"))
      // a now holds two in copies of e1: the old one from v and the new one from b
      _ <- commit(db)(_.addEdge(id("e1"), "knows", id("b"), id("a")))
      _ <- cleanUp(db, v, token)
      e1 <- db.getEdge(id("e1"))
      label <- labelEntry(db, "knows", id("e1"))
      (_, aStoredIn) <- storedCopies(db, id("a"))
      aIn <- edges(db, id("a"), Direction.In)
    yield
      val newE1 = Edge(id("e1"), "knows", id("b"), id("a"))
      e1 shouldBe Some(newE1)
      label.map(_.id) shouldBe Some(b.id)
      aStoredIn.map(_.otherId) shouldBe Vector(id("b"))
      aIn shouldBe Vector(newE1)

  atest("both ends removed"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase(config = smallLimits)
      _ <- commit(db): tx =>
        Seq("a", "b").foreach(x => tx.addVertex(id(x), "person"))
        tx.addEdge(id("e"), "knows", id("a"), id("b"), treeProps(30, 5))
      a <- pointer(db, id("a"))
      b <- pointer(db, id("b"))
      host <- db.reads.edge(id("e")).map(_.get.copy.properties).map:
        case PropertySet.Tree(h) => h
        case other => fail(s"not a tree: $other")
      aToken <- beginRemoval(db, id("a"))
      bToken <- beginRemoval(db, id("b"))
      _ <- Future.sequence(Seq(cleanUp(db, a, aToken), cleanUp(db, b, bToken)))
      entry <- indexEntry(db, id("e"))
      label <- labelEntry(db, "knows", id("e"))
      hostLeft <- exists(host)
      aLeft <- exists(a)
      bLeft <- exists(b)
      register <- db.reads.removals()
    yield
      entry should (equal(Some(IndexEntry.Removed(aToken))) or equal(Some(IndexEntry.Removed(bToken))))
      label shouldBe None
      hostLeft shouldBe false
      aLeft shouldBe false
      bLeft shouldBe false
      register.entries shouldBe empty

  atest("a neighbour removed inline during the cleanup"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase(config = smallLimits)
      _ <- commit(db): tx =>
        Seq("a", "v").foreach(x => tx.addVertex(id(x), "person"))
        tx.addEdge(id("e1"), "knows", id("a"), id("v"))
      v <- pointer(db, id("v"))
      token <- beginRemoval(db, id("v"))
      _ <- commit(db)(_.removeVertex(id("a")))
      _ <- cleanUp(db, v, token)
      entry <- indexEntry(db, id("e1"))
      label <- labelEntry(db, "knows", id("e1"))
      vLeft <- exists(v)
      register <- db.reads.removals()
    yield
      entry shouldBe Some(IndexEntry.Removed(token))
      label shouldBe None
      vLeft shouldBe false
      register.entries shouldBe empty
