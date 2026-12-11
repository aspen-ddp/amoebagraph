package io.github.aspen_ddp.amoebagraph

import com.google.protobuf.ByteString
import io.github.aspen_ddp.amoebagraph.impl.{IndexKind, Limits, IndexWalks, ObjectReads, ReadEdge}
import io.github.aspen_ddp.amoebagraph.impl.commit.{AttemptOutcome, CommitAttempt, Operation}
import io.github.aspen_ddp.amoebagraph.impl.records.{EdgeCopy, EdgeSet, OverflowNode, PropertySet, RecordCodec, StoredValue, VertexRecord}
import io.github.aspen_ddp.aspen.client.InvalidObject
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, ObjectId, ObjectRevision}

import java.util.UUID
import scala.concurrent.{ExecutionContext, Future}

/** Edge overflow lists.
  *
  * The node allocator's object limit is made small, so that some tens of edges overflow a vertex, by giving the
  * bootstrap pool an 8 KiB slice size (`testPoolMaxSliceSize`). That is cheaper than filling 10 MiB vertices. The
  * database's embedded property limits, property tree node size and key limit are lowered with it, as `Limits.from`
  * refuses limits that do not fit the node allocator's objects, or keys that do not fit its tree nodes.
  */
class OverflowSuite extends GraphTestSuite:

  override def testPoolMaxSliceSize: Option[Int] = Some(8 * 1024)

  private def smallLimits(c: DatabaseConfig): DatabaseConfig =
    c.copy(vertexEmbeddedPropertiesLimit = 2 * 1024, edgeEmbeddedPropertiesLimit = 1024,
      propertyTreeNodeSize = 4 * 1024, embeddedValueLimit = 512, propertyKeyLimit = 256,
      indexedValueLimit = 8)

  private def id(s: String): GraphId = GraphId(ByteString.copyFromUtf8(s))
  private def str(s: String): ByteString = ByteString.copyFromUtf8(s)

  private def commit(db: GraphDatabase)(ops: GraphTransaction => Unit)(using ExecutionContext): Future[Unit] =
    val tx = db.newTransaction()
    ops(tx)
    tx.commit().flatMap(_ => waitForTransactionsToComplete())

  private def edges(r: GraphReads, v: GraphId, d: Direction)(using ExecutionContext): Future[Vector[Edge]] =
    var found = Vector.empty[Edge]
    r.foreachEdge(v, d)(e => Future.successful { found :+= e }).map(_ => found)

  private def record(db: GraphDatabase, v: GraphId)(using ExecutionContext): Future[VertexRecord] =
    db.reads.vertex(v).map(_.get.record)

  private def heads(db: GraphDatabase, v: GraphId)(using ExecutionContext)
      : Future[(Option[DataObjectPointer], Option[DataObjectPointer])] =
    record(db, v).map: r =>
      r.edges match
        case EdgeSet.Overflow(out, in) => (out, in)
        case other => fail(s"not overflowed: $other")

  /** The nodes of a list, head first, each with its stored size */
  private def nodes(head: Option[DataObjectPointer])(using ExecutionContext): Future[Vector[(OverflowNode, Int)]] =
    head match
      case None => Future.successful(Vector())
      case Some(p) =>
        client.read(p).flatMap: state =>
          val bytes = state.data.getByteArray
          val node = RecordCodec.decodeOverflowNode(bytes)
          nodes(node.next).map((node, bytes.length) +: _)

  private def revision(p: DataObjectPointer)(using ExecutionContext): Future[ObjectRevision] =
    client.readMetadata(p).map(_.revision)

  private def vertexRevision(db: GraphDatabase, v: GraphId)(using ExecutionContext): Future[ObjectRevision] =
    db.reads.vertexPointer(v).flatMap(p => revision(p.get))

  private def overflowed(db: GraphDatabase, v: GraphId)(using ExecutionContext): Future[Boolean] =
    record(db, v).map(_.edges.isInstanceOf[EdgeSet.Overflow])

  private def edgeIds(es: Vector[Edge]): Set[GraphId] = es.map(_.id).toSet

  /** Vertices h and o, then edges added ten a transaction, alternating h→o and o→h, until h overflows. Returns the
    * edges added
    */
  private def overflowHub(db: GraphDatabase)(using ExecutionContext): Future[Vector[Edge]] =
    def round(n: Int, added: Vector[Edge]): Future[Vector[Edge]] =
      val batch = (0 until 10).map: i =>
        val k = n * 10 + i
        if k % 2 == 0 then Edge(id(f"e$k%04d"), "knows", id("h"), id("o"))
        else Edge(id(f"e$k%04d"), "knows", id("o"), id("h"))
      .toVector
      for
        _ <- commit(db)(tx => batch.foreach(e => tx.addEdge(e.id, e.label, e.outId, e.inId)))
        done <- overflowed(db, id("h"))
        all <- if done then Future.successful(added ++ batch) else round(n + 1, added ++ batch)
      yield all
    for
      _ <- commit(db): tx =>
        tx.addVertex(id("h"), "hub")
        tx.addVertex(id("o"), "other")
      all <- round(0, Vector())
    yield all

  /** Adds edges h→o one a transaction until h's outgoing list has a new head in front of `oldHead`. Returns them */
  private def addUntilNewHead(db: GraphDatabase, oldHead: DataObjectPointer, n: Int = 0,
                              added: Vector[GraphId] = Vector())(using ExecutionContext): Future[Vector[GraphId]] =
    val e = id(f"x$n%04d")
    for
      _ <- commit(db)(_.addEdge(e, "likes", id("h"), id("o")))
      (outHead, _) <- heads(db, id("h"))
      all <-
        if outHead.get.toArray.toList == oldHead.toArray.toList then addUntilNewHead(db, oldHead, n + 1, added :+ e)
        else Future.successful(added :+ e)
    yield all

  atest("adding edges until the vertex would exceed the object limit moves all of its edges to overflow lists"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase(config = smallLimits)
      added <- overflowHub(db)
      rv <- db.reads.vertex(id("h"))
      (outHead, inHead) <- heads(db, id("h"))
      outNodes <- nodes(outHead)
      inNodes <- nodes(inHead)
      hOut <- edges(db, id("h"), Direction.Out)
      hIn <- edges(db, id("h"), Direction.In)
      hBoth <- edges(db, id("h"), Direction.Both)
      oOut <- edges(db, id("o"), Direction.Out)
      oIn <- edges(db, id("o"), Direction.In)
    yield
      val fromH = added.filter(_.outId == id("h"))
      val intoH = added.filter(_.inId == id("h"))
      // Small next to the edges, which take more than the whole object limit
      rv.get.state.data.size should be < 1024
      (outNodes ++ inNodes).flatMap(_._1.edges).map(_.edgeId).toSet should be(edgeIds(added))
      all((outNodes ++ inNodes).map(_._2)) should be <= db.limits.objectLimit
      hOut.toSet should be(fromH.toSet)
      hIn.toSet should be(intoH.toSet)
      hBoth.size should be(added.size)
      oOut.toSet should be(intoH.toSet)
      oIn.toSet should be(fromH.toSet)

  atest("further edges go into the head until it is full, then a new head is pushed; getEdge finds the deepest edge"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase(config = smallLimits)
      _ <- overflowHub(db)
      head0 <- heads(db, id("h")).map(_._1.get)
      vRev0 <- vertexRevision(db, id("h"))
      headRev0 <- revision(head0)
      _ <- commit(db)(_.addEdge(id("first"), "likes", id("h"), id("o")))
      head1 <- heads(db, id("h")).map(_._1.get)
      vRev1 <- vertexRevision(db, id("h"))
      headRev1 <- revision(head0)
      headNodes1 <- nodes(Some(head0))
      pushed <- addUntilNewHead(db, head0)
      head2 <- heads(db, id("h")).map(_._1.get)
      list <- nodes(Some(head2))
      deepest = list.last._1.edges.head
      found <- db.getEdge(deepest.edgeId)
      latest <- db.getEdge(pushed.last)
      out <- edges(db, id("h"), Direction.Out)
    yield
      // An edge that fits in the head is written into it, and the vertex is not written
      head1.toArray.toList should be(head0.toArray.toList)
      vRev1 should be(vRev0)
      headRev1 should not be headRev0
      headNodes1.head._1.edges.map(_.edgeId) should contain(id("first"))
      // The edge that does not fit goes into a new head, which links to the old one
      list.head._1.edges.map(_.edgeId) should be(Vector(pushed.last))
      list.head._1.next.map(_.toArray.toList) should be(Some(head0.toArray.toList))
      all(list.map(_._2)) should be <= db.limits.objectLimit
      found should be(Some(Edge(deepest.edgeId, deepest.label, id("h"), deepest.otherId)))
      latest should be(Some(Edge(pushed.last, "likes", id("h"), id("o"))))
      edgeIds(out) should contain allOf(id("first"), pushed.last)

  atest("a property change on an overflowed vertex leaves its head nodes unchanged"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase(config = smallLimits)
      added <- overflowHub(db)
      (outHead, inHead) <- heads(db, id("h")).map((o, i) => (o.get, i.get))
      outRev <- revision(outHead)
      inRev <- revision(inHead)
      _ <- commit(db)(_.setVertexProperty(id("h"), "name", str("hub")))
      outRevAfter <- revision(outHead)
      inRevAfter <- revision(inHead)
      name <- db.vertexProperty(id("h"), "name")
      both <- edges(db, id("h"), Direction.Both)
    yield
      outRevAfter should be(outRev)
      inRevAfter should be(inRev)
      name should be(Some(str("hub")))
      edgeIds(both) should be(edgeIds(added))

  atest("500 edges added to one vertex across 50 transactions are all returned, each node within the limit"):
    given ExecutionContext = executionContext
    def add(db: GraphDatabase, round: Int): Future[Unit] =
      if round == 50 then
        Future.unit
      else
        commit(db): tx =>
          (0 until 10).foreach(i => tx.addEdge(id(f"e${round * 10 + i}%04d"), "knows", id("hub"), id("b")))
        .flatMap(_ => add(db, round + 1))
    for
      db <- newDatabase(config = smallLimits)
      _ <- commit(db): tx =>
        tx.addVertex(id("hub"), "hub")
        tx.addVertex(id("b"), "other")
      _ <- add(db, 0)
      out <- edges(db, id("hub"), Direction.Out)
      in <- edges(db, id("b"), Direction.In)
      (hubOut, _) <- heads(db, id("hub"))
      (_, bIn) <- heads(db, id("b"))
      hubNodes <- nodes(hubOut)
      bNodes <- nodes(bIn)
    yield
      val expected = (0 until 500).map(i => id(f"e$i%04d")).toSet
      out.size should be(500)
      edgeIds(out) should be(expected)
      in.size should be(500)
      edgeIds(in) should be(expected)
      hubNodes.size should be > 1
      bNodes.size should be > 1
      all((hubNodes ++ bNodes).map(_._2)) should be <= db.limits.objectLimit

  atest("an embedded property change of an edge in overflow nodes rewrites the node holding each copy"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase(config = smallLimits)
      added <- overflowHub(db)
      e = added.head
      vRev <- vertexRevision(db, id("h"))
      _ <- commit(db)(_.setEdgeProperty(e.id, "weight", str("7")))
      (hOut, hIn) <- heads(db, id("h"))
      (oOut, oIn) <- heads(db, id("o"))
      copies <- Future.sequence(Vector(hOut, hIn, oOut, oIn).map(nodes)).map(_.flatten.flatMap(_._1.edges))
      weight <- db.edgeProperty(e.id, "weight")
      vRevAfter <- vertexRevision(db, id("h"))
      // Setting the value it has still writes the node holding each copy, as it would the vertices holding them
      // e is h→o and h's outgoing copies fit in one node, its head
      headHolds <- nodes(hOut).map(_.head._1.edges.exists(_.edgeId == e.id))
      headRev <- revision(hOut.get)
      _ <- commit(db)(_.setEdgeProperty(e.id, "weight", str("7")))
      headRevAfter <- revision(hOut.get)
    yield
      val mine = copies.filter(_.edgeId == e.id)
      mine.size should be(2)
      all(mine.map(_.properties)) should be(PropertySet.Embedded(Map("weight" -> StoredValue.Inline(str("7")))))
      weight should be(Some(str("7")))
      vRevAfter should be(vRev)
      headHolds should be(true)
      headRevAfter should not be headRev

  atest("a copy growing past its node's room splits the node, linking the new node after it"):
    given ExecutionContext = executionContext
    val value = ByteString.copyFrom(Array.fill[Byte](450)(1))
    for
      db <- newDatabase(config = smallLimits)
      added <- overflowHub(db)
      head0 <- heads(db, id("h")).map(_._1.get)
      pushed <- addUntilNewHead(db, head0)
      (outHead, _) <- heads(db, id("h"))
      before <- nodes(outHead)
      // The old head, now second, had no room for one more edge, let alone 900 bytes of properties
      e = before(1)._1.edges.head.edgeId
      _ <- commit(db): tx =>
        tx.setEdgeProperty(e, "a", value)
        tx.setEdgeProperty(e, "b", value)
      (outHeadAfter, _) <- heads(db, id("h"))
      after <- nodes(outHeadAfter)
      got <- db.edgeProperties(e)
      out <- edges(db, id("h"), Direction.Out)
    yield
      outHeadAfter.map(_.toArray.toList) should be(outHead.map(_.toArray.toList))
      after.size should be(before.size + 1)
      after.flatMap(_._1.edges.map(_.edgeId)) should be(before.flatMap(_._1.edges.map(_.edgeId)))
      all(after.map(_._2)) should be <= db.limits.objectLimit
      got should be(Map("a" -> value, "b" -> value))
      edgeIds(out) should be(edgeIds(added.filter(_.outId == id("h"))) ++ pushed)

  atest("a self-loop, another edge and a property added to an overflowed vertex in one transaction"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase(config = smallLimits)
      added <- overflowHub(db)
      _ <- commit(db): tx =>
        tx.addEdge(id("loop"), "self", id("h"), id("h"))
        tx.addEdge(id("more"), "knows", id("h"), id("o"))
        tx.setVertexProperty(id("h"), "name", str("hub"))
      out <- edges(db, id("h"), Direction.Out)
      in <- edges(db, id("h"), Direction.In)
      name <- db.vertexProperty(id("h"), "name")
    yield
      val loop = Edge(id("loop"), "self", id("h"), id("h"))
      out should contain(loop)
      out should contain(Edge(id("more"), "knows", id("h"), id("o")))
      in should contain(loop)
      out.size + in.size should be(added.size + 3)
      name should be(Some(str("hub")))

  atest("a racing write of the head between plan and staging is a collision, and nothing is lost"):
    given ExecutionContext = executionContext
    val ops = Vector(Operation.AddEdge(id("mine"), "knows", id("h"), id("o"), Map()))
    for
      db <- newDatabase(config = smallLimits)
      _ <- overflowHub(db)
      outcome <- new CommitAttempt(db, ops, UUID.randomUUID(), false,
        () => commit(db)(_.addEdge(id("theirs"), "knows", id("h"), id("o")))).run()
      _ <- waitForTransactionsToComplete()
      retried <- new CommitAttempt(db, ops, UUID.randomUUID(), false).run()
      _ <- waitForTransactionsToComplete()
      out <- edges(db, id("h"), Direction.Out)
    yield
      outcome should be(AttemptOutcome.Collision)
      retried should be(AttemptOutcome.Committed)
      edgeIds(out) should contain allOf(id("mine"), id("theirs"))

  atest("reads inside a transaction see an overflowed vertex's edges and its own"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase(config = smallLimits)
      added <- overflowHub(db)
      tx = db.newTransaction()
      _ = tx.addEdge(id("new"), "knows", id("h"), id("o"))
      out <- edges(tx, id("h"), Direction.Out)
      outside <- edges(db, id("h"), Direction.Out)
    yield
      edgeIds(out) should be(edgeIds(added.filter(_.outId == id("h"))) + id("new"))
      edgeIds(outside) should not contain id("new")

  /** h with an edge h→o labelled "target", then edges h→o, ten a transaction, until h's outgoing list holds the
    * target two nodes or more behind its head. Returns the list's nodes, head first, with their pointers
    */
  private def targetBehindNodes(db: GraphDatabase)(using ExecutionContext)
      : Future[Vector[(DataObjectPointer, OverflowNode)]] =
    def listed(head: Option[DataObjectPointer]): Future[Vector[(DataObjectPointer, OverflowNode)]] = head match
      case None => Future.successful(Vector())
      case Some(p) => db.reads.readNode(p).flatMap(rn => listed(rn.node.next).map((p, rn.node) +: _))
    def round(n: Int): Future[Vector[(DataObjectPointer, OverflowNode)]] =
      for
        _ <- commit(db)(tx => (0 until 10).foreach(i => tx.addEdge(id(f"f${n * 10 + i}%04d"), "knows", id("h"), id("o"))))
        r <- record(db, id("h"))
        found <- r.edges match
          case EdgeSet.Overflow(out, _) => listed(out)
          case _ => Future.successful(Vector())
        behind = found.indexWhere(_._2.edges.exists(_.edgeId == id("target"))) >= 2
        all <- if behind then Future.successful(found) else round(n + 1)
      yield all
    for
      _ <- commit(db): tx =>
        tx.addVertex(id("h"), "hub")
        tx.addVertex(id("o"), "other")
      _ <- commit(db)(_.addEdge(id("target"), "target", id("h"), id("o")))
      all <- round(0)
    yield all

  /** h with edges h→o, ten a transaction, until its outgoing list has three nodes and its head holds over 5000 bytes.
    * Returns the edges added
    */
  private def threeNodeList(db: GraphDatabase)(using ExecutionContext): Future[Vector[GraphId]] =
    def round(n: Int, added: Vector[GraphId]): Future[Vector[GraphId]] =
      val batch = (0 until 10).map(i => id(f"g${n * 10 + i}%04d")).toVector
      for
        _ <- commit(db)(tx => batch.foreach(e => tx.addEdge(e, "knows", id("h"), id("o"))))
        isOverflowed <- overflowed(db, id("h"))
        list <- if isOverflowed then heads(db, id("h")).flatMap((out, _) => nodes(out)) else Future.successful(Vector())
        all <-
          if list.size >= 3 && list.head._2 > 5000 then Future.successful(added ++ batch)
          else round(n + 1, added ++ batch)
      yield all
    for
      _ <- commit(db): tx =>
        tx.addVertex(id("h"), "hub")
        tx.addVertex(id("o"), "other")
      all <- round(0, Vector())
    yield all

  atest("a removal over the budget with unlinking leaves the emptied node, and a later change unlinks it"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase(config = smallLimits)
      _ <- threeNodeList(db)
      (out, _) <- heads(db, id("h"))
      list <- nodes(out)
      // The second node is left holding the one edge, e
      e = list(1)._1.edges.head.edgeId
      _ <- commit(db)(tx => list(1)._1.edges.tail.foreach(c => tx.removeEdge(c.edgeId)))
      (_, oIn) <- heads(db, id("o"))
      oInNodes <- nodes(oIn)
      // Rewriting the node of o's list holding e, and the small emptied node, fits the budget with room for the rest of
      // the removal. Rewriting the head too, to link it past the emptied node, does not
      farEnd = oInNodes.find(_._1.edges.exists(_.edgeId == e)).get._2
      budget = list(1)._2 + farEnd + 2 * 1024
      _ = list.head._2 should be > 2 * 1024
      outcome <- new CommitAttempt(db, Vector(Operation.RemoveEdge(e)), UUID.randomUUID(), false,
        maxTransactionBytes = budget).run()
      _ <- waitForTransactionsToComplete()
      (out2, _) <- heads(db, id("h"))
      after <- nodes(out2)
      hOut <- edges(db, id("h"), Direction.Out)
      expected = list.flatMap(_._1.edges).map(_.edgeId).toSet -- list(1)._1.edges.map(_.edgeId)
      // A removal within the default budget unlinks the emptied node
      other = list(2)._1.edges.head.edgeId
      _ <- commit(db)(_.removeEdge(other))
      (out3, _) <- heads(db, id("h"))
      cleaned <- nodes(out3)
      hOut2 <- edges(db, id("h"), Direction.Out)
    yield
      outcome shouldBe AttemptOutcome.Committed
      after.size shouldBe 3
      after(1)._1.edges shouldBe empty
      edgeIds(hOut) shouldBe expected
      cleaned.size shouldBe 2
      all(cleaned.map(_._1.edges.nonEmpty)) shouldBe true
      edgeIds(hOut2) shouldBe (edgeIds(hOut) - other)

  /** Reads that, once, when they have read the list's head, commit the removal of every edge of its second node: an
    * unrelated removal that empties that node and unlinks it while the read is between the two
    */
  private def unlinkingSecond(db: GraphDatabase, list: Vector[(DataObjectPointer, OverflowNode)])
                             (using ExecutionContext): ObjectReads =
    val done = java.util.concurrent.atomic.AtomicBoolean(false)
    val (head, second) = (list(0)._1, list(1)._2)
    new ObjectReads(db.client, db.indexes, db.removalRegister, rn =>
      if rn.pointer.id == head.id && done.compareAndSet(false, true) then
        commit(db)(tx => second.edges.foreach(c => tx.removeEdge(c.edgeId)))
      else
        Future.unit)

  atest("a walk whose overflow node is unlinked by an unrelated removal still yields a live edge in a later node"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase(config = smallLimits)
      list <- targetBehindNodes(db)
      reads = unlinkingSecond(db, list)
      found = java.util.concurrent.ConcurrentLinkedQueue[Edge]()
      _ <- new IndexWalks(db.client, db.indexes, reads).edgesWithLabel("target"): re =>
        Future.successful(found.add(re.edge)).map(_ => ())
      second <- db.reads.readNode(list(1)._1).failed
    yield
      found.toArray.toList should be(List(Edge(id("target"), "target", id("h"), id("o"))))
      second shouldBe a[InvalidObject]

  atest("a vertex's edges read while an unrelated removal unlinks an overflow node include the live edges after it"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase(config = smallLimits)
      list <- targetBehindNodes(db)
      removed = list(1)._2.edges.map(_.edgeId).toSet
      reads = unlinkingSecond(db, list)
      rv <- db.reads.vertex(id("h")).map(_.get)
      read <- reads.edges(rv, Direction.Out, Set())
      now <- edges(db, id("h"), Direction.Out)
    yield
      read.map(_.id).toSet should be(now.map(_.id).toSet)
      read.map(_.id) should contain(id("target"))
      read.map(_.id).toSet.intersect(removed) shouldBe empty

  /** Reads counting each overflow node read */
  private def counting(db: GraphDatabase, count: java.util.concurrent.atomic.AtomicInteger): ObjectReads =
    new ObjectReads(db.client, db.indexes, db.removalRegister, _ => Future.successful(count.incrementAndGet()).map(_ => ())(using executionContext))

  /** The copies `walkOutgoing` hands for h, in order, and how many batches it handed them in */
  private def walkH(db: GraphDatabase, reads: ObjectReads, enough: Vector[EdgeCopy] => Boolean = _ => false)
                   (using ExecutionContext): Future[(Vector[EdgeCopy], Int)] =
    var copies = Vector.empty[EdgeCopy]
    var batches = 0
    for
      rv <- db.reads.vertex(id("h")).map(_.get)
      _ <- reads.walkOutgoing(rv, () => enough(copies)): (_, cs) =>
        copies ++= cs
        batches += 1
        Future.unit
    yield (copies, batches)

  atest("walkOutgoing hands every outgoing copy once, a node at a time, reading each node once"):
    given ExecutionContext = executionContext
    val nodeReads = java.util.concurrent.atomic.AtomicInteger()
    for
      db <- newDatabase(config = smallLimits)
      list <- targetBehindNodes(db)
      (copies, batches) <- walkH(db, counting(db, nodeReads))
    yield
      copies.map(_.edgeId) shouldBe list.flatMap(_._2.edges).map(_.edgeId)
      batches shouldBe list.size
      nodeReads.get shouldBe list.size

  atest("walkOutgoing past a node unlinked under it hands each live copy once, the later nodes' included"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase(config = smallLimits)
      list <- targetBehindNodes(db)
      (copies, _) <- walkH(db, unlinkingSecond(db, list))
      now <- edges(db, id("h"), Direction.Out)
    yield
      val ids = copies.map(_.edgeId)
      ids.distinct shouldBe ids
      ids.toSet shouldBe now.map(_.id).toSet ++ list.head._2.edges.map(_.edgeId)
      ids should contain(id("target"))

  atest("walkOutgoing stops after the batch for which enough holds"):
    given ExecutionContext = executionContext
    val nodeReads = java.util.concurrent.atomic.AtomicInteger()
    for
      db <- newDatabase(config = smallLimits)
      list <- targetBehindNodes(db)
      _ <- walkH(db, counting(db, nodeReads), _.exists(_.edgeId == id("target")))
    yield
      nodeReads.get shouldBe (list.indexWhere(_._2.edges.exists(_.edgeId == id("target"))) + 1)

  /** What a walk hands its function, in order */
  private def walked(walk: (ReadEdge => Future[Unit]) => Future[Unit])(using ExecutionContext): Future[Vector[Edge]] =
    var found = Vector.empty[Edge]
    walk(re => Future.successful { found :+= re.edge }).map(_ => found)

  atest("a walk of every edge reads each overflow node of a hub's outgoing list once"):
    given ExecutionContext = executionContext
    val nodeReads = java.util.concurrent.atomic.AtomicInteger()
    for
      db <- newDatabase(config = smallLimits)
      list <- targetBehindNodes(db)
      found <- walked(new IndexWalks(db.client, db.indexes, counting(db, nodeReads)).edges)
    yield
      nodeReads.get shouldBe list.size
      found.map(_.id).toSet shouldBe list.flatMap(_._2.edges).map(_.edgeId).toSet
      found.size shouldBe list.map(_._2.edges.size).sum

  atest("a walk of every edge whose overflow node is unlinked by an unrelated removal yields each live edge once"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase(config = smallLimits)
      list <- targetBehindNodes(db)
      found <- walked(new IndexWalks(db.client, db.indexes, unlinkingSecond(db, list)).edges)
    yield
      val ids = found.map(_.id)
      ids.distinct shouldBe ids
      ids should contain(id("target"))
      ids.toSet.intersect(list(1)._2.edges.map(_.edgeId).toSet) shouldBe empty

  /** How many tier-0 nodes the edge label's tree has */
  private def labelTreeNodes(db: GraphDatabase, label: String)(using ExecutionContext): Future[Int] =
    val count = java.util.concurrent.atomic.AtomicInteger()
    for
      host <- db.reads.labelHost(IndexKind.EdgeLabel, label).map(_.get)
      tree <- db.indexes.labelTree(host)
      _ <- tree.foreachNode((tier, _) => Future.successful(if tier == 0 then count.incrementAndGet()))
    yield count.get

  /** Walks "knows" on h's list behind `target`, counting node reads: the edges walked, the "knows" edges, the label
    * tree's tier-0 nodes, the reads and the list's node count
    */
  private def knowsWalk(config: DatabaseConfig => DatabaseConfig)(using ExecutionContext)
      : Future[(Vector[Edge], Set[GraphId], Int, Int, Int)] =
    val nodeReads = java.util.concurrent.atomic.AtomicInteger()
    for
      db <- newDatabase(config = config)
      list <- targetBehindNodes(db)
      labelNodes <- labelTreeNodes(db, "knows")
      found <- walked(new IndexWalks(db.client, db.indexes, counting(db, nodeReads)).edgesWithLabel("knows"))
    yield
      val knows = list.flatMap(_._2.edges).filter(_.label == "knows").map(_.edgeId).toSet
      (found, knows, labelNodes, nodeReads.get, list.size)

  atest("a label walk reads a hub's outgoing list once per label-tree node, yielding each edge once"):
    given ExecutionContext = executionContext
    for
      (found, knows, labelNodes, nodeReads, listNodes) <- knowsWalk(smallLimits)
    yield
      nodeReads should be <= (labelNodes * listNodes)
      nodeReads should be < knows.size
      found.map(_.id).distinct shouldBe found.map(_.id)
      found.map(_.id).toSet shouldBe knows

  atest("a label walk over a label tree of many nodes yields each edge once, reading the list once per tree node"):
    given ExecutionContext = executionContext
    for
      (found, knows, labelNodes, nodeReads, listNodes) <- knowsWalk(c => smallLimits(c).copy(indexTreeNodeSize = Limits.requiredIndexNodeFloor(8, 64), propertyKeyLimit = 64, indexedValueLimit = 8))
    yield
      labelNodes should be > 1
      nodeReads should be <= (labelNodes * listNodes)
      found.map(_.id).distinct shouldBe found.map(_.id)
      found.map(_.id).toSet shouldBe knows

  atest("walkOutgoing re-reading after each of more deleted nodes than MaxRereads goes on while each pass makes progress"):
    given ExecutionContext = executionContext
    // Each node but the head is found deleted the first time it is read, after the nodes before it were handed
    val failed = java.util.concurrent.ConcurrentHashMap.newKeySet[ObjectId]()
    for
      db <- newDatabase(config = smallLimits)
      list <- targetBehindNodes(db)
      reads = new ObjectReads(db.client, db.indexes, db.removalRegister, rn =>
        if rn.pointer.id != list.head._1.id && failed.add(rn.pointer.id) then
          Future.failed(InvalidObject(rn.pointer, provesDeletion = true))
        else
          Future.unit)
      (copies, _) <- walkH(db, reads)
    yield
      list.size - 1 should be >= ObjectReads.MaxRereads
      copies.map(_.edgeId) shouldBe list.flatMap(_._2.edges).map(_.edgeId)
