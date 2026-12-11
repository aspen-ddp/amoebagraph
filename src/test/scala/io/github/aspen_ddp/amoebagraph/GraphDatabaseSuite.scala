package io.github.aspen_ddp.amoebagraph

import io.github.aspen_ddp.amoebagraph.error.{DatabaseNameInUse, InvalidConfig, NoSuchDatabase}
import com.google.protobuf.ByteString
import io.github.aspen_ddp.amoebagraph.impl.index.IndexCatalog
import io.github.aspen_ddp.amoebagraph.impl.{IndexKind, Indexes, Limits}
import io.github.aspen_ddp.aspen.client.tkvl.{KeyValueListPointer, Root}
import io.github.aspen_ddp.aspen.common.objects.{ByteArrayKeyOrdering, KeyValueObjectPointer}
import io.github.aspen_ddp.aspen.common.objects.Key

import scala.concurrent.{ExecutionContext, Future}

class GraphDatabaseSuite extends GraphTestSuite:

  atest("a created database loads back by name with the same uuid and config"):
    given ExecutionContext = executionContext
    for
      created <- newDatabase("g", _.copy(vertexEmbeddedPropertiesLimit = 1000))
      // Nothing of the created database is carried over in memory: the path a second process takes
      loaded <- GraphDatabase.load(client, "g")
    yield
      loaded.uuid should be(created.uuid)
      loaded.config should be(created.config)
      loaded.config.vertexEmbeddedPropertiesLimit should be(1000)

  atest("list names every created database"):
    given ExecutionContext = executionContext
    for
      _ <- newDatabase("first")
      _ <- newDatabase("second")
      names <- GraphDatabase.list(client)
    yield
      names.toSet should be(Set("first", "second"))

  atest("creating a database under a name in use fails DatabaseNameInUse and keeps the first"):
    given ExecutionContext = executionContext
    for
      first <- newDatabase("g")
      err <- GraphDatabase.create(client, "g", defaultConfig).failed
      _ <- waitForTransactionsToComplete()
      loaded <- GraphDatabase.load(client, "g")
    yield
      err shouldBe a[DatabaseNameInUse]
      loaded.uuid should be(first.uuid)

  atest("two creates of one name at once: one wins, the other fails DatabaseNameInUse"):
    given ExecutionContext = executionContext
    // Started together, both pass the name check before either commits: the loser fails at commit
    val creates = List.fill(2)(GraphDatabase.create(client, "g", defaultConfig).transform(scala.util.Success(_)))
    for
      results <- Future.sequence(creates)
      _ <- waitForTransactionsToComplete()
      loaded <- GraphDatabase.load(client, "g")
    yield
      val winners = results.collect { case scala.util.Success(db) => db }
      val errors = results.collect { case scala.util.Failure(e) => e }
      winners.map(_.uuid) should be(List(loaded.uuid))
      errors.size should be(1)
      errors.head shouldBe a[DatabaseNameInUse]

  atest("two creates of different names at once both succeed"):
    given ExecutionContext = executionContext
    // Both names go into the same registry node: the create that loses it aborts and tries again
    for
      created <- Future.sequence(List("g1", "g2").map(GraphDatabase.create(client, _, defaultConfig)))
      loaded <- Future.sequence(List("g1", "g2").map(GraphDatabase.load(client, _)))
    yield
      loaded.map(_.uuid) should be(created.map(_.uuid))

  atest("loading an unknown name fails NoSuchDatabase"):
    given ExecutionContext = executionContext
    for
      err <- GraphDatabase.load(client, "nosuch").failed
    yield
      err shouldBe a[NoSuchDatabase]

  atest("an invalid config fails InvalidConfig and registers nothing"):
    given ExecutionContext = executionContext
    for
      err <- GraphDatabase.create(client, "g", defaultConfig.copy(propertyKeyLimit = 0)).failed
      _ <- waitForTransactionsToComplete()
      names <- GraphDatabase.list(client)
    yield
      err shouldBe a[InvalidConfig]
      names shouldBe empty

  atest("a created database's root holds the index catalog, and load decodes it"):
    given ExecutionContext = executionContext
    for
      created <- newDatabase()
      kvos <- client.read(created.rootPointer)
      loaded <- GraphDatabase.load(client, "g")
      catalog <- client.read(created.indexCatalog)
    yield
      kvos.contents.contains(Key("index-catalog")) should be(true)
      KeyValueObjectPointer(kvos.contents(Key("index-catalog")).value.bytes) should be(created.indexCatalog)
      loaded.indexCatalog should be(created.indexCatalog)
      catalog.contents.keySet should be(Set(IndexCatalog.GenerationKey))

  atest("all four index trees start empty"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      found <- Future.sequence(IndexKind.values.toList.map(k => db.indexes.tree(k).flatMap(_.get(Key(Array[Byte](1))))))
    yield
      found should be(List(None, None, None, None))

  /** Adds `n` vertices, one a transaction, each with an id and a label of `size` bytes, then reads each back */
  private def maxSizeVertices(db: GraphDatabase, n: Int, size: Int)(using ExecutionContext): Future[List[Option[Vertex]]] =
    def filled(i: Int) = Array.fill[Byte](size)(('a' + i).toByte)
    val vertices = (0 until n).toList.map(i => Vertex(GraphId(ByteString.copyFrom(filled(i))), String(filled(i), "UTF-8")))
    for
      _ <- vertices.foldLeft(Future.unit): (acc, v) =>
        acc.flatMap: _ =>
          val tx = db.newTransaction()
          tx.addVertex(v.id, v.label)
          tx.commit().flatMap(_ => waitForTransactionsToComplete())
      found <- Future.sequence(vertices.map(v => db.getVertex(v.id)))
      labelled <- Future.sequence(vertices.map: v =>
        var seen = List.empty[Vertex]
        db.foreachVertexWithLabel(v.label)(w => Future.successful { seen ::= w }).map(_ => seen))
    yield
      labelled should be(vertices.map(List(_)))
      found should be(vertices.map(Some(_)))
      found

  atest("the default limits take six ids and labels of the largest size in the index and label index"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      found <- maxSizeVertices(db, 6, db.config.propertyKeyLimit)
    yield
      db.config.propertyKeyLimit should be(16 * 1024)
      found.flatten should have size 6

  atest("index nodes at the floor take six ids and labels of the largest size"):
    given ExecutionContext = executionContext
    for
      // The floor of the largest index key, which holds the largest ids and labels too
      db <- newDatabase(config = _.copy(propertyKeyLimit = 1024,
        indexTreeNodeSize = Limits.indexNodeFloor(2 * 256 + 2 + 1024)))
      found <- maxSizeVertices(db, 6, 1024)
    yield
      db.limits.indexNodeSize should be(Limits.indexNodeFloor(2 * 256 + 2 + 1024))
      found.flatten should have size 6

  /** The stored size of each tier-0 node of the tree rooted in `host`, leftmost first */
  private def treeNodeSizes(host: KeyValueObjectPointer)(using ExecutionContext): Future[List[Int]] =
    def from(ptr: KeyValueObjectPointer): Future[List[Int]] =
      client.read(ptr).flatMap: kvos =>
        val rest = kvos.right.fold(Future.successful(List.empty[Int]))(r => from(KeyValueListPointer(r.bytes).pointer))
        rest.map(kvos.sizeOnStore :: _)
    // Down the leftmost entries of the upper tiers, a split's finalization having added tier 1
    def leftmostLeaf(ptr: KeyValueObjectPointer, tier: Int): Future[KeyValueObjectPointer] =
      if tier == 0 then
        Future.successful(ptr)
      else
        client.read(ptr).flatMap: kvos =>
          val lowest = kvos.contents.keys.toList.sortWith((a, b) => ByteArrayKeyOrdering.compare(a, b) < 0).head
          leftmostLeaf(KeyValueObjectPointer(kvos.contents(lowest).value.bytes), tier - 1)
    client.read(host).flatMap: kvos =>
      val root = Root(client, kvos.contents(Indexes.RootKey).value.bytes)
      root.rootKeyValuePointer.fold(Future.successful(List.empty[Int]))(p => leftmostLeaf(p, root.tier).flatMap(from))

  atest("a transaction putting more than a node of new entries under a new label builds its tree of nodes that fit"):
    given ExecutionContext = executionContext
    val ids = (0 until 10).map(i => GraphId(ByteString.copyFrom(Array.fill[Byte](16 * 1024)(('a' + i).toByte))))
    for
      db <- newDatabase()
      tx = db.newTransaction()
      _ = ids.foreach(tx.addVertex(_, "fresh"))
      _ <- tx.commit()
      _ <- waitForTransactionsToComplete()
      host <- db.indexes.tree(IndexKind.VertexLabel).flatMap(_.get(Key("fresh")))
        .map(vs => KeyValueObjectPointer(vs.get.value.bytes))
      sizes <- treeNodeSizes(host)
      found = java.util.concurrent.ConcurrentLinkedQueue[GraphId]()
      _ <- db.foreachVertexWithLabel("fresh")(v => Future.successful(found.add(v.id)).map(_ => ()))
    yield
      sizes.size should be > 1
      all(sizes) should be <= db.limits.indexNodeSize
      found.toArray.toList should be(ids.toList)
