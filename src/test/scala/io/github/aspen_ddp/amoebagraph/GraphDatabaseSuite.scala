package io.github.aspen_ddp.amoebagraph

import io.github.aspen_ddp.amoebagraph.error.{DatabaseNameInUse, InvalidConfig, NoSuchDatabase}
import io.github.aspen_ddp.amoebagraph.impl.IndexKind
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

  atest("all four index trees start empty"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      found <- Future.sequence(IndexKind.values.toList.map(k => db.indexes.tree(k).flatMap(_.get(Key(Array[Byte](1))))))
    yield
      found should be(List(None, None, None, None))
