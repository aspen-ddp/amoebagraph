package io.github.aspen_ddp.amoebagraph.cmdline

import io.github.aspen_ddp.amoebagraph.{DatabaseConfig, GraphDatabase, GraphTestSuite}
import io.github.aspen_ddp.aspen.LaggingStores
import io.github.aspen_ddp.aspen.client.PoolObjectAllocatorId
import io.github.aspen_ddp.aspen.cmdline.ConfigError

import java.util.UUID
import scala.concurrent.{ExecutionContext, Future}

class CreateCommandSuite extends GraphTestSuite with LaggingStores:

  private def create(name: String, allocator: String, index: Option[String] = None, node: Option[String] = None,
                     sizes: Map[String, Int] = Map()): Future[UUID] =
    CreateCommand.create(client, name, allocator, index, node, sizes)

  private def load(name: String): Future[GraphDatabase] =
    for
      _ <- waitForTransactionsToComplete()
      db <- GraphDatabase.load(client, name)
    yield
      db

  /** The message of `f`'s failure, which must be one line for the user */
  private def refusal(f: => Future[Any]): Future[String] =
    given ExecutionContext = executionContext
    for
      err <- f.failed
      _ <- waitForTransactionsToComplete()
    yield
      err shouldBe a [ConfigError]
      err.getMessage should not include "\n"
      err.getMessage

  atest("one allocator is both the index and the node allocator, and sizes default"):
    given ExecutionContext = executionContext
    for
      a <- servedPool("a")
      id <- create("one", "a")
      db <- load("one")
    yield
      db.uuid should be (id)
      db.config.indexAllocator should be (PoolObjectAllocatorId(a))
      db.config.nodeAllocator should be (PoolObjectAllocatorId(a))
      db.config.vertexEmbeddedPropertiesLimit should be (DatabaseConfig(db.config.indexAllocator,
        db.config.nodeAllocator).vertexEmbeddedPropertiesLimit)

  atest("--index and --node are honoured, by name or UUID"):
    given ExecutionContext = executionContext
    for
      a <- servedPool("a")
      b <- servedPool("b")
      c <- servedPool("c")
      _ <- create("one", "a", index = Some("b"), node = Some(c.uuid.toString))
      db <- load("one")
      _ <- create("two", "a", node = Some("b"))
      two <- load("two")
    yield
      db.config.indexAllocator should be (PoolObjectAllocatorId(b))
      db.config.nodeAllocator should be (PoolObjectAllocatorId(c))
      two.config.indexAllocator should be (PoolObjectAllocatorId(a))
      two.config.nodeAllocator should be (PoolObjectAllocatorId(b))

  atest("a size option overrides its default and the others keep theirs"):
    given ExecutionContext = executionContext
    for
      _ <- servedPool("a")
      _ <- create("one", "a", sizes = Map("vertex-embedded" -> 1000, "key-limit" -> 100))
      db <- load("one")
    yield
      val defaults = DatabaseConfig(db.config.indexAllocator, db.config.nodeAllocator)
      db.config.vertexEmbeddedPropertiesLimit should be (1000)
      db.config.propertyKeyLimit should be (100)
      db.config.edgeEmbeddedPropertiesLimit should be (defaults.edgeEmbeddedPropertiesLimit)
      db.config.absoluteValueLimit should be (defaults.absoluteValueLimit)

  atest("an unknown allocator is refused in one line, and the name stays free"):
    given ExecutionContext = executionContext
    for
      _ <- servedPool("a")
      m1 <- refusal(create("one", "no-such"))
      m2 <- refusal(create("one", "a", index = Some("typo-i")))
      m3 <- refusal(create("one", "a", node = Some("typo-n")))
      names <- GraphDatabase.list(client)
    yield
      m1 should include ("'no-such'")
      m2 should include ("'typo-i'")
      m3 should include ("'typo-n'")
      names shouldBe empty

  atest("a name already taken is refused"):
    given ExecutionContext = executionContext
    for
      _ <- servedPool("a")
      id <- create("one", "a")
      _ <- waitForTransactionsToComplete()
      message <- refusal(create("one", "a"))
      names <- client.listRegisteredIds(GraphDatabase.RegistryNamespace)
    yield
      message should be ("A database named 'one' already exists")
      names should be (List("one" -> id))

  atest("a configuration the allocators cannot hold is refused in one line, and the name stays free"):
    given ExecutionContext = executionContext
    for
      _ <- servedPool("a")
      message <- refusal(create("one", "a", sizes = Map("key-limit" -> 0)))
      names <- GraphDatabase.list(client)
    yield
      message should not be empty
      names shouldBe empty

  atest("list shows the created names"):
    given ExecutionContext = executionContext
    for
      _ <- servedPool("a")
      _ <- create("first", "a")
      _ <- waitForTransactionsToComplete()
      _ <- create("second", "a")
      names <- GraphDatabase.list(client)
    yield
      names.toSet should be (Set("first", "second"))
