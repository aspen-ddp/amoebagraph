package io.github.aspen_ddp.amoebagraph

import io.github.aspen_ddp.aspen.{IntegrationTestSuite, TestNetwork}
import io.github.aspen_ddp.amoebagraph.impl.StaticTypeRegistry
import io.github.aspen_ddp.aspen.client.{PoolObjectAllocatorId, RegisteredTypeFactory}

import scala.concurrent.{ExecutionContext, Future}

/** Runs each test against a fresh in-memory Aspen system, in which `newDatabase` creates databases */
class GraphTestSuite extends IntegrationTestSuite:

  /** The client knows what it committed, so its reads see its own commits, as a production client's do */
  override def testHostOptions: TestNetwork.HostOptions = super.testHostOptions.copy(clientStatusCache = true)

  /** AmoebaGraph's types, as every client of a database must register them */
  override def userTypeFactories: List[RegisteredTypeFactory] = StaticTypeRegistry.factories

  /** The default configuration, with both allocators the bootstrap pool */
  def defaultConfig: DatabaseConfig =
    val pool = PoolObjectAllocatorId(radicle.poolId)
    DatabaseConfig(indexAllocator = pool, nodeAllocator = pool)

  /** Creates a database named `name` with `config` applied to the default configuration */
  def newDatabase(name: String = "g", config: DatabaseConfig => DatabaseConfig = identity): Future[GraphDatabase] =
    given ExecutionContext = executionContext
    for
      db <- GraphDatabase.create(client, name, config(defaultConfig))
      // TestNetwork's client makes a single attempt, so reads issued before the create settles are flaky
      _ <- waitForTransactionsToComplete()
    yield
      db
