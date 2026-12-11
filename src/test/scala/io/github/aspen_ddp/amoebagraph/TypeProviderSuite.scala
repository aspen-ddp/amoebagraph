package io.github.aspen_ddp.amoebagraph

import io.github.aspen_ddp.amoebagraph.impl.{AmoebaGraphTypes, LabelTreeRootManager, PropertyTreeRootManager}
import io.github.aspen_ddp.amoebagraph.impl.index.{IndexBuildTask, IndexTreeRootManager}
import io.github.aspen_ddp.amoebagraph.impl.removal.VertexCleanupTask
import io.github.aspen_ddp.aspen.client.AspenTypeProvider
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.util.{ServiceLoader, UUID}
import scala.jdk.CollectionConverters.*

/** Aspen hosts started with `--load-jars` find AmoebaGraph's types through Java's ServiceLoader */
class TypeProviderSuite extends AnyFunSuite with Matchers:

  test("the ServiceLoader finds AmoebaGraph's type provider, which yields the property tree root manager"):
    val providers = ServiceLoader.load(classOf[AspenTypeProvider]).iterator().asScala.toList
    val ours = providers.collect { case p: AmoebaGraphTypes => p }
    ours should have size 1
    ours.head.factories should contain(PropertyTreeRootManager)

  test("the provider yields the label tree root manager, under its own type UUID"):
    new AmoebaGraphTypes().factories should contain(LabelTreeRootManager)
    LabelTreeRootManager.typeUUID should not be PropertyTreeRootManager.typeUUID

  test("clients register the same factories as the provider gives hosts"):
    GraphDatabase.typeFactories shouldBe new AmoebaGraphTypes().factories

  test("the types include the durable task that cleans up a removed vertex"):
    GraphDatabase.typeFactories should contain(VertexCleanupTask)

  test("the cleanup task retries races quietly and reports any other failure"):
    import io.github.aspen_ddp.amoebagraph.impl.commit.Collided
    VertexCleanupTask.isRace(Collided("raced")) shouldBe true
    VertexCleanupTask.isRace(IllegalArgumentException("a bug")) shouldBe false
    VertexCleanupTask.isRace(java.util.NoSuchElementException("no database")) shouldBe false

  test("the provider yields the index tree root manager and the index build task, under their own type UUIDs"):
    val factories = new AmoebaGraphTypes().factories
    factories should contain(IndexTreeRootManager)
    factories should contain(IndexBuildTask)
    IndexTreeRootManager.typeUUID shouldBe UUID.fromString("5b0f6f9e-3c0a-4f3e-9d6e-2a7c1e4b8d10")
    IndexBuildTask.typeUUID shouldBe UUID.fromString("9a4d2c71-6e8b-4b52-a1f3-0c5e7d9b2f64")
