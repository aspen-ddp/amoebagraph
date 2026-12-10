package io.github.aspen_ddp.amoebagraph

import io.github.aspen_ddp.amoebagraph.impl.Limits
import io.github.aspen_ddp.aspen.client.PoolObjectAllocatorId
import io.github.aspen_ddp.aspen.common.pool.PoolId
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.util.UUID

class DatabaseConfigSuite extends AnyFunSuite with Matchers:
  private val cfg = DatabaseConfig(
    PoolObjectAllocatorId(PoolId(UUID.randomUUID())),
    PoolObjectAllocatorId(PoolId(UUID.randomUUID())))

  test("defaults with unlimited allocators"):
    val l = Limits.from(cfg, None, None).toOption.get
    l.objectLimit shouldBe 10 * 1024 * 1024
    l.indexNodeSize shouldBe 128 * 1024

  test("allocator maxObjectSize below 10 MiB takes precedence"):
    Limits.from(cfg, Some(4 * 1024 * 1024), None).toOption.get.objectLimit shouldBe 4 * 1024 * 1024

  test("index node size is capped by the index allocator's KV node limit"):
    Limits.from(cfg, None, Some(96 * 1024)).toOption.get.indexNodeSize shouldBe 96 * 1024

  test("absolute value limit is capped at the object limit"):
    Limits.from(cfg, Some(1024 * 1024), None).toOption.get.config.absoluteValueLimit shouldBe 1024 * 1024

  test("refusals"):
    Limits.from(cfg, Some(64 * 1024), None).isLeft shouldBe true
    Limits.from(cfg.copy(embeddedValueLimit = 0), None, None).isLeft shouldBe true
    Limits.from(cfg.copy(propertyTreeNodeSize = 20 * 1024 * 1024), None, None).isLeft shouldBe true

  test("an index or label tree node must hold a split's left node: one entry and three keys of the key limit"):
    // The default 16 KiB keys do not fit 64 KiB index nodes: a fourth key would fail its node's split
    Limits.from(cfg.copy(indexTreeNodeSize = 64 * 1024), None, None).left.toOption.get.getMessage should include(
      "propertyKeyLimit")
    // The index allocator's limit lowers the node size the floor applies to
    Limits.from(cfg, None, Some(64 * 1024)).isLeft shouldBe true
    val floor = Limits.indexNodeFloor(1024)
    floor should be > 4 * 1024
    Limits.from(cfg.copy(propertyKeyLimit = 1024, indexTreeNodeSize = floor), None, None).isRight shouldBe true
    Limits.from(cfg.copy(propertyKeyLimit = 1024, indexTreeNodeSize = floor - 1), None, None).isLeft shouldBe true

  test("a property tree node must hold a split's node: an entry of the largest key and embedded value, two more keys"):
    val floor = Limits.propertyNodeFloor(1024, 16 * 1024)
    floor should be > 3 * 1024 + 16 * 1024
    val tree = cfg.copy(propertyKeyLimit = 1024, embeddedValueLimit = 16 * 1024)
    Limits.from(tree.copy(propertyTreeNodeSize = floor), None, None).isRight shouldBe true
    Limits.from(tree.copy(propertyTreeNodeSize = floor - 1), None, None).left.toOption.get.getMessage should include(
      "propertyTreeNodeSize")

  test("config round-trips through protobuf"):
    DatabaseConfig.decode(cfg.encode()) shouldBe cfg
