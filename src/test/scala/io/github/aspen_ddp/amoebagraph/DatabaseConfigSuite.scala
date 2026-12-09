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
    l.indexNodeSize shouldBe 64 * 1024

  test("allocator maxObjectSize below 10 MiB takes precedence"):
    Limits.from(cfg, Some(4 * 1024 * 1024), None).toOption.get.objectLimit shouldBe 4 * 1024 * 1024

  test("index node size is capped by the index allocator's KV node limit"):
    Limits.from(cfg, None, Some(32 * 1024)).toOption.get.indexNodeSize shouldBe 32 * 1024

  test("absolute value limit is capped at the object limit"):
    Limits.from(cfg, Some(1024 * 1024), None).toOption.get.config.absoluteValueLimit shouldBe 1024 * 1024

  test("refusals"):
    Limits.from(cfg, Some(64 * 1024), None).isLeft shouldBe true
    Limits.from(cfg.copy(embeddedValueLimit = 0), None, None).isLeft shouldBe true
    Limits.from(cfg.copy(propertyTreeNodeSize = 20 * 1024 * 1024), None, None).isLeft shouldBe true

  test("config round-trips through protobuf"):
    DatabaseConfig.decode(cfg.encode()) shouldBe cfg
