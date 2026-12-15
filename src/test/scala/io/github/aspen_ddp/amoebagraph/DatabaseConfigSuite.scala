package io.github.aspen_ddp.amoebagraph

import io.github.aspen_ddp.amoebagraph.codec
import io.github.aspen_ddp.amoebagraph.error.InvalidConfig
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
    l.objectLimit shouldBe 8 * 1024 * 1024
    l.indexNodeSize shouldBe 256 * 1024

  test("allocator maxObjectSize below 8 MiB takes precedence"):
    Limits.from(cfg, Some(4 * 1024 * 1024), None).toOption.get.objectLimit shouldBe 4 * 1024 * 1024

  test("index node size is capped by the index allocator's KV node limit"):
    Limits.from(cfg, None, Some(240 * 1024)).toOption.get.indexNodeSize shouldBe 240 * 1024

  test("absolute value limit is capped at the object limit"):
    Limits.from(cfg, Some(1024 * 1024), None).toOption.get.config.absoluteValueLimit shouldBe 1024 * 1024

  test("refusals"):
    Limits.from(cfg, Some(64 * 1024), None).isLeft shouldBe true
    Limits.from(cfg.copy(embeddedValueLimit = 0), None, None).isLeft shouldBe true
    Limits.from(cfg.copy(propertyTreeNodeSize = 20 * 1024 * 1024), None, None).isLeft shouldBe true

  test("an index or label tree node below the floor for the key limit is refused, one at it accepted"):
    // The default 16 KiB keys do not fit 64 KiB index nodes: a fourth key would fail its node's split
    Limits.from(cfg.copy(indexTreeNodeSize = 64 * 1024), None, None).left.toOption.get.getMessage should include(
      "propertyKeyLimit")
    // The index allocator's limit lowers the node size the floor applies to
    Limits.from(cfg, None, Some(64 * 1024)).isLeft shouldBe true
    val floor = Limits.requiredIndexNodeFloor(256, 1024)
    floor should be > 4 * 1024
    Limits.from(cfg.copy(propertyKeyLimit = 1024, indexTreeNodeSize = floor), None, None).isRight shouldBe true
    Limits.from(cfg.copy(propertyKeyLimit = 1024, indexTreeNodeSize = floor - 1), None, None).isLeft shouldBe true

  test("a property tree node below the floor for the key and embedded value limits is refused, one at it accepted"):
    val floor = Limits.propertyNodeFloor(1024, 16 * 1024)
    floor should be > 2 * (1024 + 16 * 1024)
    val tree = cfg.copy(propertyKeyLimit = 1024, embeddedValueLimit = 16 * 1024)
    Limits.from(tree.copy(propertyTreeNodeSize = floor), None, None).isRight shouldBe true
    Limits.from(tree.copy(propertyTreeNodeSize = floor - 1), None, None).left.toOption.get.getMessage should include(
      "propertyTreeNodeSize")

  test("indexedValueLimit defaults to 256 and round-trips through the encoding"):
    cfg.indexedValueLimit shouldBe 256
    DatabaseConfig.decode(cfg.copy(indexedValueLimit = 99).encode()).indexedValueLimit shouldBe 99
    // A config stored before the setting existed has 0
    DatabaseConfig.decode(codec.DatabaseConfig.parseFrom(cfg.encode()).copy(indexedValueLimit = 0).toByteArray)
      .indexedValueLimit shouldBe 256

  test("indexedValueLimit over embeddedValueLimit is refused"):
    val small = cfg.copy(embeddedValueLimit = 1024)
    Limits.from(small.copy(indexedValueLimit = 1024), None, None).isRight shouldBe true
    val err = Limits.from(small.copy(indexedValueLimit = 1025), None, None).left.toOption.get
    err.getMessage should include("indexedValueLimit")

  test("an index node size below the floor for the largest index key is refused, naming indexedValueLimit"):
    val keyLimit = 4 * 1024
    val tree = cfg.copy(propertyKeyLimit = keyLimit, indexedValueLimit = 1024, embeddedValueLimit = 2048)
    val floor = Limits.requiredIndexNodeFloor(1024, keyLimit)
    Limits.from(tree.copy(indexTreeNodeSize = floor), None, None).isRight shouldBe true
    // Above the floor for the ids alone, which the old check accepted
    floor should be > Limits.indexNodeFloor(keyLimit)
    Limits.from(tree.copy(indexTreeNodeSize = floor - 1), None, None).left.toOption.get.getMessage should include(
      "indexedValueLimit")

  test("config round-trips through protobuf"):
    DatabaseConfig.decode(cfg.encode()) shouldBe cfg

  test("maxTransactionBytes defaults to 24 MiB and survives encoding"):
    cfg.maxTransactionBytes shouldBe 24 * 1024 * 1024
    DatabaseConfig.decode(cfg.copy(maxTransactionBytes = 50 * 1024 * 1024).encode()).maxTransactionBytes shouldBe
      50 * 1024 * 1024

  test("a config encoded without maxTransactionBytes decodes to the default"):
    // proto3 leaves an absent field at 0
    val bytes = codec.DatabaseConfig.parseFrom(cfg.encode()).copy(maxTransactionBytes = 0).toByteArray
    DatabaseConfig.decode(bytes).maxTransactionBytes shouldBe 24 * 1024 * 1024

  test("a budget below two objects and four index nodes is refused"):
    val floor = Limits.minTransactionBytes(4 * 1024 * 1024, 256 * 1024)
    floor shouldBe 2L * 4 * 1024 * 1024 + 4L * 256 * 1024
    Limits.from(cfg.copy(maxTransactionBytes = (floor - 1).toInt), Some(4 * 1024 * 1024), None)
      .left.toOption.get.shouldBe(a[InvalidConfig])
    Limits.from(cfg.copy(maxTransactionBytes = floor.toInt), Some(4 * 1024 * 1024), None).isRight shouldBe true

  test("a budget above the per-store transaction limit less its reserve is refused"):
    val top = Limits.MaxTransactionBytesLimit
    top shouldBe 24L * 1024 * 1024
    val err = Limits.from(cfg.copy(maxTransactionBytes = (top + 1).toInt), None, None).left.toOption.get
    err shouldBe a[InvalidConfig]
    err.getMessage should include ("per-store")
    Limits.from(cfg.copy(maxTransactionBytes = top.toInt), None, None).isRight shouldBe true
    Limits.from(cfg, None, None).isRight shouldBe true

  test("an allocator object limit over 8 MiB is capped at 8 MiB"):
    Limits.from(cfg, Some(64 * 1024 * 1024), None).toOption.get.objectLimit shouldBe 8 * 1024 * 1024
