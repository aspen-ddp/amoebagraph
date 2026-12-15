package io.github.aspen_ddp.amoebagraph

import com.google.protobuf.ByteString
import io.github.aspen_ddp.amoebagraph.codec.DatabaseConfig as PbDatabaseConfig
import io.github.aspen_ddp.aspen.client.ObjectAllocatorId
import io.github.aspen_ddp.aspen.common.SizeLimits

/** The settings a database is created with. Sizes are in bytes. */
final case class DatabaseConfig(
    indexAllocator: ObjectAllocatorId,
    nodeAllocator: ObjectAllocatorId,
    vertexEmbeddedPropertiesLimit: Int = 128 * 1024,
    edgeEmbeddedPropertiesLimit: Int = 32 * 1024,
    propertyTreeNodeSize: Int = 256 * 1024,
    indexTreeNodeSize: Int = 256 * 1024,
    propertyKeyLimit: Int = 16 * 1024,
    embeddedValueLimit: Int = 64 * 1024,
    absoluteValueLimit: Int = SizeLimits.MaxObjectBytes,
    maxTransactionBytes: Int = DatabaseConfig.DefaultMaxTransactionBytes,
    indexedValueLimit: Int = DatabaseConfig.DefaultIndexedValueLimit):

  def encode(): Array[Byte] =
    PbDatabaseConfig(
      indexAllocator = ByteString.copyFrom(indexAllocator.toArray),
      nodeAllocator = ByteString.copyFrom(nodeAllocator.toArray),
      vertexEmbeddedPropertiesLimit = vertexEmbeddedPropertiesLimit,
      edgeEmbeddedPropertiesLimit = edgeEmbeddedPropertiesLimit,
      propertyTreeNodeSize = propertyTreeNodeSize,
      indexTreeNodeSize = indexTreeNodeSize,
      propertyKeyLimit = propertyKeyLimit,
      embeddedValueLimit = embeddedValueLimit,
      absoluteValueLimit = absoluteValueLimit,
      maxTransactionBytes = maxTransactionBytes,
      indexedValueLimit = indexedValueLimit
    ).toByteArray

object DatabaseConfig:
  val DefaultMaxTransactionBytes: Int = 24 * 1024 * 1024

  /** The largest raw value a property index accepts */
  val DefaultIndexedValueLimit: Int = 256

  def decode(a: Array[Byte]): DatabaseConfig =
    val pb = PbDatabaseConfig.parseFrom(a)
    DatabaseConfig(
      ObjectAllocatorId(pb.indexAllocator.toByteArray),
      ObjectAllocatorId(pb.nodeAllocator.toByteArray),
      pb.vertexEmbeddedPropertiesLimit,
      pb.edgeEmbeddedPropertiesLimit,
      pb.propertyTreeNodeSize,
      pb.indexTreeNodeSize,
      pb.propertyKeyLimit,
      pb.embeddedValueLimit,
      pb.absoluteValueLimit,
      // A config stored before the setting existed has 0
      if pb.maxTransactionBytes == 0 then DefaultMaxTransactionBytes else pb.maxTransactionBytes,
      // As above
      if pb.indexedValueLimit == 0 then DefaultIndexedValueLimit else pb.indexedValueLimit
    )
