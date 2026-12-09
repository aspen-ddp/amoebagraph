package io.github.aspen_ddp.amoebagraph.error

/** A property key is longer than the database's key limit */
class PropertyKeyTooLarge(val key: String, val size: Int, val limit: Int)
  extends Exception(s"Property key of $size bytes exceeds the limit of $limit bytes: ${key.take(32)}")
