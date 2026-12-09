package io.github.aspen_ddp.amoebagraph.error

/** A property value is longer than the database's absolute value limit */
class PropertyValueTooLarge(val key: String, val size: Int, val limit: Int)
  extends Exception(s"Property value of $size bytes for key ${key.take(32)} exceeds the limit of $limit bytes")
