package io.github.aspen_ddp.amoebagraph.error

/** A label is longer than the database's limit for labels, its property key limit */
class LabelTooLarge(val label: String, val size: Int, val limit: Int)
  extends Exception(s"Label of $size bytes exceeds the limit of $limit bytes: ${label.take(32)}")
