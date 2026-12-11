package io.github.aspen_ddp.amoebagraph.error

/** A value of an indexed property is longer than the database's limit for indexed values, its `indexedValueLimit` */
class IndexedValueTooLarge(val label: String, val key: String, val size: Int, val limit: Int)
  extends Exception(s"Value of $size bytes for indexed property '$key' of label '$label' exceeds the limit of " +
    s"$limit bytes")
