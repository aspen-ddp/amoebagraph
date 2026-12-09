package io.github.aspen_ddp.amoebagraph.error

/** An id is longer than the database's limit for ids, its property key limit */
class IdTooLarge(val size: Int, val limit: Int)
  extends Exception(s"Id of $size bytes exceeds the limit of $limit bytes")
