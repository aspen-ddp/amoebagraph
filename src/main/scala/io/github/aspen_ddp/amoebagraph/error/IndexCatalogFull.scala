package io.github.aspen_ddp.amoebagraph.error

/** The declaration would make the encoded index catalog `size` bytes, over its `limit` */
class IndexCatalogFull(val size: Int, val limit: Int)
  extends Exception(s"The index catalog would be $size bytes, over its limit of $limit bytes")
