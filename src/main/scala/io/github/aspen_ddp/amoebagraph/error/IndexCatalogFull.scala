package io.github.aspen_ddp.amoebagraph.error

/** The declaration would make the encoded index catalog `size` bytes, over its `limit`; or, with `label`, would give
  * the label `size` indexes, over the `limit` of indexes a label may have
  */
class IndexCatalogFull(val size: Int, val limit: Int, val label: Option[String] = None)
  extends Exception(label match
    case None => s"The index catalog would be $size bytes, over its limit of $limit bytes"
    case Some(l) => s"Label '$l' would have $size indexes, over its limit of $limit")
