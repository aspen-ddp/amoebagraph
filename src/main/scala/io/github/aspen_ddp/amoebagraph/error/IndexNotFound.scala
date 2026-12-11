package io.github.aspen_ddp.amoebagraph.error

import io.github.aspen_ddp.amoebagraph.IndexedElement

/** The label of `element`s has no index on the property */
class IndexNotFound(val label: String, val key: String, val element: IndexedElement = IndexedElement.Vertex)
  extends Exception(s"No ${element.toString.toLowerCase} index on property '$key' of label '$label'")
