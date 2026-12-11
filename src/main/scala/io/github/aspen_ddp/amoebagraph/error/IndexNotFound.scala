package io.github.aspen_ddp.amoebagraph.error

/** The label has no index on the property */
class IndexNotFound(val label: String, val key: String)
  extends Exception(s"No index on property '$key' of label '$label'")
