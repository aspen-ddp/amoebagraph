package io.github.aspen_ddp.amoebagraph.error

/** The label already has an index on the property */
class IndexAlreadyExists(val label: String, val key: String)
  extends Exception(s"An index on property '$key' of label '$label' already exists")
