package io.github.aspen_ddp.amoebagraph.error

/** A vertex's value for a uniquely indexed property is already held by another vertex of the label */
class UniqueValueInUse(val label: String, val key: String)
  extends Exception(s"The value for unique property '$key' of label '$label' is in use")
