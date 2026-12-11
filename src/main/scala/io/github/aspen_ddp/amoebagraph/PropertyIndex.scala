package io.github.aspen_ddp.amoebagraph

/** A property index of a label's vertices
  *
  * @param indexed vertices indexed so far by the build; None unless Building
  */
final case class PropertyIndex(label: String, key: String, unique: Boolean, state: IndexState, indexed: Option[Long])
