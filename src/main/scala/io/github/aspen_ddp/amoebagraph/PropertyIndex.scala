package io.github.aspen_ddp.amoebagraph

/** A property index of a label's vertices or edges
  *
  * @param element whether the label is a vertex label or an edge label
  * @param indexed elements indexed so far by the build; None unless Building
  */
final case class PropertyIndex(element: IndexedElement, label: String, key: String, unique: Boolean, state: IndexState,
                               indexed: Option[Long])
