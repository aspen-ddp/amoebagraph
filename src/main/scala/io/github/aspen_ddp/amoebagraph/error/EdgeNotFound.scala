package io.github.aspen_ddp.amoebagraph.error

import io.github.aspen_ddp.amoebagraph.GraphId

/** There is no edge with the id */
class EdgeNotFound(val id: GraphId) extends Exception(s"No edge has the id of ${id.size} bytes")
