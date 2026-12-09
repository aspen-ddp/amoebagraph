package io.github.aspen_ddp.amoebagraph.error

import io.github.aspen_ddp.amoebagraph.GraphId

/** There is no vertex with the id */
class VertexNotFound(val id: GraphId) extends Exception(s"No vertex has the id of ${id.size} bytes")
