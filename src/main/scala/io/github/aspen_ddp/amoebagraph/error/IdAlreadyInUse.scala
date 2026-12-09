package io.github.aspen_ddp.amoebagraph.error

import io.github.aspen_ddp.amoebagraph.GraphId

/** A vertex or edge being added has the id of one that exists */
class IdAlreadyInUse(val id: GraphId) extends Exception(s"Id of ${id.size} bytes is already in use")
