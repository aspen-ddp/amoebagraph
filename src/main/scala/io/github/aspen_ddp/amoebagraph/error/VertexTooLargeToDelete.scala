package io.github.aspen_ddp.amoebagraph.error

import io.github.aspen_ddp.amoebagraph.GraphId

/** Removing the vertex would touch more objects than one transaction may (`CommitAttempt.MaxObjectsPerRemoval`) */
class VertexTooLargeToDelete(val id: GraphId, val limit: Int)
  extends Exception(s"Removing the vertex with the id of ${id.size} bytes would touch more than $limit objects")
