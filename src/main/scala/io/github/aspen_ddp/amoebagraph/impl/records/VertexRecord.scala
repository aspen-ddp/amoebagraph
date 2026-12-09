package io.github.aspen_ddp.amoebagraph.impl.records

import io.github.aspen_ddp.amoebagraph.GraphId

import java.util.UUID

final case class VertexRecord(id: GraphId, label: String, properties: PropertySet, edges: EdgeSet, token: UUID)
