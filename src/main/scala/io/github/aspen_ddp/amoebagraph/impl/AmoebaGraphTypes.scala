package io.github.aspen_ddp.amoebagraph.impl

import io.github.aspen_ddp.amoebagraph.impl.index.{IndexBuildTask, IndexDropTask, IndexTreeRootManager}
import io.github.aspen_ddp.amoebagraph.impl.removal.VertexCleanupTask
import io.github.aspen_ddp.aspen.client.{AspenTypeProvider, RegisteredTypeFactory}

/** AmoebaGraph's types that Aspen decodes by type UUID: the root managers that property tree, label tree and
  * property index tree finalization actions carry, the durable task that cleans up after a vertex removed durably
  * (`VertexCleanupTask`), the durable task that builds a declared property index (`IndexBuildTask`), and the one
  * that deletes a dropped index's tree (`IndexDropTask`). Aspen hosts run those actions and tasks, so a host
  * started with `aspen host <dir> --load-jars=<version>` finds this provider through Java's ServiceLoader
  * (`META-INF/services/io.github.aspen_ddp.aspen.client.AspenTypeProvider`); clients
  * register the same list (`GraphDatabase.typeFactories`). A type's UUID never changes once used
  */
class AmoebaGraphTypes extends AspenTypeProvider:
  def factories: List[RegisteredTypeFactory] = List(
    PropertyTreeRootManager,
    LabelTreeRootManager,
    VertexCleanupTask,
    IndexTreeRootManager,
    IndexBuildTask,
    IndexDropTask
  )
