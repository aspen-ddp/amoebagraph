package io.github.aspen_ddp.amoebagraph.impl

import io.github.aspen_ddp.aspen.client.RegisteredTypeFactory

/** AmoebaGraph's types that Aspen decodes by type UUID, such as the root managers its finalization actions carry.
  * Every AspenClient that opens a database must register them (its `userTypeFactories`)
  */
object StaticTypeRegistry:

  val factories: List[RegisteredTypeFactory] = List(
    PropertyTreeRootManager
  )
