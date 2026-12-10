package io.github.aspen_ddp.amoebagraph.impl

import io.github.aspen_ddp.aspen.client.RegisteredTypeFactory

/** AmoebaGraph's types that Aspen decodes by type UUID, as clients register them: the list hosts load through
  * `AmoebaGraphTypes`. Every AspenClient that opens a database must register them (its `userTypeFactories`);
  * `GraphDatabase.typeFactories` is the public name of this list
  */
object StaticTypeRegistry:

  val factories: List[RegisteredTypeFactory] = new AmoebaGraphTypes().factories
