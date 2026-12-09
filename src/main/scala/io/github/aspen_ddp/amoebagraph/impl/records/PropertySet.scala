package io.github.aspen_ddp.amoebagraph.impl.records

import io.github.aspen_ddp.aspen.common.objects.KeyValueObjectPointer

/** A property set: embedded in its owner, or a tree in a key-value object */
enum PropertySet:
  case Embedded(entries: Map[String, StoredValue])
  case Tree(host: KeyValueObjectPointer)
