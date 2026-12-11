package io.github.aspen_ddp.amoebagraph

import com.google.protobuf.ByteString

/** One end of a range lookup of a property index: a raw property value, and whether the value itself is in the range */
final case class Bound(value: ByteString, inclusive: Boolean)
