package io.github.aspen_ddp.amoebagraph.impl.records

import com.google.protobuf.ByteString
import io.github.aspen_ddp.aspen.common.objects.DataObjectPointer

/** A property value: held in the record itself, or in a separate object */
enum StoredValue:
  case Inline(bytes: ByteString)
  case Large(pointer: DataObjectPointer, size: Int)
