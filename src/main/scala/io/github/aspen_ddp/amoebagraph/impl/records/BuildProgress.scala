package io.github.aspen_ddp.amoebagraph.impl.records

import com.google.protobuf.ByteString
import io.github.aspen_ddp.aspen.common.objects.KeyValueObjectPointer

/** An index build's progress, kept in the index's host
  *
  * @param started whether the build has begun, so its label tree and position were taken
  * @param labelHost the host of the label's vertex tree when the build began; None when the label had none
  * @param lastKey the last vertex id key the build processed; None before the first
  * @param indexed vertices indexed so far
  */
final case class BuildProgress(started: Boolean, labelHost: Option[KeyValueObjectPointer],
                               lastKey: Option[ByteString], indexed: Long)
