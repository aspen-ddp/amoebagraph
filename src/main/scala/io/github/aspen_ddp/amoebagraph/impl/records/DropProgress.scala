package io.github.aspen_ddp.amoebagraph.impl.records

import io.github.aspen_ddp.aspen.common.objects.ObjectPointer

/** Where the deletion of a dropped index's tree stands, kept in the index's host
  *
  * @param tier the tier of the next node to delete
  * @param next the next node to delete: each tier is deleted along its right links, tier 0 first
  * @param leftmost the leftmost node of every tier, lowest first, as found before the first deletion
  */
final case class DropProgress(tier: Int, next: ObjectPointer, leftmost: Vector[ObjectPointer])
