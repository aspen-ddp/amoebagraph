package io.github.aspen_ddp.amoebagraph

/** Where a property index is in its life: `Building` while its build fills it (commits maintain it, lookups refuse
  * it), `Ready` once complete, `Failed` when the build could not finish, with the reason
  */
enum IndexState:
  case Building, Ready
  case Failed(reason: String)
