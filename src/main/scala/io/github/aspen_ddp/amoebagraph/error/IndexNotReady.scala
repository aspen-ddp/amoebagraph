package io.github.aspen_ddp.amoebagraph.error

import io.github.aspen_ddp.amoebagraph.IndexState

/** The index exists but is not Ready, so it cannot answer lookups */
class IndexNotReady(val label: String, val key: String, val state: IndexState)
  extends Exception(s"The index on property '$key' of label '$label' is not ready: $state")
