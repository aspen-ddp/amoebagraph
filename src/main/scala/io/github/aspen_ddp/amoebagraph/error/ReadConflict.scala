package io.github.aspen_ddp.amoebagraph.error

/** Something the transaction read through its own reads changed, or was removed, before it committed. Nothing was
  * committed: run the transaction's logic again, in a new transaction (`GraphDatabase.withRetries` does)
  */
class ReadConflict extends Exception("What the transaction read changed before it committed")
