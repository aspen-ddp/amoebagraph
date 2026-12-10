package io.github.aspen_ddp.amoebagraph.error

/** Something the transaction read through its own reads changed, or was removed, before it committed. Nothing was
  * committed: run the transaction's logic again, in a new transaction (`GraphDatabase.withRetries` does). Never
  * raised once an attempt's outcome was unknown: the transaction may then have committed, and the commit fails
  * `CommitOutcomeUnknown` instead
  */
class ReadConflict extends Exception("What the transaction read changed before it committed")
