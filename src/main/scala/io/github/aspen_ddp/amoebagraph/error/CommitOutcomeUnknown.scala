package io.github.aspen_ddp.amoebagraph.error

/** The commit may or may not have committed, and cannot find out which. An attempt's outcome was unknown (Aspen's
  * `TransactionOutcomeUnknown`), and a later attempt found what the transaction read changed, without proof that the
  * change was its own commit. Running the transaction's logic again could apply its work twice, so
  * `GraphDatabase.withRetries` does not; the caller has to check what is stored
  */
class CommitOutcomeUnknown
  extends Exception("The transaction may have committed: what it read changed after an attempt of unknown outcome")
