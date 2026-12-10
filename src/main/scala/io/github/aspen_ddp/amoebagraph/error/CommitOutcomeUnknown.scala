package io.github.aspen_ddp.amoebagraph.error

/** The commit may or may not have committed, and cannot find out which. An attempt's outcome was unknown (Aspen's
  * `TransactionOutcomeUnknown`), and no later attempt could settle it: one found what the transaction read changed, or
  * found the stored state at odds with the transaction's operations (a vertex or edge missing, an id in use), without
  * proof that the change was its own commit; or the attempts ran out. Running the transaction's logic again could apply
  * its work twice, so `GraphDatabase.withRetries` does not; the caller has to check what is stored
  */
class CommitOutcomeUnknown(reason: String = "what it read changed after an attempt of unknown outcome")
  extends Exception(s"The transaction may have committed: $reason")
