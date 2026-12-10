package io.github.aspen_ddp.amoebagraph.error

/** The transaction removes a vertex too large to remove in one transaction, which must be removed durably, but the
  * register of durable removals in progress is full. Nothing was committed. The removals running free their entries
  * as they finish, so the transaction may commit later; `GraphDatabase.withRetries` does not rerun it
  *
  * @param limit the register's capacity, in bytes
  */
class TooManyRemovalsInProgress(val limit: Int)
  extends Exception(s"Too many durable vertex removals are in progress: their register's $limit bytes are full")
