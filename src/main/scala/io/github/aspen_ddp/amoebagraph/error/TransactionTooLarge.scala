package io.github.aspen_ddp.amoebagraph.error

/** The transaction would stage more than the database's byte budget (`DatabaseConfig.maxTransactionBytes`) in one
  * Aspen transaction
  *
  * @param bytes the estimated bytes staged
  * @param limit the budget
  */
class TransactionTooLarge(val bytes: Long, val limit: Long)
  extends Exception(s"The transaction would stage an estimated $bytes bytes, over the limit of $limit")
