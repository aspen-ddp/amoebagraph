package io.github.aspen_ddp.amoebagraph.error

/** Every attempt to commit a transaction collided with other transactions */
class TooManyCollisions(val attempts: Int)
  extends Exception(s"The transaction collided with others on all of its $attempts attempts")
