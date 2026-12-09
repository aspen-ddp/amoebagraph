package io.github.aspen_ddp.amoebagraph.error

/** The database configuration cannot be used with the allocators it names */
class InvalidConfig(message: String) extends Exception(message)
