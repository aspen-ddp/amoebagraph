package io.github.aspen_ddp.amoebagraph.error

/** No database is registered under the name */
class NoSuchDatabase(val name: String) extends Exception(s"No database named '$name'")
