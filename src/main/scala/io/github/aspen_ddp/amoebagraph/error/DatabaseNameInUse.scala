package io.github.aspen_ddp.amoebagraph.error

/** A database is already registered under the name */
class DatabaseNameInUse(val name: String) extends Exception(s"A database named '$name' already exists")
