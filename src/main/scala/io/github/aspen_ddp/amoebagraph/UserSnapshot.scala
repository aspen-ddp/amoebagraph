package io.github.aspen_ddp.amoebagraph

import io.github.aspen_ddp.amoebagraph.impl.users.Credential

import scala.util.Try

/** A database's users as read at one time (`GraphDatabase.users`): immutable, checked in memory with no I/O */
final class UserSnapshot private[amoebagraph](credentials: Map[String, Credential]):

  /** Every user's name, sorted */
  def names: List[String] = credentials.keys.toList.sorted

  def isEmpty: Boolean = credentials.isEmpty

  /** Whether `name` is a user whose password is `password`. Hashes on the calling thread, with no I/O. False for an
    * absent name, a name or password `Credential` would refuse, and a credential that cannot be checked (corrupt). An
    * absent or refused name is checked against a dummy credential (`Credential.verifyAbsent`), taking a real check's
    * time; only a refused password is answered without hashing
    */
  def check(name: String, password: String): Boolean =
    if Credential.checkPassword(password).isLeft then
      false
    else
      credentials.get(name) match
        case Some(c) if Credential.nameKey(name, Credential.MaxNameBytes).isRight =>
          Try(c.verify(password)).getOrElse(false)
        case _ => Credential.verifyAbsent(password)
