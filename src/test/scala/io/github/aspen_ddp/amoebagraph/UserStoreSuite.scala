package io.github.aspen_ddp.amoebagraph

import com.google.protobuf.ByteString
import io.github.aspen_ddp.amoebagraph.error.InvalidUser
import io.github.aspen_ddp.amoebagraph.impl.DatabaseRoot
import io.github.aspen_ddp.amoebagraph.impl.users.Credential

import scala.concurrent.{ExecutionContext, Future}

class UserStoreSuite extends GraphTestSuite:

  /** Whether the database's root holds the `users` key, read afresh */
  private def rootHasUsers(db: GraphDatabase): Future[Boolean] =
    given ExecutionContext = executionContext
    client.read(db.rootPointer).map(_.contents.contains(DatabaseRoot.UsersKey))

  atest("a new database has no users and no users key"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      names <- db.listUsers()
      snapshot <- db.users()
      hasUsers <- rootHasUsers(db)
    yield
      names should be(Nil)
      snapshot.isEmpty should be(true)
      hasUsers should be(false)

  atest("a root without users, as an older database's, decodes with users None"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      kvos <- client.read(db.rootPointer)
    yield
      val root = DatabaseRoot.decode(kvos)
      root.users should be(None)
      root.content.contains(DatabaseRoot.UsersKey) should be(false)
      root.content.keySet should be(kvos.contents.keySet)

  atest("the first add creates the users key; checks match name and password"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      _ <- db.putUser("alice", "pw1")
      _ <- waitForTransactionsToComplete()
      hasUsers <- rootHasUsers(db)
      kvos <- client.read(db.rootPointer)
      names <- db.listUsers()
      right <- db.checkUser("alice", "pw1")
      wrongPassword <- db.checkUser("alice", "x")
      absent <- db.checkUser("bob", "pw1")
    yield
      hasUsers should be(true)
      DatabaseRoot.decode(kvos).users should not be(None)
      names should be(List("alice"))
      right should be(true)
      wrongPassword should be(false)
      absent should be(false)

  atest("putUser replaces a password, as a reloaded database sees"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      _ <- db.putUser("alice", "pw1")
      _ <- waitForTransactionsToComplete()
      _ <- db.putUser("alice", "pw2")
      _ <- waitForTransactionsToComplete()
      old <- db.checkUser("alice", "pw1")
      current <- db.checkUser("alice", "pw2")
      loaded <- GraphDatabase.load(client, "g")
      snapshot <- loaded.users()
    yield
      old should be(false)
      current should be(true)
      snapshot.names should be(List("alice"))
      snapshot.check("alice", "pw1") should be(false)
      snapshot.check("alice", "pw2") should be(true)

  atest("removeUser says whether the user existed; removing the last keeps the users key"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      _ <- db.putUser("alice", "pa")
      _ <- waitForTransactionsToComplete()
      _ <- db.putUser("bob", "pb")
      _ <- waitForTransactionsToComplete()
      both <- db.users()
      removed <- db.removeUser("bob")
      _ <- waitForTransactionsToComplete()
      again <- db.removeUser("bob")
      removedAlice <- db.removeUser("alice")
      _ <- waitForTransactionsToComplete()
      hasUsers <- rootHasUsers(db)
      names <- db.listUsers()
      snapshot <- db.users()
    yield
      both.names should be(List("alice", "bob"))
      removed should be(true)
      again should be(false)
      removedAlice should be(true)
      hasUsers should be(true)
      names should be(Nil)
      snapshot.isEmpty should be(true)

  atest("two first adds racing on two loaded instances both succeed"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      other <- GraphDatabase.load(client, "g")
      _ <- Future.sequence(List(db.putUser("a", "pa"), other.putUser("b", "pb")))
      _ <- waitForTransactionsToComplete()
      names <- db.listUsers()
    yield
      names should be(List("a", "b"))

  atest("putUser refuses an empty name and an over-long password before any I/O"):
    given ExecutionContext = executionContext
    for
      db <- newDatabase()
      emptyName <- db.putUser("", "pw").failed
      longPassword <- db.putUser("alice", "x" * (Credential.MaxPasswordBytes + 1)).failed
      _ <- waitForTransactionsToComplete()
      hasUsers <- rootHasUsers(db)
    yield
      emptyName shouldBe a[InvalidUser]
      longPassword shouldBe a[InvalidUser]
      hasUsers should be(false)

  test("a snapshot's check is false for a corrupt credential, an absent name and a refused password"):
    val corrupt = Credential(Credential.Algorithm, 0, ByteString.EMPTY, ByteString.EMPTY)
    val good = Credential.create("pw", 1000)
    val snapshot = new UserSnapshot(Map("corrupt" -> corrupt, "good" -> good))
    snapshot.names should be(List("corrupt", "good"))
    snapshot.isEmpty should be(false)
    snapshot.check("corrupt", "pw") should be(false)
    snapshot.check("good", "pw") should be(true)
    snapshot.check("good", "") should be(false)
    snapshot.check("absent", "pw") should be(false)
    snapshot.check("", "pw") should be(false)
