package io.github.aspen_ddp.amoebagraph.impl.users

import io.github.aspen_ddp.amoebagraph.{GraphDatabase, UserSnapshot}
import io.github.aspen_ddp.amoebagraph.impl.{DatabaseRoot, Indexes}
import io.github.aspen_ddp.amoebagraph.impl.commit.CommitLoop
import io.github.aspen_ddp.aspen.client.{Transaction, TransactionAborted}
import io.github.aspen_ddp.aspen.client.tkvl.{InitialNodeAlreadyExists, KVObjectRootManager, PutRequirement, TieredKeyValueList}
import io.github.aspen_ddp.aspen.common.objects.{Insert, KeyValueObjectPointer, Value}
import io.github.aspen_ddp.aspen.common.transaction.KeyValueUpdate
import scribe.Logging

import java.nio.charset.StandardCharsets.UTF_8
import java.util.concurrent.Executors
import scala.concurrent.{ExecutionContext, Future}
import scala.util.{Failure, Success, Try}

/** A database's users: a KeyValue TKVL of user name to encoded `Credential`, rooted in a host object whose pointer is
  * the root's `users` key. The key appears with the first user added, so every operation reads the root afresh.
  * Password hashing runs on a pool of its own, never on the client's context
  */
final class UserStore(db: GraphDatabase) extends Logging:

  private val client = db.client

  private given ExecutionContext = client.clientContext

  def put(name: String, password: String): Future[Unit] =
    val checked = for
      key <- Credential.nameKey(name, db.config.propertyKeyLimit)
      _ <- Credential.checkPassword(password)
    yield key
    checked match
      case Left(err) => Future.failed(err)
      case Right(key) =>
        Future(Credential.create(password))(using UserStore.hashing).flatMap: credential =>
          val value = Value(credential.encode())
          UserStore.retrying(1): () =>
            client.read(db.rootPointer).flatMap: kvos =>
              DatabaseRoot.decode(kvos).users match
                case None =>
                  // The first add: the host, holding the entry, and the root's key commit together. The root is
                  // updated at its revision as read (the pin), so of two first adds one aborts, and its retry inserts
                  client.transact: t =>
                    given Transaction = t
                    Indexes.newHost(client, db.indexAllocator, db.limits.indexNodeSize, Map(key -> value)).map: host =>
                      t.update(db.rootPointer, Some(kvos.revision), None, Nil,
                        Insert(DatabaseRoot.UsersKey, host.toArray) :: Nil)
                case Some(host) =>
                  tree(host).flatMap: tree =>
                    client.transact: t =>
                      given Transaction = t
                      tree.prepareSetPinned(key, value, PutRequirement.Checked)

  def remove(name: String): Future[Boolean] =
    Credential.nameKey(name, db.config.propertyKeyLimit) match
      case Left(_) => Future.successful(false)
      case Right(key) =>
        UserStore.retrying(1): () =>
          usersTree().flatMap:
            case None => Future.successful(false)
            case Some(tree) =>
              tree.get(key).flatMap:
                case None => Future.successful(false)
                case Some(held) =>
                  val tx = client.newTransaction()
                  given Transaction = tx
                  // The key's revision as read is the pin
                  Future.delegate(tree.deleteIfPresent(key, None, KeyValueUpdate.KeyRevision(key, held.revision) :: Nil))
                    .transformWith:
                      case Success(true) => tx.commit().map(_ => true)
                      case Success(false) =>
                        // Removed since it was read: nothing was staged
                        tx.abort(IllegalStateException(s"user $name was removed concurrently"))
                        Future.successful(false)
                      case Failure(err) =>
                        tx.abort(err)
                        Future.failed(err)

  def list(): Future[List[String]] =
    entries().map(_.map(_._1).sorted)

  def snapshot(): Future[UserSnapshot] =
    entries().map: all =>
      val credentials = all.flatMap: (name, bytes) =>
        Try(Credential.decode(bytes)) match
          case Success(c) => Some(name -> c)
          case Failure(err) =>
            logger.warn(s"Database ${db.uuid}: the credential of user $name cannot be decoded: $err")
            None
      new UserSnapshot(credentials.toMap)

  /** An absent or refused name is checked against a dummy credential (`Credential.verifyAbsent`), taking a real check's
    * time; only a refused password is answered without hashing
    */
  def check(name: String, password: String): Future[Boolean] =
    def absent = Future(Credential.verifyAbsent(password))(using UserStore.hashing)
    if Credential.checkPassword(password).isLeft then
      Future.successful(false)
    else
      Credential.nameKey(name, db.config.propertyKeyLimit) match
        case Left(_) => absent
        case Right(key) =>
          usersTree().flatMap:
            case None => Future.successful(None)
            case Some(tree) => tree.get(key)
          .flatMap:
            case None => absent
            case Some(held) =>
              Future(Try(Credential.decode(held.value.bytes).verify(password)).getOrElse(false))(using UserStore.hashing)

  /** Every entry, as (name, encoded credential), in key order */
  private def entries(): Future[List[(String, Array[Byte])]] =
    usersTree().flatMap:
      case None => Future.successful(Nil)
      case Some(tree) =>
        tree.foldLeft(Vector.empty[(String, Array[Byte])]): (acc, contents) =>
          acc ++ contents.map((k, vs) => new String(k.bytes, UTF_8) -> vs.value.bytes)
        .map(_.toList)

  private def usersTree(): Future[Option[TieredKeyValueList]] =
    client.read(db.rootPointer).flatMap: kvos =>
      DatabaseRoot.decode(kvos).users match
        case None => Future.successful(None)
        case Some(host) => tree(host).map(Some(_))

  private def tree(host: KeyValueObjectPointer): Future[TieredKeyValueList] =
    new KVObjectRootManager(client, Indexes.RootKey, host).getTree()

object UserStore:
  /** The most times an aborted write is tried again */
  private val MaxRetries = 5

  /** Where passwords are hashed: each hash takes about 0.1 s of CPU, too long for the client's context */
  private val hashing: ExecutionContext =
    ExecutionContext.fromExecutorService(Executors.newFixedThreadPool(Runtime.getRuntime.availableProcessors, r =>
      val thread = new Thread(r, "amoebagraph-password-hash")
      thread.setDaemon(true)
      thread))

  /** Runs `attempt`, again after a backoff when it aborts, up to `MaxRetries` times more. Each attempt reads afresh */
  private def retrying[T](n: Int)(attempt: () => Future[T])(using ExecutionContext): Future[T] =
    Future.delegate(attempt()).recoverWith:
      case _: (TransactionAborted | InitialNodeAlreadyExists) if n <= MaxRetries =>
        CommitLoop.delay(CommitLoop.defaultBackoff(n)).flatMap(_ => retrying(n + 1)(attempt))
