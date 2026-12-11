package io.github.aspen_ddp.amoebagraph.impl.index

import io.github.aspen_ddp.amoebagraph.{GraphDatabase, IndexState, IndexedElement, PropertyIndex}
import io.github.aspen_ddp.amoebagraph.error.{CommitOutcomeUnknown, IndexAlreadyExists, IndexCatalogFull, IndexNotFound, LabelTooLarge, PropertyKeyTooLarge}
import io.github.aspen_ddp.amoebagraph.impl.commit.CommitLoop
import io.github.aspen_ddp.aspen.client.{InvalidObject, StopRetrying, Transaction, TransactionAborted, TransactionOutcomeUnknown}
import io.github.aspen_ddp.aspen.client.tkvl.{NodeAllocator, TreeKind}

import java.nio.charset.StandardCharsets.UTF_8
import java.util.UUID
import scala.concurrent.{ExecutionContext, Future}

/** Declaring, listing and dropping a database's property indexes */
object IndexAdmin:

  /** The most times an aborted declaration is tried again */
  private val MaxRetries = 5

  /** Declares an index on property `key` of label `label`'s vertices or edges (`element`), and enrols its build
    * (`IndexBuildTask`), in one transaction whose catalog write is its pin. Fails `IndexAlreadyExists` if the label has
    * an index on the key, and `IndexCatalogFull` if the label would have more than `IndexCatalog.MaxIndexesPerLabel`
    * indexes or the catalog more bytes than the index allocator's KeyValue objects hold (`catalogLimit`). An
    * aborted transaction is tried again, reading afresh, up to `MaxRetries` times; one of unknown outcome fails
    * `CommitOutcomeUnknown`
    */
  def declare(db: GraphDatabase, label: String, key: String, unique: Boolean,
              element: IndexedElement): Future[Unit] =
    given ExecutionContext = db.client.clientContext
    val limit = db.config.propertyKeyLimit
    val labelSize = label.getBytes(UTF_8).length
    val keySize = key.getBytes(UTF_8).length
    if labelSize > limit then
      Future.failed(LabelTooLarge(label, labelSize, limit))
    else if keySize > limit then
      Future.failed(PropertyKeyTooLarge(key, keySize, limit))
    else
      // Chosen once: the task id of every attempt
      val uuid = UUID.randomUUID()
      retrying(1)(() => attempt(db, label, key, unique, element, uuid)).recoverWith:
        case e: TransactionOutcomeUnknown =>
          Future.failed(CommitOutcomeUnknown(s"declaring an index on '$key' of label '$label' ($e)"))

  private def attempt(db: GraphDatabase, label: String, key: String, unique: Boolean, element: IndexedElement,
                      uuid: UUID)(using ExecutionContext): Future[Unit] =
    val client = db.client
    IndexCatalog.readWithOthers(client, db.indexCatalog, element, label).flatMap: (read, others) =>
      if read.find(key).isDefined then
        Future.failed(IndexAlreadyExists(label, key))
      else if read.definitions.size >= IndexCatalog.MaxIndexesPerLabel then
        Future.failed(IndexCatalogFull(read.definitions.size + 1, IndexCatalog.MaxIndexesPerLabel, Some(label)))
      else
        client.transact: tx =>
          given Transaction = tx
          for
            host <- IndexTrees.newHost(client, db.indexAllocator, db.limits.indexNodeSize)
            definitions = read.definitions :+ IndexDefinition(key, unique, uuid, host, IndexState.Building)
            size = others + IndexCatalog.labelSize(element, label, definitions)
            _ <- catalogLimit(db) match
              case Some(max) if size > max => Future.failed(IndexCatalogFull(size, max))
              case _ => Future.unit
            // The pin
            _ = IndexCatalog.stageWrite(db.indexCatalog, read, definitions)
            // Aspen wraps its refusal (a client without the task's type, say) for its own retry loops
            _ <- client.prepareSystemDurableTask(IndexBuildTask.typeUUID,
              IndexBuildTask.initialState(db.uuid, label, key, uuid, element), pinned = false,
              taskId = Some(IndexBuildTask.taskId(uuid))).recoverWith:
                case StopRetrying(reason) => Future.failed(reason)
          yield ()

  /** Drops the index on property `key` of label `label` of `element`s: removes its definition and enrols the task that
    * deletes its tree (`IndexDropTask`), in one transaction whose catalog write is its pin. A build still running ends
    * when it finds the definition gone. Fails `IndexNotFound` if the label has no index on the key. An aborted
    * transaction is tried again, reading afresh, up to `MaxRetries` times; one of unknown outcome fails
    * `CommitOutcomeUnknown`
    */
  def drop(db: GraphDatabase, label: String, key: String, element: IndexedElement): Future[Unit] =
    given ExecutionContext = db.client.clientContext
    retrying(1)(() => dropAttempt(db, label, key, element)).recoverWith:
      case e: TransactionOutcomeUnknown =>
        Future.failed(CommitOutcomeUnknown(s"dropping the index on '$key' of label '$label' ($e)"))

  private def dropAttempt(db: GraphDatabase, label: String, key: String, element: IndexedElement)
                         (using ExecutionContext): Future[Unit] =
    val client = db.client
    IndexCatalog.read(client, db.indexCatalog, element, label).flatMap: read =>
      read.find(key) match
        case None => Future.failed(IndexNotFound(label, key, element))
        case Some(dropped) =>
          client.transact: tx =>
            given Transaction = tx
            // The pin
            IndexCatalog.stageWrite(db.indexCatalog, read, read.definitions.filterNot(_.propertyKey == key))
            // Aspen wraps its refusal (a client without the task's type, say) for its own retry loops
            for
              _ <- client.prepareSystemDurableTask(IndexDropTask.typeUUID,
                IndexDropTask.initialState(db.uuid, dropped.host, element), pinned = false,
                taskId = Some(IndexDropTask.taskId(dropped.uuid))).recoverWith:
                  case StopRetrying(reason) => Future.failed(reason)
            yield ()

  /** The most bytes the catalog object may hold: the index allocator's KeyValue node limit, as `Limits` takes it
    * (`NodeAllocator.nodeSizeLimit`, which falls back to the allocator's `maxObjectSize`); None for no limit
    */
  private def catalogLimit(db: GraphDatabase): Option[Int] =
    NodeAllocator.nodeSizeLimit(db.indexAllocator, TreeKind.KeyValueObjects)

  /** Runs `attempt`, again after a backoff when it aborts, up to `MaxRetries` times more. Each attempt reads afresh */
  private def retrying(n: Int)(attempt: () => Future[Unit])(using ExecutionContext): Future[Unit] =
    Future.delegate(attempt()).recoverWith:
      case _: TransactionAborted if n <= MaxRetries =>
        CommitLoop.delay(CommitLoop.defaultBackoff(n)).flatMap(_ => retrying(n + 1)(attempt))

  /** Every index of the database, vertex indexes then edge indexes, each sorted by label and key, each Building one
    * with its build's progress
    */
  def list(db: GraphDatabase): Future[Vector[PropertyIndex]] =
    given ExecutionContext = db.client.clientContext
    IndexCatalog.readAll(db.client, db.indexCatalog).flatMap: labels =>
      Future.sequence(labels.flatMap: li =>
        li.definitions.map: d =>
          def listed(indexed: Option[Long]) = PropertyIndex(li.element, li.label, d.propertyKey, d.unique, d.state, indexed)
          d.state match
            case IndexState.Building =>
              IndexTrees.readProgress(db.client, d.host).map(p => listed(Some(p.progress.indexed)))
                // A host deleted under the read: the index was dropped since
                .recover { case e: InvalidObject if e.provesDeletion => listed(None) }
            case _ => Future.successful(listed(None)))
      .map(_.sortBy(i => (i.element.ordinal, i.label, i.key)))
