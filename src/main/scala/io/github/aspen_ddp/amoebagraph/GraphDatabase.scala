package io.github.aspen_ddp.amoebagraph

import com.google.protobuf.ByteString
import io.github.aspen_ddp.amoebagraph.error.{DatabaseNameInUse, EdgeNotFound, NoSuchDatabase, ReadConflict, TooManyCollisions, VertexNotFound}
import io.github.aspen_ddp.amoebagraph.impl.{DatabaseRoot, IndexKind, IndexWalks, Indexes, Limits, ObjectReads, ReadEdge, ReadVertex, StaticTypeRegistry}
import io.github.aspen_ddp.amoebagraph.impl.commit.CommitLoop
import io.github.aspen_ddp.amoebagraph.impl.index.{IndexAdmin, IndexCatalog, IndexLookups}
import io.github.aspen_ddp.amoebagraph.impl.tombstones.{CleanupService, LabelSweep, TombstoneSweep}
import io.github.aspen_ddp.amoebagraph.impl.users.UserStore
import io.github.aspen_ddp.aspen.client.{AspenClient, ObjectAllocator, RegisteredTypeFactory, Transaction, TransactionAborted, TransactionOutcomeUnknown}
import io.github.aspen_ddp.aspen.client.tkvl.{NodeAllocator, TreeKind}
import io.github.aspen_ddp.aspen.common.objects.{KeyAlreadyExists, KeyValueObjectPointer}
import io.github.aspen_ddp.aspen.common.transaction.TransactionHorizon

import java.util.UUID
import java.util.concurrent.atomic.AtomicReference
import scala.concurrent.{ExecutionContext, Future}
import scala.concurrent.duration.*
import scala.util.{Failure, Success}

/** A graph database, registered by name in Aspen.
  *
  * Its `client` must have `GraphDatabase.typeFactories` among its registered types (the `userTypeFactories` of the
  * AspenClient it is made with): Aspen's finalization actions on property trees carry AmoebaGraph's root manager,
  * and a client that cannot decode it cannot finish them, and a commit that removes a vertex durably enrols a task of
  * AmoebaGraph's type (`GraphTransaction.removeVertex`), which fails without it. Aspen hosts run those actions and
  * tasks, and load the same types from AmoebaGraph's jar (`aspen host <dir> --load-jars=<version>`, which finds
  * `impl.AmoebaGraphTypes`).
  */
class GraphDatabase(val client: AspenClient,
                    val uuid: UUID,
                    val config: DatabaseConfig,
                    private[amoebagraph] val limits: Limits,
                    private[amoebagraph] val indexes: Indexes,
                    private[amoebagraph] val nodeAllocator: ObjectAllocator,
                    private[amoebagraph] val indexAllocator: ObjectAllocator,
                    private[amoebagraph] val removalRegister: KeyValueObjectPointer,
                    private[amoebagraph] val indexCatalog: KeyValueObjectPointer,
                    private[amoebagraph] val rootPointer: KeyValueObjectPointer) extends GraphReads:

  private given ExecutionContext = client.clientContext

  private[amoebagraph] val reads: ObjectReads = new ObjectReads(client, indexes, removalRegister)

  private[amoebagraph] val walks: IndexWalks = new IndexWalks(client, indexes, reads)

  private val userStore = new UserStore(this)

  /** The tombstone cleanup running on this instance, if any */
  private val cleanup = AtomicReference[Option[CleanupService]](None)

  /** A new transaction: buffered writes and reads that see them, committed as one Aspen transaction */
  def newTransaction(): GraphTransaction = new GraphTransaction(this)

  /** Runs `fn` on a new transaction and commits it. When `fn` or the commit fails `ReadConflict` (what `fn` read
    * changed before the commit), runs `fn` again on another new transaction, after a randomized backoff, up to
    * `maxAttempts` runs in all; then fails `TooManyCollisions`. Each commit retries its own collisions as `commit`
    * does. Any other failure fails at once, `CommitOutcomeUnknown` included: the transaction may have committed, and
    * running `fn` again could apply its work twice. `fn` must do its work through the transaction alone: it may run
    * more than once
    */
  def withRetries[T](maxAttempts: Int = 10)(fn: GraphTransaction => Future[T]): Future[T] =
    def run(n: Int): Future[T] =
      val tx = newTransaction()
      Future.delegate(fn(tx)).flatMap(result => tx.commit().map(_ => result)).recoverWith:
        case _: ReadConflict if n < maxAttempts =>
          CommitLoop.delay(CommitLoop.defaultBackoff(n)).flatMap(_ => run(n + 1))
        case _: ReadConflict => Future.failed(TooManyCollisions(maxAttempts))
    if maxAttempts < 1 then
      Future.failed(IllegalArgumentException(s"maxAttempts must be positive, not $maxAttempts"))
    else
      run(1)

  def getVertex(id: GraphId): Future[Option[Vertex]] =
    reads.vertex(id).map(_.map(GraphDatabase.vertex))

  def vertexProperty(id: GraphId, key: String): Future[Option[ByteString]] =
    existingVertex(id).flatMap(rv => reads.propertyValue(rv.record.properties, key))

  def vertexProperties(id: GraphId): Future[Map[String, ByteString]] =
    existingVertex(id).flatMap(rv => reads.propertyValues(rv.record.properties))

  def getEdge(id: GraphId): Future[Option[Edge]] =
    reads.edge(id).map(_.map(_.edge))

  def edgeProperty(id: GraphId, key: String): Future[Option[ByteString]] =
    existingEdge(id).flatMap(re => reads.propertyValue(re.copy.properties, key))

  def edgeProperties(id: GraphId): Future[Map[String, ByteString]] =
    existingEdge(id).flatMap(re => reads.propertyValues(re.copy.properties))

  def foreachEdge(vertexId: GraphId, direction: Direction, labels: Set[String] = Set())
                 (fn: Edge => Future[Unit]): Future[Unit] =
    for
      // A vertex removed while its edges are read is read as the index then has it: missing
      edges <- ObjectReads.rereadOnRemoval(existingVertex(vertexId).flatMap(reads.edges(_, direction, labels)))
      _ <- Edge.foreachInTurn(edges)(fn)
    yield ()

  def foreachVertex(fn: Vertex => Future[Unit]): Future[Unit] =
    walks.vertices(rv => fn(GraphDatabase.vertex(rv)))

  def foreachEdge(fn: Edge => Future[Unit]): Future[Unit] =
    walks.edges(re => fn(re.edge))

  def foreachVertexWithLabel(label: String)(fn: Vertex => Future[Unit]): Future[Unit] =
    walks.verticesWithLabel(label)(rv => fn(GraphDatabase.vertex(rv)))

  def foreachEdgeWithLabel(label: String)(fn: Edge => Future[Unit]): Future[Unit] =
    walks.edgesWithLabel(label)(re => fn(re.edge))

  def foreachVertexLabel(fn: String => Future[Unit]): Future[Unit] =
    walks.labels(IndexKind.VertexLabel)(fn)

  def foreachEdgeLabel(fn: String => Future[Unit]): Future[Unit] =
    walks.labels(IndexKind.EdgeLabel)(fn)

  /** Sweeps the vertex and edge indexes once, deleting every tombstone at least `minAge` old, by `now` (millis), that
    * no removal in progress holds, `batchSize` at a time with `batchPause` between batches; then the vertex and edge
    * label indexes, deleting each label whose tree is empty with its host and index entry, one label per transaction
    * with `batchPause` after each deletion that committed or raced. Meant for the command line; a tombstone or an
    * empty label a commit or a create races is left to a later sweep. The tombstone pass's counts are logged, at info,
    * before the label pass, which may fail. Fails `IllegalArgumentException`, reading nothing, when `minAge` is below
    * the floor of the default transaction horizon (`TombstoneCleanupSettings.floor`), when `batchSize` is below 1 or
    * `batchPause` negative
    */
  def sweepTombstones(minAge: FiniteDuration = 1.hour,
                      batchSize: Int = 100,
                      batchPause: FiniteDuration = 1.second,
                      now: () => Long = () => System.currentTimeMillis()): Future[SweepReport] =
    val floor = TombstoneCleanupSettings.floor(TransactionHorizon.Horizon)
    if minAge < floor then
      Future.failed(IllegalArgumentException(s"minAge $minAge is below the floor $floor"))
    else if batchSize < 1 then
      Future.failed(IllegalArgumentException(s"batchSize $batchSize is below 1"))
    else if batchPause < Duration.Zero then
      Future.failed(IllegalArgumentException(s"batchPause $batchPause is negative"))
    else
      TombstoneSweep.run(this, minAge, batchSize, batchPause, now)
        .flatMap(LabelSweep.runAfterTombstones(this, _, batchPause))

  /** Starts deleting the index tombstones once they are safe to delete (`TombstoneCleanupSettings`): those this
    * instance's commits write, `queueDelay` after each commit, and the rest by a sweep about every `sweepInterval`.
    * Only commits made while it runs are queued. `now` is the clock, in millis, tombstones are aged by. Throws
    * `IllegalStateException` if a cleanup started on this instance is running; once it is stopped, another may start.
    * A failure to start is thrown too, the cleanup then stopped, so another may start
    */
  def startTombstoneCleanup(settings: TombstoneCleanupSettings = TombstoneCleanupSettings(),
                            now: () => Long = () => System.currentTimeMillis()): TombstoneCleanup =
    lazy val service: CleanupService =
      new CleanupService(this, settings, now, onStop = () => cleanup.updateAndGet(c => if c.contains(service) then None else c))
    if !cleanup.compareAndSet(None, Some(service)) then
      throw IllegalStateException(s"a tombstone cleanup is already running on database $uuid")
    // Stopping clears the slot, so a cleanup that failed to start does not hold it
    try service.start()
    catch case e: Throwable =>
      service.stop()
      throw e
    service

  /** Adds the user `name` with `password`, or replaces the user's password. Fails `InvalidUser`, before any I/O, for a
    * name or password that is not acceptable (`docs/Design.md`, "Users"). Not part of any graph transaction: it
    * completes once its own transaction commits, and a concurrent change to the same user is last-writer-wins
    */
  def putUser(name: String, password: String): Future[Unit] = userStore.put(name, password)

  /** Removes the user `name`, yielding whether the user existed */
  def removeUser(name: String): Future[Boolean] = userStore.remove(name)

  /** The names of every user, sorted */
  def listUsers(): Future[List[String]] = userStore.list()

  /** Every user's credential at once, for checks that do no I/O. Empty when the database has no users */
  def users(): Future[UserSnapshot] = userStore.snapshot()

  /** Whether `name` is a user whose password is `password`, reading that user's entry */
  def checkUser(name: String, password: String): Future[Boolean] = userStore.check(name, password)

  /** Runs `fn` on each vertex of `label` whose `key` equals `value`, in id order, one after the previous one's future
    * completes, from the committed entries of the key's index, a node at a time. Fails `IndexNotFound` if the label
    * has no index on the key, and `IndexNotReady` if it is `Building` or `Failed`. Lookups are not isolated: a change
    * committed during one may or may not be seen
    */
  def foreachVertexWithValue(label: String, key: String, value: ByteString)(fn: Vertex => Future[Unit]): Future[Unit] =
    IndexLookups.withValue(this, label, key, value)(fn)

  /** As `foreachVertexWithValue`, for the vertices whose value is within `from` and `to`, in value order, then id
    * order. A `None` bound is open on its side
    */
  def foreachVertexInRange(label: String, key: String, from: Option[Bound], to: Option[Bound])
                          (fn: Vertex => Future[Unit]): Future[Unit] =
    IndexLookups.inRange(this, label, key, from, to)(fn)

  /** As `foreachVertexWithValue`, for the edges of edge label `label` whose `key` equals `value`, in id order, each
    * made from its entry alone with both endpoints. Edges whose out or in vertex is being removed durably (named by
    * the removal register, read once before the walk) are not yielded
    */
  def foreachEdgeWithValue(label: String, key: String, value: ByteString)(fn: Edge => Future[Unit]): Future[Unit] =
    IndexLookups.edgesWithValue(this, label, key, value)(fn)

  /** As `foreachEdgeWithValue`, for the edges whose value is within `from` and `to`, in value order, then id order.
    * A `None` bound is open on its side
    */
  def foreachEdgeInRange(label: String, key: String, from: Option[Bound], to: Option[Bound])
                        (fn: Edge => Future[Unit]): Future[Unit] =
    IndexLookups.edgesInRange(this, label, key, from, to)(fn)

  /** Declares an index on property `key` of the vertices of label `label`, or with `element` `Edge` of the edges of
    * edge label `label`, unique or not. A vertex label and an edge label of one name are unrelated. Completes once
    * declared: the index is then `Building`, and a system task run by Aspen's hosts (`impl.index.IndexBuildTask`)
    * enters the label's existing vertices or edges, after which it is `Ready`, or `Failed` with the reason (a value
    * over `DatabaseConfig.indexedValueLimit`, or, for a unique index, a value two vertices or edges hold). Fails
    * `LabelTooLarge` or `PropertyKeyTooLarge` before any I/O, `IndexAlreadyExists` if the label has an index on the
    * key, and `IndexCatalogFull` if the label has 64 indexes or the catalog is full
    */
  def declareIndex(label: String, key: String, unique: Boolean = false,
                   element: IndexedElement = IndexedElement.Vertex): Future[Unit] =
    IndexAdmin.declare(this, label, key, unique, element)

  /** Drops the index on property `key` of label `label`'s vertices, or edges with `element` `Edge`. Completes once
    * its definition is removed; a system task run by Aspen's hosts (`impl.index.IndexDropTask`) then deletes its
    * tree, and a build still running ends. Fails `IndexNotFound` if the label has no index on the key
    */
  def dropIndex(label: String, key: String, element: IndexedElement = IndexedElement.Vertex): Future[Unit] =
    IndexAdmin.drop(this, label, key, element)

  /** Every property index, vertex indexes then edge indexes, each sorted by label and key; a `Building` one with the
    * vertices or edges its build has indexed
    */
  def listIndexes(): Future[Vector[PropertyIndex]] = IndexAdmin.list(this)

  /** Queues the index keys the committed transaction `token` wrote as tombstones, when the cleanup runs */
  private[amoebagraph] def offerTombstones(token: UUID, keys: Vector[(IndexKind, GraphId)]): Unit =
    cleanup.get.foreach(_.offer(token, keys))

  private def existingVertex(id: GraphId): Future[ReadVertex] =
    reads.vertex(id).flatMap:
      case Some(rv) => Future.successful(rv)
      case None => Future.failed(VertexNotFound(id))

  private def existingEdge(id: GraphId): Future[ReadEdge] =
    reads.edge(id).flatMap:
      case Some(re) => Future.successful(re)
      case None => Future.failed(EdgeNotFound(id))

object GraphDatabase:
  /** The Aspen registry namespace database names are registered in */
  val RegistryNamespace = "amoebagraph"

  /** The most attempts `create` makes when its transaction aborts */
  private val CreateAttempts = 5

  /** AmoebaGraph's types, which every AspenClient used with a database must register (its `userTypeFactories`). Hosts
    * load the same list from AmoebaGraph's jar (`impl.AmoebaGraphTypes`)
    */
  def typeFactories: List[RegisteredTypeFactory] = StaticTypeRegistry.factories

  private[amoebagraph] def vertex(rv: ReadVertex): Vertex = Vertex(rv.record.id, rv.record.label)

  /** Creates a database named `name`. Fails `InvalidConfig`, before anything is allocated, if the allocators cannot
    * hold what `config` asks for, and `DatabaseNameInUse` if the name is taken, by another create racing this one
    * included.
    *
    * The database keeps the configuration with the allocators' limits applied, as `Limits` computes it.
    */
  def create(client: AspenClient, name: String, config: DatabaseConfig): Future[GraphDatabase] =
    given ExecutionContext = client.clientContext

    val uuid = UUID.randomUUID()

    // The name, the objects and the root's registration commit together, so no name resolves to nothing
    def createAll(indexAllocator: ObjectAllocator, limits: Limits)
        : Future[(Map[IndexKind, KeyValueObjectPointer], KeyValueObjectPointer, KeyValueObjectPointer,
          KeyValueObjectPointer)] =
      client.transact: t =>
        given Transaction = t
        def newHost(): Future[KeyValueObjectPointer] =
          Indexes.newHost(client, indexAllocator, limits.indexNodeSize, Map())
        for
          // First, so a taken name fails before anything is allocated. The registry insert pins the transaction
          _ <- client.prepareRegisterId(RegistryNamespace, name, uuid)
          // One after another: the transaction is built by one caller at a time
          hosts <- IndexKind.values.foldLeft(Future.successful(Map.empty[IndexKind, KeyValueObjectPointer])):
            (fm, kind) => fm.flatMap(m => newHost().map(host => m + (kind -> host)))
          // Before the root, which holds its pointer
          register <- indexAllocator.allocateKeyValueObject(Map())
          // The property indexes' definitions, a key a label, and the generation (`IndexCatalog`)
          catalog <- indexAllocator.allocateKeyValueObject(
            Map(IndexCatalog.GenerationKey -> IndexCatalog.generationValue(0)))
          rootPointer <- indexAllocator.allocateKeyValueObject(
            DatabaseRoot(uuid, limits.config, hosts, register, None, catalog).content)
          _ <- client.prepareRegisterObject(uuid, rootPointer)
        yield
          (hosts, register, catalog, rootPointer)

    // An aborted attempt left nothing behind (its allocations are never applied), so it is tried again: most often it
    // lost the registry node to another registration, of this name (the next attempt's name check then fails
    // DatabaseNameInUse) or of another. An attempt of unknown outcome is not tried again, as it may still commit and
    // a second would strand its allocations: the registry says whether it committed, or another create took the name.
    def attempt(n: Int, limits: Limits, indexAllocator: ObjectAllocator, nodeAllocator: ObjectAllocator)
        : Future[GraphDatabase] =
      createAll(indexAllocator, limits).map: (hosts, register, catalog, rootPointer) =>
        new GraphDatabase(client, uuid, limits.config, limits,
          new Indexes(client, hosts, indexAllocator, limits.indexNodeSize), nodeAllocator, indexAllocator, register,
          catalog, rootPointer)
      .recoverWith:
        case _: KeyAlreadyExists => Future.failed(new DatabaseNameInUse(name))
        case _: TransactionAborted if n < CreateAttempts =>
          CommitLoop.delay(CommitLoop.defaultBackoff(n)).flatMap: _ =>
            attempt(n + 1, limits, indexAllocator, nodeAllocator)
        case err: TransactionOutcomeUnknown =>
          client.getRegisteredId(RegistryNamespace, name).transformWith:
            case Success(registered) if registered == uuid => loadByUuid(client, uuid)
            case Success(_) => Future.failed(new DatabaseNameInUse(name))
            case Failure(_) => Future.failed(err)

    open(client, config).flatMap: (limits, indexAllocator, nodeAllocator) =>
      attempt(1, limits, indexAllocator, nodeAllocator)

  /** Loads the database named `name`. Fails `NoSuchDatabase` if there is none */
  def load(client: AspenClient, name: String): Future[GraphDatabase] =
    given ExecutionContext = client.clientContext
    for
      uuid <- client.getRegisteredId(RegistryNamespace, name).recoverWith:
        case _: NoSuchElementException => Future.failed(new NoSuchDatabase(name))
      db <- loadByUuid(client, uuid)
    yield
      db

  /** Loads the database registered under `uuid` */
  private[amoebagraph] def loadByUuid(client: AspenClient, uuid: UUID): Future[GraphDatabase] =
    given ExecutionContext = client.clientContext
    for
      rootPointer <- client.getRegisteredKeyValueObject(uuid)
      kvos <- client.read(rootPointer)
      root = DatabaseRoot.decode(kvos)
      (limits, indexAllocator, nodeAllocator) <- open(client, root.config)
    yield
      new GraphDatabase(client, root.uuid, limits.config, limits,
        new Indexes(client, root.indexHosts, indexAllocator, limits.indexNodeSize), nodeAllocator, indexAllocator,
        root.removalRegister, root.indexCatalog, rootPointer)

  /** The names of every database */
  def list(client: AspenClient): Future[List[String]] =
    given ExecutionContext = client.clientContext
    client.listRegisteredIds(RegistryNamespace).map(_.map(_._1))

  /** The configuration's limits under its allocators, and its index and node allocators */
  private def open(client: AspenClient, config: DatabaseConfig): Future[(Limits, ObjectAllocator, ObjectAllocator)] =
    given ExecutionContext = client.clientContext
    for
      indexAllocator <- client.getAllocator(config.indexAllocator)
      nodeAllocator <- client.getAllocator(config.nodeAllocator)
      limits <- Future.fromTry(
        Limits.from(config, nodeAllocator.maxObjectSize,
          NodeAllocator.nodeSizeLimit(indexAllocator, TreeKind.KeyValueObjects)).toTry)
    yield
      (limits, indexAllocator, nodeAllocator)
