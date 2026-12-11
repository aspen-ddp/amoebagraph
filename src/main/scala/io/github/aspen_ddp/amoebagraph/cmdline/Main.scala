package io.github.aspen_ddp.amoebagraph.cmdline

import io.github.aspen_ddp.amoebagraph.{GraphDatabase, IndexState, IndexedElement, PropertyIndex, TombstoneCleanupSettings}
import io.github.aspen_ddp.aspen.common.transaction.TransactionHorizon
import io.github.aspen_ddp.aspen.cmdline.{ClientSession, Command, CommandLineProgram}
import io.github.aspen_ddp.aspen.cmdline.ClientSession.createAspenClient
import io.github.aspen_ddp.aspen.cmdline.CommandSupport.{awaitAndReport, configureLogging, list_entries}
import scopt.OptionDef

import scala.concurrent.{ExecutionContext, Future}
import scala.concurrent.duration.{Duration, FiniteDuration}
import scala.util.{Failure, Success}

/** The `amoebagraph` command line program */
object Main extends CommandLineProgram[AmoebagraphArgs]("amoebagraph"):

  def emptyArgs: AmoebagraphArgs = AmoebagraphArgs()

  private def createArgs(p: ArgParser): List[OptionDef[?, AmoebagraphArgs]] =
    import p.*

    def allocatorOption(name: String, use: String)
                       (set: (AmoebagraphArgs, Option[String]) => AmoebagraphArgs): OptionDef[?, AmoebagraphArgs] =
      opt[String](name).valueName("<allocator>").
        text(s"$use. Default: <allocator>").
        action((x, c) => set(c, Some(x)))

    def sizeOption(name: String, use: String): OptionDef[?, AmoebagraphArgs] =
      opt[Int](name).valueName("<bytes>").
        text(s"$use, in bytes. Default: the library's").
        action((x, c) => c.copy(sizes = c.sizes + (name -> x)))

    List(
      allocatorOption("index", "Allocator of the index trees")((c, x) => c.copy(indexAllocator = x)),
      allocatorOption("node", "Allocator of vertex, edge and property tree nodes")((c, x) => c.copy(nodeAllocator = x)),

      sizeOption("vertex-embedded", "Most property data embedded in a vertex"),
      sizeOption("edge-embedded", "Most property data embedded in an edge"),
      sizeOption("property-tree-node", "Size of a property tree node"),
      sizeOption("index-node", "Size of an index tree node"),
      sizeOption("key-limit", "Longest property key"),
      sizeOption("embedded-value", "Largest property value stored within a node"),
      sizeOption("absolute-value", "Largest property value"),

      clientConfigArg(p),
      bootstrapHostOption(p),

      arg[String]("<name>").text("Name of the new database").
        action((x, c) => c.copy(name = x)).
        validate(x => if x.nonEmpty then success else failure("Database name must not be empty")),

      arg[String]("<allocator>").
        text("Name or UUID of the storage pool or allocation group for everything no option places elsewhere").
        action((x, c) => c.copy(allocator = x)),
    )

  private def sweepArgs(p: ArgParser): List[OptionDef[?, AmoebagraphArgs]] =
    import p.*

    val floor = TombstoneCleanupSettings.floor(TransactionHorizon.Horizon)

    List(
      opt[FiniteDuration]("min-age").valueName("<duration>").
        text(s"Youngest tombstone to delete, such as 90m or 2h; at least $floor. Default: 1h").
        action((x, c) => c.copy(minAge = x)).
        validate(x => if x >= floor then success else failure(s"--min-age $x is below the floor $floor")),

      clientConfigArg(p),
      bootstrapHostOption(p),

      arg[String]("<name>").text("Name of the database").
        action((x, c) => c.copy(name = x)),
    )

  private def databaseArg(p: ArgParser): OptionDef[?, AmoebagraphArgs] =
    p.arg[String]("<database>").text("Name of the database").
      action((x, c) => c.copy(name = x))

  private def userArg(p: ArgParser, use: String): OptionDef[?, AmoebagraphArgs] =
    p.arg[String]("<user>").text(use).
      action((x, c) => c.copy(user = x))

  private def addUserArgs(p: ArgParser): List[OptionDef[?, AmoebagraphArgs]] =
    List(clientConfigArg(p), bootstrapHostOption(p), databaseArg(p),
      userArg(p, "Name of the user to add, or whose password to replace. The password is read from the terminal, " +
        "asked twice, or from one line of standard input when there is no terminal"))

  private def removeUserArgs(p: ArgParser): List[OptionDef[?, AmoebagraphArgs]] =
    List(clientConfigArg(p), bootstrapHostOption(p), databaseArg(p), userArg(p, "Name of the user to remove"))

  private def listUsersArgs(p: ArgParser): List[OptionDef[?, AmoebagraphArgs]] =
    List(clientConfigArg(p), bootstrapHostOption(p), databaseArg(p))

  private def labelKeyArgs(p: ArgParser): List[OptionDef[?, AmoebagraphArgs]] =
    List(clientConfigArg(p), bootstrapHostOption(p), databaseArg(p),
      p.arg[String]("<label>").text("Label of the vertices (or, with --edge, the edges) indexed").action((x, c) => c.copy(label = x)),
      p.arg[String]("<key>").text("Property key indexed").action((x, c) => c.copy(key = x)))

  private def edgeOption(p: ArgParser): OptionDef[?, AmoebagraphArgs] =
    p.opt[Unit]("edge").text("Act on an edge index (of an edge label), not a vertex index").
      action((_, c) => c.copy(edge = true))

  private def dropIndexArgs(p: ArgParser): List[OptionDef[?, AmoebagraphArgs]] =
    edgeOption(p) :: labelKeyArgs(p)

  private def declareIndexArgs(p: ArgParser): List[OptionDef[?, AmoebagraphArgs]] =
    p.opt[Unit]("unique").text("Allow at most one vertex (or edge) of the label per value of the key").
      action((_, c) => c.copy(unique = true)) :: edgeOption(p) :: labelKeyArgs(p)

  private def listIndexesArgs(p: ArgParser): List[OptionDef[?, AmoebagraphArgs]] =
    List(clientConfigArg(p), bootstrapHostOption(p), databaseArg(p))

  val Commands: List[Command[AmoebagraphArgs]] = List(
    Command("create", "Creates a new AmoebaGraph database", createArgs, c => create_database(c.session, c)),
    Command("list", "Lists all AmoebaGraph databases", configOnlyArgs,
      c => list_entries(c.session, "Databases", _.listRegisteredIds(GraphDatabase.RegistryNamespace), identity)),
    Command("sweep-tombstones", "Deletes index tombstones older than --min-age, and empty label trees", sweepArgs,
      c => sweep_tombstones(c.session, c)),
    Command("add-user", "Adds a user to a database, or replaces the user's password", addUserArgs,
      c => add_user(c.session, c)),
    Command("remove-user", "Removes a user from a database", removeUserArgs, c => remove_user(c.session, c)),
    Command("list-users", "Lists the users of a database", listUsersArgs, c => list_users(c.session, c)),
    Command("declare-index", "Declares a vertex property index, or with --edge an edge one, built in the background",
      declareIndexArgs, c => declare_index(c.session, c)),
    Command("list-indexes", "Lists the property indexes of a database, with their kinds and states", listIndexesArgs,
      c => list_indexes(c.session, c)),
    Command("drop-index", "Drops a vertex property index, or with --edge an edge one", dropIndexArgs,
      c => drop_index(c.session, c)),
  )

  def create_database(session: ClientSession, args: AmoebagraphArgs): Int =
    configureLogging()

    val (client, network, _) = createAspenClient(session, userTypeFactories = GraphDatabase.typeFactories)

    network.startIoThread(client)

    awaitAndReport(CreateCommand.create(client, args.name, args.allocator, args.indexAllocator, args.nodeAllocator,
      args.sizes)):
      case Success(uuid) =>
        println("******************************************")
        println(s"* New Database Created: $uuid")
        println("******************************************")
      case Failure(err) => println(s"Error: ${err.getMessage}")

  def sweep_tombstones(session: ClientSession, args: AmoebagraphArgs): Int =
    configureLogging()

    val (client, network, _) = createAspenClient(session, userTypeFactories = GraphDatabase.typeFactories)

    network.startIoThread(client)

    given ExecutionContext = client.clientContext

    // A sweep reads every key of both indexes, so it may run long: wait for as long as it takes
    awaitAndReport(GraphDatabase.load(client, args.name).flatMap(_.sweepTombstones(minAge = args.minAge)),
      Duration.Inf):
      case Success(report) =>
        println(s"Examined: ${report.examined}")
        println(s"Tombstones: ${report.tombstones}")
        println(s"Deleted: ${report.deleted}")
        println(s"Skipped: ${report.skipped}")
        println(s"Labels: ${report.labels}")
        println(s"Labels deleted: ${report.labelsDeleted}")
        println(s"Labels skipped: ${report.labelsSkipped}")
      case Failure(err) => println(s"Error: ${err.getMessage}")

  /** Connects, and loads the database `args.name` for `use` */
  private def withDatabase[T](session: ClientSession, args: AmoebagraphArgs)
                             (use: GraphDatabase => Future[T]): Future[T] =
    configureLogging()

    val (client, network, _) = createAspenClient(session, userTypeFactories = GraphDatabase.typeFactories)

    network.startIoThread(client)

    given ExecutionContext = client.clientContext

    GraphDatabase.load(client, args.name).flatMap(use)

  def add_user(session: ClientSession, args: AmoebagraphArgs): Int =
    val console = PasswordInput.terminal(Option(System.console())).map(c => (p: String) => Option(c.readPassword(p)))

    PasswordInput.read(console, () => Option(scala.io.StdIn.readLine())) match
      case Left(err) =>
        println(s"Error: $err")
        1
      case Right(password) =>
        awaitAndReport(withDatabase(session, args)(_.putUser(args.user, password))):
          case Success(_) => println(s"User '${args.user}' saved; a running server sees it within 10 seconds")
          case Failure(err) => println(s"Error: ${err.getMessage}")

  def remove_user(session: ClientSession, args: AmoebagraphArgs): Int =
    given ExecutionContext = ExecutionContext.parasitic

    val removed = withDatabase(session, args)(_.removeUser(args.user)).flatMap: existed =>
      if existed then Future.unit
      else Future.failed(new NoSuchElementException(s"no user '${args.user}'"))

    awaitAndReport(removed):
      case Success(_) => println(s"User '${args.user}' removed")
      case Failure(err) => println(s"Error: ${err.getMessage}")

  def list_users(session: ClientSession, args: AmoebagraphArgs): Int =
    awaitAndReport(withDatabase(session, args)(_.listUsers())):
      case Success(names) =>
        if names.isEmpty then println("No users") else names.foreach(println)
      case Failure(err) => println(s"Error: ${err.getMessage}")

  private def element(args: AmoebagraphArgs): IndexedElement =
    if args.edge then IndexedElement.Edge else IndexedElement.Vertex

  def declare_index(session: ClientSession, args: AmoebagraphArgs): Int =
    awaitAndReport(withDatabase(session, args)(_.declareIndex(args.label, args.key, args.unique, element(args)))):
      case Success(_) => ()
      case Failure(err) => println(s"Error: ${err.getMessage}")

  def drop_index(session: ClientSession, args: AmoebagraphArgs): Int =
    awaitAndReport(withDatabase(session, args)(_.dropIndex(args.label, args.key, element(args)))):
      case Success(_) => ()
      case Failure(err) => println(s"Error: ${err.getMessage}")

  /** An index as `list-indexes` prints it: kind (`vertex` or `edge`), label, key, uniqueness and state, separated by tabs */
  def indexLine(index: PropertyIndex): String =
    val state = index.state match
      case IndexState.Building => s"Building (${index.indexed.getOrElse(0L)} indexed)"
      case IndexState.Ready => "Ready"
      case IndexState.Failed(reason) => s"Failed: $reason"
    val uniqueness = if index.unique then "unique" else "non-unique"
    val kind = index.element match
      case IndexedElement.Vertex => "vertex"
      case IndexedElement.Edge => "edge"
    s"$kind\t${index.label}\t${index.key}\t$uniqueness\t$state"

  def list_indexes(session: ClientSession, args: AmoebagraphArgs): Int =
    awaitAndReport(withDatabase(session, args)(_.listIndexes())):
      case Success(indexes) => indexes.map(indexLine).foreach(println)
      case Failure(err) => println(s"Error: ${err.getMessage}")
