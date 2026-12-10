package io.github.aspen_ddp.amoebagraph.cmdline

import io.github.aspen_ddp.amoebagraph.GraphDatabase
import io.github.aspen_ddp.amoebagraph.impl.StaticTypeRegistry
import io.github.aspen_ddp.aspen.cmdline.{ClientSession, Command, CommandLineProgram}
import io.github.aspen_ddp.aspen.cmdline.ClientSession.createAspenClient
import io.github.aspen_ddp.aspen.cmdline.CommandSupport.{awaitAndReport, configureLogging, list_entries}
import scopt.OptionDef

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

  val Commands: List[Command[AmoebagraphArgs]] = List(
    Command("create", "Creates a new AmoebaGraph database", createArgs, c => create_database(c.session, c)),
    Command("list", "Lists all AmoebaGraph databases", configOnlyArgs,
      c => list_entries(c.session, "Databases", _.listRegisteredIds(GraphDatabase.RegistryNamespace), identity)),
  )

  def create_database(session: ClientSession, args: AmoebagraphArgs): Int =
    configureLogging()

    val (client, network, _) = createAspenClient(session, userTypeFactories = StaticTypeRegistry.factories)

    network.startIoThread(client)

    awaitAndReport(CreateCommand.create(client, args.name, args.allocator, args.indexAllocator, args.nodeAllocator,
      args.sizes)):
      case Success(uuid) =>
        println("******************************************")
        println(s"* New Database Created: $uuid")
        println("******************************************")
      case Failure(err) => println(s"Error: ${err.getMessage}")
