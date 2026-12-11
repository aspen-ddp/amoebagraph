package io.github.aspen_ddp.amoebagraph.cmdline

import io.github.aspen_ddp.aspen.cmdline.CommandLineProgramTests

import java.io.{ByteArrayOutputStream, PrintStream}
import scala.concurrent.duration.*

class MainSuite extends CommandLineProgramTests:

  programTests(Main)

  test("the commands are create, list, sweep-tombstones, add-user, remove-user and list-users"):
    Main.Commands.map(_.name) shouldBe
      List("create", "list", "sweep-tombstones", "add-user", "remove-user", "list-users")

  test("add-user and remove-user take a database and a user, and no password"):
    for command <- List("add-user", "remove-user") do
      val parsed = parseClientCommand(Main, command, "g", "alice").getOrElse(fail(s"$command did not parse"))
      parsed.name shouldBe "g"
      parsed.user shouldBe "alice"
      parseClientCommand(Main, command, "g").isEmpty shouldBe true
    parseClientCommand(Main, "add-user", "g", "alice", "pw").isEmpty shouldBe true

  test("list-users takes a database"):
    parseClientCommand(Main, "list-users", "g").getOrElse(fail("list-users did not parse")).name shouldBe "g"
    parseClientCommand(Main, "list-users").isEmpty shouldBe true

  test("create takes a name, an allocator, and optional allocators and sizes"):
    val plain = parseClientCommand(Main, "create", "g", "fast").getOrElse(fail("create did not parse"))
    plain.name shouldBe "g"
    plain.allocator shouldBe "fast"
    plain.indexAllocator shouldBe None
    plain.nodeAllocator shouldBe None
    plain.sizes shouldBe Map()

    val all = parseClientCommand(Main, "create", "--index", "i", "--node", "n", "--vertex-embedded", "1",
      "--edge-embedded", "2", "--property-tree-node", "3", "--index-node", "4", "--key-limit", "5",
      "--embedded-value", "6", "--absolute-value", "7", "g", "fast").getOrElse(fail("create did not parse"))
    all.indexAllocator shouldBe Some("i")
    all.nodeAllocator shouldBe Some("n")
    all.sizes shouldBe Map("vertex-embedded" -> 1, "edge-embedded" -> 2, "property-tree-node" -> 3,
      "index-node" -> 4, "key-limit" -> 5, "embedded-value" -> 6, "absolute-value" -> 7)
    all.sizes.keySet shouldBe CreateCommand.SizeOptions.map(_._1).toSet

    parseClientCommand(Main, "create", "g").isEmpty shouldBe true
    parseClientCommand(Main, "create", "--key-limit", "big", "g", "fast").isEmpty shouldBe true

  test("sweep-tombstones takes a name and a minimum age that defaults to an hour"):
    val plain = parseClientCommand(Main, "sweep-tombstones", "g").getOrElse(fail("sweep-tombstones did not parse"))
    plain.name shouldBe "g"
    plain.minAge shouldBe 1.hour

    val aged = parseClientCommand(Main, "sweep-tombstones", "--min-age", "2h", "g")
      .getOrElse(fail("--min-age 2h did not parse"))
    aged.minAge shouldBe 2.hours

    parseClientCommand(Main, "sweep-tombstones").isEmpty shouldBe true

  test("sweep-tombstones rejects a minimum age below the floor, naming the floor"):
    withTempDir("parse-cmd"): dir =>
      val cfg = emptyFile(dir / "aspen-client-config.yaml")
      val err = ByteArrayOutputStream()
      val parsed = Console.withErr(err):
        Main.buildParser.parse(Seq("sweep-tombstones", cfg, "--min-age", "30s", "g"), Main.emptyArgs)
      parsed.isEmpty shouldBe true
      err.toString should include("142 seconds")
