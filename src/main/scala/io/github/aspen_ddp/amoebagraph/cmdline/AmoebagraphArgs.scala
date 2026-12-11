package io.github.aspen_ddp.amoebagraph.cmdline

import io.github.aspen_ddp.aspen.cmdline.{ClientArgs, ProgramArgs}

import scala.concurrent.duration.*

/** The options of every `amoebagraph` command
  *
  * @param sizes the size options given, in bytes, by option name: see `CreateCommand.SizeOptions`
  * @param user the user `add-user` and `remove-user` act on
  * @param label the label `declare-index` and `drop-index` act on
  * @param key the property key `declare-index` and `drop-index` act on
  * @param edge whether `declare-index` and `drop-index` act on an edge index, not a vertex index
  * @param unique whether `declare-index` declares a unique index
  * @param minAge the youngest a tombstone may be for `sweep-tombstones` to delete it
  */
case class AmoebagraphArgs(mode: String = "",
                           client: ClientArgs = ClientArgs(),
                           name: String = "",
                           user: String = "",
                           label: String = "",
                           key: String = "",
                           edge: Boolean = false,
                           unique: Boolean = false,
                           allocator: String = "",
                           indexAllocator: Option[String] = None,
                           nodeAllocator: Option[String] = None,
                           sizes: Map[String, Int] = Map(),
                           minAge: FiniteDuration = 1.hour) extends ProgramArgs[AmoebagraphArgs]:
  def withMode(mode: String): AmoebagraphArgs = copy(mode = mode)
  def withClient(client: ClientArgs): AmoebagraphArgs = copy(client = client)
