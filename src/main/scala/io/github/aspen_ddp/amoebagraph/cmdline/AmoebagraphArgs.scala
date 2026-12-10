package io.github.aspen_ddp.amoebagraph.cmdline

import io.github.aspen_ddp.aspen.cmdline.{ClientArgs, ProgramArgs}

/** The options of every `amoebagraph` command
  *
  * @param sizes the size options given, in bytes, by option name: see `CreateCommand.SizeOptions`
  */
case class AmoebagraphArgs(mode: String = "",
                           client: ClientArgs = ClientArgs(),
                           name: String = "",
                           allocator: String = "",
                           indexAllocator: Option[String] = None,
                           nodeAllocator: Option[String] = None,
                           sizes: Map[String, Int] = Map()) extends ProgramArgs[AmoebagraphArgs]:
  def withMode(mode: String): AmoebagraphArgs = copy(mode = mode)
  def withClient(client: ClientArgs): AmoebagraphArgs = copy(client = client)
