package io.github.aspen_ddp.amoebagraph.cmdline

import java.io.Console
import java.lang.reflect.Method
import scala.util.Try

/** Reads the password of `add-user`, never from an argument, where `ps` and the shell history would show it */
object PasswordInput:

  /** `console` when standard input is a terminal. Before JDK 22 `System.console()` is null unless it is; on JDK 22 to 24
    * it is not null either way, and `Console.isTerminal` says
    */
  def terminal(console: Option[Console]): Option[Console] =
    console.filter(c => isTerminal.forall(_.invoke(c) == true))

  /** `Console.isTerminal`, found by reflection so this runs on JDKs before 22 too, which lack it */
  private[cmdline] val isTerminal: Option[Method] = Try(classOf[Console].getMethod("isTerminal")).toOption

  /** Asks twice at a terminal (`console` prompts and reads without echo), else reads one line
    *
    * @param console a terminal's prompt-and-read, absent when standard input is not a terminal
    * @param line reads one line of standard input
    */
  def read(console: Option[String => Option[Array[Char]]], line: () => Option[String]): Either[String, String] =
    val entered = console match
      case Some(prompt) =>
        for
          first <- prompt("Password: ")
          second <- prompt("Repeat password: ")
        yield
          if first.sameElements(second) then Right(String(first)) else Left("passwords do not match")
      case None =>
        line().map(Right(_))

    entered match
      case Some(Right(password)) if password.nonEmpty => Right(password)
      case Some(Left(err)) => Left(err)
      case _ => Left("no password given")
