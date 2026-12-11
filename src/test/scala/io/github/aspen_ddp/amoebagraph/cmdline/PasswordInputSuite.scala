package io.github.aspen_ddp.amoebagraph.cmdline

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

class PasswordInputSuite extends AnyFunSuite with Matchers:

  private def console(entries: Option[String]*): Option[String => Option[Array[Char]]] =
    val remaining = entries.iterator
    Some(_ => remaining.next().map(_.toCharArray))

  test("matching console entries give the password"):
    PasswordInput.read(console(Some("pw"), Some("pw")), () => fail("read a line")) shouldBe Right("pw")

  test("differing console entries do not match"):
    PasswordInput.read(console(Some("pw"), Some("px")), () => fail("read a line")) shouldBe
      Left("passwords do not match")

  test("without a console, one line is the password"):
    PasswordInput.read(None, () => Some("pw")) shouldBe Right("pw")

  test("without a console and without a line, no password is given"):
    PasswordInput.read(None, () => None) shouldBe Left("no password given")

  test("an empty line gives no password"):
    PasswordInput.read(None, () => Some("")) shouldBe Left("no password given")

  test("a console that returns nothing gives no password"):
    PasswordInput.read(console(None), () => fail("read a line")) shouldBe Left("no password given")

  test("empty matching console entries give no password"):
    PasswordInput.read(console(Some(""), Some("")), () => fail("read a line")) shouldBe Left("no password given")
