package io.github.aspen_ddp.amoebagraph.impl.users

import io.github.aspen_ddp.aspen.common.objects.Key
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.nio.charset.StandardCharsets.UTF_8

class CredentialSuite extends AnyFunSuite with Matchers:
  private val Fast = 1000

  test("create uses the default parameters"):
    val c = Credential.create("pw")
    c.iterations shouldBe 600_000
    c.algorithm shouldBe "PBKDF2WithHmacSHA256"
    c.salt.size shouldBe 16
    c.hash.size shouldBe 32

  test("round trip and verify"):
    val c = Credential.create("right", Fast)
    Credential.decode(c.encode()) shouldBe c
    c.verify("right") shouldBe true
    c.verify("wrong") shouldBe false

  test("two creates of the same password differ"):
    val a = Credential.create("same", Fast)
    val b = Credential.create("same", Fast)
    a.salt should not be b.salt
    a.hash should not be b.hash

  test("verify rejects oversized passwords and unknown algorithms"):
    val c = Credential.create("right", Fast)
    c.verify("x" * 1025) shouldBe false
    c.copy(algorithm = "md5").verify("right") shouldBe false

  test("nameKey"):
    Credential.nameKey("", 16384).isLeft shouldBe true
    Credential.nameKey("a" * 257, 16384).isLeft shouldBe true
    Credential.nameKey("a\nb", 16384).isLeft shouldBe true
    Credential.nameKey("abcdef", 5).isLeft shouldBe true
    Credential.nameKey("zoë", 16384) shouldBe Right(Key("zoë".getBytes(UTF_8)))

  test("checkPassword"):
    Credential.checkPassword("").isLeft shouldBe true
    Credential.checkPassword("x" * 1025).isLeft shouldBe true
    Credential.checkPassword("x" * 1024) shouldBe Right(())
