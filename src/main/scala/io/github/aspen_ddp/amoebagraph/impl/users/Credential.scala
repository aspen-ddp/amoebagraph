package io.github.aspen_ddp.amoebagraph.impl.users

import com.google.protobuf.ByteString
import io.github.aspen_ddp.amoebagraph.codec.UserCredential as PbUserCredential
import io.github.aspen_ddp.amoebagraph.error.InvalidUser
import io.github.aspen_ddp.aspen.common.objects.Key

import java.nio.charset.StandardCharsets.UTF_8
import java.security.{MessageDigest, SecureRandom}
import javax.crypto.SecretKeyFactory
import javax.crypto.spec.PBEKeySpec

/** A user's stored password credential: a salted, iterated PBKDF2 hash */
final case class Credential(algorithm: String, iterations: Int, salt: ByteString, hash: ByteString):

  def encode(): Array[Byte] =
    PbUserCredential(algorithm, iterations, salt, hash).toByteArray

  /** False, without hashing, for an unknown algorithm or an over-long password */
  def verify(password: String): Boolean =
    if algorithm != Credential.Algorithm || password.getBytes(UTF_8).length > Credential.MaxPasswordBytes then
      false
    else
      val computed = Credential.derive(password, salt.toByteArray, iterations)
      MessageDigest.isEqual(computed, hash.toByteArray)

object Credential:
  val Algorithm = "PBKDF2WithHmacSHA256"
  val Iterations = 600_000
  val SaltBytes = 16
  val HashBytes = 32
  val MaxNameBytes = 256
  val MaxPasswordBytes = 1024

  private val random = new SecureRandom()

  private def derive(password: String, salt: Array[Byte], iterations: Int): Array[Byte] =
    val spec = new PBEKeySpec(password.toCharArray, salt, iterations, HashBytes * 8)
    try SecretKeyFactory.getInstance(Algorithm).generateSecret(spec).getEncoded
    finally spec.clearPassword()

  def create(password: String, iterations: Int = Iterations): Credential =
    val salt = new Array[Byte](SaltBytes)
    random.nextBytes(salt)
    Credential(Algorithm, iterations, ByteString.copyFrom(salt), ByteString.copyFrom(derive(password, salt, iterations)))

  /** A credential of a random password, created when first needed, that nothing checked against it can match */
  private lazy val absent: Credential = create(java.util.UUID.randomUUID().toString)

  /** False, after hashing `password` as a check of a real user's would. A check of a name that is not a user's takes
    * the time a real check does, so the time a check takes does not tell which names are users
    */
  def verifyAbsent(password: String): Boolean =
    absent.verify(password)
    false

  def decode(bytes: Array[Byte]): Credential =
    val pb = PbUserCredential.parseFrom(bytes)
    Credential(pb.algorithm, pb.iterations, pb.salt, pb.hash)

  /** The tree key of a user name: 1 to min(MaxNameBytes, keyLimit) bytes of UTF-8 with no control characters */
  def nameKey(name: String, keyLimit: Int): Either[InvalidUser, Key] =
    val bytes = name.getBytes(UTF_8)
    if bytes.isEmpty then
      Left(InvalidUser("A user name must not be empty"))
    else if bytes.length > math.min(MaxNameBytes, keyLimit) then
      Left(InvalidUser(s"A user name must be at most ${math.min(MaxNameBytes, keyLimit)} bytes of UTF-8"))
    else if name.exists(Character.isISOControl(_)) then
      Left(InvalidUser("A user name must not contain control characters"))
    else
      Right(Key(bytes))

  /** A password is 1 to MaxPasswordBytes bytes of UTF-8 */
  def checkPassword(password: String): Either[InvalidUser, Unit] =
    val length = password.getBytes(UTF_8).length
    if length == 0 then
      Left(InvalidUser("A password must not be empty"))
    else if length > MaxPasswordBytes then
      Left(InvalidUser(s"A password must be at most $MaxPasswordBytes bytes of UTF-8"))
    else
      Right(())
