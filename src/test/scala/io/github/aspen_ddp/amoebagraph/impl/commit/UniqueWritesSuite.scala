package io.github.aspen_ddp.amoebagraph.impl.commit

import com.google.protobuf.ByteString
import io.github.aspen_ddp.amoebagraph.{GraphId, IndexState}
import io.github.aspen_ddp.amoebagraph.error.UniqueValueInUse
import io.github.aspen_ddp.amoebagraph.impl.index.{HeldEntry, IndexDefinition, IndexKeys}
import io.github.aspen_ddp.aspen.common.objects.{DataObjectPointer, KeyValueObjectPointer, ObjectId, ObjectRevision}
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.aspen.common.transaction.TransactionId
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.util.UUID

/** The writes of a unique index's changes (`PropertyIndexStaging.uniqueWrites`), from the keys as read */
class UniqueWritesSuite extends AnyFunSuite with Matchers:

  private val pool = PoolId(UUID.randomUUID())
  private val definition = IndexDefinition("email", true, UUID.randomUUID(),
    KeyValueObjectPointer(ObjectId(UUID.randomUUID()), pool, Array[Byte]()), IndexState.Ready)
  private val commitToken = UUID.randomUUID()

  private def id(s: String) = GraphId(ByteString.copyFromUtf8(s))
  private def value(s: String) = ByteString.copyFromUtf8(s)
  private def key(s: String) = IndexKeys.uniqueKey(value(s))
  private def revision() = ObjectRevision(TransactionId(UUID.randomUUID()))
  private val pointer = DataObjectPointer(ObjectId(UUID.randomUUID()), pool, Array[Byte]())
  private def entry(name: String, token: UUID) = HeldEntry(id(name), token, Vector(pointer))

  private def change(name: String, token: Option[UUID], old: Option[(String, Option[(HeldEntry, ObjectRevision)])],
                     now: Option[(String, Option[(HeldEntry, ObjectRevision)])]) =
    IndexChange(definition, "person", id(name), old.map(o => value(o._1)), now.map(n => value(n._1)), token,
      old.flatMap(_._2), now.flatMap(_._2))

  private def writes(changes: IndexChange*) =
    PropertyIndexStaging.uniqueWrites(changes.toVector, commitToken, _ => false)

  test("a new value's key held by the vertex's own entry is inserted at its revision"):
    val a = UUID.randomUUID()
    val rev = revision()
    val created = change("v", None, None, Some("x" -> Some(entry("v", commitToken) -> rev)))
    val set = change("a", Some(a), None, Some("y" -> Some(entry("a", a) -> rev)))
    val w = writes(created, set).toOption.get
    w.claims.map((c, k, r) => (c.id, k, r)) shouldBe
      Vector((id("v"), key("x"), Some(rev)), (id("a"), key("y"), Some(rev)))
    w.deletes shouldBe Vector()

  test("an entry of the same id with another creating token is not the vertex's own"):
    val a = UUID.randomUUID()
    val set = change("a", Some(a), None, Some("y" -> Some(entry("a", UUID.randomUUID()) -> revision())))
    writes(set).left.toOption.get shouldBe an[UniqueValueInUse]

  test("an old value's key is deleted at its revision only when its entry names the vertex"):
    val x = UUID.randomUUID()
    val rev = revision()
    val own = change("x", Some(x), Some("a" -> Some(entry("x", x) -> rev)), Some("b" -> None))
    val others = change("x", Some(x), Some("a" -> Some(entry("y", UUID.randomUUID()) -> rev)), Some("b" -> None))
    writes(own).toOption.get.deletes shouldBe Vector(key("a") -> rev)
    writes(others).toOption.get.deletes shouldBe Vector()
    writes(others).toOption.get.claims.map(c => (c._2, c._3)) shouldBe Vector((key("b"), None))

  test("an old value's key the commit neither deletes nor claims is guarded as read"):
    val x = UUID.randomUUID()
    val rev = revision()
    val others = change("x", Some(x), Some("a" -> Some(entry("y", UUID.randomUUID()) -> rev)), Some("b" -> None))
    val absent = change("x", Some(x), Some("a" -> None), None)
    writes(others).toOption.get.guards shouldBe Vector(key("a") -> Some(rev))
    writes(absent).toOption.get.guards shouldBe Vector(key("a") -> None)
    writes(absent).toOption.get.deletes shouldBe Vector()
    // Another change claiming the key binds it with its insert: no second requirement on it
    val claimed = writes(absent, change("v", None, None, Some("a" -> None))).toOption.get
    claimed.guards shouldBe Vector()
    claimed.claims.map(c => (c._2, c._3)) shouldBe Vector((key("a"), None))
    // The vertex's own entry is deleted, not guarded
    writes(change("x", Some(x), Some("a" -> Some(entry("x", x) -> rev)), None)).toOption.get.guards shouldBe Vector()

  test("a value freed by another change of the commit is one insert at the key's revision"):
    val a = UUID.randomUUID()
    val b = UUID.randomUUID()
    val rx = revision()
    val ry = revision()
    // a: x -> y, b: y -> x
    val w = writes(
      change("a", Some(a), Some("x" -> Some(entry("a", a) -> rx)), Some("y" -> Some(entry("b", b) -> ry))),
      change("b", Some(b), Some("y" -> Some(entry("b", b) -> ry)), Some("x" -> Some(entry("a", a) -> rx)))).toOption.get
    w.deletes shouldBe Vector()
    w.claims.map((c, k, r) => (c.id, k, r)).toSet shouldBe
      Set((id("a"), key("y"), Some(ry)), (id("b"), key("x"), Some(rx)))

  test("a value held by another vertex, or claimed twice, fails UniqueValueInUse"):
    val held = change("a", None, None, Some("x" -> Some(entry("b", UUID.randomUUID()) -> revision())))
    writes(held).left.toOption.get.key shouldBe "email"
    writes(change("a", None, None, Some("x" -> None)), change("b", None, None, Some("x" -> None)))
      .left.toOption.get shouldBe an[UniqueValueInUse]

  test("a value held by a dangling holder is claimed at the key's revision as read"):
    val rev = revision()
    val gone = entry("old", UUID.randomUUID())
    val claim = change("a", None, None, Some("x" -> Some(gone -> rev)))
    val w = PropertyIndexStaging.uniqueWrites(Vector(claim), commitToken, _ == gone).toOption.get
    w.claims.map((c, k, r) => (c.id, k, r)) shouldBe Vector((id("a"), key("x"), Some(rev)))
    w.deletes shouldBe Vector()
    // Another holder is still in use, and two claims of the freed value still conflict
    PropertyIndexStaging.uniqueWrites(Vector(claim), commitToken, _ => false).left.toOption.get shouldBe
      an[UniqueValueInUse]
    PropertyIndexStaging.uniqueWrites(Vector(claim, change("b", None, None, Some("x" -> Some(gone -> rev)))),
      commitToken, _ == gone).left.toOption.get shouldBe an[UniqueValueInUse]
