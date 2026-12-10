package io.github.aspen_ddp.amoebagraph

import io.github.aspen_ddp.aspen.common.transaction.TransactionHorizon
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import scala.concurrent.duration.*

class TombstoneCleanupSettingsSuite extends AnyFunSuite with Matchers:

  test("the defaults"):
    val s = TombstoneCleanupSettings()
    s.queueDelay should be (3.minutes)
    s.queueCapacity should be (100000)
    s.sweepInterval should be (24.hours)
    s.sweepMinAge should be (1.hour)
    s.batchSize should be (100)
    s.batchPause should be (1.second)
    s.transactionHorizon should be (TransactionHorizon.Horizon)

  test("the floor is the unknown-outcome deadline, the horizon and the start lead"):
    TombstoneCleanupSettings().floor should be (2.minutes + 22.seconds)
    TombstoneCleanupSettings.floor(60.seconds) should be (3.minutes + 2.seconds)

  test("an age below the floor is refused"):
    an [IllegalArgumentException] should be thrownBy TombstoneCleanupSettings(sweepMinAge = 2.minutes)
    an [IllegalArgumentException] should be thrownBy TombstoneCleanupSettings(queueDelay = 2.minutes)
    TombstoneCleanupSettings(sweepMinAge = 2.minutes + 22.seconds, queueDelay = 2.minutes + 22.seconds)

  test("a longer horizon raises the floor"):
    an [IllegalArgumentException] should be thrownBy
      TombstoneCleanupSettings(transactionHorizon = 60.seconds, queueDelay = 3.minutes)
    TombstoneCleanupSettings(transactionHorizon = 60.seconds, queueDelay = 4.minutes).floor should be (3.minutes + 2.seconds)

  test("the other limits are validated"):
    an [IllegalArgumentException] should be thrownBy TombstoneCleanupSettings(queueCapacity = 0)
    an [IllegalArgumentException] should be thrownBy TombstoneCleanupSettings(batchSize = 0)
    an [IllegalArgumentException] should be thrownBy TombstoneCleanupSettings(sweepInterval = -1.second)
    an [IllegalArgumentException] should be thrownBy TombstoneCleanupSettings(sweepInterval = Duration.Zero)
    an [IllegalArgumentException] should be thrownBy TombstoneCleanupSettings(batchPause = -1.second)
    TombstoneCleanupSettings(sweepInterval = 1.millisecond, batchPause = Duration.Zero)
