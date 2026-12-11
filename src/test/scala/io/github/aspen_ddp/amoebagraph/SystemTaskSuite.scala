package io.github.aspen_ddp.amoebagraph

import io.github.aspen_ddp.aspen.client.RegisteredTypeFactory
import io.github.aspen_ddp.aspen.common.metadata.HostId
import io.github.aspen_ddp.aspen.common.network.ExecuteSystemTask
import io.github.aspen_ddp.aspen.common.objects.{Key, KeyValueObjectPointer}
import io.github.aspen_ddp.aspen.compute.ServiceEntry
import io.github.aspen_ddp.aspen.compute.impl.SimpleDurableServiceExecutor
import io.github.aspen_ddp.aspen.compute.systemtask.{SystemTaskExecutorService, SystemTaskRunner}

import scala.concurrent.duration.{Duration, MILLISECONDS}
import scala.concurrent.{ExecutionContext, Future, Promise}

/** A `GraphTestSuite` whose tests run AmoebaGraph's system durable tasks (`VertexCleanupTask`, `IndexBuildTask`) as
  * Aspen's SystemTaskExecutorServiceSuite does: the system task service runs, and a `SystemTaskRunner` executes what
  * it dispatches, as an Aspen host would, once a test hands it the dispatches (`deliverTasks`)
  */
abstract class SystemTaskSuite extends GraphTestSuite:

  /** The system task service runs the tasks */
  override def userTypeFactories: List[RegisteredTypeFactory] =
    SystemTaskExecutorService :: GraphDatabase.typeFactories

  protected def newExecutor(): SimpleDurableServiceExecutor =
    new SimpleDurableServiceExecutor(client, HostId.BootstrapHostId, client.backgroundTaskManager,
      leaseDuration = Duration(2000, MILLISECONDS), renewalInterval = Duration(200, MILLISECONDS),
      minScanInterval = Duration(40, MILLISECONDS), maxScanInterval = Duration(80, MILLISECONDS),
      claimDelayPerService = Duration(0, MILLISECONDS))

  /** The state object of the system task service, which holds the enrolled tasks */
  protected def serviceStatePtr(exec: SimpleDurableServiceExecutor)
                               (using ExecutionContext): Future[KeyValueObjectPointer] =
    exec.servicesTkvl.get(Key(SystemTaskExecutorService.ServiceUUID))
      .map(vs => ServiceEntry.decode(vs.get.value.bytes).statePointer)

  protected def sleep(d: Duration): Future[Unit] =
    val p = Promise[Unit]()
    client.backgroundTaskManager.schedule(d)(p.success(()))
    p.future

  /** Runs `f` with the system task service running and a runner executing what it dispatches */
  protected def withTaskRunner[T](f: SystemTaskRunner => Future[T])(using ExecutionContext): Future[T] =
    SystemTaskExecutorService.reconcilePeriod = Duration(100, MILLISECONDS)
    SystemTaskExecutorService.monitorPeriod = Duration(100, MILLISECONDS)
    SystemTaskExecutorService.firstCheckDelay = Duration(200, MILLISECONDS)
    SystemTaskExecutorService.stallTimeout = Duration(1000, MILLISECONDS)
    val exec = newExecutor()
    val result = serviceStatePtr(exec).flatMap: statePtr =>
      val runner = new SystemTaskRunner(client, statePtr, HostId.BootstrapHostId)
      f(runner).andThen(_ => runner.shutdown())
    result.andThen: _ =>
      exec.shutdown()
      SystemTaskExecutorService.reconcilePeriod = SystemTaskExecutorService.DefaultReconcilePeriod
      SystemTaskExecutorService.monitorPeriod = SystemTaskExecutorService.DefaultMonitorPeriod
      SystemTaskExecutorService.firstCheckDelay = SystemTaskExecutorService.DefaultFirstCheckDelay
      SystemTaskExecutorService.stallTimeout = SystemTaskExecutorService.DefaultStallTimeout

  /** Hands the runner the tasks the service has dispatched since the last call */
  protected def deliverTasks(runner: SystemTaskRunner): Unit =
    net.takeCapturedHostMessages().foreach:
      case m: ExecuteSystemTask => runner.receive(m)
      case _ => ()
