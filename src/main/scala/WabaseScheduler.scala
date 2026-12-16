package org.wabase

import com.typesafe.config.{Config, ConfigValueType}
import com.typesafe.scalalogging.Logger
import org.apache.pekko.actor.{Actor, ActorRef, ActorSystem, Cancellable, Props}
import org.slf4j.LoggerFactory
import org.wabase.WabaseScheduler.{JobNotFound, JobQueued, JobRunning, JobStarted, Messages, Tick}
import org.tresql._
import org.wabase.AppMetadata.Action
import org.wabase.ds.PoolName

import scala.collection.mutable
import scala.concurrent.{ExecutionContext, Future}
import scala.concurrent.duration._
import scala.jdk.CollectionConverters._
import scala.language.existentials
import scala.util.control.NonFatal
import scala.util.{Failure, Success}

class WabaseScheduler(wabase: AppBase[_], system: ActorSystem) extends Loggable {
  def init(): Future[Any] = {
    val jobStatusController = createJobStatusController
    val jobStatusLogger = createJobStatusLogger
    if (config.getBoolean("app.job.clean-jobs-on-start"))
      jobStatusController.init()
    val wabaseJobActor = if (config.getIsNull("app.job.actor")) null else try {
      val jobActorClass = Class.forName(config.getString("app.job.actor"))
      system.actorOf(Props(jobActorClass, wabase, this, jobStatusController, jobStatusLogger), config.getString("app.job.actor-name"))
    } catch {
      case NonFatal(ex) => throw new RuntimeException(s"Failed to start job actor", ex)
    }
    if (!config.getIsNull("app.job.scheduler-initializer")) {
      if (wabaseJobActor != null) {
        invokeFunction(config.getString("app.job.scheduler-initializer"), Seq(
          (classOf[AppBase[_]], () => wabase),
          (classOf[ActorSystem], () => system),
          (classOf[ActorRef], () => wabaseJobActor),
        ))(system.dispatcher)
      } else logger.warn("Cannot schedule jobs, see that parameter app.job.actor is not null")
    }
    runOnStartJobs()
  }

  protected def onStartJobs: Seq[String] = WabaseScheduler.onStartJobNames(config)

  /** Starts all on-start jobs in parallel. Failure of each job is reported with [[onStartJobFailed]] when
    * it happens. Result fails if any job fails, other jobs are not affected. Result reports one failure only,
    * and when it fails depends on scala version - on the first failure (scala 2.13, 3) or
    * when the jobs before the failed one have completed (scala 2.12).
    */
  protected def runOnStartJobs(): Future[Any] = {
    val jobNames = onStartJobs
    if (jobNames.nonEmpty) {
      implicit val ec: ExecutionContext = system.dispatcher
      Future.sequence(jobNames.map { jobName =>
        val run = doJob(jobName, Map())
        run.failed.foreach { error =>
          try onStartJobFailed(jobName, error)
          catch { case NonFatal(e) => logger.error(s"Failed to report on-start job '$jobName' failure", e) }
        }
        run
      }: Seq[Future[Any]])
    } else Future.successful(NoResult)
  }

  /** Called when on-start job fails, independently of other on-start jobs. Logs the error. */
  protected def onStartJobFailed(jobName: String, error: Throwable): Unit =
    logger.error(s"On-start job '$jobName' failed", error)

  def doJob(jobName: String, params: Map[String, Any]): Future[Any] = {
    try invokeFunction(WabaseScheduler.executor, Seq(
      (classOf[String], () => jobName),
      (classOf[Map[String, Any]], () => params),
      (classOf[AppBase[_]], () => wabase),
      (classOf[ActorSystem], () => system),
    ))(system.dispatcher) match {
      case f: Future[_] => f
      case x => Future.successful(x)
    } catch { case NonFatal(e) => Future.failed(e) }
  }

  @annotation.nowarn("msg=Manifest")
  protected def createJobStatusController: WabaseJobStatusController =
    getObjectOrNewInstance[WabaseJobStatusController](
      config, "app.job.status-controller", "job status controller",
      Seq(wabase.dbAccess), Seq(classOf[DbAccess])
    )

  @annotation.nowarn("msg=Manifest")
  protected def createJobStatusLogger: WabaseJobStatusLogger =
    getObjectOrNewInstance[WabaseJobStatusLogger](
      config, "app.job.status-logger", "job status logger",
      Seq(wabase.dbAccess), Seq(classOf[DbAccess])
    )
}

object WabaseScheduler {
  /** Message sent to WabaseJobActor to ask to start job execution */
  case class Tick(jobName: String, params: Map[String, Any])
  sealed trait Messages
  /** message to inform sender that job has been started */
  case object JobStarted extends Messages
  /** Job will run after the current run. Added to the queue, or the same parameters were already waiting. */
  case object JobQueued extends Messages
  /** Job was not started and was not queued. It is already running and the queue is disabled or full.
    * The default database queue stores a request when another node holds the running lock.
    * The in-memory queue rejects that request.
    */
  case object JobRunning extends Messages
  /** message to inform sender that no such job exists */
  case object JobNotFound extends Messages

  def loggerName(jobName: String): String = s"job.$jobName"

  /** Job names from app.job.on-start-job - null, a string of names separated by whitespace or comma, or a list */
  def onStartJobNames(conf: Config): Seq[String] = {
    val key = "app.job.on-start-job"
    if (conf.getIsNull(key)) Nil
    else conf.getValue(key).valueType match {
      case ConfigValueType.STRING => conf.getString(key).split("[\\s,]+").filter(_ != "").toList
      case _                      => conf.getStringList(key).asScala.toList
    }
  }

  /** Job executor function - see app.job.executor parameter */
  lazy val executor: String =
    if (config.getIsNull("app.job.executor"))
      sys.error("Configuration parameter 'app.job.executor' cannot be null")
    else config.getString("app.job.executor")

  private val nameValidator = config.getString("app.job.name-validator")
  // same thread execution context for synchronous function invocation,
  // can be replaced with ExecutionContext.parasitic when scala 2.12 support is dropped
  private val syncEc: ExecutionContext = ExecutionContext.fromExecutor((r: Runnable) => r.run())

  def isJobNameValid(jobName: String, params: Map[String, Any])(wabase: AppBase[_]): Boolean =
    invokeFunction(nameValidator, Seq(
      (classOf[String], () => jobName),
      (classOf[Map[String, Any]], () => params),
      (classOf[AppBase[_]], () => wabase),
    ))(syncEc) match {
      case b: Boolean => b
      case x => sys.error(s"Job name validator '$nameValidator' must return Boolean, got '$x'")
    }

  def isJobDefined(jobName: String)(wabase: AppBase[_]): Boolean =
    wabase.qe.viewDefOption(jobName).isDefined

  def doJob(jobName: String, params: Map[String, Any])(wabase: AppBase[_], as: ActorSystem): Future[Any] = {
    val qe = wabase.qe
    val job = qe.viewDef(jobName)
    val dbAccess = wabase.dbAccess
    val loggerName = WabaseScheduler.loggerName(job.name)

    val resourcesFactory: ResourcesFactory = {
      val resTempl = dbAccess
        .withDbAccessLogger(dbAccess.tresqlResources.resourcesTemplate, loggerName)
      ResourcesFactory(dbAccess.initResources, dbAccess.closeResources)(resTempl)
    }
    implicit val executionContext: ExecutionContext = as.dispatcher
    implicit val actorSystem: ActorSystem = as
    val logger = Logger(LoggerFactory.getLogger(loggerName))

    qe.QuereaseAction(job.name, Action.Job, params, Map())(
        resourcesFactory, httpReq = null, qio = wabase.qio,
        fileStreamers = wabase.fileStreamers,
        httpClients = wabase.httpClients,
        msgProviders = wabase.msgProviders,
        parameterProvider = wabase.injectionParametersProvider, logger)
      .run(executionContext, actorSystem)
      .flatMap { res =>
        // consume result in the case QuereaseResultWithCleanup is returned
        qe.consumeResult(res)(QuereaseResources()(
          resourcesFactory, executionContext, actorSystem,
          httpReq = null, wabase.qio, wabase.fileStreamers,
          wabase.httpClients, wabase.msgProviders, wabase.injectionParametersProvider,
          logger,
        ))
      }
  }
}

/** Waiting runs of one job name. The run in progress is not stored here.
  *
  * At most `maxSize` entries. [[offer]] does not add parameters equal (`==`) to
  * ones already waiting. A `maxSize` of zero or less stores nothing.
  *
  * Not thread-safe. [[WabaseJobActor]] keeps one instance per job name and uses it
  * from the actor thread only.
  */
class WabaseJobQueue(val maxSize: Int) {
  private val pending = mutable.ListBuffer.empty[Map[String, Any]]

  def size: Int = pending.size

  /** `Queued` when added, `Duplicate` when equal parameters are already waiting,
    * `Full` when `maxSize` distinct runs are already waiting, `Disabled` when
    * `maxSize` is zero or less.
    */
  def offer(params: Map[String, Any]): WabaseJobQueue.Result =
    if (maxSize <= 0) WabaseJobQueue.Disabled
    else if (pending.exists(_ == params)) WabaseJobQueue.Duplicate
    else if (pending.size >= maxSize) WabaseJobQueue.Full
    else {
      pending += params
      WabaseJobQueue.Queued
    }

  /** Put `params` at the front. Does not apply `maxSize`. A duplicate already waiting is left in place.
    * Used to put back a run that was taken out and could not be started.
    */
  def offerFront(params: Map[String, Any]): Unit =
    if (!pending.exists(_ == params))
      pending.insert(0, params)

  def poll(): Option[Map[String, Any]] =
    if (pending.isEmpty) None
    else Some(pending.remove(0))
}

object WabaseJobQueue {
  sealed trait Result
  case object Queued extends Result
  case object Duplicate extends Result
  case object Full extends Result
  case object Disabled extends Result
}

/** Builds the per-job-name queue used by [[WabaseJobActor]].
  *
  * Configure with `app.job.queue`. The default, [[WabaseDbJobQueueFactory]],
  * stores waiting runs in `cron_job_queue` so another node can start them.
  * [[InMemoryWabaseJobQueueFactory]] keeps them on this node.
  */
trait WabaseJobQueueFactory {
  def create(jobName: String, maxSize: Int): WabaseJobQueue
  /** Queue a request when another node holds the running lock, instead of rejecting it. */
  def acceptsWhenLockHeldElsewhere: Boolean = false
  /** Job names that have a waiting run. Empty for the in-memory queue. */
  def pendingJobNames: Seq[String] = Nil
}

/** In-memory queues. One [[WabaseJobQueue]] per job name, on this node only. */
class InMemoryWabaseJobQueueFactory extends WabaseJobQueueFactory {
  def create(jobName: String, maxSize: Int): WabaseJobQueue = new WabaseJobQueue(maxSize)
}

/** Receives [[WabaseScheduler.Tick]] and runs the job.
  *
  * One instance of a job name runs at a time. Further ticks for that name, while this
  * actor is running it, are kept in a queue of at most `app.job.queue-size`
  * waiting runs (the run in progress does not take a slot). Equal parameters already
  * waiting are not added again. `0` disables the queue. When the running job finishes,
  * the oldest waiting run of that name is started. Different job names run independently.
  *
  * `app.job.queue` chooses the queue. The default stores it in the database and
  * queues a request while another node holds the running lock, so whichever node
  * is free can run it. Nodes also look for waiting runs every
  * `app.job.queue-poll-interval`. [[InMemoryWabaseJobQueueFactory]] keeps the
  * queue on this node: a tick is queued only while this actor is already
  * executing that job name, and a running lock held on another node is rejected.
  */
class WabaseJobActor(
  wabase: AppBase[_],
  scheduler: WabaseScheduler,
  jobStatusController: WabaseJobStatusController,
  jobStatusLogger: WabaseJobStatusLogger,
) extends Actor {

  private lazy val configuredJobQueueSize: Int = math.max(0, config.getInt("app.job.queue-size"))

  /** Maximum waiting runs per job name. `0` disables the queue. */
  protected def jobQueueSize: Int = configuredJobQueueSize

  /** How often to look for database-queued runs. `0` disables polling. */
  protected def queuePollInterval: FiniteDuration = {
    val key = "app.job.queue-poll-interval"
    if (config.getIsNull(key)) Duration.Zero
    else {
      val interval = toFiniteDuration(config.getDuration(key))
      if (interval < Duration.Zero) Duration.Zero else interval
    }
  }

  @annotation.nowarn("msg=Manifest")
  private def loadJobQueueFactory: WabaseJobQueueFactory = {
    val key = "app.job.queue"
    if (config.getIsNull(key) ||
        config.getString(key) == classOf[InMemoryWabaseJobQueueFactory].getName)
      new InMemoryWabaseJobQueueFactory
    else
      getObjectOrNewInstance[WabaseJobQueueFactory](
        config, key, "job queue",
        Seq(wabase.dbAccess), Seq(classOf[DbAccess]))
  }

  private lazy val configuredJobQueueFactory: WabaseJobQueueFactory = loadJobQueueFactory

  /** Queue implementation. Tests supply a factory that shares one database. */
  protected def jobQueueFactory: WabaseJobQueueFactory = configuredJobQueueFactory

  private val running = mutable.Set.empty[String]
  private val queues = mutable.Map.empty[String, WabaseJobQueue]
  private var queueDrain: Option[Cancellable] = None

  private case class JobFinished(jobName: String)
  /** Wake this actor to start waiting runs stored in the shared queue. */
  protected case object DrainJobQueue

  override def preStart(): Unit = {
    context.system.log.info(s"Wabase job control actor started...")
    if (jobQueueSize > 0 && jobQueueFactory.acceptsWhenLockHeldElsewhere) {
      val interval = queuePollInterval
      context.system.log.info(
        s"Database job queue enabled, at most $jobQueueSize waiting runs per job" +
          (if (interval > Duration.Zero) s", poll interval $interval" else ", polling disabled"))
      self ! DrainJobQueue
      if (interval > Duration.Zero)
        queueDrain = Some(context.system.scheduler.scheduleAtFixedRate(
          interval, interval, self, DrainJobQueue)(context.dispatcher, Actor.noSender))
    }
  }

  override def receive: Receive = {
    case Tick(jobName, params) =>
      val replyTo = sender()
      val reply =
        if (WabaseScheduler.isJobNameValid(jobName, params)(wabase)) accept(jobName, params)
        else JobNotFound
      replyTo ! reply
    case JobFinished(jobName) =>
      running -= jobName
      tryStartQueued(jobName)
    case DrainJobQueue =>
      drainWaitingJobs()
  }

  override def postStop(): Unit = {
    queueDrain.foreach(_.cancel())
    context.system.log.info(s"Wabase job control actor stopped")
  }

  private def drainWaitingJobs(): Unit =
    try {
      jobQueueFactory.pendingJobNames.foreach { name =>
        try tryStartQueued(name)
        catch {
          case NonFatal(e) =>
            context.system.log.error(e, s"Failed to start queued job '$name'")
        }
      }
    } catch {
      case NonFatal(e) =>
        context.system.log.error(e, "Failed to read the job queue")
    }

  private def queueFor(jobName: String): WabaseJobQueue =
    queues.getOrElseUpdate(jobName, jobQueueFactory.create(jobName, jobQueueSize))

  private def accept(jobName: String, params: Map[String, Any]): Messages = {
    val stableParams = params.toMap
    if (jobQueueFactory.acceptsWhenLockHeldElsewhere)
      acceptShared(jobName, stableParams)
    else acceptLocal(jobName, stableParams)
  }

  /** In-memory queue. A lock held on another node is not queued. */
  private def acceptLocal(jobName: String, params: Map[String, Any]): Messages =
    if (running.contains(jobName))
      replyFor(jobName, queueFor(jobName).offer(params))
    else queues.get(jobName).filter(_.size > 0) match {
      case Some(q) =>
        val offered = q.offer(params)
        tryStartQueued(jobName) match {
          case Some(started) if started == params => JobStarted
          case _ => replyFor(jobName, offered)
        }
      case None =>
        startNow(jobName, params)
    }

  /** Database queue. A lock held on another node is queued, and this node starts
    * the oldest waiting run when it is free.
    */
  private def acceptShared(jobName: String, params: Map[String, Any]): Messages = {
    val q = queueFor(jobName)
    if (running.contains(jobName))
      replyFor(jobName, q.offer(params))
    else if (q.maxSize <= 0)
      startNow(jobName, params)
    else {
      val offered = q.offer(params)
      tryStartQueued(jobName) match {
        case Some(started) if started == params => JobStarted
        case _ => replyFor(jobName, offered)
      }
    }
  }

  private def replyFor(jobName: String, offered: WabaseJobQueue.Result): Messages = offered match {
    case WabaseJobQueue.Queued =>
      context.system.log.info(
        s"Job '$jobName' queued (${queueFor(jobName).size} of $jobQueueSize waiting)")
      JobQueued
    case WabaseJobQueue.Duplicate =>
      context.system.log.debug(s"Job '$jobName' with the same parameters is already queued")
      JobQueued
    case WabaseJobQueue.Full =>
      context.system.log.info(
        s"Job '$jobName' queue is full ($jobQueueSize), request not queued")
      JobRunning
    case WabaseJobQueue.Disabled =>
      JobRunning
  }

  /** Start the oldest waiting run, if this actor is not already running `jobName`.
    * A run taken from the queue is put back when it cannot be started.
    */
  private def tryStartQueued(jobName: String): Option[Map[String, Any]] =
    if (running.contains(jobName)) None
    else queueFor(jobName).poll() match {
      case None => None
      case Some(params) =>
        val started =
          try startNow(jobName, params)
          catch { case NonFatal(e) =>
            context.system.log.error(e, s"Failed to start queued job '$jobName'")
            JobRunning
          }
        started match {
          case JobStarted => Some(params)
          case _ =>
            try queueFor(jobName).offerFront(params)
            catch { case NonFatal(e) =>
              context.system.log.error(e, s"Failed to put job '$jobName' back on the queue")
            }
            None
        }
    }

  private def startNow(jobName: String, params: Map[String, Any]): Messages =
    if (running.contains(jobName)) JobRunning
    else if (jobStatusController.acquireIsRunningLock(jobName)) {
      running += jobName
      val uuid = java.util.UUID.randomUUID().toString
      jobStatusLogger.jobStarted(uuid, jobName)
      val rF =
        try scheduler.doJob(jobName, params)
        catch { case NonFatal(e) => Future.failed(e) }
      rF.onComplete { result =>
        try result match {
          case Success(value) =>
            val details = value match {
              case s: String => s
              case StringResult(s) => s
              case _ => null
            }
            jobStatusController.updateCronJobStatus(jobName, "SUCC", details)
            jobStatusLogger.jobFinished(uuid, jobName, "SUCC", details)
          case Failure(e) =>
            jobStatusController.updateCronJobStatus(jobName, "ERR", e.getMessage)
            jobStatusLogger.jobFinished(uuid, jobName, "ERR", e.getMessage, e)
        } finally self ! JobFinished(jobName)
      }(context.dispatcher)
      JobStarted
    } else JobRunning
}

/** Controls whether a job may start and records its outcome.
  *
  * [[WabaseJobActor]] calls [[acquireIsRunningLock]] before running a job and
  * [[updateCronJobStatus(name:String,status:String,details:String)* updateCronJobStatus]]
  * when it finishes. Configure the implementation with
  * `app.job.status-controller`.
  */
trait WabaseJobStatusController {
  /** Called on scheduler start when `app.job.clean-jobs-on-start` is true. */
  def init(): Unit
  /** Try to take the running lock for `name`. `true` — start the job; `false` — already running. */
  @annotation.nowarn("cat=deprecation")
  def acquireIsRunningLock(name: String): Boolean = acquireIsRunnningLock(name)
  @deprecated("Use acquireIsRunningLock instead", "9.0.0")
  def acquireIsRunnningLock(name: String): Boolean = acquireIsRunningLock(name)
  /** Record job outcome. `status` is `"success"` or `"error"` (aliases `"SUCC"`, `"ERR"`). */
  @deprecated("Use updateCronJobStatus(name, status, details) instead", "9.0.0")
  def updateCronJobStatus(name: String, status: String): Unit =
    updateCronJobStatus(name, status, null)
  /** Record job outcome with optional details (last success or error details). */
  def updateCronJobStatus(name: String, status: String, details: String): Unit
}

/** Database lock and status for jobs that may run on more than one node.
  *
  * Uses table `cron_job_status` (pool `app.job.job-status-cp`). A job starts only
  * if its status is not `running`, or the `running` lock is older than `app.job.max-time`
  * (node died without releasing it). Status values stored are `running`, `success`
  * and `error`. Legacy codes `RUN`, `SUCC` and `ERR` are accepted and stored as
  * those values.
  *
  * [[init]] deletes rows whose status is not `running`. For a single node with no
  * need for this table, use [[NoOpWabaseJobStatusController]]. For the previous
  * table schema (`cron_name`, `RUN` / `SUCC` / `ERR`), use
  * [[LegacyWabaseJobStatusController]]. Job run history is recorded by
  * [[WabaseJobStatusLogger]].
  */
class DefaultWabaseJobStatusController(dbAccess: DbAccess) extends WabaseJobStatusController with Loggable {

  val job_max_time = config.getDuration("app.job.max-time").toSeconds
  val jobStatusCp  = PoolName(config.getString("app.job.job-status-cp"))

  override def loggerName: String = "wabase.job-status-controller"

  private def db[A]: (Resources => A) => A =
    dbAccess.newTransaction(
      poolName = jobStatusCp,
      template = dbAccess.withDbAccessLogger(
        dbAccess.tresqlResources.resourcesTemplate,
        loggerName
      )
    )

  private def storedJobStatus(status: String): String = status match {
    case "running" | "RUN"  => "running"
    case "success" | "SUCC" => "success"
    case "error"   | "ERR"  => "error"
    case other =>
      throw new IllegalArgumentException(
        s"Unsupported job status '$other'. Use running, success, error (or RUN, SUCC, ERR).")
  }

  def init(): Unit = db { implicit res =>
    Query("-cron_job_status[status != 'running']")
  }

  /** Truncate job status details to 2000 characters. `null` is left unchanged. */
  protected def trimDetails(details: String): String =
    if (details == null || details.length <= 2000) details
    else details.substring(0, 2000)

  override def updateCronJobStatus(name: String, status: String, details: String): Unit = db {
    implicit res =>
      lazy val trimmedDetails = trimDetails(details)
      storedJobStatus(status) match {
        case "success" =>
          Query(
            """=cron_job_status[job_name = ?]
              |{ status, last_run_status, last_success_time, last_success_details, success_count }
              |[ 'success', 'success', now(), ?, success_count + 1 ]""".stripMargin, name, trimmedDetails)
        case "error" =>
          Query(
            """=cron_job_status[job_name = ?]
              |{ status, last_run_status, last_error_time, last_error_details, error_count }
              |[ 'error', 'error', now(), ?, error_count + 1 ]""".stripMargin, name, trimmedDetails)
        case "running" =>
          Query(
            """=cron_job_status[job_name = ?]
              |{ status, last_start_time }
              |[ 'running', now() ]""".stripMargin, name)
      }
  }

  override def acquireIsRunningLock(name: String): Boolean = db { implicit res =>
    Query(
      """+cron_job_status
        |{job_name, stats_since, status}
        |{?, now(), 'success'}
        |[!(cron_job_status existing[job_name = ?])]""".stripMargin, name, name)
    // Single statement to do it properly - for 'Read Committed' transaction isolation level (default in postgres)
    // Because of multiple nodes and shutdowns - ignore 'running' lock held for too long:
    if (Query(s"""=cron_job_status[
                    job_name = ? &
                    (status != 'running' | last_start_time < now() - seconds_to_interval($job_max_time))
                  ] {status, last_start_time, start_count} ['running', now(), start_count + 1]""", name)
      .affectedRowCount > 0)
      true
    else {
      Query("=cron_job_status[job_name = ?]{collision_count}[collision_count + 1]", name)
      false
    }
  }

  @deprecated("Use acquireIsRunningLock instead", "9.0.0")
  override def acquireIsRunnningLock(name: String): Boolean = acquireIsRunningLock(name)
}

/** Previous `cron_job_status` schema (`cron_name`, status `RUN` / `SUCC` / `ERR`).
  *
  * Uses table `cron_job_status` (pool `app.job.job-status-cp`). A job starts only
  * if its status is not `RUN`, or the `RUN` lock is older than `app.job.max-time`
  * (node died without releasing it).
  *
  * [[init]] deletes rows whose status is not `RUN`. For the current table schema,
  * use [[DefaultWabaseJobStatusController]].
  */
class LegacyWabaseJobStatusController(dbAccess: DbAccess) extends WabaseJobStatusController with Loggable {

  val job_max_time = config.getDuration("app.job.max-time").toSeconds
  val jobStatusCp  = PoolName(config.getString("app.job.job-status-cp"))

  override def loggerName: String = "wabase.job-status-controller"

  private def db[A]: (Resources => A) => A =
    dbAccess.newTransaction(
      poolName = jobStatusCp,
      template = dbAccess.withDbAccessLogger(
        dbAccess.tresqlResources.resourcesTemplate,
        loggerName
      )
    )

  def init(): Unit = db { implicit res =>
    Query("-cron_job_status[status != 'RUN']")
  }

  def updateCronJobStatus(name: String, status: String, details: String): Unit = db {
    implicit res => status match {
      case "SUCC" =>
        Query(
          """=cron_job_status[cron_name = ?]
            |{ status, report_time, succ_down_count }
            |[ ?, now(), succ_down_count + 1 ]""".stripMargin, name, status)
      case "ERR" =>
        Query(
          """=cron_job_status[cron_name = ?]
            |{ status, report_time, err_down_count }
            |[ ?, now(), err_down_count + 1 ]""".stripMargin, name, status)
      case _ =>
        Query("=cron_job_status[cron_name = ?]{status, report_time}[?, now()]", name, status)
    }
  }

  override def acquireIsRunningLock(name: String): Boolean = db { implicit res =>
    Query(
      """+cron_job_status
        |{id, cron_name, status, report_time}
        |{nextval('seq'), ?, 'SUCC', now()}
        |[!(cron_job_status existing[cron_name = ?])]""".stripMargin, name, name)
    // Single statement to do it properly - for 'Read Committed' transaction isolation level (default in postgres)
    // Because of multiple nodes and shutdowns - ignore 'RUN' lock held for too long:
    if (Query(s"""=cron_job_status[
                    cron_name = ? &
                    (status != 'RUN' | report_time < now() - seconds_to_interval($job_max_time))
                  ] {status, report_time, up_count} ['RUN', now(), up_count + 1]""", name)
      .affectedRowCount > 0)
      true
    else {
      Query("=cron_job_status[cron_name = ?]{collision_count}[collision_count + 1]", name)
      false
    }
  }

  @deprecated("Use acquireIsRunningLock instead", "9.0.0")
  override def acquireIsRunnningLock(name: String): Boolean = acquireIsRunningLock(name)
}

/** Always allows the job to start and does not record status.
  *
  * No lock and no `cron_job_status` table. Use when jobs run on a single node
  * and overlapping runs are acceptable or prevented by the schedule. Does not
  * stop the same job from overlapping on this node if a new tick arrives while
  * a previous run is still in progress — use [[DefaultWabaseJobStatusController]]
  * or synchronization when a job must not overlap.
  *
  * Enable with:
  * {{{
  * app.job.status-controller = org.wabase.NoOpWabaseJobStatusController
  * app.job.clean-jobs-on-start = false
  * }}}
  */
class NoOpWabaseJobStatusController extends WabaseJobStatusController {
  def init(): Unit = ()
  override def acquireIsRunningLock(name: String): Boolean = true
  def updateCronJobStatus(name: String, status: String, details: String): Unit = ()
}

/** Records each job run. [[WabaseJobActor]] calls [[jobStarted]] after taking the
  * running lock and
  * [[jobFinished(uuid:String,name:String,status:String,details:String,error:Throwable)* jobFinished]]
  * when the job completes. Configure with `app.job.status-logger`.
  */
trait WabaseJobStatusLogger extends Loggable {
  override def loggerName: String = "wabase.job-status-logger"
  def jobStarted(uuid: String, name: String): Unit =
    logger.info(name + " started")
  def jobFinished(uuid: String, name: String, status: String, details: String): Unit =
    jobFinished(uuid, name, status, details, null)
  def jobFinished(uuid: String, name: String, status: String, details: String, error: Throwable): Unit = {
    if (error != null)
      logger.error(name, error)
    status match {
      case "ERR" | "error" =>
        logger.info(name + " failed")
      case _ =>
        logger.info(name + " completed")
    }
  }
}

/** Writes job runs to `cron_job_history` (pool `app.job.job-status-cp`).
  *
  * Columns: `uuid`, `job_name`, `start_time`, `end_time`, `status`, `details`.
  * Status values stored are `running`, `success` and `error`. Legacy codes
  * `RUN`, `SUCC` and `ERR` are accepted and stored as those values. Details are
  * trimmed to 2000 characters.
  */
class WabaseJobStatusHistoryLogger(dbAccess: DbAccess) extends WabaseJobStatusLogger {

  val jobStatusCp = PoolName(config.getString("app.job.job-status-cp"))

  private def db[A]: (Resources => A) => A =
    dbAccess.newTransaction(
      poolName = jobStatusCp,
      template = dbAccess.withDbAccessLogger(
        dbAccess.tresqlResources.resourcesTemplate,
        loggerName
      )
    )

  private def storedJobStatus(status: String): String = status match {
    case "running" | "RUN"  => "running"
    case "success" | "SUCC" => "success"
    case "error"   | "ERR"  => "error"
    case other =>
      throw new IllegalArgumentException(
        s"Unsupported job status '$other'. Use running, success, error (or RUN, SUCC, ERR).")
  }

  /** Truncate job status details to 2000 characters. `null` is left unchanged. */
  protected def trimDetails(details: String): String =
    if (details == null || details.length <= 2000) details
    else details.substring(0, 2000)

  override def jobStarted(uuid: String, name: String): Unit = {
    super.jobStarted(uuid, name)
    db { implicit res =>
      Query("+cron_job_history{uuid, job_name, start_time, status}{?, ?, now(), 'running'}", uuid, name)
    }
  }

  override def jobFinished(uuid: String, name: String, status: String, details: String, error: Throwable): Unit = {
    super.jobFinished(uuid, name, status, details, error)
    db { implicit res =>
      Query(
        """=cron_job_history[uuid = ?]
          |{end_time, status, details}[now(), ?, ?]""".stripMargin,
        uuid, storedJobStatus(status), trimDetails(details))
    }
  }
}

/** Does not record job run history. Default [[WabaseJobStatusLogger]]. */
class NoOpWabaseJobStatusLogger extends WabaseJobStatusLogger
