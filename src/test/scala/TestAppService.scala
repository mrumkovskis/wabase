package org.wabase

import ch.qos.logback.classic.spi.ILoggingEvent
import ch.qos.logback.core.boolex.EventEvaluatorBase
import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.http.scaladsl.model.{HttpRequest, HttpResponse}
import org.wabase.DeferredControl.{DeferredContext, DeferredStorage}
import org.wabase.WabaseService.Wabase

import scala.concurrent.Future

object TestDbAccess extends DbAccess with QuereaseProvider with Loggable {
  override protected def tresqlMetadata = DefaultAppQuerease.tresqlMetadata
}

trait TestApp extends AppBase[WabaseUser] with NoAudit[WabaseUser] with PostgreSqlConstraintMessage
  with DbAccessDelegate with AppFileStreamer[WabaseUser] with Marshalling with AppProvider[WabaseUser] with AppConfig {
  override protected def initQuerease = new TestQuerease("/no-metadata.yaml")
  override def dbAccessDelegate: DbAccess = TestDbAccess
  override def useLegacyFlow(viewName: String, actionName: String): Boolean = viewName endsWith "_legacy_flow"
  override def check[C <: RequestContext[_]](ctx: C, clazz: Class[_]): Unit = {}
  override def relevant[C <: RequestContext[_]](ctx: C, clazz: Class[_]) = ctx
  // Members declared in org.wabase.AppProvider
  override type App = AppBase[WabaseUser]
  override protected def initApp: App = this
}

object TestAuthorization extends WabaseAuthorization {
  override def hasRole(wabase: Wabase, user: WabaseUser, roles: Set[String]): Future[Boolean] =
    Future.successful(user != null && user.roles.intersect(roles).nonEmpty)
}

object TestApp extends TestApp

object TestAppService {
  /** No database. Suites that do not create `deferred_request` still start a cleanup actor. */
  private val idleDeferredStorage: DeferredStorage = new DeferredStorage {
    override def registerDeferredRequest(ctx: DeferredContext): DeferredContext = ctx
    override def registerDeferredStatus(ctx: DeferredContext): DeferredContext = ctx
    override def registerDeferredResult(ctx: DeferredContext): Future[DeferredContext] =
      Future.successful(ctx)
    override def getUserDeferredStatuses(userIdString: String): Iterable[DeferredContext] = Nil
    override def cleanupDeferredRequests: Int = 0
    override def getDeferredRequest(hash: String, userIdString: String): Option[DeferredContext] = None
    override def getDeferredResult(hash: String, userIdString: String): Option[HttpResponse] = None
    override def getDeferredHttpRequest(hash: String, userIdString: String): Option[HttpRequest] = None
  }
}

/** Detects expected error messages to hide when running tests */
class TestAppLogMessageNoiseDetector extends EventEvaluatorBase[ILoggingEvent] {
  private val badStartsWith = Set(
    "[GET /error]",
    "[GET /public/querease_action_exception]",
    // WabaseServiceSpecs tresql handler args fail on purpose
    "[GET /tresql-arg/iterator]",
    "[GET /tresql-arg/dto-many]",
    // DeferredTests deferred handler throws on purpose
    "[GET /exception]",
    // DeferredTests deferred module not configured on purpose
    "[GET /module/no_module/1]",
    // WabaseServiceSpecs request handler with invalid max content size on purpose
    "[POST /req-size-limit/invalid]",
    // WabaseServiceSpecs request timeout handler without Timeout-Access header on purpose
    "request timeout 30s is specified, however no request-timeout http header is set",
    "Error during processing of request: 'Action: extract_parts_test2.insert",
    "request timeout is defined for view person_health, however",
    "Failed to release savepoint on db connection",
    "Failed to roll back savepoint on db connection",
    "Job definition for schedule missing_job not found",
    "Job 'test_job1' interval 0",
    "Job 'no_interval_job' has no interval",
    "No app.job.schedules configured",
    // KafkaProviderSpecs, MsgOpsSpecs read undecodable messages with decode-error = skip intentionally
    "Kafka provider 'main': message skipped. Failed to decode message value at ",
    // BufferedAuditSpecs completes reader source intentionally
    "Audit message reader of topic 'audit-completes', group 'audit' completed",
    // CmdOpsSpecs does not consume cmd output intentionally
    "cmd output not consumed within 3 seconds, killing 'sh'",
  )
  /** (starts with, contains) pairs, for messages too general to be hidden by start alone */
  private val badStartsWithContaining = Seq(
    // FsStorageSpecs reads missing files intentionally
    "Error during preStart in [org.apache.pekko.stream.impl.io.FileSource" -> "/fs-storage-specs",
    // MultiPoolTest late_init pool db does not exist at startup intentionally
    "Error initializing Db connection pool for " -> "jdbc:hsqldb:mem:late_init;ifexists=true",
    // FileUploadSpecs corrupts stored file intentionally
    "Stored file " -> " is corrupt or not accessible, storing uploaded file anew",
  )
  /** (message starts with, throwable message contains) pairs */
  private val badStartsWithThrowableContaining = Seq(
    // DeferredTests deferred handler response entity stream fails on purpose
    "Failed to marshal deferred result" -> "Deferred test marshalling error",
    // DeferredTests deferred storage fails to store result on purpose
    "Failed to store deferred result" -> "Deferred result storage error",
  )
  // BorerNestedArraysTransformerSpecs fails the stream on purpose.
  private val transformerSpecThreadPrefix = "borer-nested-arrays-transformer-specs"
  private val transformerSpecSnippets = List(
    "JSON String longer than configured maximum of 1048576 characters",
    "Array length 2 is greater than the configured maximum of 1",
  )
  /** Job specs (e.g. OnStartJobSpecs) fail jobs on purpose with RuntimeException("boom...") */
  private def isIntentionalBoom(event: ILoggingEvent): Boolean = {
    val t = event.getThrowableProxy
    t != null && t.getClassName == "java.lang.RuntimeException" &&
      t.getMessage != null && t.getMessage.startsWith("boom")
  }
  override def evaluate(event: ILoggingEvent): Boolean = {
    val msg = event.getFormattedMessage
    isIntentionalBoom(event) || msg != null && (
      badStartsWith.exists(msg.startsWith) ||
      badStartsWithContaining.exists { case (start, part) => msg.startsWith(start) && msg.contains(part) } ||
      badStartsWithThrowableContaining.exists { case (start, part) =>
        msg.startsWith(start) && event.getThrowableProxy != null &&
          event.getThrowableProxy.getMessage != null && event.getThrowableProxy.getMessage.contains(part)
      } ||
      (event.getThreadName != null &&
        event.getThreadName.startsWith(transformerSpecThreadPrefix) &&
        transformerSpecSnippets.exists(msg.contains))
    )
  }
}

class TestAppService(val actorSystem: ActorSystem) extends Execution
    with AppServiceBase[WabaseUser]
    with AppFileServiceBase[WabaseUser]
    with AppConfig
    with AppVersion
    with DefaultAppExceptionHandler[WabaseUser]
    with DefaultWsInitialEventsPublisher
    with ServerNotifications
    with Authentication[WabaseUser]
    with DeferredControl
    with NoServerStatistics
    with Loggable
    with CSRFDefence {
  override type App = TestApp
  override def initApp: App = TestApp
  override def initFileStreamer: TestApp = TestApp
  override def encodeSession(session: Authentication.Session[WabaseUser]): String = ???
  override def decodeSession(session: String) = ???
  override def signInUser = ???
  override def appVersion: String = "TEST"
  // EventBus is one bus for the whole test JVM, and unit tests run in parallel.
  // Configured module "audit" is a shared topic. A graph started here would
  // register DeferredTests requests on this suite's database, which has no
  // deferred_request table. The stream resumes, so each request logs
  // "DeferredGraph crashed" and the tests still pass. DeferredTests opts back in.
  override lazy val deferredModules: Map[String, Int] = Map.empty
  override protected def initDeferredStorage: DeferredStorage = TestAppService.idleDeferredStorage
}

object YamlUtils {
  def parseYamlData(yamlStr: String): Any = {
    import org.snakeyaml.engine.v2.api.LoadSettings
    import org.snakeyaml.engine.v2.api.Load
    import scala.jdk.CollectionConverters._
    def toScalaType(k: String, v: Any): Any = v match {
      case m: java.util.Map[_, _] => m.asScala.map { case (k, v) => (k, toScalaType("" + k, v)) }.toMap
      case a: java.util.ArrayList[_] => a.asScala.map(toScalaType(null, _)).toList
      case d: String if k != null && k.endsWith("date") => java.sql.Date.valueOf(d)
      case t: String if k != null && k.endsWith("time") => java.sql.Timestamp.valueOf(t)
      case x => x
    }
    def stripMargin(s: String) =
      Option(s).map(_.replaceAll("^\\n+", "").split("\\n")).filter(_.nonEmpty).map { parts =>
        (parts.head.indexWhere(_ != ' '), parts)
      }.map { case (idx, parts) => parts.map(s => s substring Math.min(idx, s.length)).mkString("\n") } getOrElse ""
    val loaderSettings = LoadSettings.builder()
      .setLabel("test data")
      .setAllowDuplicateKeys(false)
      .build()
    toScalaType(null, new Load(loaderSettings).loadFromString(stripMargin(yamlStr)))
  }
}
