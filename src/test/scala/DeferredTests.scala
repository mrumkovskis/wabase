package org.wabase

import com.typesafe.config.ConfigFactory

import java.io.File
import java.nio.file.Files
import java.util.UUID
import org.apache.pekko.http.scaladsl.model.{ContentTypes, HttpEntity, HttpRequest, HttpResponse, StatusCode, StatusCodes}
import org.apache.pekko.http.scaladsl.model.headers._
import org.apache.pekko.http.scaladsl.server.Directives._
import org.apache.pekko.http.scaladsl.server.ExceptionHandler
import org.apache.pekko.http.scaladsl.server.Route
import org.apache.pekko.http.scaladsl.testkit.ScalatestRouteTest
import org.apache.pekko.stream.scaladsl.Source
import org.apache.pekko.util.ByteString
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.tresql.ThreadLocalResources
import org.wabase.AppServiceBase.AppExceptionHandler._
import org.wabase.ds.{PoolName, QueryTimeout}

import scala.concurrent.Future
import scala.concurrent.duration.{FiniteDuration, SECONDS}
import scala.language.implicitConversions

class DeferredTestException(message: String) extends Exception(message)

object DeferredTestHandlers {
  /** Responds with first path segment and query timeout, i.e. "slow-req:300", "action:none" if timeout not set */
  def deferredEcho(ctx: WabaseRequestContext): String =
    s"${ctx.req.uri.path.tail.head}:${Option(ctx.queryTimeout).map(_.timeoutSeconds.toString).getOrElse("none")}"
  def deferredFault(ctx: WabaseRequestContext): String = throw new BusinessException("fault")
  def deferredException(ctx: WabaseRequestContext): String = throw new DeferredTestException("EXCEPTION!")
  def deferredEmptyResponse: HttpResponse = HttpResponse(StatusCodes.NoContent)
  def deferredMarshallingError(len: String): HttpResponse =
    HttpResponse(status = StatusCodes.OK,
      entity = HttpEntity.Default(contentType = ContentTypes.`text/plain(UTF-8)`,
        contentLength = 1,
        data = Source.fromIterator[ByteString](() => (1 to len.toInt map (ByteString(_))).iterator) ++
          Source.failed[ByteString](new Exception("Deferred test marshalling error"))))
}

class DeferredTests extends AnyFlatSpec with Matchers with TestQuereaseInitializer
  with ScalatestRouteTest with WabaseRouteTest {

  var streamerConfQe: QuereaseProvider with AppFileStreamerConfig = _

  var service: TestAppService = _
  var server: WabaseServer = _
  var serverRoute: HttpRequest => Future[HttpResponse] = _

  var deferredResultFileRootPath: String = _

  implicit val queryTimeout: QueryTimeout = QueryTimeout(10)
  implicit def userToString(user: WabaseUser): String = user.id.toString

  private val deferredTestsDb = "deferred-tests"
  override protected def dbNamePrefix: String = deferredTestsDb
  // row level locking - default table locks cause deadlocks (serialization failure) between concurrent deferred workers
  override protected def customStatements: scala.collection.immutable.Seq[String] =
    super.customStatements :+ "SET DATABASE TRANSACTION CONTROL MVCC"
  override def beforeAll(): Unit = {
    querease = new TestQuerease("/deferred-metadata.yaml") {
      override lazy val defaultCpName = deferredTestsDb
    }
    super.beforeAll()

    val db = new DbAccess with QuereaseProvider with Loggable {
      override val DefaultCp: PoolName = PoolName(deferredTestsDb)
      override val tresqlResources = DeferredTests.this.tresqlThreadLocalResources
      override protected def tresqlMetadata = querease.tresqlMetadata
      override protected def initQuerease: AppQuerease = querease
      override protected def initQuereaseIo: AppQuereaseIo[Dto] = new AppQuereaseIo[Dto](querease)
    }
    deferredResultFileRootPath =
      new File(System.getProperty("java.io.tmpdir"),"deferred-tests/" + UUID.randomUUID().toString).getPath
    val appl = new TestApp {
      override val DefaultCp: PoolName = PoolName(deferredTestsDb)
      override def dbAccessDelegate = db
      override protected def initQuerease = querease
      override lazy val fileStreamerConfig =
        ConfigFactory.parseString(s"""files.root = $deferredResultFileRootPath\nfiles.path-format = days""")
          .withFallback(config.getConfig("file-streamer.deferred-requests"))
          .withFallback(FileStreamerConfig.componentConfs.root)
    }

    streamerConfQe = appl

    def deferredTestExceptionHandler(logger: com.typesafe.scalalogging.Logger) = ExceptionHandler {
      case e: DeferredTestException =>
        logger.debug("Deferred test exception occurred: " + e.getMessage, e)
        complete(StatusCodes.InternalServerError)
    }

    service = new TestAppService(system) {
      override def initApp: App = appl
      override def initFileStreamer = appl
      override lazy val defaultTimeout = FiniteDuration(60, SECONDS)
      // own module name - EventBus is global, server WabaseDeferredControl subscribes to configured modules (audit)
      override lazy val deferredModules = Map("service-audit" -> 2)

      override def listOrGetAction(viewName: String)(
        implicit user: WabaseUser, state: ApplicationState, timeout: QueryTimeout): Route =
        complete(s"$viewName:${timeout.timeoutSeconds}")
      override protected def initDeferredStorage = {
        val wfs = WabaseFileStreamers(Map("deferred-requests" -> new FileStreamer(appl.fileStreamerConfig, app)))
        new DbDeferredStorage(appConfig, dbAccess, wfs, this)(actorSystem) {
          override protected def logDeferredResultMarshallingException(e: Throwable): Unit =
            logger.debug(deferredResultMarshallingExceptionMessage(e), e)
        }
      }
      override lazy val appExceptionHandler =
        deferredTestExceptionHandler(this.logger)
          .withFallback(businessExceptionHandler(this.logger))
    }

    // Wabase server with route handlers. Deferred storage is created by default DbDeferredStorageFactory,
    // which uses app file streamers and app default pool.
    val wabaseApp = new WabaseServer.App(system) { // own actor system, TestWabaseServer.as is shared by other suites
      override val DefaultCp: PoolName = PoolName(deferredTestsDb)
      override implicit def tresqlResources: ThreadLocalResources = DeferredTests.this.tresqlThreadLocalResources
      override protected def initQuerease: AppQuerease = querease
      override implicit lazy val fileStreamers: WabaseFileStreamers = WabaseFileStreamers(Map(
        "deferred-requests" -> new FileStreamer(appl.fileStreamerConfig, this, "wabase.deferred-control")))
    }
    server = TestWabaseServer(wabaseApp, enableDeferredRequests = true)
    serverRoute = TestWabaseServer.response(server)(_)
  }

  override def afterAll(): Unit = {
    super.afterAll()
    val p = new File(deferredResultFileRootPath).toPath
    if (p.toFile.exists)
      Files.walk(p).sorted(java.util.Comparator.reverseOrder()).map[File](_.toFile).forEach(_.delete)
  }

  "The isDeferredPath directive" should "be deferred paths" in {
    val route = service.isDeferredPath(service.extractTimeout {
      timeout => complete(s"defered-timeout:${timeout.timeoutSeconds}")})

    Get("/slow-req") ~> route ~> check {
      responseAs[String] shouldEqual "defered-timeout:300"
    }
    Get("/slow-req/") ~> route ~> check {
      handled shouldBe true
    }
    Get("/slow-req/123") ~> route ~> check {
      handled shouldBe true
    }
  }

  "The isDeferredPath directive" should "not be deferred paths" in {
    val route = service.isDeferredPath(service.extractTimeout {
      timeout => complete(s"defered-timeout:${timeout.timeoutSeconds}")})
    Get("/data/aaa/123") ~> route ~> check {
      handled shouldBe false
    }
  }

  "The hasDeferredHeader directive" should "have deferred header" in {
    val route = service.hasDeferredHeader(complete("ok"))

    Get("/") ~> RawHeader("X-Deferred", "10s") ~> route ~> check {
      handled shouldBe true
    }

    Get("/") ~> RawHeader("X-Deferred", "true") ~> route ~> check {
      handled shouldBe true
    }
  }

  "The hasDeferredHeader directive" should "not have deferred header" in {
    val route = service.hasDeferredHeader(complete("ok"))
    Get("/") ~> RawHeader("X-Def", "100s") ~> route ~> check {
      handled shouldBe false
    }
    Get("/") ~> route ~> check {
      handled shouldBe false
    }
    Get("/") ~> RawHeader("X-Deferred", "false") ~> route ~> check {
      handled shouldBe false
    }
  }

  "WabaseDeferredControl.isDeferredPath" should "detect deferred paths" in {
    import WabaseDeferredControl.isDeferredPath
    isDeferredPath(Get("/slow-req").uri) shouldBe true
    isDeferredPath(Get("/slow-req/").uri) shouldBe true
    isDeferredPath(Get("/slow-req/123").uri) shouldBe true
    isDeferredPath(Get("/slow-req?x=1").uri) shouldBe true
  }

  "WabaseDeferredControl.isDeferredPath" should "not detect non deferred paths" in {
    import WabaseDeferredControl.isDeferredPath
    isDeferredPath(Get("/").uri) shouldBe false
    isDeferredPath(Get("/data/aaa/123").uri) shouldBe false
    isDeferredPath(Get("/slow-req1").uri) shouldBe false
    // only the first segment of the full request path is checked
    isDeferredPath(Get("/data/slow-req").uri) shouldBe false
  }

  "WabaseDeferredControl.hasDeferredHeader" should "detect deferred header" in {
    import WabaseDeferredControl.hasDeferredHeader
    hasDeferredHeader(Get("/") ~> RawHeader("X-Deferred", "10s")) shouldBe true
    hasDeferredHeader(Get("/") ~> RawHeader("X-Deferred", "true")) shouldBe true
  }

  "WabaseDeferredControl.hasDeferredHeader" should "not detect deferred header" in {
    import WabaseDeferredControl.hasDeferredHeader
    hasDeferredHeader(Get("/")) shouldBe false
    hasDeferredHeader(Get("/") ~> RawHeader("X-Def", "100s")) shouldBe false
    hasDeferredHeader(Get("/") ~> RawHeader("X-Deferred", "false")) shouldBe false
  }

  "WabaseDeferredControl.extractTimeout" should "extract timeout" in {
    def timeout(req: org.apache.pekko.http.scaladsl.model.HttpRequest, viewName: String = null): Int =
      WabaseDeferredControl.extractTimeout(WabaseRequestContext(null, req, viewName = viewName), req).timeoutSeconds

    val defaultDeferredTimeout = DeferredControl.defaultTimeout.toSeconds.toInt
    val jdbcTimeout = config.getDuration("jdbc.query-timeout").toSeconds.toInt

    // timeout in header
    timeout(Get("/data/aaa") ~> RawHeader("X-Deferred", "30s")) shouldBe 30
    timeout(Get("/slow-req")  ~> RawHeader("X-Deferred", "30s")) shouldBe 30
    timeout(Get("/data/aaa") ~> RawHeader("X-Deferred", "100s")) shouldBe 100 // max timeout is checked later

    // X-Deferred: true - timeout by view name or path, else default deferred timeout
    timeout(Get("/data/aaa") ~> RawHeader("X-Deferred", "true"), viewName = "slow-req") shouldBe 300
    timeout(Get("/slow-req")  ~> RawHeader("X-Deferred", "true")) shouldBe 300
    timeout(Get("/data/aaa") ~> RawHeader("X-Deferred", "true")) shouldBe defaultDeferredTimeout

    // deferred by path, no header
    timeout(Get("/slow-req")) shouldBe 300
    timeout(Get("/slow-req/123")) shouldBe 300

    // not deferred
    timeout(Get("/data/aaa")) shouldBe jdbcTimeout
  }

  "WabaseDeferredControl.deferredRequestTimeout" should "extract deferred timeout" in {
    def timeout(req: org.apache.pekko.http.scaladsl.model.HttpRequest, viewName: String = null): Int =
      WabaseDeferredControl.deferredRequestTimeout(WabaseRequestContext(null, req, viewName = viewName), req).timeoutSeconds

    val defaultDeferredTimeout = DeferredControl.defaultTimeout.toSeconds.toInt

    timeout(Get("/data/aaa") ~> RawHeader("X-Deferred", "30s")) shouldBe 30
    timeout(Get("/data/aaa") ~> RawHeader("X-Deferred", "true")) shouldBe defaultDeferredTimeout
    timeout(Get("/slow-req")  ~> RawHeader("X-Deferred", "false")) shouldBe 300
    timeout(Get("/slow-req")) shouldBe 300
    timeout(Get("/data/aaa"), viewName = "slow-req") shouldBe 300
    // not deferred by header or path - default deferred timeout, not jdbc timeout
    timeout(Get("/data/aaa")) shouldBe defaultDeferredTimeout
    (the[BusinessException] thrownBy timeout(Get("/data/aaa") ~> RawHeader("X-Deferred", "500s"))).getMessage shouldBe
      s"Max request timeout exceeded: 500 > $defaultDeferredTimeout"
  }

  def parseDeferredRequestId(resp: String): String = {
    CborOrJsonAnyValueDecoder.decode(ByteString(resp)).asInstanceOf[Map[String, String]].apply("deferred")
  }


  "The deferred directives" should "defer requests and store results (smoke)" in {
    implicit val user: WabaseUser = WabaseUser(Map("id" -> 4))
    val route = handleExceptions(service.appExceptionHandler) {
      pathPrefix("data") {
        service.enableDeferred(user) {
          pathPrefix("action") {
            complete("OK")
          } ~ pathPrefix("fault") {
            throw new BusinessException("fault")
          } ~ service.crudAction
        }
      } ~ pathPrefix("module") {
        service.deferred(user, "service-audit") {
          complete("module OK")
        }
      }
    }

    /** Polls deferred result until it is available */
    def awaitResult(hash: String): (StatusCode, String) = {
      val deadline = System.currentTimeMillis + 10000
      def poll: (StatusCode, String) = {
        val res = Get("/") ~> service.deferredResultAction(hash, user) ~> check((status, responseAs[String]))
        if (res._1 != StatusCodes.NotFound || System.currentTimeMillis > deadline) res
        else { Thread.sleep(50); poll }
      }
      poll
    }

    // not deferred
    Get("/data/action") ~> route ~> check {
      responseAs[String] shouldBe "OK"
    }
    val expected = List(
      // deferred by header
      (Get("/data/action") ~> RawHeader("X-Deferred", "10s"), StatusCodes.OK, "OK"),
      // deferred errors are processed by exception handler
      (Get("/data/fault") ~> RawHeader("X-Deferred", "10s"), StatusCodes.BadRequest, "fault"),
      // deferred by path, with timeout configured for path
      (Get("/data/slow-req"), StatusCodes.OK, "slow-req:300"),
      // deferred in module
      (Get("/module/1"), StatusCodes.OK, "module OK"),
    ).map { case (req, status, entity) =>
      (req ~> route ~> check(parseDeferredRequestId(responseAs[String])), status, entity)
    }
    expected foreach { case (hash, status, entity) =>
      awaitResult(hash) shouldBe ((status, entity))
    }
  }

  /******** Wabase server deferred handlers ********/

  import TestWabaseServer.responseTimeout

  /** Polls deferred result route until result is available */
  def awaitDeferredResult(hash: String, maxWaitMillis: Long = 10000): HttpResponse = {
    val deadline = System.currentTimeMillis + maxWaitMillis
    def poll: HttpResponse = {
      val resp = Get(s"/deferred-result/$hash") ~> serverRoute
      if (resp.status != StatusCodes.NotFound || System.currentTimeMillis > deadline) resp
      else { resp.discardEntityBytes(); Thread.sleep(50); poll }
    }
    poll
  }

  def deferredHash(resp: HttpResponse): String = {
    resp.status shouldBe StatusCodes.Accepted
    parseDeferredRequestId(resp.entityString)
  }

  "The doDeferred handler" should "work" in {
    val hashes = (1 to 10).map { i =>
      i -> (Get(s"/deferred-req/$i") ~> serverRoute ~> checkResponse(deferredHash))
    }
    hashes.map(_._2).distinct.size shouldBe 10
    hashes foreach { case (_, hash) =>
      val resp = awaitDeferredResult(hash)
      resp.status shouldBe StatusCodes.OK
      resp.entityString shouldBe s"deferred-req:${DeferredControl.defaultTimeout.toSeconds}"
    }
  }

  "The maybeDeferred handler" should "work" in {
    val defaultDeferredTimeout = DeferredControl.defaultTimeout.toSeconds

    // not deferred
    Get("/action") ~> serverRoute ~> checkResponse { resp =>
      resp.status shouldBe StatusCodes.OK
      resp.entityString shouldBe "action:none" // query timeout is set only for deferred requests
    }
    Get("/fault") ~> serverRoute ~> checkResponse { resp =>
      resp.status shouldBe StatusCodes.BadRequest
      resp.entityString shouldBe "fault"
    }
    // max timeout is checked before request is deferred
    Get("/slow-req1") ~> RawHeader("X-Deferred", "500s") ~> serverRoute ~> checkResponse { resp =>
      resp.status shouldBe StatusCodes.BadRequest
      resp.entityString shouldBe s"Max request timeout exceeded: 500 > $defaultDeferredTimeout"
    }

    // deferred
    val expected = List(
      (Get("/action")    ~> RawHeader("X-Deferred", "10s"),  StatusCodes.OK, "action:10"),
      // deferred handler errors are processed by route error handler, like for not deferred request
      (Get("/fault")     ~> RawHeader("X-Deferred", "10s"),  StatusCodes.BadRequest, "fault"),
      // no need of X-Deferred header as slow-req is in deferred-requests.requests
      (Get("/slow-req"),                                     StatusCodes.OK, "slow-req:300"),
      (Get("/slow-req1") ~> RawHeader("X-Deferred", "30s"),  StatusCodes.OK, "slow-req1:30"),
      (Get("/slow-req1") ~> RawHeader("X-Deferred", "true"), StatusCodes.OK, s"slow-req1:$defaultDeferredTimeout"),
    ).map { case (req, status, entity) =>
      (req ~> serverRoute ~> checkResponse(deferredHash), status, entity)
    }
    expected foreach { case (hash, status, entity) =>
      val resp = awaitDeferredResult(hash)
      (resp.status, resp.entityString) shouldBe ((status, entity))
    }
  }

  "The doDeferred handler" should "properly handle exceptions" in {
    val hashes =
      (Get("/exception") ~> serverRoute ~> checkResponse(deferredHash)) +:
      (0 until 100).map { len =>
        Get(s"/marshalling-error/$len") ~> serverRoute ~> checkResponse(deferredHash)
      }
    hashes foreach { hash =>
      val resp = awaitDeferredResult(hash)
      resp.discardEntityBytes()
      resp.status shouldBe StatusCodes.InternalServerError
    }
  }

  "The doDeferred handler" should "support response without entity" in {
    val hash = Get("/empty-response") ~> serverRoute ~> checkResponse(deferredHash)
    val resp = awaitDeferredResult(hash)
    resp.status shouldBe StatusCodes.NoContent
    resp.entityString shouldBe ""
  }

  "The doDeferredModule handler" should "process request in deferred module" in {
    // audit module is configured in app.deferred-requests.modules
    val auditHashes = (1 to 100).map { i =>
      Get(s"/module/audit/$i") ~> serverRoute ~> checkResponse(deferredHash)
    }

    auditHashes foreach { hash =>
      val resp = awaitDeferredResult(hash)
      resp.status shouldBe StatusCodes.OK
      resp.entityString shouldBe s"module:${DeferredControl.defaultTimeout.toSeconds}"
    }
  }

  "The doDeferredModule handler" should "fail for not configured module" in {
    Get("/module/no_module/1") ~> serverRoute ~> checkResponse { resp =>
      resp.status shouldBe StatusCodes.InternalServerError
    }
  }

  "The deferred graph" should "store error result if storing deferred result fails" in {
    import DeferredControl._
    import scala.concurrent.{Await, Promise}
    import scala.concurrent.duration._
    val module = "failing-result-storage-" + UUID.randomUUID().toString
    // first registerDeferredResult call per request fails - asynchronously for "async", synchronously for "sync"
    val failedOnce = java.util.concurrent.ConcurrentHashMap.newKeySet[String]()
    val results = Map("async" -> Promise[DeferredContext](), "sync" -> Promise[DeferredContext]())
    val storage = new DeferredStorage {
      def registerDeferredRequest(ctx: DeferredContext) = ctx
      def registerDeferredStatus(ctx: DeferredContext) = ctx
      def registerDeferredResult(ctx: DeferredContext) =
        if (failedOnce.add(ctx.hash)) {
          val e = new DeferredTestException(s"Deferred result storage error: ${ctx.hash}")
          if (ctx.hash == "sync") throw e else Future.failed(e)
        } else {
          results(ctx.hash).trySuccess(ctx)
          Future.successful(ctx)
        }
      def getUserDeferredStatuses(userIdString: String) = Nil
      def cleanupDeferredRequests = 0
      def getDeferredRequest(hash: String, userIdString: String) = None
      def getDeferredResult(hash: String, userIdString: String) = None
      def getDeferredHttpRequest(hash: String, userIdString: String) = None
    }
    val publisher = new DeferredStatusPublisher {
      override def publishDeferredStatus(ctx: DeferredContext) = ()
      def publishUserDeferredStatuses(userIdString: String) = ()
    }
    startDeferredGraph(module, storage, publisher, 2)
    results.keys foreach { hash =>
      ServerNotifications.publishMessages(EventMessage(DeferredRequestArrived(module), DeferredContext(
        "1", hash, WabaseRequestContext(null, Get("/failing-storage")),
        _ => Future.successful(HttpResponse(entity = "OK")))))
    }
    results foreach { case (hash, promise) =>
      withClue(s"$hash: ") {
        val ctx = Await.result(promise.future, 10.seconds)
        ctx.status shouldBe DEFERRED_ERR
        ctx.result.status shouldBe StatusCodes.InternalServerError
        ctx.result.entityString shouldBe "Failed to store deferred result"
      }
    }
  }
}
