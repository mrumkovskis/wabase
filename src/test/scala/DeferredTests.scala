package org.wabase

import com.typesafe.config.ConfigFactory

import java.io.File
import java.nio.file.Files
import java.util.UUID
import org.apache.pekko.http.scaladsl.model.{ContentTypes, HttpEntity, HttpResponse, StatusCode, StatusCodes}
import org.apache.pekko.http.scaladsl.model.headers._
import org.apache.pekko.http.scaladsl.model.ws.TextMessage
import org.apache.pekko.http.scaladsl.server.Directives._
import org.apache.pekko.http.scaladsl.server.ExceptionHandler
import org.apache.pekko.http.scaladsl.server.Route
import org.apache.pekko.http.scaladsl.testkit.{ScalatestRouteTest, WSProbe}
import org.apache.pekko.stream.scaladsl.Source
import org.apache.pekko.util.ByteString
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.wabase.AppServiceBase.AppExceptionHandler._
import org.wabase.ds.{PoolName, QueryTimeout}

import scala.collection.mutable.ArrayBuffer
import scala.concurrent.Future
import scala.concurrent.duration.{FiniteDuration, SECONDS}
import scala.language.implicitConversions
import scala.util.Try

class DeferredTests extends AnyFlatSpec with Matchers with TestQuereaseInitializer with ScalatestRouteTest {

  class DeferredTestException(message: String) extends Exception(message)

  var streamerConfQe: QuereaseProvider with AppFileStreamerConfig = _

  var service: TestAppService = _
  var server: WabaseServer = _

  var deferredResultFileRootPath: String = _

  implicit val queryTimeout: QueryTimeout = QueryTimeout(10)
  implicit def userToString(user: WabaseUser): String = user.id.toString

  private val deferredTestsDb = "deferred-tests"
  override protected def dbNamePrefix: String = deferredTestsDb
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

  "The deferred directive" should "work" in {
    implicit val user: WabaseUser = WabaseUser(Map("id" -> 1))
    val route = service.wsNotificationsAction(user.id.toString) ~
      service.deferred(user) { path("deferred-req" / LongNumber) { id =>
        complete {
          Thread.sleep(100)
          //if (id % 2 == 0) sys.error("Fail on every even call")
          s"Req nr. $id"
        }
      }}
    val reqCount = 10
    val wsClient = WSProbe()
    @volatile var processedCount = 0

    WS("/ws", wsClient.flow) ~> route ~> check {
      Future {
        var receiveNotifications = true
        while(receiveNotifications) {
          val message = wsClient.expectMessage()
          message match {
            case TextMessage.Strict("DONE") =>
              receiveNotifications = false
            case TextMessage.Strict(msg) =>
              try {
                CborOrJsonAnyValueDecoder.decode(ByteString(msg)) match {
                  case obj: Map[String, Any]@unchecked if "OK" == obj.values.headOption
                      .flatMap {
                        case m: Map[String, Any]@unchecked => m.get("status")
                        case _ => None
                      }.orNull =>
                    processedCount += 1
                  case _ =>
                }
              } catch {
                case ex: Exception =>
                  ex.printStackTrace()
              }
            case _ =>
          }
        }
      }
    }

    // generate requests
    1 to reqCount foreach { i =>
      Get(s"/deferred-req/$i") ~> route ~> check {
        handled shouldBe true
      }
    }

    // wait, complete, check results
    Thread.sleep(5000)
    service.publishUserEvent("1", "DONE")
    wsClient.sendCompletion()

    processedCount shouldEqual reqCount
  }

  def parseDeferredRequestId(resp: String): String = {
    CborOrJsonAnyValueDecoder.decode(ByteString(resp)).asInstanceOf[Map[String, String]].apply("deferred")
  }

  "The enableDeferred directive" should "work" in {
    implicit val user: WabaseUser = WabaseUser(Map("id" -> 2))
    val route = handleExceptions(service.appExceptionHandler) {
      service.wsNotificationsAction(user.id.toString) ~ pathPrefix("data") {
        service.enableDeferred(user) {
          pathPrefix("action") {
            complete("OK")
          } ~ pathPrefix("fault") {
            throw new BusinessException("fault")
          } ~ service.crudAction
        }
      }
    }

    @volatile var exeCount = 0
    @volatile var errCount = 0
    @volatile var okCount = 0
    val wsClient = WSProbe()

    WS("/ws", wsClient.flow) ~> route

    var results = Map[String, String]()
    var executedRequests = List[String]()

    Get("/data/action") ~> route ~> check {
      handled shouldBe true
    }
    Get("/data/fault") ~> route ~> check {
      handled shouldBe true
      status shouldBe StatusCodes.BadRequest
      responseAs[String] shouldEqual "fault"
    }
    Get("/data/action") ~> RawHeader("X-Deferred", "10s") ~> route ~> check {
      results += (parseDeferredRequestId(responseAs[String]) -> "OK")
      handled shouldBe true
    }
    Get("/data/fault") ~> RawHeader("X-Deferred", "10s") ~> route ~> check {
      results += (parseDeferredRequestId(responseAs[String]) -> "fault")
      handled shouldBe true
    }
    // no need of X-Deferred header as slow-req is in deferredTimeouts
    Get("/data/slow-req") ~> route ~> check {
      results += (parseDeferredRequestId(responseAs[String]) -> "slow-req:300")
      handled shouldBe true
    }
    Get("/data/slow-req1") ~> RawHeader("X-Deferred", "30s") ~> route ~> check {
      results += (parseDeferredRequestId(responseAs[String]) -> "slow-req1:30")
      handled shouldBe true
    }
    Get("/data/slow-req1") ~> RawHeader("X-Deferred", "100s") ~> route ~> check {
      results += (parseDeferredRequestId(responseAs[String]) -> "Max request timeout exceeded: 100 > 60")
      handled shouldBe true
    }
    Get("/data/slow-req1") ~> RawHeader("X-Deferred", "true") ~> route ~> check {
      results += (parseDeferredRequestId(responseAs[String]) -> "slow-req1:60")
      handled shouldBe true
    }

    def checkDeferredResult(hash: String) =
      Get("/") ~> service.deferredResultAction(hash, user) ~> check {
        responseAs[String] shouldEqual results(hash)
      }

    Try {
      while(true) {
        val TextMessage.Strict(msg) = wsClient.expectMessage(): @unchecked
        CborOrJsonAnyValueDecoder.decode(ByteString(msg)).asInstanceOf[Map[String, Any]].toList match {
          case List(("version", version)) => version shouldBe service.appVersion
          case List((hash, statusObj: Map[String@unchecked, _])) =>
            val status = statusObj("status")
            status match {
              case "EXE" =>
                executedRequests ::= hash
                exeCount += 1
              case "OK" =>
                checkDeferredResult(hash)
                okCount += 1
              case "ERR" =>
                checkDeferredResult(hash)
                errCount += 1
              case "QUEUE" => //do nothing
            }
          case x => throw new IllegalStateException("unexpected: " + x)
        }
      }
    }
    .failed.foreach {
      case _: AssertionError => //ws message read timeout occured, all messages consumed
    }

    if (exeCount != 6) {
      logger.debug(s"Executed requests: $executedRequests\nResults: $results")
    }
    exeCount shouldEqual 6
    okCount shouldEqual 4
    errCount shouldEqual 2
    wsClient.sendCompletion()
  }

  "The deferred directive" should "properly handle exceptions" in {
    implicit val user: WabaseUser = WabaseUser(Map("id" -> 3))

    def err_route(err: Throwable) = service.deferred(user) {
      complete(throw err)
    }

    def err_marshalling(err: Throwable, len: Int) = service.deferred(user) {
      complete(HttpResponse(status = StatusCodes.OK,
        entity = HttpEntity.Default(contentType = ContentTypes.`text/plain(UTF-8)`,
          contentLength = 1,
          data = Source.fromIterator[ByteString](() => (1 to len map (ByteString(_))).iterator) ++
            Source.failed[ByteString](err))))
    }

    val requests = ArrayBuffer[String]()

    Get("/exception") ~> RawHeader("X-Deferred", "true") ~> err_route(new DeferredTestException("EXCEPTION!")) ~> check {
      requests += parseDeferredRequestId(responseAs[String])
      handled shouldBe true
    }

    0 until 100 foreach { len =>
      Get("/marshalling_error") ~> err_marshalling(new Exception("Marshalling ere"), len) ~> check {
        requests += parseDeferredRequestId(responseAs[String])
        handled shouldBe true
      }
    }

    Thread.sleep(1000)

    requests.foreach { req_hash =>
      Get("/results") ~> service.deferredRequest(req_hash, user) ~> check {
        CborOrJsonAnyValueDecoder.decode(ByteString(responseAs[String])).asInstanceOf[Map[String, Any]].apply("status") shouldBe "ERR"
      }
    }
  }

  "The deferred directive" should "support deferred modules" in {
    implicit val user: WabaseUser = WabaseUser(Map("id" -> 3))

    def defered_route(module: String, idx: Int) = service.deferred(user, module) {
      complete(s"$module call ($idx)")
    }

    val requests = ArrayBuffer[String]()

    val modules = List(("audit", 100), ("no_module", 1))

    modules foreach { case (module, count) =>
      1 to count foreach { i =>
        Get(s"/deferred/$module/$i") ~> defered_route(module, i) ~> check {
          requests += parseDeferredRequestId(responseAs[String])
          handled shouldBe true
        }
      }
    }

    Thread.sleep(1000)

    val results = ArrayBuffer[StatusCode]()

    requests.foreach { req_hash =>
      Get("/results") ~> service.deferredRequest(req_hash, user) ~> check {
        results += status
      }
    }

    results.groupBy(identity).map { case (s, r) => s -> r.size} shouldBe
      Map(StatusCodes.OK -> 100, StatusCodes.NotFound -> 1)
  }
}
