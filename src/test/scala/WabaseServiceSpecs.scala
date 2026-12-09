package org.wabase

import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.http.javadsl.{model => jm}
import org.apache.pekko.http.scaladsl.TimeoutAccess
import org.apache.pekko.http.scaladsl.client.RequestBuilding
import org.apache.pekko.http.scaladsl.client.RequestBuilding.{Get, Head, Options, Post, Put}
import org.apache.pekko.http.scaladsl.model.headers.{Allow, BasicHttpCredentials, Cookie, HttpCookiePair, `Set-Cookie`}
import org.apache.pekko.japi.{Function => JFunction}
import org.apache.pekko.http.scaladsl.model.{HttpEntity, HttpMethod, HttpMethods, HttpRequest, HttpResponse, RequestEntity, StatusCodes, Uri}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.wabase.WabaseService.MediaTypes
import org.wabase.handlers.CSRFException

import scala.concurrent.{ExecutionContext, Future}
import scala.concurrent.duration.Duration

class WabaseServiceSpecs extends AnyFlatSpec with Matchers {

  class WA(system: ActorSystem) extends WabaseServer.App(system) {
    override def initQuerease: AppQuerease = new TestQuerease(List("/service-specs-metadata.yaml", "/roles-test.yaml"))
    override implicit lazy val httpClients: WabaseHttpClients =
      WabaseHttpClients(Map("default-wabase-http-client" -> (_ => server.handle)))
  }
  import TestWabaseServer._
  private val wa = new WA(as)
  private val server = TestWabaseServer(wa)

  DbDrivers.loadDrivers

  private def response = TestWabaseServer.responseSync(server)(_)

  protected def callRoute(
    url: String,
    data: RequestEntity = HttpEntity.Empty,
    method: HttpMethod = HttpMethods.GET,
    decoder: String => Any = identity,
  ) = entityForRequest(HttpRequest(method = method, uri = url, entity = data), decoder)

  protected def entityForRequest(req: HttpRequest, decoder: String => Any = identity) =
    decoder(entity(response(req)))

  protected def statusAndEntityForRequest(req: HttpRequest, decoder: String => Any = identity) = {
    val resp = response(req)
    (resp.status, decoder(entity(resp)))
  }

  @annotation.nowarn("msg=japi") // TimeoutAccess interface requires deprecated japi.Function
  class RecordingTimeoutAccess extends TimeoutAccess {
    var timeout: Duration = Duration.Inf
    def updateTimeout(t: Duration): Unit = timeout = t
    def updateTimeout(t: java.time.Duration): Unit = timeout = Duration.fromNanos(t.toNanos)
    def updateHandler(h: HttpRequest => HttpResponse): Unit = ()
    def updateHandler(h: JFunction[jm.HttpRequest, jm.HttpResponse]): Unit = ()
    def update(t: Duration, h: HttpRequest => HttpResponse): Unit = timeout = t
    def update(t: Duration, h: JFunction[jm.HttpRequest, jm.HttpResponse]): Unit = timeout = t
    def update(t: java.time.Duration, h: JFunction[jm.HttpRequest, jm.HttpResponse]): Unit =
      timeout = Duration.fromNanos(t.toNanos)
  }

  it should "do wabase service routes" in {
    callRoute("/simple") shouldBe "Simple handler response"
    callRoute("/no-param-handler") shouldBe "No param handler"
    callRoute("/uri") shouldBe "/uri/added-segment"
    WabaseService.toReadableString(
      Uri.Path(callRoute(Uri(path = Uri.Path("/non-ascii-uri/glāžšķūņu rūķīši")).toString).toString)
    ) shouldBe "/non-ascii-uri/glāžšķūņu rūķīši/added-segment"
    callRoute("/response-transformer") shouldBe "/response-transformer/added-segment transformed response"
    callRoute("/echo", "hi") shouldBe "hi"
    callRoute("/handler-transformer", "hi") shouldBe "Request transformed hi response transformed"
    callRoute("/user") shouldBe "Test user"
    callRoute("/user-info", decoder = decodeJs) shouldBe Map("id" -> 111, "name" -> "Test user", "password" -> "password")
    callRoute("/user_data_merge", decoder = decodeJs) shouldBe Map("id" -> 111, "name" -> "Test user", "session_id" -> "abcdefgh", "roles" -> List("admin", "guest", "operator"))
    callRoute("/long-handler-chain") shouldBe "Data from Test user: /long-handler-chain/added-segment transformed response"
  }

  it should "do http method dependant routes" in {
    entityForRequest(Get("/method-dependent-path")) shouldBe "Http method with path match: GET /method-dependent-path"
    entityForRequest(Post("/method-dependent-path")) shouldBe "Http method with path match: POST /method-dependent-path"
    entityForRequest(Put("/method-dependent-path")) shouldBe "Http method with path match: PUT /method-dependent-path"
    entityForRequest(RequestBuilding.Delete("/method-dependent-path")) shouldBe "DELETE /method-dependent-path"
    entityForRequest(Head("/method-dependent-path")) shouldBe "HEAD /method-dependent-path"
    entityForRequest(Options("/method-dependent-path")) shouldBe "OPTIONS /method-dependent-path"
    entityForRequest(Post("/decoded-map-entity", encodeJs(Map("a" -> 1, "b" -> "x", "c" -> List(1,2,3)))),
      decodeJs) shouldBe Map("a" -> 1, "b" -> "x", "c" -> List(1, 2, 3))
    entityForRequest(Put("/decoded-seq-entity", encodeJs(List(Map("a" -> 1), 2, true, "x", List(1, "y")))),
      decodeJs) shouldBe List(Map("a" -> 1), 2, true, "x", List(1, "y"))
    entityForRequest(Put("/decoded-string-entity", HttpEntity("content"))) shouldBe "content"
    entityForRequest(Post("/decoded-dto-entity", encodeJs(Map("id" -> 1, "name" -> "View1")))) shouldBe "1:View1"
  }

  it should "return 405 Method Not Allowed with Allow header" in {
    val resp = response(RequestBuilding.Delete("/decoded-map-entity"))
    resp.status shouldBe StatusCodes.MethodNotAllowed
    resp.header[Allow] shouldBe Some(Allow(HttpMethods.POST, HttpMethods.PUT))
    response(Get("/not-existing-path-xyz")).status shouldBe StatusCodes.NotFound
    response(Get("/not-existing-path-xyz")).header[Allow] shouldBe None
  }

  it should "process errors for wabase service routes" in {
    callRoute("/greater/than-3/5") shouldBe "Key: 5"
    callRoute("/greater/than-3/2") shouldBe "Key must be greater then 3, got: 2"
    callRoute("/greater/than-3/fail") shouldBe """[GET /greater/than-3/fail] Key must be number instead got: For input string: "fail""""
    callRoute("/key_in_action?code=1") shouldBe "1"
    callRoute("/key_in_action?code=x") shouldBe """[GET /key_in_action?code=x] Key must be number instead got: For input string: "x""""
  }

  it should "do wabase service routes for public views" in {
    callRoute("/public/view1/10", decoder = decodeJs) shouldBe Map("id" -> 10, "value" -> "Value10")
    entityForRequest(Post("/public/view1/5", encodeJs(Map("value" -> "Value5-ins"))), decodeJs) shouldBe
      Map("id" -> null, "value" -> "Value5-ins")
    entityForRequest(Put("/public/view1/5", encodeJs(Map("id" -> 5, "value" -> "Value5-ins"))),
      decodeJs) shouldBe Map("id" -> 5, "value" -> "upd-Value5-ins")
    entityForRequest(RequestBuilding.Delete("/public/view1/10")) shouldBe "deleted 10"
    callRoute("/public/view1?list_filter_param=val", decoder = decodeJs) shouldBe "val"
    callRoute("/public/view1:new?p1=111&p2=aaa", decoder = decodeJs) shouldBe Seq(111, "aaa")
    callRoute("/public/view1:count", decoder = decodeJs) shouldBe 1
    response(Get("/public/querease_action_exception")).status shouldBe StatusCodes.InternalServerError
    response(Post("/public/querease_action_exception")).status shouldBe StatusCodes.Unauthorized
    response(Put("/public/querease_action_exception")).status shouldBe StatusCodes.BadRequest
  }

  it should "compare null bind variable value" in {
    callRoute("/null_test/null") shouldBe "name is null"
    callRoute("/null_test/abc") shouldBe "name = abc"
  }

  it should "process request decoder errors" in {
    statusAndEntityForRequest(Post("/public/view1/5", encodeJs(Seq(Map("value" -> "Value5-ins"))))) match {
      case (code, resp) =>
        code shouldBe StatusCodes.BadRequest
        String.valueOf(resp) should startWith("Failed to read to map for view1")
    }
    statusAndEntityForRequest(Post("/public/view1/5", encodeJs(Seq(Map("id" -> 5, "value" -> "Value5-ins"))))) match {
      case (code, resp) =>
        code shouldBe StatusCodes.BadRequest
        String.valueOf(resp) should startWith("Failed to read to map for view1")
    }
  }

  it should "invoke default error handler" in {
    val (st, _) = statusAndEntityForRequest(Get("/error"))
    st shouldBe StatusCodes.InternalServerError
  }

  it should "do login and authenticated requests" in {

    def doBasicAuthReq(usr: String, pwd: String) =
      response(HttpRequest(
        uri = Uri("/login"),
        headers = List(
          org.apache.pekko.http.scaladsl.model.headers.Authorization(BasicHttpCredentials(usr, pwd)),
          // set this header to see if marshalling content negotiation is passed
          org.apache.pekko.http.scaladsl.model.headers.Accept(MediaTypes.`application/json`)
        )
      ))
    def encryptedSession(resp: HttpResponse) = WabaseService.optionalHttpHeaderValuePF(resp) {
      case `Set-Cookie`(c) if c.name == WabaseAuthentication.SessionCookieName => c.value
    }.get
    def authReq(session: String, req: HttpRequest) =
      req.mapHeaders(_ ++ List(Cookie(List(HttpCookiePair(WabaseAuthentication.SessionCookieName, session)))))
    def decSes(ses: String) = WabaseAuthentication.decodeSession(WabaseAuthentication.decryptSession(ses))

    var resp = doBasicAuthReq("Gunza", "good")
    resp.status shouldBe StatusCodes.OK

    val enc_session = encryptedSession(resp)
    decSes(enc_session).user shouldBe WabaseUser(Map("id" -> 10, "roles" ->  List("admin", "guest", "operator")))

    val x = (1 to 3).scanLeft(enc_session) { (enc_ses, _) =>
      Thread.sleep(10) // ensure that session expiration time changes
      resp = response(authReq(enc_ses, Get("/restricted/user_principal")))
      decodeJs(entity(resp)) shouldBe Map("id" -> 10, "roles" ->  List("admin", "guest", "operator"))
      encryptedSession(resp)
    }.reduce {(s1, s2) => decSes(s1).expirationTime should be < decSes(s2).expirationTime; s2}

    entityForRequest(
      authReq(enc_session, Post("/restricted/user_principal"))
    ) shouldBe "10"

    response(
      authReq(enc_session, Get("/restricted/restricted_view"))
    ).status shouldBe StatusCodes.OK

    response(Get("/restricted/restricted_view")).status shouldBe StatusCodes.Unauthorized

    // invalid session, throws AuthenticationException with cause, which can be logged in debug mode with
    // logger in logback-test.xml:
    // <logger name="get.restricted.restricted_view" level="debug"/>
    response(
      authReq("abc", Get("/restricted/restricted_view"))
    ).status shouldBe StatusCodes.Unauthorized


    resp = doBasicAuthReq("Gunza", "bad")
    resp.status shouldBe StatusCodes.Unauthorized

    resp = response(Get("/restricted/user_principal"))
    resp.status shouldBe StatusCodes.Unauthorized
  }

  it should "do wabase service routes for handlers" in {
    callRoute("/do/test_handler/val/1/2/3") shouldBe "Key: [val, 1, 2, 3]"
    callRoute("/do/map_handler?par1=1.5&par2=abc&par3=true", decoder = decodeJs) shouldBe Map("par1" -> "1.5", "par2" -> "abc", "par3" -> "true")
    callRoute("/do/seq_handler/a/b/c", decoder = decodeJs) shouldBe Seq("a", "b", "c")
    callRoute("/do/dto_handler?id=123&name=ABC", decoder = decodeJs) shouldBe Map("id" -> 123, "name" -> "ABC")
    callRoute("/do/org.wabase.WabaseTestHandlers.dto_seq_handler?id=1&id=2&id=3&name=A&name=B&name=C",
      decoder = decodeJs) shouldBe List(Map("name" -> "A", "id" -> 1), Map("name" -> "B", "id" -> 2), Map("name" -> "C", "id" -> 3))
    entityForRequest(Post("/do/test.QuereaseActionJavaManager.java_map_handler", encodeJs(Map("a" -> 1, "b" -> "x", "c" -> List(1,2,3)))),
      decodeJs) shouldBe Map("a" -> 1, "b" -> "x", "c" -> List(1, 2, 3))
    entityForRequest(Put("/do/test.QuereaseActionJavaManager.java_seq_handler", encodeJs(List(Map("a" -> 1), 2, true, "x", List(1, "y")))),
      decodeJs) shouldBe List(Map("a" -> 1), 2, true, "x", List(1, "y"))
    callRoute("/do/org.wabase.WabaseTestHandlers.optionHandler?key=true") shouldBe "yes"
    response(Get("/do/org.wabase.WabaseTestHandlers.optionHandler?key=false")).status shouldBe StatusCodes.NotFound
    response(Get("/not-existing")).status shouldBe StatusCodes.NotFound
  }

  it should "do routes with additional args" in {
    callRoute("/static_resources/file.txt") shouldBe "Resource: static_resources/file.txt from uri: /static_resources/file.txt"
    callRoute("/static_resources/") shouldBe "Resource: static_resources/null from uri: /static_resources/"
  }

  it should "resolve tresql handler args" in {
    callRoute("/tresql-arg/scalar/k?name=Ann") shouldBe "Hello Ann / k"
    callRoute("/tresql-arg/group-ref-single/a") shouldBe "<a> / x"
    callRoute("/tresql-arg/group-ref/a/b?name=Ann") shouldBe "a-b-a-Ann / b"
    callRoute("/tresql-arg/group-ref/b/a?name=Ann") shouldBe "b-a-b-Ann / a"
    callRoute("/tresql-arg/group-ref-nested/x/b") shouldBe "b:x.b / x"
    callRoute("/tresql-arg/group-ref-nested/y/c") shouldBe "c:y.c / y"
    callRoute("/tresql-arg/path/a/b") shouldBe "a+b+a / 4"
    callRoute("/tresql-arg/macro?name=Ann") shouldBe "Hello Ann / m"
    callRoute("/tresql-arg/macro") shouldBe "Hello nobody / m"
    callRoute("/tresql-arg/macro-group-ref/a/b?name=Ann") shouldBe "b-Ann/b / a"
    callRoute("/tresql-arg/macro-group-ref/a/b") shouldBe "a/b / a"
    callRoute("/tresql-arg/user") shouldBe "Test user / user"
    callRoute("/tresql-arg/user?current_user=evil") shouldBe "Test user / user"
    callRoute("/tresql-arg/any", decoder = decodeJs) shouldBe List(Map("id" -> 1, "name" -> "x"))
    callRoute("/tresql-arg/dto-array") shouldBe "1:x"
    // fails with "... since result will be closed" (logged, not exposed in response)
    response(Get("/tresql-arg/iterator")).status shouldBe StatusCodes.InternalServerError
  }

  it should "resolve tresql handler args with request body" in {
    import org.apache.pekko.http.scaladsl.model.{ContentTypes, FormData}
    import org.apache.pekko.stream.scaladsl.Source
    import org.apache.pekko.util.ByteString
    // streamed entity can be consumed only once unless made strict
    def streamed(s: String) = HttpEntity.Default(ContentTypes.`application/json`, s.length,
      Source(s.grouped(4).map(ByteString(_)).toList))
    val body = encodeJs(Map("name" -> "Ann", "dept" -> "Sales"))
    def post(uri: String, entity: RequestEntity = streamed(body)) = entityForRequest(Post(uri, entity))

    post("/tresql-arg/body/scalar") shouldBe "Ann from Sales / b"
    // request parameter does not override body
    post("/tresql-arg/body/scalar?__body=evil") shouldBe "Ann from Sales / b"
    post("/tresql-arg/body/two-args") shouldBe "Ann / Sales"
    post("/tresql-arg/body/scalar", FormData("name" -> "Bob", "dept" -> "IT").toEntity) shouldBe "Bob from IT / b"
    entityForRequest(Post("/tresql-arg/body/array", streamed(encodeJs(List(1, 3)))), decodeJs) shouldBe
      List(Map("id" -> 1, "name" -> "x"), Map("id" -> 3, "name" -> "z"))

    post("/tresql-arg/body/and-entity") shouldBe s"Ann / $body"
    post("/tresql-arg/no-body/and-entity?name=Q") shouldBe s"xQ / $body"
    post("/tresql-arg/body/inner-handler") shouldBe s"from_body=Ann / $body"

    post("/tresql-arg/body/optional") shouldBe "Hello Ann / o"
    post("/tresql-arg/body/optional", HttpEntity.Empty) shouldBe "Hello nobody / o"
    // non optional variable of missing body is bound to null, sql concatenation with null gives null
    post("/tresql-arg/body/required", HttpEntity.Empty) shouldBe "null / r"

    post("/tresql-arg/body/size-limit", encodeJs(Map("name" -> "Ann"))) shouldBe "Ann / l"
    response(Post("/tresql-arg/body/size-limit", streamed(body))).status shouldBe StatusCodes.ContentTooLarge
  }

  it should "execute dml in tresql handler args" in {
    import org.mojoz.metadata.out.DdlGenerator
    // in-memory database of default pool is shared with other specs, create only this spec's table
    val ddl = DdlGenerator.hsqldb().schema(wa.qe.tableMetadata.tableDefs.filter(_.name == "service_specs_person"))
    wa.newTransaction() { res =>
      ddl.split(";\\s+").filter(_.trim.nonEmpty).foreach { sql =>
        val st = res.conn.createStatement
        try st.execute(sql) finally st.close()
      }
    }

    def people(dept: String) = callRoute(s"/tresql-arg/person?dept=$dept", decoder = decodeJs)
    def send(method: HttpMethod, uri: String, data: Map[String, Any] = null) =
      entityForRequest(HttpRequest(method, uri, entity = if (data == null) HttpEntity.Empty else encodeJs(data)))

    send(HttpMethods.POST, "/tresql-arg/person", Map("id" -> 1, "name" -> "Ann", "dept" -> "Sales")) shouldBe "1 / inserted"
    send(HttpMethods.POST, "/tresql-arg/person", Map("id" -> 2, "name" -> "Bob", "dept" -> "Sales")) shouldBe "1 / inserted"
    people("Sales") shouldBe List(
      Map("id" -> 1, "name" -> "Ann", "dept" -> "Sales"), Map("id" -> 2, "name" -> "Bob", "dept" -> "Sales"))

    send(HttpMethods.PUT, "/tresql-arg/person", Map("id" -> 2, "name" -> "Bobby", "dept" -> "IT")) shouldBe "1 / updated"
    people("Sales") shouldBe List(Map("id" -> 1, "name" -> "Ann", "dept" -> "Sales"))
    people("IT") shouldBe List(Map("id" -> 2, "name" -> "Bobby", "dept" -> "IT"))

    send(HttpMethods.DELETE, "/tresql-arg/person/1") shouldBe "1 / deleted"
    send(HttpMethods.DELETE, "/tresql-arg/person/1") shouldBe "0 / deleted"
    people("Sales") shouldBe Nil
  }

  it should "resolve single row tresql handler args to dto and map" in {
    callRoute("/tresql-arg/dto") shouldBe "1:x"
    callRoute("/tresql-arg/map", decoder = decodeJs) shouldBe Map("id" -> 1, "name" -> "x")
    callRoute("/tresql-arg/dto-none") shouldBe "no row"
    // fails with "... expects single row, got 2 rows" (logged, not exposed in response)
    response(Get("/tresql-arg/dto-many")).status shouldBe StatusCodes.InternalServerError
    callRoute("/tresql-arg/dto-array-many") shouldBe "1:x,2:y"
  }

  it should "respond with status and content from tresql handler args" in {
    def statusAndContent(req: HttpRequest) = {
      val resp = response(req)
      (resp.status.intValue, entityForRequest(req, s => if (s.isEmpty) null else decodeJs(s)))
    }
    statusAndContent(Get("/content-response/const")) shouldBe ((201, List(Map("id" -> 1, "name" -> "x"))))
    response(Get("/content-response/const")).entity.contentType shouldBe org.apache.pekko.http.scaladsl.model.ContentTypes.`application/json`
    statusAndContent(Get("/content-response/lookup/2")) shouldBe ((200, List(Map("id" -> 2, "name" -> "y"))))
    statusAndContent(Get("/content-response/lookup/3")) shouldBe ((404, Nil))
    statusAndContent(Post("/content-response/body", encodeJs(Map("id" -> 7)))) shouldBe ((201, Map("id" -> 7)))
    statusAndContent(Post("/content-response/body", encodeJs(Map("name" -> "x")))) shouldBe ((400, Map("name" -> "x")))
    statusAndContent(Get("/content-response/null")) shouldBe ((204, null))
  }

  it should "build request handler chain once per route" in {
    val inv = wa.qe.routeDefs.find(_.path.toString.contains("group-ref-nested")).get.requestHandler
    WabaseService.requestHandlerChain(inv) should be theSameInstanceAs WabaseService.requestHandlerChain(inv)
    callRoute("/tresql-arg/group-ref-nested/x/b") shouldBe "b:x.b / x"
    WabaseService.requestHandlerChain(inv) should be theSameInstanceAs WabaseService.requestHandlerChain(inv)
  }

  it should "extract application state" in {
    def res(cookies: HttpCookiePair *) = entityForRequest(
      HttpRequest(
        uri = "/public/state_extractor",
        headers = if (cookies.isEmpty) Nil else List(Cookie(cookies.head, cookies.drop(1): _*))
      ),
      decoder = decodeJs)
    res(HttpCookiePair("current_name", "Ann"), HttpCookiePair("current_dept", "Sales")) shouldBe
      Map("name" -> "Ann", "dept" -> "Sales")
    res(HttpCookiePair("current_name", "Ann")) shouldBe  Map("name" -> "Ann", "dept" -> null)
    res() shouldBe Map("name" -> null, "dept" -> null)
  }

  it should "handle deep nested structures" in {
    def deepNestedData(depth: Int) =
      (1 to depth).foldLeft(Map[String, Any]("code" -> depth, "children" -> Nil)) { (r, i) =>
        Map("code" -> (depth - i), "children" -> List(r))
      }
    // borer does not support more than 64 Array/Object nesting levels
    val depth = 30
    val data = deepNestedData(depth)
    entityForRequest(Post("/deep-nested-view/nested_view", encodeJs(data)), decodeJs) shouldBe data
    entityForRequest(Post("/deep-nested-data", encodeJs(data)), decodeJs) shouldBe data
  }

  it should "control request size limit" in {
    val uri = "/public/entity_size_limit"
    entityForRequest(Post(uri, encodeJs(Map("id" -> 1, "name" -> "John"))), decodeJs) shouldBe Map("id" -> 1, "name" -> "John")
    val (status, result) = statusAndEntityForRequest(Post(
      uri, encodeJs(Map("id" -> 1, "name" -> "John John John John John John John John John John John John John"))
    ))
    status shouldBe StatusCodes.ContentTooLarge
    result shouldBe "Content too large: actual size - 82, limit - 64"
  }

  it should "control request size limit with request handlers" in {
    val small = Map("id" -> 1, "name" -> "John")
    val large = Map("id" -> 1, "name" -> "John John John John John John John John John John John John John")
    Seq("/req-size-limit/string", "/req-size-limit/number", "/req-size-limit/view/entity_size_limit") foreach { uri =>
      entityForRequest(Post(uri, encodeJs(small)), decodeJs) shouldBe small
      val (status, result) = statusAndEntityForRequest(Post(uri, encodeJs(large)))
      status shouldBe StatusCodes.ContentTooLarge
      result shouldBe "Content too large: actual size - 82, limit - 64"
    }
    statusAndEntityForRequest(Post("/req-size-limit/invalid", encodeJs(small)))._1 shouldBe
      StatusCodes.InternalServerError
  }

  it should "update request timeout with request handlers" in {
    import org.apache.pekko.http.scaladsl.model.headers.`Timeout-Access`
    import scala.concurrent.duration._
    def timeoutAfter(timeout: Any): Duration = {
      val ta = new RecordingTimeoutAccess
      val ctx = WabaseRequestContext(null, Get("/").addHeader(`Timeout-Access`(ta)))
      handlers.RequestHandlers.withReqTimeout(timeout, ctx) shouldBe ctx
      ta.timeout
    }
    timeoutAfter("30s") shouldBe 30.seconds
    timeoutAfter("2 minutes") shouldBe 2.minutes
    timeoutAfter(1500L) shouldBe 1500.millis
    intercept[IllegalArgumentException](timeoutAfter("30 parsecs")).getMessage shouldBe
      "Invalid request timeout: '30 parsecs'"
    intercept[IllegalArgumentException](timeoutAfter(null)).getMessage shouldBe
      "request timeout must not be null"
    // no Timeout-Access header - warning is logged, context returned unchanged
    val ctx = WabaseRequestContext(null, Get("/"), logger = com.typesafe.scalalogging.Logger("timeout-test"))
    handlers.RequestHandlers.withReqTimeout("30s", ctx) shouldBe ctx
  }

  it should "resolve strict entity timeout" in {
    import org.apache.pekko.http.scaladsl.model.headers.`Timeout-Access`
    import scala.concurrent.duration._
    def ctx(timeout: Option[Duration]) = {
      val req = timeout.map { t =>
        val ta = new RecordingTimeoutAccess
        ta.timeout = t
        Get("/").addHeader(`Timeout-Access`(ta))
      }.getOrElse(Get("/"))
      WabaseRequestContext(null, req)
    }
    val fallback = config.getDuration("pekko.http.server.idle-timeout").toMillis.millis
    WabaseService.StrictEntityTimeoutFallback shouldBe fallback
    WabaseService.strictEntityTimeout(ctx(None)) shouldBe fallback
    WabaseService.strictEntityTimeout(ctx(Some(Duration.Inf))) shouldBe fallback
    WabaseService.strictEntityTimeout(ctx(Some(30.seconds))) shouldBe 30.seconds
    val updated = handlers.RequestHandlers.withReqTimeout("45s", ctx(Some(30.seconds)))
    WabaseService.strictEntityTimeout(updated) shouldBe 45.seconds
  }

  it should "resolve strict entity timeout fallback from config" in {
    import com.typesafe.config.ConfigFactory
    import scala.concurrent.duration._
    def fallback(value: String) =
      AppQuerease.strictEntityTimeoutFromConfig(ConfigFactory.parseString(s"app.strict-entity-timeout = $value"))
    fallback("15s") shouldBe 15.seconds
    fallback("500 ms") shouldBe 500.millis
    Seq("infinite", "inf", "off", " Infinite ").foreach { v =>
      fallback(s""""$v"""") shouldBe AppQuerease.InfiniteStrictEntityTimeout
    }
  }

  it should "make request entity strict and decode body" in {
    import org.apache.pekko.http.scaladsl.model.{ContentTypes, EntityStreamSizeException, FormData}
    import org.apache.pekko.stream.scaladsl.Source
    import org.apache.pekko.util.ByteString
    import scala.concurrent.Await
    import scala.concurrent.duration._
    def await[T](f: Future[T]) = Await.result(f, 5.seconds)
    def streamed(s: String) = HttpEntity.Default(ContentTypes.`application/json`, s.length,
      Source(s.grouped(4).map(ByteString(_)).toList))
    def body(entity: RequestEntity) =
      await(WabaseService.strictBody(WabaseRequestContext(wa, Post("/", entity), as = as)))

    val json = encodeJs(Map("id" -> 1, "name" -> "John"))
    val (strictCtx, mapBody) = body(streamed(json))
    mapBody shouldBe Map("id" -> 1, "name" -> "John")
    strictCtx.req.entity.isStrict shouldBe true
    // strict entity can be consumed again
    await(WabaseService.toMapEntityDecoder(strictCtx)) shouldBe Map("id" -> 1, "name" -> "John")
    await(WabaseService.strictBody(strictCtx))._2 shouldBe Map("id" -> 1, "name" -> "John")

    body(streamed(encodeJs(List(1, 2, 3))))._2 shouldBe List(1, 2, 3)
    body(FormData("a" -> "1", "b" -> "x").toEntity)._2 shouldBe Map("a" -> "1", "b" -> "x")

    val emptyCtx = WabaseRequestContext(wa, Post("/"), as = as)
    await(WabaseService.strictBody(emptyCtx)) shouldBe ((emptyCtx, null))
    assert(body(HttpEntity.Chunked.fromData(ContentTypes.`application/json`, Source.empty))._2 == null)

    intercept[EntityStreamSizeException](body(streamed(json).withSizeLimit(8)))
  }

  it should "handle http head method" in {
    callRoute("/head") shouldBe "Mon, 29 Sep 2025 22:18:54 EET"
  }

  val count = 1024
  it should s"do ${count * 2} wabase service routes" in {
    1 to count foreach { _ =>
      callRoute("/long-handler-chain") shouldBe "Data from Test user: /long-handler-chain/added-segment transformed response"
      callRoute("/static_resources/file.txt") shouldBe "Resource: static_resources/file.txt from uri: /static_resources/file.txt"
    }
  }
}

class View1 extends Dto {
  var id: Long = _
  var name: String = _
}

object UserParameterProviderFactory extends AppQuerease.InjectionParametersProviderFactory {
  def createInjectionParametersProvider: AppQuerease.InjectionParametersProvider = ctx => {
    case par if par.getType.isAssignableFrom(classOf[WabaseUser]) =>
      WabaseUser(ctx.data("current_user").asInstanceOf[Map[String, Any]])
  }
}

object WabaseTestHandlers {

  import TestWabaseServer.entity

  def simpleHandler(ctx: WabaseRequestContext) =
    Future.successful { HttpResponse(entity = "Simple handler response") }

  def noParamHandler = "No param handler"

  def urlTransformer(uri: Uri) = uri.withPath(uri.path ?/ "added-segment")

  def uriValue(uri: Uri) = HttpResponse(entity = uri.toString())

  def responseTransformer(resp: HttpResponse)(implicit ec: ExecutionContext, as: ActorSystem) =
    resp.withEntity(entity(resp) + " transformed response")

  def echo(req: HttpRequest)(implicit ec: ExecutionContext, as: ActorSystem) = HttpResponse(entity = entity(req))

  def methodAndPathMatch(req: HttpRequest) = s"Http method with path match: ${req.method.value} ${req.uri.path}"

  def methodAndPath(req: HttpRequest) = s"${req.method.value} ${req.uri.path}"

  def decodedMapEntity(map: Map[String, Any]) = ResultEncoder.encodeAnyToJsonString(map)

  def decodedSeqEntity(seq: Seq[Any]) = ResultEncoder.encodeAnyToJsonString(seq)

  def decodedStringEntity(str: String) = str

  def decodedDtoEntity(dto: View1) = s"${dto.id}:${dto.name}"

  def transformer(innerHandler: WabaseService.RequestHandler)(
    implicit as: ActorSystem, ec: ExecutionContext): WabaseService.RequestHandler = { ctx =>
    innerHandler(ctx.copy(req = ctx.req.withEntity("Request transformed " + entity(ctx.req))))
      .map { resp => resp.withEntity(entity(resp) + " response transformed") }
  }

  def optionHandler(ctx: WabaseRequestContext) = {
    ctx.req.uri.query().toMap.get("key").filter(_ == "true").map(_ => "yes")
  }

  def testAuth(ctx: WabaseRequestContext) =
    ctx.copy(user = WabaseUser(Map("id" -> 111, "name" -> "Test user", "password" -> "password")))

  def respondWithUserName(ctx: WabaseRequestContext) = HttpResponse(entity = ctx.user.name)

  def mergeUserData(user: WabaseUser, resp: HttpResponse) =
    WabaseAuthentication.userPrincipal(WabaseAuthentication.mergeReqRespUserData(user, resp))

  def addUserData(user: WabaseUser, resp: HttpResponse)(implicit ec: ExecutionContext, as: ActorSystem) =
    resp.withEntity(s"Data from ${user.name}: " + entity(resp))

  def currentUser(user: WabaseUser) = user.name

  def keyExtractor(ctx: WabaseRequestContext, uri: Uri) = {
    val R = ctx.route.path
    val R(key) = uri.path.toString(): @unchecked
    ctx.copy(key = Seq(key))
  }

  def keyChecker(ctx: WabaseRequestContext) = ctx.key match {
    case Seq(key) =>
      val nr = String.valueOf(key).toInt
      if (nr > 3) HttpResponse(entity = s"Key: $nr") else throw BusinessException(s"Key must be greater then 3, got: $nr")
    case x => sys.error(s"Wrong key: $x")
  }

  def keyInAction(key: String) = key.toInt

  def testHandler(ctx: WabaseRequestContext) = s"Key: [${ctx.key.mkString(", ")}]"
  def map_handler(uri: Uri) = uri.query().toMap
  def seq_handler(ctx: WabaseRequestContext) = ctx.key
  @annotation.nowarn("msg=Manifest")
  def dto_handler(ctx: WabaseRequestContext) = ctx.wabase.qio.fill[View1](ctx.req.uri.query().toMap)
  @annotation.nowarn("msg=Manifest")
  def dto_seq_handler(ctx: WabaseRequestContext) = {
    val lists = ctx.req.uri.query().toMultiMap.map { case (k, v) => v.map(k -> _) }.toList
    require(lists.size == 2, s"Expected 2 query multi-map lists, got ${lists.size}")
    val l1 = lists(0)
    val l2 = lists(1)
    l1.zip(l2)
      .map { case (a, b) => Map(a, b) }
      .map(m => ctx.wabase.qio.fill[View1](m))
  }

  def staticResources(dir: String, file: String)(uri: Uri) = s"Resource: $dir/$file from uri: ${uri.path}"

  def tresqlScalarArg(s: String, key: String) = s"$s / $key"
  def tresqlAnyArg(a: Any) = ResultEncoder.encodeAnyToJsonString(a)
  def tresqlDtoArrayArg(a: Array[View1]) = a.map(d => s"${d.id}:${d.name}").mkString(",")
  def tresqlDtoArg(d: View1) = Option(d).map(d => s"${d.id}:${d.name}").getOrElse("no row")
  def tresqlMapArg(m: Map[String, Any]) = ResultEncoder.encodeAnyToJsonString(m)
  def tresqlIteratorArg(it: Iterator[_]) = "unreachable"
  def tresqlArgAndEntity(s: String, entity: Map[String, Any]) = s"$s / ${ResultEncoder.encodeAnyToJsonString(entity)}"
  def tresqlBodyToQuery(name: String, uri: Uri): Uri = uri.withQuery(Uri.Query("from_body" -> name))
  def queryAndEntity(uri: Uri, entity: Map[String, Any]) = s"${uri.rawQueryString.getOrElse("")} / ${ResultEncoder.encodeAnyToJsonString(entity)}"

  def errorHandler(ctx: WabaseRequestContext): WabaseService.ErrorHandler = {
    ({
      case e: NumberFormatException =>
        Future.successful(HttpResponse(
          status = StatusCodes.BadRequest,
          entity = s"[${WabaseErrorHandler.ctxDebugInfo(ctx)}] Key must be number instead got: ${e.getMessage}"
        ))
    }: WabaseService.ErrorHandler) orElse WabaseErrorHandler.errorHandler(ctx)
  }

  def error = throw new IllegalArgumentException("Error")
  def authError = throw new AuthenticationException("bad")
  def csrfException = throw new CSRFException("bad")
}
