package wabase.app

import com.typesafe.config.ConfigFactory
import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.http.scaladsl.Http
import org.apache.pekko.http.scaladsl.client.RequestBuilding.Post
import org.apache.pekko.http.scaladsl.marshalling.{Marshal, Marshaller, ToEntityMarshaller}
import org.apache.pekko.http.scaladsl.model._
import org.apache.pekko.http.scaladsl.model.headers.{EntityTag, HttpCookie}
import org.apache.pekko.http.scaladsl.model.ws.{Message, TextMessage, WebSocketRequest}
import org.apache.pekko.http.scaladsl.unmarshalling.Unmarshal
import org.apache.pekko.stream.scaladsl.{Flow, Keep, Sink, Source}
import org.apache.pekko.util.ByteString
import org.mojoz.metadata.ViewDef
import org.mojoz.metadata.out.DdlGenerator
import org.wabase.AppMetadata.FilterParameter
import org.wabase.handlers.CacheConditionHandlers.conditional
import org.wabase.WabaseService.{MediaTypes, RequestHandler}
import org.wabase.WabaseUnmarshallers.mapUnmarshaller
import org.wabase._
import org.tresql.Query
import org.wabase.AppMetadata.DbAccessKey
import org.wabase.ds.ConnectionPools
import org.wabase.swagger.WabaseSwaggerGenerator

import scala.concurrent.duration.DurationInt
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.util.Try

object BusinessScenariosTools extends Loggable {
  def executeStatements(statements: String*): Unit =
    executeStatementsOn(TresqlResourcesConf.DefaultCpName, statements)

  /** Runs statements on one pool and commits. PostgreSQL keeps DDL in the transaction. */
  def executeStatementsOn(poolName: String, statements: Seq[String]): Unit = {
    val conn = ConnectionPools(poolName).getConnection()
    try {
      val statement = conn.createStatement
      try statements foreach { st =>
        logger.debug(st)
        try statement.execute(st) catch {
          case util.control.NonFatal(ex) =>
            logger.error(s"Failed to execute statement: $st")
            throw ex
        }
      } finally statement.close()
      conn.commit()
    } finally conn.close()
  }

  def requestInfo(req: HttpRequest)(implicit as: ActorSystem, ec: ExecutionContext): Future[Map[String, Any]] = {
    Unmarshal(req.entity).to[Map[String, Any]].map { map =>
      val contentType     = req.entity.contentType
      val contentTypeName = s"${contentType.mediaType.mainType}/${contentType.mediaType.subType}"
      def transformFileContentToString(map: Map[String, Any]) =
        MapUtils.transform("file/content", _.asInstanceOf[ByteString].utf8String, map)
      val contentTypeParameters =
        Try(contentType.toString.drop(contentTypeName.length + 1).trim).toOption.filter(_ != "").orNull
      Map(
        "content-type" -> contentTypeName,
        "content-type-parameters" -> contentTypeParameters,
        "data" -> transformFileContentToString(map),
      ).filter(_._2 != null).toMap
    }
  }

  def echo(req: HttpRequest)(implicit as: ActorSystem, ec: ExecutionContext): HttpResponse = {
    HttpResponse(StatusCodes.OK, entity = req.entity)
  }

  def sleep(millis: Long, response: HttpResponse)(implicit ec: ExecutionContext): Future[HttpResponse] = Future {
    Thread.sleep(millis)
    response
  }

  def toIntArray(coll: Seq[Int]): Array[java.lang.Integer] = {
    coll.map(Integer.valueOf).toArray[java.lang.Integer]
  }
  def toStringArray(coll: Seq[String]): Array[String] = coll.toArray[String]

  /** Throws BusinessException which is mapped to 400 response so that rethrow of original exception
    * can be distinguished from any other exception (which would be mapped to 500 response) */
  def businessError(message: String): Nothing = throw new BusinessException(message)

  /** Renders rows from a route tresql argument with the same content negotiation as a view list.
    * The result is already a list of maps (a tresql `Result` cannot be a handler argument), so column
    * order and JDBC classes — `OffsetDateTime`, `OffsetTime` — come from that list. */
  def renderRows(statusCode: Int, rows: Seq[Map[String, Any]], ctx: WabaseRequestContext): Future[HttpResponse] = {
    implicit val as: ActorSystem = ctx.as
    implicit val ec: ExecutionContext = as.dispatcher
    acceptedContentType(ctx.req).flatMap { contentType =>
      val data = if (rows == null) Iterator.empty else rows.iterator
      ctx.wabase.qe.renderedSource(data, contentType, null, isCollection = true)(
        WabaseAppConfig.SerializationBufferSize,
        WabaseAppConfig.SerializationBufferMaxFileSize,
      ).map { case (src, length) =>
        val entity = length match {
          case Some(l) => HttpEntity(contentType, l, src)
          case None    => HttpEntity.Chunked.fromData(contentType, src)
        }
        HttpResponse(statusCode, entity = entity)
      }
    }
  }

  private def acceptedContentType(req: HttpRequest)(implicit ec: ExecutionContext): Future[ContentType] = {
    val marshallers = ResultRenderers.renderers.keys.toList.map { contentType =>
      // Empty entity's content type is none/none. The negotiated type has to be on the entity
      // because renderedSource looks that value up in ResultRenderers.renderers.
      Marshaller.withFixedContentType[Unit, MessageEntity](contentType)(_ =>
        HttpEntity.Strict(contentType, ByteString.empty))
    }
    implicit val marshaller: ToEntityMarshaller[Unit] = Marshaller.oneOf(marshallers: _*)
    Marshal(()).toResponseFor(req).map(_.entity.contentType)
  }

  def identityCsrfCookieTransformer(cookie: HttpCookie): HttpCookie = cookie

  def queryParamsDecoder(): HttpRequest => Map[String, Any] = (req: HttpRequest) => {
    if (req.uri.path.toString() == "/json-query-param") {
      val params = req.uri.query().toMap.map {
        case (n, v) if Set("query", "filter")(n) => n -> CborOrJsonAnyValueDecoder.decode(ByteString(v))
        case x => x
      }
      params.get("query").collect { case m: Map[String, Any]@unchecked => params ++ m }.getOrElse(params)
    } else null
  }
}

object ScriptValidations {
  def loadValidations(viewName: String, actionName: String, dbAccess: DbAccess)(implicit qe: AppQuerease) = {
    if (viewName == "save_person_email" || viewName == "validation_params_step" ||
        viewName == "person_redirect" && actionName == "update+") {
      WabaseScriptValidation.loadValidations(viewName, actionName, dbAccess)
    } else Nil
  }
}

object Guidelines {
  def requestCalculation(result: Array[dto.response_calculation_view],
                         filterCond: dto.request_calculation_view) = {
    result.filter(d => d.code == "code2" && d.category == filterCond.category)
  }

  @annotation.nowarn("msg=Manifest")
  def qeCall(ctx: WabaseRequestContext) = {
    val result = ctx.wabase.withConn("guideline_calculation_helper", "list", ctx.queryTimeout,
      ctx.logger.underlying.getName) { implicit res =>
      implicit val qio: AppQuereaseIo[Dto] = ctx.wabase.qio
      ctx.wabase.qe.list[dto.guideline_calculation_helper](Map[String, Any]())
    }
    HttpResponse(
      status = StatusCodes.OK,
      entity = HttpEntity(ContentTypes.`application/json`,
        ResultEncoder.encodeAnyToJsonByteString(result.map(_.toMap(ctx.wabase.qe))))
    )
  }
}

object SwaggerTests {
  def generateSwaggerJsonForRedirects(ctx: WabaseRequestContext): RequestHandler = {
    conditional(EntityTag(ctx.wabase.app.metadataVersionString), DateTime(ctx.wabase.app.startupTimeMillis), _ => {
      Future.successful {
        val hasApi = ctx.wabase.app.hasApiSync(_: ViewDef, null, _: String, _: Int, _ => Future.successful(true))(scala.concurrent.ExecutionContext.global)
        val generatorConfig = ConfigFactory.parseString(s"""app.marshal_key_as_json = false""").withFallback(org.wabase.config)
        val generator = new WabaseSwaggerGenerator(Seq(ctx.wabase.qe), config.getString("app.host"), hasApi, config = generatorConfig) {
          override def getQueryParameters(method: String, viewDef: ViewDef, keySize: Int = 99): Seq[FilterParameter] = {
            super.getQueryParameters(method, viewDef, keySize)
              .filterNot(p => ctx.wabase.app.isInternalParameter(viewDef, p.name))
          }
        }
        HttpResponse(entity = HttpEntity(MediaTypes.`application/json`, generator.generateSwaggerJson))
      }
    })
  }

  /** Sorted `components.schemas` names from the same generator as `swaggerJson`. */
  def swaggerSchemaNames(ctx: WabaseRequestContext): HttpResponse = {
    import scala.jdk.CollectionConverters._
    val names = Option(WabaseService.createSwaggerGenerator(ctx).swaggerDocument.getComponents)
      .flatMap(c => Option(c.getSchemas))
      .map(_.keySet.asScala.toSeq.sorted)
      .getOrElse(Nil)
    HttpResponse(entity = HttpEntity(ContentTypes.`application/json`,
      ResultEncoder.encodeAnyToJsonByteString(names)))
  }
}

class BusinessScenariosSpecs extends BusinessScenariosBaseSpecs("http_tests") {
  import BusinessScenariosTools._
  lazy val server = new RunningServer
  override def initHttpClient = server
  override def beforeAll() = {
    GreenMailServer.startIfEnabled(config)
    startS3ServerIfEnabled()
    startKafkaIfEnabled()
    server
    // i18n jdbc bundle tables must exist before any translation
    createTables(Seq("bundle", "translation"))
  }
  override def afterAll() = {
    try server.unbind() // unbind for cross-scala tests
    finally {
      try GreenMailServer.stop()
      finally try stopS3Server()
      finally stopKafka()
    }
  }

  /** In-process S3 server for 's3' file streamer (see reference.conf) - started on configured endpoint
    * port with [[S3TestServer]] credentials, bucket from files.root is created. Must be started before
    * server, S3Storage is created with file streamers on server start. */
  private var s3Server: S3TestServer = null
  private def startS3ServerIfEnabled(): Unit = {
    val s3FilesPath = "file-streamer.s3.files"
    if (config.hasPath(s3FilesPath)) {
      val files  = config.getConfig(s3FilesPath)
      val port   = new java.net.URI(files.getString("s3.endpoint-url")).getPort
      val bucket = files.getString("root").split("/", 2).head
      s3Server = new S3TestServer(port).start()
      s3Server.createBucket(bucket)
    }
  }
  private def stopS3Server(): Unit =
    if (s3Server != null) try s3Server.stop() finally s3Server = null

  /** In-process kafka broker for 'main' messaging provider (see reference.conf) - started on bootstrap-servers port.
    * Must be started before server, messaging providers are created on server start. */
  private var kafka: io.github.embeddedkafka.EmbeddedK = null
  private def startKafkaIfEnabled(): Unit = {
    val msgProviderPath = "msg-provider.main"
    if (config.hasPath(msgProviderPath)) {
      val port = config.getString(s"$msgProviderPath.bootstrap-servers").split(":").last.toInt
      kafka = io.github.embeddedkafka.EmbeddedKafka.start()(io.github.embeddedkafka.EmbeddedKafkaConfig(
        kafkaPort = port,
        zooKeeperPort = 0,
        customBrokerProperties = Map("group.initial.rebalance.delay.ms" -> "0"),
      ))
    }
  }
  private def stopKafka(): Unit =
    if (kafka != null) try kafka.stop(clearLogs = true) finally kafka = null // EmbeddedKafka.stop() stops all

  override def scenariosAutoLogin  = false
  override def scenariosAutoLogout = false

  /** `db:table` names a table in that database. A bare name uses the default database. */
  private def dbAndTable(spec: String): (String, String) = {
    val trimmed = spec.trim
    val colon = trimmed.indexOf(':')
    if (colon < 0) (null, trimmed)
    else (trimmed.substring(0, colon).trim, trimmed.substring(colon + 1).trim)
  }

  private def tableSpecs(pathSuffix: String): Seq[String] =
    pathSuffix.split(",").toSeq.map(_.trim).filter(_.nonEmpty)

  private def poolName(db: String): String =
    if (db == null || db.isEmpty) TresqlResourcesConf.DefaultCpName else db

  private def isPostgresql(db: String): Boolean =
    config.getString(s"jdbc.cp.${poolName(db)}.jdbcUrl").startsWith("jdbc:postgresql:")

  /** Databases named in tresql (`+db:table`, `|db:query`) that need their own connection. */
  private def extraDbs(tresql: String): Seq[DbAccessKey] = {
    val parser = new org.tresql.QueryParser
    parser.traverser(parser.dbExtractor)(Nil: List[org.tresql.ast.Db])(parser.parseExp(tresql))
      .flatMap(d => Option(d.db))
      .distinct
      .map(DbAccessKey(_))
  }

  def createTables(tableNames: Seq[String]): Unit = {
    // Option key: groupBy cannot use null for the default database
    tableNames.map(dbAndTable).groupBy(spec => Option(spec._1)).foreach { case (dbOpt, specs) =>
      val db = dbOpt.orNull
      val tableDefs = specs.map { case (_, tableName) => qe.tableMetadata.tableDef(tableName, db) }.toVector
      val generator = if (isPostgresql(db)) DdlGenerator.postgresql() else DdlGenerator.hsqldb()
      val statements = generator.schema(tableDefs).split(";[\r\n]+").toSeq.filter(_.trim.nonEmpty)
      executeStatementsOn(poolName(db), statements)
    }
  }

  override def backdoorAction(requestInfo: RequestInfo, context: Map[String, Any], map: Map[String, Any]): Any = {
    import requestInfo.path
    if (path.startsWith("/backdoor/create-sequences/")) {
      val seqNames   = path.substring("/backdoor/create-sequences/".length).split(",").toSeq
      val statements = seqNames.map { seqName => s"create sequence $seqName start with 1;" }
      executeStatements(statements: _*)
    } else if (path.startsWith("/backdoor/create-tables/")) {
      createTables(tableSpecs(path.substring("/backdoor/create-tables/".length)))
    } else if (path.startsWith("/backdoor/drop-sequences/")) {
      val seqNames   = path.substring("/backdoor/drop-sequences/".length).split(",").toSeq
      val statements = seqNames.map { seqName => s"drop sequence $seqName;" }
      executeStatements(statements: _*)
    } else if (path.startsWith("/backdoor/drop-tables/")) {
      tableSpecs(path.substring("/backdoor/drop-tables/".length))
        .map(dbAndTable).groupBy(spec => Option(spec._1)).foreach { case (dbOpt, specs) =>
          val statements = specs.map { case (_, tableName) => s"drop table $tableName;" }
          executeStatementsOn(poolName(dbOpt.orNull), statements)
        }
    } else if (path == "/backdoor/tresql_transaction") {
      val tresql = requestInfo.requestString
      db.newTransaction(extraDb = extraDbs(tresql)) { implicit res =>
        Query(tresql, context)
      }
      Map("result" -> "ok")
    } else {
      super.backdoorAction(requestInfo, context, map)
    }
  }

  behavior of "server notifications"
  it should "read web socket messages" in {
    val port = config.getString("port")
    implicit val as: ActorSystem = ActorSystem("test-server-ws-messages-client")
    implicit val ec: ExecutionContext = as.dispatcher

    val topic = "test_topic"

    val sink =
      Sink.takeLast[Message](3).mapMaterializedValue(_.map(_.map {
        case message: TextMessage.Strict => message.text
        case _ => ""
      }))

    val flow = Flow.fromSinkAndSourceMat(sink,
      Source.maybe[Message]/*keep web socket alive until promise is completed*/)(Keep.both)

    val (upgradeResponse, (resF, close)) =
      Http().singleWebSocketRequest(WebSocketRequest(s"ws://localhost:$port/server_ws_events_subscription/$topic"), flow)
    val upgrade = Await.result(upgradeResponse, 2.seconds)
    upgrade.response.status shouldBe StatusCodes.SwitchingProtocols
    Future.traverse(List("ws_value1", "ws_value2", "ws_value3")) { value =>
      Http()
        .singleRequest(Post(s"http://localhost:$port/data/server_events/$topic?value=$value"))
    }.flatMap(_ => resF)
    // wait until all messages are arrived in the sink
    Thread.sleep(1000)
    // close the connection
    close.success(None)
    val res = Await.result(resF, 1.second)
    res.sorted shouldBe List("ws_value1", "ws_value2", "ws_value3")
  }

  behavior of "deferred request notifications"

  /** Notification listener: received message data and close function */
  private case class NotificationListener(messages: () => List[String], close: () => Unit)

  /** Deferred request of one user is notified only to this user, result is available only to this user */
  private def deferredNotificationScenario(
    clientName: String,
    listen: (httpClient.CookieMap, ActorSystem) => NotificationListener,
  ): Unit = {
    import scala.collection.immutable.{Seq => iSeq}
    import httpClient.mapMarshaller
    implicit val as: ActorSystem = ActorSystem(clientName)
    val timeout = 5.seconds
    val passwordHash = "$s0$e0801$TGjFLCsGoe+cy8xxOh+VJQ==$W+KP7YQBJrSJxebhQPBHh9zrQc+JCLlavciy5gMHxG0=" // secret
    val tables = List("deferred_file_body_info", "deferred_file_info", "deferred_request", "user", "user_role")

    def login(name: String): httpClient.CookieMap = {
      val cookies = new httpClient.CookieMap
      Await.result(httpClient.httpPost[Map[String, Any], String](HttpMethods.POST, "login_using_json_or_urlencoded",
        Map("name" -> name, "password" -> "secret"), iSeq(), cookieStorage = cookies, timeout = timeout), timeout)
      cookies
    }
    def statuses(listener: NotificationListener, hash: String): List[String] =
      listener.messages().map(m => CborOrJsonAnyValueDecoder.decode(ByteString(m))).collect {
        case m: Map[String, Any] @unchecked if m.contains(hash) =>
          m(hash).asInstanceOf[Map[String, Any]]("status").toString
      }

    executeStatements("create sequence seq start with 1")
    createTables(tables)
    try {
      List("john", "jane") foreach { name =>
        httpClient.httpPostAwait[Map[String, Any], String](HttpMethods.POST, "data/user",
          Map("name" -> name, "password" -> passwordHash))
      }
      val john = login("john")
      val jane = login("jane")
      val johnListener = listen(john, as)
      val janeListener = listen(jane, as)
      try {
        val hash = Await.result(httpClient.httpGet[Map[String, Any]]("slow-respond",
          cookieStorage = john, timeout = timeout), timeout)("deferred").toString

        val deadline = System.currentTimeMillis + 10000
        while (!statuses(johnListener, hash).contains(DeferredControl.DEFERRED_OK) &&
          System.currentTimeMillis < deadline) Thread.sleep(50)
        statuses(johnListener, hash) should contain allOf (DeferredControl.DEFERRED_EXE, DeferredControl.DEFERRED_OK)
        Thread.sleep(300) // let any misrouted notification arrive
        statuses(janeListener, hash) shouldBe empty

        Await.result(httpClient.httpGet[String](s"deferred-result/$hash",
          cookieStorage = john, timeout = timeout), timeout) shouldBe "slow done"
        Await.result(httpClient.httpGet[String](s"deferred-result/$hash", cookieStorage = jane,
          timeout = timeout, throwHttpErrors = false), timeout) should not be "slow done"
      } finally {
        johnListener.close()
        janeListener.close()
      }
    } finally {
      executeStatements(tables.reverse.map(t => s"drop table $t") :+ "drop sequence seq": _*)
      // This system owns the websocket or SSE client pool. Shut it down before terminate.
      try Await.result(Http().shutdownAllConnectionPools(), 10.seconds)
      finally Await.result(as.terminate(), 10.seconds)
    }
  }

  it should "notify only request user about deferred request status through web socket" in {
    import scala.jdk.CollectionConverters._
    val wsUri = s"ws://localhost:${config.getString("port")}/ws"
    deferredNotificationScenario("test-deferred-ws-client", { (cookies, system) =>
      implicit val as: ActorSystem = system
      implicit val ec: ExecutionContext = as.dispatcher
      val messages = new java.util.concurrent.ConcurrentLinkedQueue[String]
      val flow: Flow[Message, Message, scala.concurrent.Promise[Option[Message]]] = Flow.fromSinkAndSourceMat(
        Flow[Message]
          .mapAsync(1) {
            case m: TextMessage => m.toStrict(5.seconds).map(_.text)
            case _ => Future.successful("")
          }
          .to(Sink.foreach(messages.add)),
        Source.maybe[Message])(Keep.right)
      val (upgradeF, close) = Http().singleWebSocketRequest(
        WebSocketRequest(wsUri, extraHeaders = cookies.getCookies(Uri(wsUri))), flow)
      Await.result(upgradeF, 5.seconds).response.status shouldBe StatusCodes.SwitchingProtocols
      NotificationListener(() => messages.asScala.toList, () => close.success(None))
    })
  }

  it should "notify only request user about deferred request status through server sent events" in {
    val sseUri = s"http://localhost:${config.getString("port")}/sse"
    deferredNotificationScenario("test-deferred-sse-client", { (cookies, system) =>
      implicit val as: ActorSystem = system
      val response = Await.result(Http().singleRequest(HttpRequest(uri = sseUri,
        headers = cookies.getCookies(Uri(sseUri)) :+ headers.Accept(org.apache.pekko.http.scaladsl.model.MediaTypes.`text/event-stream`))), 5.seconds)
      response.status shouldBe StatusCodes.OK
      val handler = new ServerSentEventsHandler(response)
      NotificationListener(() => handler.events.map(_.data).toList, () => handler.close())
    })
  }
}
