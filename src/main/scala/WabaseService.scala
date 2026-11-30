package org.wabase

import org.apache.pekko.http.scaladsl.model.Uri.Path
import org.apache.pekko.http.scaladsl.model.Uri.Path.{Empty, Segment, SlashOrEmpty}
import AppMetadata._
import com.typesafe.scalalogging.Logger
import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.http.scaladsl.marshalling.ToResponseMarshallable
import org.apache.pekko.http.scaladsl.model.headers.{Allow, Cookie, EntityTag, HttpCookie, `Set-Cookie`, `Timeout-Access`}
import org.apache.pekko.http.scaladsl.model.HttpCharsets.`UTF-8`
import org.apache.pekko.http.scaladsl.model.{ContentType, ContentTypes, DateTime, HttpEntity, HttpHeader, HttpMessage, HttpMethod, HttpRequest, HttpResponse, StatusCode, StatusCodes, Uri, MediaType => PekkoMediaType}
import org.apache.pekko.http.scaladsl.unmarshalling.Unmarshaller
import org.mojoz.metadata.ViewDef
import org.slf4j.LoggerFactory
import org.tresql.{ArrayResult, DMLResult, Query, Result, RowLike, SingleValueResult, ast}
import org.tresql.parsing.QueryParsers
import org.wabase.AppMetadata.{Action, RouteDef}
import org.wabase.swagger.WabaseSwaggerGenerator
import org.wabase.WabaseService.{Wabase, extractParams, pathSegments, strictBody}
import org.wabase.ds.QueryTimeout

import scala.annotation.tailrec
import scala.collection.concurrent.TrieMap
import scala.concurrent.{ExecutionContext, Future}
import scala.concurrent.duration.FiniteDuration
import scala.jdk.CollectionConverters._
import scala.reflect.ClassTag
import scala.util.Try
import scala.util.control.NonFatal
import scala.util.parsing.input.CharSequenceReader

case class WabaseUser(properties: Map[String, Any]) {
  val id: Long      = properties.get("id").collect {
    case x: Number => x.longValue
    case s: String => Try(s.toLong).getOrElse(-1L)
  }.getOrElse(-1)
  val name: String  = properties.get("name").map(n => Option(n).map(String.valueOf).orNull)
    .orElse(Option(id).filter(_ != -1).map(_.toString)).orNull
  val roles: Set[String] = properties.get("roles")
    .collect { case r: Iterable[String@unchecked] => r.toSet }.getOrElse(Set())
}

case class WabaseRequestContext(
  wabase: Wabase,
  req: HttpRequest,
  deferred: Deferred = null,
  route: RouteDef = null,
  viewName: String = null,
  action: String = null,
  key: Seq[Any] = Nil,
  applicationState: ApplicationState = null,
  user: WabaseUser = null,
  queryTimeout: QueryTimeout = null,
  as: ActorSystem = null,
  resultFilter: ResultRenderer.ResultFilter = null,
  logger: Logger = null,
) {
  def withResultFilter(resFil: ResultRenderer.ResultFilter): WabaseRequestContext =
    copy(resultFilter = resFil)
}

case class Deferred(
  deferredControl: WabaseDeferredControl = null,
  deferredModule: String = WabaseDeferredControl.defaultModuleId
)

class HttpException(val status: StatusCode, message: String) extends Exception(message)
object HttpException {
  def apply(status: StatusCode): HttpException = new HttpException(status, status.reason)
}

class WabaseService {
  def handle(
    wabase: Wabase,
    deferredControl: WabaseDeferredControl,
  )(req: HttpRequest)(implicit as: ActorSystem): Future[HttpResponse] = {
    WabaseService.handle(wabase, deferredControl)(req)
  }
}

object WabaseService extends Loggable {

  object MediaTypes {
    val `application/json`: PekkoMediaType.WithFixedCharset =
      org.apache.pekko.http.scaladsl.model.MediaTypes.`application/json`
    val `application/yaml`: PekkoMediaType.WithFixedCharset =
      PekkoMediaType.applicationWithFixedCharset("yaml", `UTF-8`, "yaml")
  }

  type RequestHandler = WabaseRequestContext => Future[HttpResponse]
  type ErrorHandler   = PartialFunction[Throwable, Future[HttpResponse]]
  type Wabase = WabaseApp[WabaseUser]
    with Authorization[WabaseUser]
    with QuereaseProvider
    with I18n
    with DbAccess
    with Marshalling
    with AppProvider[WabaseUser]
    with Execution

  def handle(
    wabase: Wabase,
    deferredControl: WabaseDeferredControl,
  )(req: HttpRequest)(implicit as: ActorSystem): Future[HttpResponse] = {
    val ctx = WabaseRequestContext(wabase, req, Deferred(deferredControl = deferredControl), as = as)
    logger.debug(s"Matching route for path: ${req.uri.path}")
    findRoute(ctx).fold(
      resp => {
        logger.debug(s"Route not found for path: ${req.uri.path}, error code: ${resp.status}")
        Future.successful(resp)
      },
      route => {
        // route logger
        val ctxWithLogger = ctx.copy(logger = routeLogger(ctx.req))
        ctxWithLogger.logger
          .debug(s"Route '${route.methods.map(_.value + " ").mkString}${route.path}' matched for request '${
            ctxWithLogger.req.method.value} ${ctxWithLogger.req.uri}'")
        doRoute(ctxWithLogger.copy(route = route))
      }
    )
  }

  private val LoggerNameFactory =
    getObjectOrNewInstance(config.getString("app.wabase-logger-name-factory"), "logger name factory")
      .asInstanceOf[LoggerNameFactory]
  def routeLogger(req: HttpRequest): Logger = {
    Logger(LoggerFactory.getLogger(LoggerNameFactory.loggerName(req)))
  }

  private val swaggerGeneratorFactory =
    getObjectOrNewInstance(config.getString("app.wabase-swagger-generator-factory"), "swagger generator factory")
      .asInstanceOf[WabaseSwaggerGeneratorFactory]
  def createSwaggerGenerator(ctx: WabaseRequestContext) =
    swaggerGeneratorFactory.createSwaggerGenerator(ctx)

  /* If route found return Right(route) else Left(http client error) */
  def findRoute(ctx: WabaseRequestContext): Either[HttpResponse, RouteDef] = {
    val pathString = WabaseService.toReadableString(ctx.req.uri.path)
    val method = ctx.req.method
    // Collect allowed methods for path matches so 405 responses can include a proper Allow header
    // (RFC 9110 §15.5.6 requires Allow on Method Not Allowed).
    var allowedMethods: Set[HttpMethod] = Set.empty
    ctx.wabase.qe.routeDefs.find { rd =>
        rd.path.pattern.matcher(pathString).matches &&
          (rd.methods.isEmpty || rd.methods(method) || {
            allowedMethods ++= rd.methods
            false
          })
      }.map(Right[HttpResponse, RouteDef])
      .getOrElse {
        if (allowedMethods.nonEmpty) Left(methodNotAllowed(allowedMethods))
        else Left(notFound)
      }
  }

  /** 405 response with Allow header listing methods currently supported for the resource. */
  def methodNotAllowed(allowedMethods: Iterable[HttpMethod]): HttpResponse =
    HttpResponse(
      status = StatusCodes.MethodNotAllowed,
      headers = List(Allow(allowedMethods.toList.sortBy(_.value))),
    )

  /** Request handler chains built once per route handler invocation. Routes come from metadata,
    * so the map's size is bounded by the number of distinct handler invocations. */
  private val requestHandlerChains = TrieMap[Action.Invocation, RequestHandler]()

  /** Returns request handler chain for route handler invocation, building and caching it on first use */
  def requestHandlerChain(inv: Action.Invocation): RequestHandler =
    requestHandlerChains.getOrElseUpdate(inv, buildRequestHandlerChain(inv, null))

  def doRoute(ctx: WabaseRequestContext)(implicit as: ActorSystem): Future[HttpResponse] = {
    implicit val ec: ExecutionContext = as.dispatcher
    val errorHandler = WabaseService.sealedErrorHandler(WabaseService.errorHandler(ctx))(ctx)
    try {
      val handler = requestHandlerChain(ctx.route.requestHandler)
      handler(ctx).recoverWith(errorHandler)
    } catch { case NonFatal(e) => errorHandler(e) }
  }

  val notFound: HttpResponse = HttpResponse(status = StatusCodes.NotFound)

  def optionalHttpHeaderValue[T](msg: HttpMessage)(extractorF: HttpHeader => Option[T]): Option[T] = {
    msg.headers.collectFirst(Function.unlift(extractorF))
  }

  def optionalHttpHeaderValueByName(msg: HttpMessage)(name: String): Option[String] = {
    optionalHttpHeaderValue(msg)(optionalHttpHeaderValueExtractor(name.toLowerCase))
  }

  def optionalHttpHeaderValuePF[T](msg: HttpMessage)(extractorPF: PartialFunction[HttpHeader, T]): Option[T] = {
    optionalHttpHeaderValue(msg)(extractorPF.lift)
  }

  def optionalHttpHeaderValueExtractor(lowerCaseName: String): HttpHeader => Option[String] = {
    case h: HttpHeader if h.is(lowerCaseName) => Some(h.value)
    case _                                    => None
  }

  def optionalHeaderValueByType[T <: HttpHeader: ClassTag](msg: HttpMessage): Option[T] =
    optionalHttpHeaderValuePF(msg) ({
      case x if implicitly[ClassTag[T]].runtimeClass.isAssignableFrom(x.getClass) => x.asInstanceOf[T]
    })

  def optionalCookie(req: HttpRequest)(name: String): Option[String] = {
    optionalHttpHeaderValue(req)({
      case Cookie(cookies) => cookies.find(_.name == name).map(_.value)
      case _               => None
    })
  }

  def parameterMultiMap(req: HttpRequest): Map[String, List[String]] = req.uri.query().toMultiMap

  def setCookie(resp: HttpResponse)(first: HttpCookie, more: HttpCookie*): HttpResponse = {
    resp.mapHeaders(_ ++ (first :: more.toList).map(`Set-Cookie`(_)))
  }

  def deleteCookie(resp: HttpResponse)(name: String, domain: String = "", path: String = ""): HttpResponse = {
    val cookie = HttpCookie(name, "",
      domain = Option(domain).filter(_.nonEmpty), path = Option(path).filter(_.nonEmpty))
    resp.mapHeaders(_ ++ Seq(`Set-Cookie`(cookie.withValue("").withExpires(DateTime.MinValue))))
  }

  def pathSegments(path: Path): List[String] = path match {
    case Path.Empty => Nil
    case _: Path.Slash => pathSegments(path.tail)
    case Path.Segment(h, t) => h :: pathSegments(t)
  }

  private val QueryParamsDecoder: HttpRequest => Map[String, Any] =
    if (config.getIsNull("app.query-parameters-decoder")) null
    else invokeFunction(config.getString("app.query-parameters-decoder"), Nil)(
      scala.concurrent.ExecutionContext.Implicits.global).asInstanceOf[HttpRequest => Map[String, Any]]
  def extractParams(ctx: WabaseRequestContext): Map[String, Any] = {
    import ctx._
    AppServiceBase.filterParams(
      wabase.qe.metadataConventions,
      AppServiceBase.NamesForInts,
      AppServiceBase.escapeReflectedXss,
      QueryParamsDecoder,
      req,
    )
  }

  def complete(ctx: WabaseRequestContext, marshallable: => ToResponseMarshallable): Future[HttpResponse] =
    marshallable(ctx.req)(ctx.as.dispatcher)

  /** Utility function. Extracts Content-Type from list of headers since pekko renders content type from http entity not from header list */
  def partitionHeaders(headers: List[HttpHeader]): (Option[ContentType], List[HttpHeader]) = {
    headers.partition(_.is("content-type")) match {
      case (cts, h) => cts.map(cth => ContentType.parse(cth.value)).collectFirst {
        case Right(ct) => ct
        case Left(errs) => throw new IllegalArgumentException(s"Error(s) parsing content type:\n${
          errs.map(_.formatPretty).mkString("\n")
        }")
      } -> h
    }
  }

  def pathMatchedGroups(ctx: WabaseRequestContext): Option[List[String]] = {
    ctx.route.path.unapplySeq(toReadableString(ctx.req.uri.path))
  }

  def conditionsFor(length: Long, lastModified: Long): (Option[EntityTag], Option[DateTime]) = {
    // extractSettings.flatMap(settings =>
      // if (settings.fileGetConditional) {
        val tag = java.lang.Long.toHexString(lastModified ^ java.lang.Long.reverse(length))
        val lastModifiedDateTime = DateTime(math.min(lastModified, System.currentTimeMillis))
        (Some(EntityTag(tag)), Some(lastModifiedDateTime))
      // } else (None, None))
  }

  /** Extracts path segments after the first segment equal to `segment`. */
  def keyAfterSegment(path: Path, segment: String): Seq[String] = {
    def key_path(path: Path): Path = path match {
      case Segment(head, tail) =>
        if (head == segment) tail
        else key_path(tail)
      case Empty => Empty
      case p => key_path(p.tail)
    }
    val keyPath = key_path(path)
    def key(path: Path): List[String] = path match {
      case Segment(v, tail) => v :: key(tail)
      case Empty => Nil
      case p: SlashOrEmpty => key(p.tail)
    }
    key(keyPath)
  }

  def addResultFilter(context: WabaseRequestContext, params: Map[String, Any]): WabaseRequestContext = {
    if (context.resultFilter != null) context
    else Option(context.wabase.createResultFilter(context.action, context.viewName, params)(context.logger))
      .map(context.withResultFilter)
      .getOrElse(context)
  }

  val BodyActions: Set[String] =
    Set(Action.Insert, Action.Update, Action.UpdatePlus, Action.Upsert, Action.Save, Action.Post, Action.Put)

  def toMapForViewEntityDecoder(ctx: WabaseRequestContext): Future[Map[String, Any]] = {
    import ctx._
    implicit val system: ActorSystem = as
    implicit val ec: ExecutionContext = as.dispatcher
    val vd = wabase.qe.viewDef(viewName)
    vd.decoder match {
      case AppMetadata.DefaultDecoder if BodyActions.contains(action) =>
        def defaultContent = wabase.toMapUnmarshallerForView(viewName)(req.entity)
        def mappedContent  = wabase.toMapUnmarshaller(req.entity).map(m => wabase.qe.toCompatibleMap(m, vd))
        req.entity.contentType match {
          case ContentTypes.`application/json` => defaultContent
          case ContentTypes.`application/x-www-form-urlencoded` =>
            mappedContent
          case multipartFormData if WabaseUnmarshallers.isMultipartFormData(multipartFormData.mediaType) =>
            mappedContent
          case _ => defaultContent
        }
      case AppMetadata.CustomDecoder(o, f) if BodyActions.contains(action) =>
        invokeFunction(o, f,
          Seq[(Class[_], () => Any)](
            (classOf[HttpRequest], () => req),
            (classOf[ActorSystem], () => as),
            (classOf[ExecutionContext], () => ec)
          )
        ) match {
          case f: Future[_] => f.mapTo[Map[String, Any]]
          case m: Map[String, Any]@unchecked => Future.successful(m)
          case x => throw new IllegalArgumentException(s"Custom decoder must return Map[String, Any], instead got: $x")
        }
      case AppMetadata.NoneDecoder => Future.successful(Map())
      // non-body action: unconsumed entity is cancelled by pekko, no need to drain it
      case _ => Future.successful(Map())
    }
  }

  def toStringEntityDecoder(ctx: WabaseRequestContext): Future[String] = {
    import ctx._
    implicit val system: ActorSystem = as
    implicit val ec: ExecutionContext = as.dispatcher
    Unmarshaller.stringUnmarshaller(req.entity)
  }

  /** Fallback for [[strictEntityTimeout]] when request has no `Timeout-Access` header
    * (`pekko.http.server.request-timeout` is infinite). Configuration key `app.strict-entity-timeout`. */
  lazy val StrictEntityTimeoutFallback: FiniteDuration =
    FiniteDuration(config.getDuration("app.strict-entity-timeout").toNanos, java.util.concurrent.TimeUnit.NANOSECONDS)

  /** Timeout for making request entity strict - current request timeout from `Timeout-Access` header
    * (reflects updates by `withReqTimeout`, `withViewReqTimeout`) if it is finite, otherwise [[StrictEntityTimeoutFallback]]. */
  def strictEntityTimeout(ctx: WabaseRequestContext): FiniteDuration =
    ctx.req.header[`Timeout-Access`].map(_.timeoutAccess.timeout).collect {
      case fd: FiniteDuration => fd
    }.getOrElse(StrictEntityTimeoutFallback)

  /** Makes request entity strict and decodes it with [[toAnyEntityDecoder]].
    * Returns context with strict entity, so entity can be consumed again further down the handler chain,
    * and decoded body - `Map` or `Seq` or scalar, or null if entity is empty.
    * Entity size limit (pekko `max-content-length` or set by `withReqMaxContentSize`, `withViewReqMaxContentSize`)
    * is enforced. */
  def strictBody(ctx: WabaseRequestContext): Future[(WabaseRequestContext, Any)] = {
    implicit val system: ActorSystem = ctx.as
    implicit val ec: ExecutionContext = system.dispatcher
    if (ctx.req.entity.isKnownEmpty()) Future.successful((ctx, null))
    else ctx.req.entity.toStrict(strictEntityTimeout(ctx)).flatMap { strict =>
      val strictCtx = ctx.copy(req = ctx.req.withEntity(strict))
      if (strict.data.isEmpty) Future.successful((strictCtx, null))
      else toAnyEntityDecoder(strictCtx).map(strictCtx -> _)
    }
  }

  def toMapEntityDecoder(ctx: WabaseRequestContext): Future[Map[String, Any]] =
    toAnyEntityDecoder(ctx).mapTo[Map[String, Any]]

  def toSeqEntityDecoder(ctx: WabaseRequestContext): Future[Seq[Any]] =
    toAnyEntityDecoder(ctx).mapTo[Seq[Any]]

  private def toAnyEntityDecoder(ctx: WabaseRequestContext): Future[Any] = {
    import ctx._
    implicit val system: ActorSystem = as
    implicit val ec: ExecutionContext = as.dispatcher
    def decodeJs = Unmarshaller.byteStringUnmarshaller
      .map { b => CborOrJsonAnyValueDecoder.decode(b) }
    req.entity.contentType match {
      case ContentTypes.`application/json` => decodeJs(req.entity)
      case ContentTypes.`application/x-www-form-urlencoded` =>
        wabase.toMapUnmarshaller(req.entity)
      case multipartFormData if WabaseUnmarshallers.isMultipartFormData(multipartFormData.mediaType) =>
        wabase.toMapUnmarshaller(req.entity)
      case _ => decodeJs(req.entity)
    }
  }

  def toReadableString(path: Path): String = {
    @tailrec def trs(p: Path, sb: StringBuilder): String = p match {
      case Path.Empty => sb.toString
      case _: Path => trs(p.tail, sb.append(p.head))
    }
    trs(path, new StringBuilder())
  }

  def buildRequestHandlerChain(inv: Action.Invocation, innerHandler: RequestHandler): RequestHandler = {
    inv.args.splitAt(inv.args.size - 1) match {
      case (args, List(innerInv: Action.Invocation)) =>
        buildRequestHandler(inv.className, inv.function, HandlerArgs.argResolver(inv.function, args),
          buildRequestHandlerChain(innerInv, innerHandler))
      case _ =>
        buildRequestHandler(inv.className, inv.function, HandlerArgs.argResolver(inv.function, inv.args), innerHandler)
    }
  }

  def buildRequestHandler(cn: String, fn: String,
                          invocationArgs: List[HandlerArgs.HandlerArgResolver],
                          ih: RequestHandler): RequestHandler = wrc => {
    wrc.logger.debug(s"Invoking handler $cn.$fn for request: ${wrc.req}")
    implicit val ec: ExecutionContext = wrc.as.dispatcher
    def missingHandlerError = sys.error(s"Handler argument missing for invocation: '$cn.$fn'")
    def invoke(w: WabaseRequestContext, pfs: List[InvocationParameterFun]): Future[HttpResponse] = {
      val (paramList, paramFunction) = handlerParameters(w, ih, pfs, missingHandlerError)
      val result = invokeFunction(cn, fn, paramFunction orElse invocationParameterFun(paramList))
      handlerResult(w, result).flatMap {
        case c: WabaseRequestContext => if (ih == null) missingHandlerError else ih(c)
        case r: HttpResponse => Future.successful(r)
        case h: RequestHandler@unchecked => h(w)
      }
    }
    /* Resolves handler args in order, passing context returned by previous arg resolver to the next one.
     * Returned future is already completed if all arg resolvers return completed futures. */
    def resolveArgs(w: WabaseRequestContext, args: List[HandlerArgs.HandlerArgResolver], acc: List[InvocationParameterFun])
      : Future[(WabaseRequestContext, List[InvocationParameterFun])] = args match {
      case Nil => Future.successful((w, acc.reverse))
      case r :: rest =>
        val f = r(w)
        f.value match {
          case Some(scala.util.Success((w2, pf))) => resolveArgs(w2, rest, pf :: acc)
          case _ => f.flatMap { case (w2, pf) => resolveArgs(w2, rest, pf :: acc) }
        }
    }
    if (invocationArgs.isEmpty) invoke(wrc, Nil)
    else {
      val resolved = resolveArgs(wrc, invocationArgs, Nil)
      // avoid async boundary if args are resolved synchronously (no request body is read)
      resolved.value match {
        case Some(scala.util.Success((w, pfs))) => invoke(w, pfs)
        case _ => resolved.flatMap { case (w, pfs) => invoke(w, pfs) }
      }
    }
  }

  def handlerParameters(
    wrc: WabaseRequestContext,
    innerHandler: RequestHandler,
    invocationArgs: List[InvocationParameterFun],
    missingHandlerError: => Nothing,
  ): (Seq[(Class[_], () => Any)], InvocationParameterFun) = {
    implicit val ec: ExecutionContext = wrc.as.dispatcher
    val paramList = List(
      (classOf[WabaseRequestContext], () => wrc),
      (classOf[HttpRequest], () => wrc.req),
      (classOf[HttpResponse], () => if (innerHandler == null) missingHandlerError else innerHandler(wrc)),
      (classOf[Future[HttpResponse]], () => if (innerHandler == null) missingHandlerError else innerHandler(wrc)),
      (classOf[ActorSystem], () => wrc.as),
      (classOf[ExecutionContext], () => ec),
      (classOf[RequestHandler], () => innerHandler),
      (classOf[WabaseUser], () => wrc.user),
      (classOf[ApplicationState], () => wrc.applicationState),
      (classOf[Uri], () => wrc.req.uri),
      (classOf[Map[String, Any]], () => toMapEntityDecoder(wrc)), // map is function so it comes after request handler
      (classOf[Seq[Any]], () => toSeqEntityDecoder(wrc)), // seq is function so it comes after request handler
      (classOf[java.util.Map[_, _]], () => toMapEntityDecoder(wrc).map(_.asJava)),
      (classOf[java.util.List[_]], () => toSeqEntityDecoder(wrc).map(_.asJava)),
      (classOf[String], () => toStringEntityDecoder(wrc)),
    )

    val paramFunction = invocationArgs.foldLeft(PartialFunction.empty[InvocationParameter, Any])(_ orElse _) orElse
      AppQuerease.dtoParameterFromMapF(() => toMapEntityDecoder(wrc))(wrc.wabase.qio)
    (paramList, paramFunction)
  }

  def handlerResult(wrc: WabaseRequestContext, res: Any): Future[Any] = {
    implicit val ec: ExecutionContext = wrc.as.dispatcher
    def processResult(r: Any): Future[Any] = r match {
      case c: WabaseRequestContext => Future.successful(c)
      case req: HttpRequest => processResult(wrc.copy(req = req))
      case resp: HttpResponse => Future.successful(resp)
      case f: Future[_] => f.flatMap(processResult)
      case s: String => Future.successful(HttpResponse(entity = s))
      case _: Map[_, _] | _: scala.collection.mutable.Map[_, _] => Future.successful(jsonResponse(r))
      case s: Iterable[_] => Future.successful(jsonResponse(s.map { case e: Dto => e.toMap(wrc.wabase.qe) case x => x }))
      case rh: RequestHandler@unchecked => Future.successful(rh)
      case d: Dto => Future.successful(jsonResponse(d.toMap(wrc.wabase.qe)))
      case m: java.util.Map[_, _] => processResult(m.asScala)
      case s: java.util.List[_] => processResult(s.asScala)
      case uri: Uri => processResult(wrc.copy(req = wrc.req.withUri(uri)))
      case st: ApplicationState => processResult(wrc.copy(applicationState = st))
      case u: WabaseUser => processResult(wrc.copy(user = u))
      case o: Option[_] => o.map(processResult).getOrElse(Future.successful(HttpResponse(StatusCodes.NotFound)))
      case x => sys.error(s"Request transformer must return either WabaseRequestContext or HttpRequest or Future of them." +
        s" Instead got: $x")
    }
    processResult(res)
  }

  def jsonResponse(resp: Any): HttpResponse =
    HttpResponse(entity = HttpEntity(MediaTypes.`application/json`, ResultEncoder.encodeAnyToJsonString(resp)))

  private val ERR_AND_THEN_PARAM = "app.wabase-error-handler-and-then"
  private val error_and_then_cn_fn =
    if (!config.getIsNull(ERR_AND_THEN_PARAM)) config.getString(ERR_AND_THEN_PARAM)
    else null
  def errorHandler(wrc: WabaseRequestContext): ErrorHandler = {
    // for performance reasons do not create real error handler unless error occurs
    lazy val handler: ErrorHandler = {
      implicit val ec: ExecutionContext = wrc.as.dispatcher
      val eh = wrc.route.errorHandler
      val errorHandler = invokeFunction(
        eh.className, eh.function, Seq((classOf[WabaseRequestContext], () => wrc))
      ) match {
        case h: ErrorHandler@unchecked => h
        case x => sys.error(s"Error handler for route ${wrc.route.path} must return value of type:" +
          s" WabaseService.ErrorHandler, instead got '$x' of type '${x.getClass}'")
      }
      if (error_and_then_cn_fn == null) errorHandler
      else {
        val andThen = invokeFunction(error_and_then_cn_fn, Seq((classOf[WabaseRequestContext], () => wrc))) match {
          case f: Function[HttpResponse, Future[HttpResponse]]@unchecked => f
          case x => sys.error(s"Error handler and then function must return value of type:" +
            s" HttpResponse => Future[HttpResponse], instead got '$x' of type '${x.getClass}'")
        }
        errorHandler.andThen(_.flatMap(andThen))
      }
    }
    { case e if handler.isDefinedAt(e) => handler(e) }
  }

  def sealedErrorHandler(eh: ErrorHandler)(wrc: WabaseRequestContext): ErrorHandler = {
    eh orElse ({ case NonFatal(e) =>
      wrc.logger.error(s"[${WabaseErrorHandler.ctxDebugInfo(wrc)}] Internal server error, sending http 500", e)
      Future.successful(HttpResponse(status = StatusCodes.InternalServerError))
    }: ErrorHandler)
  }

  def error(status: StatusCode, msg: String) = throw new HttpException(status, msg)
}

object HandlerArgs extends QueryParsers {
  type HandlerArgResolver = WabaseRequestContext => Future[(WabaseRequestContext, InvocationParameterFun)]
  sealed trait HandlerArg
  case class RegexGroupRef(nr: Int) extends HandlerArg
  case class StringArg(str: String) extends HandlerArg
  case class NumberArg(value: Long) extends HandlerArg
  case class TresqlArg(tresql: String, groupRefs: List[Int] = Nil, dbs: List[ast.Db] = Nil,
                       useBody: Boolean = false) extends HandlerArg
  private val group_ref_regex = "\\$(\\d+)".r
  private def groupRefVarName(nr: Int) = s"__group_$nr"
  def groupRef: MemParser[RegexGroupRef] =  group_ref_regex ^^ {
    gr => RegexGroupRef(gr.substring(1).toInt)
  } named "regex-group-arg"
  def nullArg: MemParser[StringArg] = "null" ^^ (_ => StringArg(null)) named "null-arg"
  def stringArg: MemParser[StringArg] = stringLiteral ^^ StringArg.apply named "string-arg"
  def numberArg: MemParser[NumberArg] = "\\d+".r ^^ (v => NumberArg(v.toLong)) named "number-arg"
  def arg: MemParser[HandlerArg] = (stringArg | groupRef | numberArg | nullArg)
    .withFailureMessage("Handler argument must be either string literal, regexp group ref - $<group nr>, long number or tresql expression.")
  def parsArg(value: String): HandlerArg = {
    phrase(arg)(new CharSequenceReader(value)) match {
      case Success(r, _) => r
      case _ =>
        val exp = parseExp(value)
        val ta = if (group_ref_regex.findFirstIn(value).isDefined) {
          var groupRefs: List[Int] = Nil
          val trexp = transformer {
            case ast.Obj(ast.Ident(List(gr)),null,null,null,false) if group_ref_regex.pattern.matcher(gr).matches() =>
              val nr = gr.substring(1).toInt
              groupRefs ::= nr
              ast.Variable(groupRefVarName(nr), Nil, opt = false)
          } (exp)
          TresqlArg(trexp.tresql, groupRefs.distinct.reverse)
        } else TresqlArg(value)
        val useBody = traverser[Boolean](_ => {
          case v: ast.Variable if v.variable == "__body" => true
        }) (false)(exp)
        ta.copy(useBody = useBody)
    }
  }
  def argValues(args: List[Action.Op]): List[HandlerArg] = args.map {
    case t: Action.Tresql => parsArg(t.tresql) match { case ta: TresqlArg => ta.copy(dbs = t.dbs) case x => x }
    case x => sys.error(s"Invalid handler arg: '$x'. Only string constants or regexp group refs allowed")
  }
  /** Parses args eagerly (once per route, see `WabaseService.requestHandlerChain`),
    * returns List of functions resolving arg values */
  def argResolver(fn: String, args: List[Action.Op]): List[HandlerArgResolver] = {
    val parsed = argValues(args)
    parsed.zipWithIndex.map { case (a, idx) =>
      a match {
        case StringArg(s)       => paramFun(idx, _ => s)
        case RegexGroupRef(nr)  => paramFun(idx, resolveRegexGroupRefArg(nr))
        case NumberArg(n)       => paramFun(idx, _ => n)
        case t: TresqlArg       => resolveTresqlArg(idx, fn, t)
      }
    }
  }

  private def paramFun(idx: Int, valueFun: WabaseRequestContext => Any): HandlerArgResolver = wrc =>
    Future.successful {
      (wrc, { case (par, i) if idx == i => wrc.wabase.qe.convertToType(valueFun(wrc), par.getType) })
    }

  private def resolveRegexGroupRefArg(nr: Int)(wrc: WabaseRequestContext) =
    WabaseService.pathMatchedGroups(wrc).flatMap(_.lift(nr - 1))
      .getOrElse(sys.error(
        s"Group nr '$nr' not found in route '${wrc.route.path}' for path '${wrc.req.uri.path}'"))

  private def resolveTresqlArg(idx: Int, fn: String, arg: TresqlArg): HandlerArgResolver = wrc => {
    val extraDb = arg.dbs.map(d => DbAccessKey(d.db))
    def paramFun(ctx: WabaseRequestContext, bodyVars: Map[String, Any]): InvocationParameterFun = {
      case (par, i) if idx == i =>
        import ctx._
        val rf = wabase.resourceFactory(null: ViewDef, ctx.logger.underlying.getName, queryTimeout)
        // own transaction, so that dml statements are committed
        wabase.newTransaction(template = rf.resources, extraDb = extraDb) { res =>
          val applSt = Option(applicationState).getOrElse(ApplicationState(Map()))
          val bindVars = extractParams(ctx) ++ bodyVars ++ Map("__path" -> pathSegments(req.uri.path)) ++
            arg.groupRefs.map { nr => groupRefVarName(nr) -> resolveRegexGroupRefArg(nr)(ctx) }.toMap ++
            wabase.actionEnv(req, applSt, user)
          Query(arg.tresql)(res.withParams(bindVars)) match {
            // dml statement - inserted id if available, otherwise affected row count
            case dml: DMLResult => wabase.qe.convertToType(dml.id orElse dml.count getOrElse 0, par.getType)
            case r => queryResultToParam(wabase, r, par, i)
          }
        }
    }
    def queryResultToParam(wabase: Wabase, result: Result[RowLike], par: java.lang.reflect.Parameter, i: Int): Any = {
      val singleRow = classOf[Dto].isAssignableFrom(par.getType) || classOf[Map[_, _]].isAssignableFrom(par.getType)
      def resToAny(tr: QuereaseResult) = tr match {
        case TresqlResult(tr: Result[_]) => tr match {
          case SingleValueResult(v) => v
          case ar: ArrayResult[_] => ar.values.toVector
          case r: Result[_] =>
            val rows = r.toListOfMaps
            if (!singleRow) rows else rows match {
              case Nil        => null
              case row :: Nil => row
              case _          => sys.error(s"Handler arg ${i + 1} of $fn expects single row, got ${rows.size} rows")
            }
        }
        case x => sys.error(s"Unexpected result type for handler arg of $fn: $x")
      }
      AppQuerease.explicitInvocationParameter(TresqlResult(result), i, fn)(
        wabase.qe, qr => Future.successful(resToAny(qr)))(wabase.executionContext, wabase.qio)
        .andThen {
          case r@(_: Result[_] | _: QuereaseResult) => sys.error(s"Argument $r, not supported for function $fn, since result will be closed. " +
            s"Please use Seq[Map[String, Any]] argument i.e. result.toListOfMaps")
          case x => x
        } (par -> i)
    }
    if (arg.useBody)
      strictBody(wrc).map { case (ctx, body) => (ctx, paramFun(ctx, Map("__body" -> body))) }(wrc.as.dispatcher)
    else Future.successful((wrc, paramFun(wrc, Map.empty)))
  }
}

trait LoggerNameFactory {
  def loggerName(req: HttpRequest): String
}

object LoggerNameFactory extends LoggerNameFactory {
  def loggerName(req: HttpRequest): String = {
    req.method.value.toLowerCase + WabaseService.toReadableString(req.uri.path).replace('/', '.')
  }
}

trait WabaseSwaggerGeneratorFactory {
  def createSwaggerGenerator(ctx: WabaseRequestContext): WabaseSwaggerGenerator
}

object WabaseSwaggerGeneratorFactory extends WabaseSwaggerGeneratorFactory {
  class WabaseDefaultSwaggerGenerator(ctx: WabaseRequestContext)
      extends WabaseSwaggerGenerator(Seq(ctx.wabase.qe), config.getString("app.host"),
        ctx.wabase.app.hasApiSync(_, null, _, _, _ => Future.successful(true))(ctx.as.dispatcher)) {
    override def getQueryParameters(method: String, viewDef: ViewDef, keySize: Int = 99): Seq[FilterParameter] = {
      super.getQueryParameters(method, viewDef, keySize)
        .filterNot(p => ctx.wabase.app.isInternalParameter(viewDef, p.name))
    }
  }
  override def createSwaggerGenerator(ctx: WabaseRequestContext): WabaseSwaggerGenerator = new WabaseDefaultSwaggerGenerator(ctx)
}
