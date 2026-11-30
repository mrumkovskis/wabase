package org.wabase.handlers

import org.apache.pekko.http.scaladsl.model.{StatusCodes, Uri}
import com.typesafe.config.{ConfigException, ConfigFactory, ConfigValueFactory}
import org.apache.pekko.http.scaladsl.model.headers.{Cookie, `Timeout-Access`}
import org.apache.pekko.http.scaladsl.model.HttpMethods._
import org.wabase.AppMetadata.{Action, AugmentedAppViewDef}
import org.wabase.{AppQuerease, AppServiceBase, ApplicationState, I18nService, WabaseRequestContext, WabaseService, config}
import org.wabase.WabaseService.error

import java.util.Locale
import java.util.concurrent.TimeUnit
import scala.concurrent.duration.FiniteDuration

object RequestHandlers {

  /** Applies view's max content size (view extra `decoder`) to request entity.
    * Context is returned unchanged if view name is not set (see [[viewActionKey]]) or view has no max content size. */
  def withViewReqMaxContentSize(ctx: WabaseRequestContext): WabaseRequestContext = {
    if (ctx.viewName == null) ctx else {
      val vd = ctx.wabase.qe.viewDef(ctx.viewName)
      if (vd.maxContentSize == null) ctx else withMaxContentSize(vd.maxContentSize, ctx)
    }
  }

  /** Applies view's request timeout (view extra `timeout`).
    * Context is returned unchanged if view name is not set (see [[viewActionKey]]) or view has no timeout. */
  def withViewReqTimeout(ctx: WabaseRequestContext): WabaseRequestContext = {
    if (ctx.viewName == null) ctx else {
      val vd = ctx.wabase.qe.viewDef(ctx.viewName)
      if (vd.timeout == null) ctx
      else withTimeout(vd.timeout, s"request timeout is defined for view ${vd.name}", ctx)
    }
  }

  /** Applies max content size to request entity.
    * @param maxSize HOCON size string, for example `'10MiB'`, or number of bytes */
  def withReqMaxContentSize(maxSize: Any, ctx: WabaseRequestContext): WabaseRequestContext =
    withMaxContentSize(parseHoconValue(maxSize, "max content size")(_.getBytes(_).longValue), ctx)

  /** Updates request timeout.
    * @param timeout HOCON duration string, for example `'30s'`, or number of milliseconds */
  def withReqTimeout(timeout: Any, ctx: WabaseRequestContext): WabaseRequestContext = {
    val t = FiniteDuration(
      parseHoconValue(timeout, "request timeout")(_.getDuration(_, TimeUnit.MILLISECONDS)), TimeUnit.MILLISECONDS)
    withTimeout(t, s"request timeout $timeout is specified", ctx)
  }

  private def withMaxContentSize(maxSize: Long, ctx: WabaseRequestContext): WabaseRequestContext =
    ctx.copy(req = ctx.req.withEntity(ctx.req.entity.withSizeLimit(maxSize)))

  private def withTimeout(timeout: FiniteDuration, warnPrefix: String, ctx: WabaseRequestContext): WabaseRequestContext = {
    ctx.req.header[`Timeout-Access`].map(_.timeoutAccess.updateTimeout(timeout))
      .getOrElse(ctx.logger.warn(s"$warnPrefix, however no request-timeout http header is set!"))
    ctx
  }

  private def parseHoconValue[T](value: Any, what: String)(get: (com.typesafe.config.Config, String) => T): T = {
    if (value == null) throw new IllegalArgumentException(s"$what must not be null")
    try get(ConfigFactory.empty().withValue("v", ConfigValueFactory.fromAnyRef(value)), "v")
    catch {
      case e: ConfigException => throw new IllegalArgumentException(s"Invalid $what: '$value'", e)
    }
  }

  /** Moves key from special query string (?/key/parts) into the path when `app.key-in-query` is true.
    * Always records [[AppQuerease.OriginalRequestUriAttribute]] for relative redirect resolution. */
  def maybeKeyFromQueryToPath(ctx: WabaseRequestContext): WabaseRequestContext = {
    val withOriginal = ctx.copy(req =
      if (ctx.req.attribute(AppQuerease.OriginalRequestUriAttribute).isDefined) ctx.req
      else ctx.req.addAttribute(AppQuerease.OriginalRequestUriAttribute, ctx.req.uri))
    if (AppServiceBase.KeyInQuery) keyFromQueryToPath(withOriginal) else withOriginal
  }

  /** Moves key from special query string (?/key/parts) into the path. */
  def keyFromQueryToPath(ctx: WabaseRequestContext): WabaseRequestContext = {
    val request = ctx.req
    def decode(s: String) = java.net.URLDecoder.decode(s, "UTF-8")
    request.uri.rawQueryString match {
      case Some(rawQ) if rawQ startsWith "/" =>
        val (p, q) = rawQ.indexOf('?') match {
          case -1 => (rawQ, null)
          case i  => (rawQ.substring(0, i), rawQ.substring(i + 1))
        }
        @annotation.tailrec
        def toPath(path: Uri.Path, p: String): Uri.Path = p.indexOf('/', 1) match {
          case -1 => path / decode(p.substring(1))
          case i  => toPath(path / decode(p.substring(1, i)), p.substring(i))
        }
        val uriWithPath = request.uri.withPath(toPath(request.uri.path, p))
        val uri =
          if (q == null)
               uriWithPath.withQuery(Uri.Query.Empty)
          else uriWithPath.withRawQueryString(q)
        ctx.copy(req = request.withUri(uri))
      case _ => ctx
    }
  }

  def extractState(ctx: WabaseRequestContext): ApplicationState =
    extractStateForPrefix(AppServiceBase.ApplicationStateCookiePrefix, ctx)

  def extractStateForPrefix(prefix: String, ctx: WabaseRequestContext): ApplicationState = {
    val state = ctx.req.headers.flatMap {
      case c: Cookie => c.cookies.filter(_.name.startsWith(prefix))
      case _ => Nil
    }.map { c => c.name ->
      AppServiceBase.decodeParam(
        ctx.wabase.qe.metadataConventions,
        AppServiceBase.NamesForInts,
        AppServiceBase.escapeReflectedXss,
      )(c.name, c.value)
    }.toMap
    val langKey = prefix + I18nService.ApplicationLanguageCookiePostfix
    if (state.contains(langKey))
      ApplicationState(state, new Locale(String.valueOf(state(langKey))))
    else
      I18nService.currentLangFromHeader(ctx.req)
        .map(l => ApplicationState(state + (langKey -> l), new Locale(l)))
        .getOrElse(ApplicationState(state))
  }

  private def lastPathSegment(path: Uri.Path): Option[String] =
    WabaseService.pathSegments(path).lastOption

  private def matchedAllowedPath(allowedPaths: Seq[Uri.Path], requestPath: Uri.Path): Option[Uri.Path] =
    allowedPaths
      .filter(requestPath.startsWith)
      .sortBy(_.toString.length)
      .lastOption

  val NewCountActionAndViewRegex = """(?U)([_\p{IsLatin}][\-\w]*)(?::(count|new))?""".r
  val ActionForHttpPost = config.getString("app.action-for-http.post") // maybe "insert" for legacy app
  val ActionForHttpPut  = config.getString("app.action-for-http.put")  // maybe "update" for legacy app
  def viewActionKey(view_action: String, ctx: WabaseRequestContext): WabaseRequestContext = {
    import ctx._
    val viewDefs = wabase.qe.nameToViewDef
    val (viewNameAndActionStr, view_name, new_count_action) = try {
      val NewCountActionAndViewRegex(vn, cca) = view_action: @unchecked
      if (viewDefs.contains(vn)) (view_action, vn, cca)
      else (null, null, null)
    } catch {
      case ex: scala.MatchError =>
        throw new RuntimeException(s"Unsupported view_name: $view_action", ex)
    }

    if (viewNameAndActionStr == null) ctx
    else {
      val allowed   = wabase.qe.allowedPaths(view_name)
      val matched   = matchedAllowedPath(allowed, req.uri.path)
      val segment   = matched.flatMap(lastPathSegment(_)).getOrElse(viewNameAndActionStr)
      val key       = WabaseService.keyAfterSegment(req.uri.path, segment)
      val action = if (new_count_action != null) new_count_action else req.method match {
        case `GET`    => Action.Get
        case `POST`   => ActionForHttpPost
        case `PUT`    => ActionForHttpPut
        case `DELETE` => Action.Delete
        case `HEAD`   => Action.Head
        case `OPTIONS`=> Action.Options
        case x        => error(StatusCodes.MethodNotAllowed, s"Unsupported http method $x for request '${req.uri}'")
      }
      val apiAction = wabase.apiMethod(viewDefs(view_name), action, key.size)
      // Store root path (not count/new) for redirects; fall back to primary root when unmatched
      val viewApiPath =
        matched.filterNot(p => wabase.qe.isPathForCount(p) || wabase.qe.isPathForNew(p))
          .orElse(wabase.qe.rootPaths(view_name).headOption)
          .getOrElse(wabase.qe.primaryRootPath(view_name))
      val reqWithPath = req.addAttribute(AppQuerease.ViewApiPathAttribute, viewApiPath)
      ctx.copy(req = reqWithPath, viewName = view_name, action = apiAction, key = key)
    }
  }
}
