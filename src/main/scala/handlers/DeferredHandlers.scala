package org.wabase.handlers

import io.bullet.borer.Json
import org.apache.pekko.http.scaladsl.model.{ContentTypes, HttpEntity, HttpResponse, StatusCodes}
import org.apache.pekko.util.ByteString
import org.wabase._
import org.wabase.WabaseService.RequestHandler

import scala.concurrent.Future
import scala.util.control.NonFatal

object DeferredHandlers {

  /** Anonymous user name - deferred requests and notifications of all anonymous users share it */
  val AnonymousUser = "(anonymous)"

  /** User name under which deferred requests are registered and user notifications are published */
  def deferredUser(ctx: WabaseRequestContext): String =
    Option(ctx.user).map(_.name).filter(_ != null).getOrElse(AnonymousUser)
  private def user_(ctx: WabaseRequestContext): String = deferredUser(ctx)

  /** Enable deferred processing for handler. */
  def maybeDeferred(innerHandler: RequestHandler): RequestHandler = ctx => {
    if (WabaseDeferredControl.isDeferredPath(ctx.req.uri) || WabaseDeferredControl.hasDeferredHeader(ctx.req)) {
      doDeferred(innerHandler)(ctx)
    } else innerHandler(ctx)
  }

  /** [[maybeDeferred]] in deferred module configured in app.deferred-requests.modules */
  def maybeDeferredModule(module: String, innerHandler: RequestHandler): RequestHandler = {
    val deferredHandler = doDeferredModule(module, innerHandler)
    ctx =>
      if (WabaseDeferredControl.isDeferredPath(ctx.req.uri) || WabaseDeferredControl.hasDeferredHeader(ctx.req)) {
        deferredHandler(ctx)
      } else innerHandler(ctx)
  }

  /** [[doDeferred]] in deferred module configured in app.deferred-requests.modules */
  def doDeferredModule(module: String, handler: RequestHandler): RequestHandler = {
    val deferredHandler = doDeferred(handler)
    ctx => {
      // deferred request of not configured module is not processed nor registered - fail instead
      if (!DeferredControl.deferredModules.contains(module))
        sys.error(s"Deferred module '$module' is not configured, see app.deferred-requests.modules")
      deferredHandler(ctx.copy(deferred = ctx.deferred.copy(deferredModule = module)))
    }
  }

  /** Handler errors are processed by route error handler, like for not deferred request,
    * so deferred result is the same as direct response would be. */
  private def withErrorHandler(handler: RequestHandler): RequestHandler = ctx => {
    val errorHandler = WabaseService.sealedErrorHandler(WabaseService.errorHandler(ctx))(ctx)
    try handler(ctx).recoverWith(errorHandler)(ctx.as.dispatcher)
    catch { case NonFatal(e) => errorHandler(e) }
  }

  def doDeferred(handler: RequestHandler): RequestHandler = ctx => {
    require(ctx.deferred.deferredControl != null, "Cannot do deferred request. Deferred module not initialized.")
    val timeout = WabaseDeferredControl.deferredRequestTimeout(ctx, ctx.req)
    val dctx = ctx.copy(queryTimeout = timeout)
    val user = user_(dctx)
    val hash = DeferredControl.requestHash(user, dctx.req, WabaseAuthentication.removeSessionInfoFromRequest)
    val deferredCtx = DeferredControl.DeferredContext(user, hash, dctx, withErrorHandler(handler))
    ServerNotifications
      .publishMessages(EventMessage(DeferredControl.DeferredRequestArrived(dctx.deferred.deferredModule), deferredCtx))
    Future.successful(HttpResponse(
      status = StatusCodes.Accepted,
      entity = HttpEntity.Strict(ContentTypes.`application/json`,
        ByteString(Json.encode(Map("deferred" -> hash)).toUtf8String))
    ))
  }

  /** Get deferred request result */
  def deferredResult(deferred_id: String, ctx: WabaseRequestContext): Future[HttpResponse] = {
    require(ctx.deferred.deferredControl != null,
      s"Cannot retrieve deferred result $deferred_id, deferred module not initialized.")
    Future.successful(ctx.deferred.deferredControl.deferredResult(deferred_id, user_(ctx)))
  }
}
