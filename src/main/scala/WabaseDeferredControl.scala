package org.wabase

import org.apache.pekko.actor.{ActorSystem, Props}
import org.apache.pekko.http.scaladsl.model.{HttpRequest, HttpResponse, StatusCodes, Uri}
import org.apache.pekko.http.scaladsl.server.PathMatcher.Matched
import org.apache.pekko.http.scaladsl.server.PathMatchers._
import org.wabase.DeferredControl.`X-Deferred`
import org.wabase.WabaseService.{RequestHandler, Wabase}
import org.wabase.ds.QueryTimeout

import scala.concurrent.Future

class WabaseDeferredControl(
  wabase: WabaseService.Wabase,
  moduleId: String = WabaseDeferredControl.defaultModuleId,
  handleCustomModules: Boolean = true,
)(implicit as: ActorSystem)
  extends DeferredControl.DeferredStatusPublisher {

  protected def initDeferredStorage: DeferredControl.DeferredStorage = {
    @annotation.nowarn("msg=Manifest")
    val factory = getObjectOrNewInstance[DeferredStorageFactory](
      config, "app.deferred-requests.storage-factory-class", "deferred storage factory")
    factory.initialize(wabase)
  }
  private val deferredStorage: DeferredControl.DeferredStorage = initDeferredStorage

  protected val cleanupActor = as.actorOf(Props(classOf[DeferredControl.DeferredCleanup], deferredStorage))

  def publishUserDeferredStatuses(user: String): Unit = {
    val deferredRequests = deferredStorage.getUserDeferredStatuses(user)
    deferredRequests.foreach { ctx =>
      if (ctx.userIdString == user)
        ServerNotifications.publishMessages(EventMessage(ServerNotifications.UserAddresseeMsg(user), ctx))
    }
  }

  def deferredResult(hash: String, user: String): HttpResponse = {
    deferredStorage.getDeferredResult(hash, user)
      .getOrElse(HttpResponse(StatusCodes.NotFound))
  }

  //Start deferred request processing flow - subscribe entry actor to DeferredRequestArrived message
  DeferredControl.startDeferredGraph(moduleId, deferredStorage, this, DeferredControl.deferredWorkerCount)
  if (handleCustomModules) {
    DeferredControl.deferredModules.foreach { case (mod, workerCount) =>
      DeferredControl.startDeferredGraph(mod, deferredStorage, this, workerCount)
    }
  }
}

trait WabaseDeferredControlFactory {
  def initialize(wabase: WabaseService.Wabase)(implicit as: ActorSystem): WabaseDeferredControl
}

object WabaseDeferredControl extends WabaseDeferredControlFactory {

  /** NOTE: Default module id must be used only for one WabaseDeferredControl instance to avoid duplicate
   * deferred routes processing! */
  val defaultModuleId: String = java.util.UUID.randomUUID().toString

  override def initialize(wabase: Wabase)(implicit as: ActorSystem): WabaseDeferredControl = {
    new WabaseDeferredControl(wabase)
  }

  private def deferredPathSegment(uri: Uri): Option[String] = {
    val pm = Slash.? ~ Segment
    pm(uri.path) match {
      case Matched(_, segment) => Some(segment._1).filter(DeferredControl.deferredUris.contains)
      case _ => None
    }
  }

  def isDeferredPath(uri: Uri): Boolean = deferredPathSegment(uri).isDefined

  def hasDeferredHeader(req: HttpRequest): Boolean = {
    WabaseService.optionalHttpHeaderValuePF(req) {
      case `X-Deferred`(timeoutString) => `X-Deferred`(timeoutString).timeout != Left(false)
    } getOrElse(false)
  }

  private def xDeferredTimeout(req: HttpRequest): Option[Either[Boolean, scala.concurrent.duration.Duration]] =
    WabaseService.optionalHttpHeaderValuePF(req) {
      case `X-Deferred`(timeoutString) => `X-Deferred`(timeoutString).timeout
    }

  /** Timeout for request which is deferred: from X-Deferred header value if specified, else configured
    * timeout for view name or deferred path segment, else default deferred timeout.
    * Throws BusinessException if timeout from header exceeds default deferred timeout. */
  def deferredRequestTimeout(ctx: WabaseRequestContext, req: HttpRequest): QueryTimeout = {
    def deferredTimeout(viewName: Option[String], timeout: Option[Int]): QueryTimeout =
      DeferredControl.deferredTimeout(viewName, timeout,
        DeferredControl.deferredTimeouts, DeferredControl.defaultTimeout)
    xDeferredTimeout(req) match {
      case Some(Right(timeoutDuration)) => deferredTimeout(None, Option(timeoutDuration.toSeconds.toInt))
      case _ => deferredTimeout(Option(ctx.viewName).orElse(deferredPathSegment(req.uri)), None)
    }
  }

  /** Deferred request timeout if request is deferred by X-Deferred header or path, else default jdbc timeout */
  def extractTimeout(ctx: WabaseRequestContext, req: HttpRequest): QueryTimeout = {
    if (xDeferredTimeout(req).isDefined || isDeferredPath(req.uri)) deferredRequestTimeout(ctx, req)
    else QueryTimeout(config.getDuration("jdbc.query-timeout").toSeconds.toInt)
  }
}

trait DeferredStorageFactory {
  def initialize(wabase: WabaseService.Wabase)(implicit as: ActorSystem): DeferredControl.DeferredStorage
}

object DbDeferredStorageFactory extends DeferredStorageFactory {
  override def initialize(wabase: WabaseService.Wabase)(implicit as: ActorSystem): DeferredControl.DeferredStorage = {
    new DeferredControl.DbDeferredStorage(config.getConfig("app"), wabase, wabase.fileStreamers,
      new ServerStatistics.NoServerStatistics {})
  }
}
