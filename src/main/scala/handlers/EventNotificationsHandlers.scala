package org.wabase.handlers

import org.apache.pekko.actor.{ActorRef, ActorSystem}
import org.apache.pekko.http.scaladsl.model.{HttpRequest, HttpResponse, StatusCodes}
import org.wabase.{EventBus, ServerNotifications, WabaseRequestContext}

import scala.concurrent.Future

trait EventNotificationsHandlers {
  def subscribeToServerSentEvents(topic: String)(as: ActorSystem, req: HttpRequest) = {
    ServerNotifications.subscribeToEventsAndListen(b => a => b.subscribe(a, topic), _ => ())(as, req)
  }
  def subscribeToWebSocketMessages(topic: String)(as: ActorSystem, req: HttpRequest) = {
    ServerNotifications.subscribeToWsMessagesAndListen(b => a => b.subscribe(a, topic), _ => ())(as, req)
  }

  /** Authenticated user name or null, see [[DeferredHandlers.deferredUser]] */
  private def notificationsUser(ctx: WabaseRequestContext): String =
    Option(ctx.user).map(_ => DeferredHandlers.deferredUser(ctx)).filter(_ != DeferredHandlers.AnonymousUser).orNull
  private def subscribeUser(user: String): EventBus => ActorRef => Unit =
    b => a => b.subscribe(a, ServerNotifications.UserAddresseeMsg(user))
  private def publishUserDeferredStatuses(ctx: WabaseRequestContext, user: String): EventBus => Unit =
    _ => Option(ctx.deferred).map(_.deferredControl).filter(_ != null).foreach(_.publishUserDeferredStatuses(user))

  /** Subscribes authenticated user to user notifications (i.e. deferred request statuses) and responds
    * with a server sent events stream. Current user deferred request statuses are published on connect.
    * User is taken from request context only, not from request, so user can receive only own notifications.
    * Responds with 401 Unauthorized if user is not authenticated. */
  def subscribeToUserServerSentEvents(ctx: WabaseRequestContext): Future[HttpResponse] = {
    val user = notificationsUser(ctx)
    if (user == null) Future.successful(HttpResponse(StatusCodes.Unauthorized))
    else ServerNotifications.subscribeToEventsAndListen(
      subscribeUser(user), publishUserDeferredStatuses(ctx, user))(ctx.as, ctx.req)
  }

  /** Like [[subscribeToUserServerSentEvents]] but upgrades the request to a web socket. */
  def subscribeToUserWebSocketMessages(ctx: WabaseRequestContext): HttpResponse = {
    val user = notificationsUser(ctx)
    if (user == null) HttpResponse(StatusCodes.Unauthorized)
    else ServerNotifications.subscribeToWsMessagesAndListen(
      subscribeUser(user), publishUserDeferredStatuses(ctx, user))(ctx.as, ctx.req)
  }
}

object EventNotificationsHandlers extends EventNotificationsHandlers
