package org.wabase

import org.apache.pekko.actor.{ActorSystem, DeadLetter, Props}
import org.apache.pekko.stream.scaladsl.Sink
import org.apache.pekko.testkit.{TestKit, TestProbe}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.concurrent.Eventually
import org.scalatest.flatspec.{AnyFlatSpecLike => FlatSpecLike}
import org.scalatest.matchers.should.Matchers
import org.scalatest.time.{Millis, Seconds, Span}

import scala.concurrent.Await
import scala.concurrent.duration._

class ServerNotificationsSpecs
  extends TestKit(ActorSystem("server-notifications-specs"))
    with FlatSpecLike
    with Matchers
    with BeforeAndAfterAll
    with Eventually {

  implicit override val patienceConfig: PatienceConfig =
    PatienceConfig(timeout = Span(5, Seconds), interval = Span(50, Millis))

  override def beforeAll(): Unit = {
    super.beforeAll()
    system.actorOf(Props(classOf[ServerNotifications.EventSubscriberWatcher]),
      ServerNotifications.SubscriberWatcherActorName)
  }

  override def afterAll(): Unit = {
    TestKit.shutdownActorSystem(system)
    super.afterAll()
  }

  behavior of "ServerNotifications"

  it should "deliver initial publications to server sent events stream" in {
    val events = ServerNotifications.subscribeToEvents(
      b => a => b.subscribe(a, "sn-initial"),
      b => (1 to 3).foreach(i => b.publish(EventMessage("sn-initial", s"event-$i"))),
    )(system).take(3).runWith(Sink.seq)
    Await.result(events, 3.seconds).map(_.data) shouldBe Seq("event-1", "event-2", "event-3")
  }

  it should "not block other subscriptions while initial publications run" in {
    val release = new java.util.concurrent.CountDownLatch(1)
    try {
      ServerNotifications.subscribe(TestProbe().ref,
        b => a => b.subscribe(a, "sn-slow"),
        _ => release.await(5, java.util.concurrent.TimeUnit.SECONDS), // i.e. slow database query
      )(system)
      val probe = TestProbe()
      ServerNotifications.subscribe(probe.ref,
        b => a => b.subscribe(a, "sn-not-blocked"),
        b => b.publish(EventMessage("sn-not-blocked", "not blocked")),
      )(system)
      probe.expectMsg(1.second, "not blocked")
    } finally release.countDown()
  }

  it should "keep working after initial publication failure" in {
    val failing = TestProbe()
    ServerNotifications.subscribe(failing.ref,
      b => a => b.subscribe(a, "sn-init-fail"),
      _ => sys.error("boom - intentional initial publication failure"),
    )(system)
    val probe = TestProbe()
    ServerNotifications.subscribe(probe.ref,
      b => a => b.subscribe(a, "sn-after-init-fail"),
      b => b.publish(EventMessage("sn-after-init-fail", "still alive")),
    )(system)
    probe.expectMsg("still alive")
    EventBus.publish(EventMessage("sn-init-fail", "live"))
    failing.expectMsg("live")
  }

  it should "unsubscribe terminated subscriber watched before subscription failure" in {
    val deadLetters = TestProbe()
    system.eventStream.subscribe(deadLetters.ref, classOf[DeadLetter])
    try {
      val watched = TestProbe()
      ServerNotifications.subscribe(watched.ref,
        b => a => b.subscribe(a, "sn-watched"),
        b => b.publish(EventMessage("sn-watched", "subscribed")),
      )(system)
      watched.expectMsg("subscribed")
      // failure restarts the watcher - watch of `watched` must survive the restart
      ServerNotifications.subscribe(TestProbe().ref,
        _ => _ => sys.error("boom - intentional subscription failure"),
        _ => fail("initial publications must not be invoked"),
      )(system)
      system.stop(watched.ref)
      // until watcher handles Terminated, events to stopped `watched` become dead letters
      eventually {
        EventBus.publish(EventMessage("sn-watched", "after stop"))
        deadLetters.expectNoMessage(100.millis)
      }
    } finally system.eventStream.unsubscribe(deadLetters.ref)
  }
}
