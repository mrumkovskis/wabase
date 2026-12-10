package org.wabase

import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.http.scaladsl.model.ContentTypes
import org.apache.pekko.stream.scaladsl.Sink
import org.apache.pekko.util.ByteString
import org.scalatest.flatspec.{AnyFlatSpec => FlatSpec}
import org.scalatest.matchers.should.Matchers
import org.tresql.SingleValueResult
import org.wabase.AppQuereaseCmdOps.CmdException
import org.wabase.msg.WabaseMsgProviders

import scala.concurrent.duration._
import scala.concurrent.{Await, Future}

/** End-to-end `cmd` operation specs - run real processes (POSIX tools: sh, echo, printf, sort, head, cat, sleep) */
class CmdOpsSpecs extends FlatSpec with Matchers with TestQuereaseInitializer {
  implicit val system: ActorSystem = ActorSystem("cmd-ops-specs")
  implicit var qr: QuereaseResources = _
  private var zeroGraceQuerease: AppQuerease = _

  override def beforeAll(): Unit = {
    querease = new TestQuerease("/cmd-ops-specs-metadata.yaml") {
      // no http request - fallback is used for named step entity read and unconsumed cmd output kill
      override protected lazy val strictEntityTimeoutFallback: FiniteDuration = 3.seconds
    }
    zeroGraceQuerease = new TestQuerease("/cmd-ops-specs-metadata.yaml") {
      override protected lazy val cmdKillGracePeriod: FiniteDuration = Duration.Zero
    }
    qio = new AppQuereaseIo[Dto](querease)
    super.beforeAll()
    val tresqlResources = tresqlThreadLocalResources.withConn(tresqlThreadLocalResources.conn)
    val resourcesFactory = ResourcesFactory(res => (_, _) => res, (_, _, _) => ())(tresqlResources)
    qr = new QuereaseResources()(resourcesFactory,
      system.dispatcher, system, null, qio, WabaseFileStreamers(Map("main" -> null)), null,
      WabaseMsgProviders(Map.empty[String, org.wabase.msg.MsgProvider]), _ => PartialFunction.empty, logger)
  }
  override def afterAll(): Unit =
    try super.afterAll()
    finally Await.result(system.terminate(), 30.seconds)

  private def await[T](f: Future[T]): T = Await.result(f, 30.seconds)
  private def action(view: String, data: Map[String, Any] = Map.empty, qe: AppQuerease = null): QuereaseResult =
    await(Option(qe).getOrElse(querease).doAction(view, "get", data, Map.empty).transform(identity, (e: Throwable) => e match {
      case e: QuereaseActionException if e.getCause != null => e.getCause
      case e => e
    })(system.dispatcher))
  private def entity(res: QuereaseResult): HttpEntityResult = res match {
    case r: HttpEntityResult => r
    case x => fail(s"HttpEntityResult expected, got: $x")
  }
  /** Runs action, reads whole cmd output */
  private def output(view: String, data: Map[String, Any] = Map.empty, qe: AppQuerease = null): String =
    await(entity(action(view, data, qe)).entity.dataBytes.runWith(Sink.fold(ByteString.empty)(_ ++ _))).utf8String
  private def value(res: QuereaseResult): Any = res match {
    case TresqlResult(SingleValueResult(v)) => v
    case x => fail(s"Single value result expected, got: $x")
  }
  private def timed[T](f: => T): (T, Long) = {
    val start = System.currentTimeMillis
    (f, System.currentTimeMillis - start)
  }

  behavior of "cmd"

  it should "run command with bound arguments, without shell" in {
    output("cmd_echo", Map("name" -> "world")) shouldBe "hello world\n"
    // argument is not interpreted by shell
    output("cmd_echo", Map("name" -> "$(id); `id`")) shouldBe "hello $(id); `id`\n"
  }

  it should "run pipeline" in {
    output("cmd_pipeline") shouldBe "a\nb\n"
  }

  it should "stream input operation result to stdin" in {
    output("cmd_from", Map("text" -> "line 1\nline 2\n")) shouldBe "line 1\nline 2\n"
  }

  it should "not deadlock on input and output larger than pipe buffers" in {
    val text = ("0123456789abcdef" * 64 + "\n") * 4096 // ~4 MB
    output("cmd_from", Map("text" -> text)) shouldBe text
  }

  it should "succeed when process exits without reading all input" in {
    val text = "x" * (4 * 1024 * 1024)
    output("cmd_from_head", Map("text" -> text)) shouldBe "xxx"
  }

  it should "set environment variables and working directory" in {
    output("cmd_env_wd", Map("a" -> 1)) shouldBe "1 x unset\n/\n"
  }

  it should "set output content type" in {
    entity(action("cmd_echo", Map("name" -> "x"))).entity.contentType shouldBe ContentTypes.`application/octet-stream`
    val res = entity(action("cmd_content_type"))
    res.entity.contentType.toString shouldBe "text/csv"
    await(res.entity.dataBytes.runWith(Sink.fold(ByteString.empty)(_ ++ _))).utf8String shouldBe "a,b\n"
  }

  it should "fail output stream on non zero exit code, with stderr" in {
    val e = intercept[CmdException](output("cmd_fail"))
    e.getMessage should include ("exit code 3")
    e.getMessage should include ("stderr: oops")
  }

  it should "kill process on timeout" in {
    val (e, time) = timed(intercept[CmdException](output("cmd_timeout")))
    e.getMessage should include ("killed after timeout 200 milliseconds")
    time should be < 5000L
  }

  it should "fail unnamed step on non zero exit code" in {
    intercept[CmdException](action("cmd_unnamed_step_fail")).getMessage should include ("exit code 1")
  }

  it should "complete unnamed step before next step" in {
    val file = java.io.File.createTempFile("cmd-ops-specs", ".txt")
    file.delete()
    try output("cmd_unnamed_step_order", Map("file" -> file.getAbsolutePath)) shouldBe "done\n"
    finally file.delete()
  }

  it should "decode named step output by content type, longer than 1 second" in {
    value(action("cmd_named_json")) shouldBe 1
    value(action("cmd_named_text")) shouldBe "hi\n"
  }

  it should "keep stderr tail only, without blocking on large stderr" in {
    val e = intercept[CmdException](output("cmd_large_stderr"))
    e.getMessage should include ("exit code 3")
    val tail = e.getMessage.substring(e.getMessage.indexOf("stderr: ") + "stderr: ".length)
    tail.length shouldBe AppQuereaseCmdOps.StderrTailSize
    tail.forall(_ == 'e') shouldBe true
  }

  it should "kill process descendants on timeout" in {
    val (e, time) = timed(intercept[CmdException](output("cmd_timeout_descendants")))
    e.getMessage should include ("killed after timeout 300 milliseconds")
    time should be < 5000L
  }

  it should "fail on timeout when command handles SIGTERM and exits with 0" in {
    val (e, time) = timed(intercept[CmdException](output("cmd_timeout_term_handled")))
    e.getMessage should include ("killed after timeout 300 milliseconds")
    time should be < 2000L // exits on SIGTERM, before grace period
  }

  it should "kill with SIGKILL after grace period when command ignores SIGTERM" in {
    val (e, time) = timed(intercept[CmdException](output("cmd_timeout_term_ignored")))
    e.getMessage should include ("killed after timeout 300 milliseconds")
    time should be >= 2000L // reference.conf app.cmd.kill-grace-period = 2s
    time should be < 6000L
  }

  it should "kill child started during grace period" in {
    val file = java.io.File.createTempFile("cmd-ops-specs", ".pid")
    try {
      val e = intercept[CmdException](output("cmd_timeout_term_new_child", Map("file" -> file.getAbsolutePath)))
      e.getMessage should include ("killed after timeout 300 milliseconds")
      val pid = scala.util.Try(new String(java.nio.file.Files.readAllBytes(file.toPath)).trim.toLong)
        .getOrElse(fail("pid of child started during grace period not written"))
      val child = java.lang.ProcessHandle.of(pid)
      try child.map[Boolean](_.isAlive).orElse(false) shouldBe false
      finally child.ifPresent(c => { c.destroyForcibly(); () })
    } finally file.delete()
  }

  it should "kill with SIGKILL at once when grace period is zero" in {
    val (e, time) = timed(intercept[CmdException](output("cmd_timeout_term_ignored", qe = zeroGraceQuerease)))
    e.getMessage should include ("killed after timeout 300 milliseconds")
    time should be < 2000L
  }

  it should "fail when input operation fails" in {
    val e = intercept[CmdException](output("cmd_failed_input"))
    e.getMessage should include ("Command 'sh' failed - exit code 3")
    e.getMessage should not include ("echo partial") // arguments may contain secrets
  }

  it should "run concurrent pipelines with input" in {
    val text = ("0123456789abcdef" * 64 + "\n") * 256 // ~256 KB - more than pipe buffers
    implicit val ec: scala.concurrent.ExecutionContext = system.dispatcher
    val results: Future[List[String]] = Future.sequence((1 to 30).toList.map { _ =>
      querease.doAction("cmd_from", "get", Map("text" -> text), Map.empty).flatMap {
        case r: HttpEntityResult => r.entity.dataBytes.runWith(Sink.fold(ByteString.empty)(_ ++ _)).map(_.utf8String)
        case x => Future.failed[String](new RuntimeException(s"Unexpected result: $x"))
      }
    })
    await(results).foreach(_ shouldBe text)
  }

  it should "kill processes when output is not consumed" in {
    val file = java.io.File.createTempFile("cmd-ops-specs", ".pid")
    try {
      entity(action("cmd_unconsumed", Map("file" -> file.getAbsolutePath))) // output is never read
      def pid = scala.util.Try(new String(java.nio.file.Files.readAllBytes(file.toPath)).trim.toLong).toOption
      val deadline = 2.seconds.fromNow
      while (pid.isEmpty && deadline.hasTimeLeft()) Thread.sleep(50)
      val sh = java.lang.ProcessHandle.of(pid.getOrElse(fail("pid not written"))).orElse(null)
      // pid is written before sh forks sleep - wait for it
      def descendants = Option(sh).map(_.descendants().toArray.toList.map(_.asInstanceOf[java.lang.ProcessHandle]))
        .getOrElse(Nil)
      while (descendants.isEmpty && deadline.hasTimeLeft()) Thread.sleep(50)
      val sleeps = descendants
      sleeps should not be empty
      Thread.sleep(4000) // fallback timeout 3s
      Option(sh).exists(_.isAlive) shouldBe false
      sleeps.exists(_.isAlive) shouldBe false
    } finally file.delete()
  }

  it should "report failure with stderr read so far when stderr is held open by descendant" in {
    val file = java.io.File.createTempFile("cmd-ops-specs", ".pid")
    try {
      val (e, time) = timed(intercept[CmdException](
        output("cmd_fail_stderr_held", Map("file" -> file.getAbsolutePath))))
      e.getMessage should include ("exit code 3")
      e.getMessage should include ("stderr: oops")
      time should be >= 1500L // sleep 0.5s + reference.conf app.cmd.stderr-drain-timeout = 1s
      time should be < 5000L
    } finally {
      scala.util.Try(new String(java.nio.file.Files.readAllBytes(file.toPath)).trim.toLong).toOption
        .flatMap(pid => { val h = java.lang.ProcessHandle.of(pid); if (h.isPresent) Some(h.get) else None })
        .foreach(_.destroyForcibly())
      file.delete()
    }
  }

  it should "report pipeline stage and skip split utf-8 character of stderr tail" in {
    val e = intercept[CmdException](output("cmd_pipeline_stage_fail"))
    e.getMessage should include ("Command 'awk' (stage 2 of 2) failed - exit code 4")
    val tail = e.getMessage.substring(e.getMessage.indexOf("stderr: ") + "stderr: ".length)
    tail should not include ("\uFFFD")
    tail.length shouldBe (AppQuereaseCmdOps.StderrTailSize - 1) / 2 // 2-byte characters, split one skipped
    tail.forall(_ == 'ā') shouldBe true
  }
}
