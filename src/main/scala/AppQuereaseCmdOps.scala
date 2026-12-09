package org.wabase

import com.typesafe.config.ConfigFactory
import org.apache.pekko.Done
import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.http.scaladsl.model.{ContentType, ContentTypes, HttpEntity}
import org.apache.pekko.stream.ActorAttributes
import org.apache.pekko.stream.scaladsl.{Keep, Source, StreamConverters}
import org.apache.pekko.util.ByteString
import org.tresql.{ArrayResult, Query, Resources, Result, SingleValueResult}
import org.wabase.AppMetadata.Action
import org.wabase.AppQuerease.{ActionContext, Scope}

import java.io.{File, IOException}
import java.util.concurrent.atomic.AtomicBoolean
import scala.concurrent.duration.{DurationLong, FiniteDuration}
import scala.concurrent.{Future, Promise}
import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

/** External command operation - `cmd <command> [env = ..] [wd = ..] [timeout = ..] |> cmd ... [from <operation>]`.
  *
  * Pipeline stages are connected with OS pipes ([[java.lang.ProcessBuilder.startPipeline]]), input operation
  * result is rendered (as for `to file`, `http` body) and streamed to the first process stdin, last process stdout
  * is returned as [[HttpEntityResult]] stream with `content_type` (default `application/octet-stream`).
  * Stream fails if any process exits with non zero code (like shell `pipefail`) or is killed on timeout, error
  * message contains stderr tail of failed process. stderr is written to temp file, stdin and stdout are streamed
  * on `app.cmd.io-dispatcher`. Processes are killed with SIGTERM and after [[cmdKillGracePeriod]] with SIGKILL.
  */
trait AppQuereaseCmdOps { this: AppQuerease =>
  import AppQuereaseCmdOps._

  /** Time between SIGTERM and SIGKILL when killing commands, zero - SIGKILL at once.
    * Configuration key `app.cmd.kill-grace-period`. */
  protected lazy val cmdKillGracePeriod: FiniteDuration =
    config.getDuration("app.cmd.kill-grace-period").toNanos.nanos

  protected def doCmds(
    op: Action.Cmds,
    scope: Scope,
    context: ActionContext,
  )(implicit qr: QuereaseResources): Future[QuereaseResult] = {
    import qr._
    import context.env
    val bindVars = scope.toBindeableMap(env)
    // all parameters are evaluated before any process is started
    val (cmds, contentType) = useResourcesConnOrEvaluator(resourcesFactory.resources, { r =>
      val res = r.withParams(bindVars)
      (op.pipeline.map(cmdParams(_, res)), outputContentType(op.contentType, res))
    })
    // stderr goes to temp files - no thread is needed to drain it, tail is read after process exit
    val stderrFiles = cmds.map(_ => File.createTempFile("wabase-cmd-", ".stderr"))
    def deleteStderrFiles(): Unit = stderrFiles.foreach(_.delete())
    val processes =
      try ProcessBuilder.startPipeline(cmds.zip(stderrFiles).map { case (c, f) =>
        processBuilder(c).redirectError(f)
      }.asJava).asScala.toList
      catch { case NonFatal(e) => deleteStderrFiles(); throw e }
    // set before processes are killed - stdout read may then fail with "Stream closed" instead of EOF
    val killed = new AtomicBoolean(false)
    // per process - signal sent while process was alive, process fails regardless of its exit code
    // (it may handle SIGTERM and exit with 0)
    val signaled = processes.map(_ => new AtomicBoolean(false))
    def destroy(i: Int): Unit = {
      val p = processes(i)
      if (p.isAlive) {
        signaled(i).set(true)
        killed.set(true)
        destroyTree(p, cmdKillGracePeriod)
      }
    }
    def destroyAll(): Unit = processes.indices.foreach(destroy)

    try {
      val first = processes.head
      val last = processes.last

      val timedOut = cmds.zip(processes).zipWithIndex.map { case ((c, p), i) =>
        val flag = new AtomicBoolean(false)
        if (c.timeout != null) {
          val t = as.scheduler.scheduleOnce(c.timeout) {
            if (p.isAlive) { flag.set(true); destroy(i) }
          }
          p.onExit().thenRun(() => t.cancel())
        }
        flag
      }
      // completed by JVM process reaper, no thread is blocked waiting for process exit
      val exitCodes: Future[List[Int]] = Future.sequence(processes.map(exitCode))

      // input is written concurrently with reading output - otherwise pipeline deadlocks when pipe buffers are full
      val stdinDone: Future[Done] =
        if (op.in == null) {
          first.getOutputStream.close()
          Future.successful(Done)
        } else doActionOpAndRender(null, op.in, scope, context).flatMap { case (src, _, _) =>
          src
            .mapError { case NonFatal(e) => new CmdInputException(e) } // input failure is not stdin write failure
            .runWith(StreamConverters.fromOutputStream(() => first.getOutputStream).withAttributes(ioDispatcher))
            .map(_ => Done)
        }.recover {
          // stdin write fails if process exits without reading all input (e.g. `head`), result is decided by
          // exit code. Failure of input operation fails the pipeline.
          case e if !causes(e).exists(_.isInstanceOf[CmdInputException]) &&
            causes(e).exists(_.isInstanceOf[IOException]) => Done
          case NonFatal(e) =>
            destroyAll()
            // input operation failure is reported as is, not wrapped in stdin write failure
            throw causes(e).collectFirst { case i: CmdInputException => i.getCause }.getOrElse(e)
        }

      val completion: Future[Done] = (for {
        _      <- stdinDone
        codes  <- exitCodes
      } yield {
        // killed process fails even if it handled SIGTERM and exited with 0 - its output may be incomplete.
        // Deliberately also a process which exited by itself with 0 just when it was signaled (isAlive checked).
        val failed = cmds.indices.filter(i => codes(i) != 0 || signaled(i).get)
        if (failed.nonEmpty) {
          failed.foreach(i => qr.logger.debug(s"Failed command arguments: ${cmds(i).argv.mkString(" ")}"))
          throw new CmdException(failed.map { i =>
            val reason =
              if (timedOut(i).get) s"killed after timeout ${cmds(i).timeout.toCoarsest}"
              else if (signaled(i).get) "killed"
              else s"exit code ${codes(i)}"
            // program name only - arguments may contain secrets
            val stage = if (cmds.size > 1) s" (stage ${i + 1} of ${cmds.size})" else ""
            s"Command '${cmds(i).argv.head}'$stage failed - $reason, stderr: ${stderrTail(stderrFiles(i))}"
          }.mkString("\n"))
        }
        Done
      }).andThen { case _ => deleteStderrFiles() }

      // output not consumed (e.g. action failed after cmd operation, request timed out) - kill the pipeline
      val materialized = new AtomicBoolean(false)
      val unconsumedKill = as.scheduler.scheduleOnce(strictEntityTimeout(httpReq)) {
        if (!materialized.get && processes.exists(_.isAlive)) {
          qr.logger.warn(s"cmd output not consumed within ${strictEntityTimeout(httpReq).toCoarsest}, " +
            s"killing '${cmds.map(_.argv.head).mkString(" |> ")}'")
          destroyAll()
        }
      }

      val stdout: Source[ByteString, Any] =
        StreamConverters.fromInputStream(() => last.getInputStream).withAttributes(ioDispatcher)
          // pipe of killed process may be closed while it is read - end of output, reason is reported by completion
          .recoverWithRetries(1, { case e if killed.get && causes(e).exists(_.isInstanceOf[IOException]) =>
            Source.empty[ByteString]
          })
          // fail the stream on process failure after all output is read
          .concat(Source.futureSource(completion.map(_ => Source.empty[ByteString])))
          // consumer cancelled or failed - kill the pipeline (no-op after normal completion, processes have exited)
          .watchTermination()(Keep.right)
          .mapMaterializedValue { done =>
            materialized.set(true)
            unconsumedKill.cancel()
            done.onComplete(_ => destroyAll())
          }

      Future.successful(HttpEntityResult(HttpEntity(contentType, stdout), null))
    } catch {
      case NonFatal(e) =>
        destroyAll()
        deleteStderrFiles()
        throw e
    }
  }

  private def outputContentType(t: Action.Tresql, res: Resources): ContentType =
    rowValues(t, res) match {
      case Nil | null :: Nil => ContentTypes.`application/octet-stream`
      case (ct: String) :: Nil => ContentType.parse(ct).fold(
        errs => sys.error(s"Invalid cmd content_type '$ct': ${errs.map(_.formatPretty).mkString("; ")}"), identity)
      case x => sys.error(s"cmd content_type must be single string value, got: $x")
    }

  private def cmdParams(cmd: Action.Cmd, res: Resources): CmdParams = {
    def single(name: String, t: Action.Tresql): Any = rowValues(t, res) match {
      case Nil => null
      case v :: Nil => v
      case vs => sys.error(s"cmd $name must be single value, got: $vs")
    }
    val argv = rowValues(cmd.cmd, res).map {
      case null => sys.error(s"cmd argument must not be null: ${cmd.cmd.tresql}")
      case v => String.valueOf(v)
    } match {
      // program and arguments, executed without shell - argument values cannot inject commands
      case Nil => sys.error(s"cmd command is empty: ${cmd.cmd.tresql}")
      case args => args
    }
    val envVals = rowValues(cmd.env, res)
    if (envVals.size % 2 != 0)
      sys.error(s"cmd env must have even number of values - name, value pairs, got: $envVals")
    val envPairs = envVals.grouped(2).map {
      case null :: _ => sys.error(s"cmd env variable name must not be null: $envVals")
      case n :: v :: Nil => String.valueOf(n) -> Option(v).map(String.valueOf).orNull
      case x => sys.error(s"Knipis: unexpected env pair: $x")
    }.toList
    CmdParams(
      argv    = argv,
      env     = envPairs,
      wd      = Option(single("wd", cmd.wd)).map(String.valueOf).orNull,
      timeout = duration(single("timeout", cmd.timeout)),
    )
  }
}

object AppQuereaseCmdOps {
  val StderrTailSize = 8 * 1024

  class CmdException(msg: String) extends RuntimeException(msg)
  /** Failure of `from` operation result stream, distinguished from stdin write failure */
  private class CmdInputException(cause: Throwable) extends RuntimeException(cause.getMessage, cause)

  /** Dispatcher of stdin, stdout streams, see reference.conf `app.cmd.io-dispatcher` */
  private val ioDispatcher = ActorAttributes.dispatcher("app.cmd.io-dispatcher")

  /** Kills process and its descendants (e.g. commands started by `sh -c`), which would otherwise keep
    * stdout open. SIGTERM lets processes clean up, those still alive after grace period get SIGKILL (scheduled
    * task, no-op if all have exited). Parent is signaled first - killed child would let the parent continue.
    * Descendants are collected before that - when parent exits they are reparented and cannot be found.
    * Before SIGKILL descendants are collected again - process surviving SIGTERM may have started new ones. */
  private def destroyTree(p: Process, gracePeriod: FiniteDuration)(implicit as: ActorSystem): Unit =
    if (p.isAlive) {
      def withDescendants(handles: List[ProcessHandle]): List[ProcessHandle] =
        (handles ++ handles.flatMap(_.descendants().toArray.toList.map(_.asInstanceOf[ProcessHandle]))).distinct
      val tree = withDescendants(List(p.toHandle))
      if (gracePeriod.length <= 0) tree.foreach(_.destroyForcibly())
      else {
        tree.foreach(_.destroy())
        // not cancelled on exit - onExit of non child process is polled by a thread per process
        as.scheduler.scheduleOnce(gracePeriod) {
          withDescendants(tree.filter(_.isAlive)).foreach(_.destroyForcibly())
        }(as.dispatcher)
        ()
      }
    }

  private def stderrTail(f: File): String = {
    val raf = new java.io.RandomAccessFile(f, "r")
    try {
      val len = math.min(raf.length, StderrTailSize.toLong).toInt
      val bytes = new Array[Byte](len)
      raf.seek(raf.length - len)
      raf.readFully(bytes)
      // tail may start in the middle of utf-8 character - skip its continuation bytes
      val start = bytes.indexWhere(b => (b & 0xC0) != 0x80) match { case -1 => bytes.length case i => i }
      new String(bytes, start, bytes.length - start, java.nio.charset.StandardCharsets.UTF_8).trim
    } catch { case NonFatal(e) => s"<stderr not available: ${e.getMessage}>" }
    finally raf.close()
  }

  private def causes(e: Throwable): Iterator[Throwable] = Iterator.iterate(e)(_.getCause).takeWhile(_ != null)

  private case class CmdParams(
    argv: List[String],
    env: List[(String, String)],
    wd: String,
    timeout: FiniteDuration,
  )

  private def exitCode(p: Process): Future[Int] = {
    val promise = Promise[Int]()
    p.onExit().whenComplete { (ph: Process, err: Throwable) =>
      if (err != null) promise.failure(err) else promise.success(ph.exitValue())
    }
    promise.future
  }

  private def processBuilder(c: CmdParams): ProcessBuilder = {
    val pb = new ProcessBuilder(c.argv.asJava)
    if (c.wd != null) pb.directory(new File(c.wd))
    val penv = pb.environment()
    c.env.foreach {
      case (n, null) => penv.remove(n) // null value removes inherited variable
      case (n, v) => penv.put(n, v)
    }
    pb
  }

  /** Values of single row by column position (column names may be absent or duplicate), or bound value -
    * map is flattened to name, value pairs, collection to its elements. */
  private def rowValues(t: Action.Tresql, res: Resources): List[Any] =
    if (t == null) Nil
    else Query(t.tresql)(res) match {
      case SingleValueResult(null) => Nil
      case SingleValueResult(m: Map[_, _]) => m.toList.flatMap { case (k, v) => List(k, v) }
      case SingleValueResult(i: Iterable[_]) => i.toList
      case SingleValueResult(v) => List(v)
      case ar: ArrayResult[_] => ar.values.toList
      case r: Result[_] =>
        try {
          if (!r.hasNext) Nil
          else {
            r.next()
            val row = (0 until r.columnCount).map(r(_)).toList
            if (r.hasNext) sys.error(s"cmd parameter must return single row: ${t.tresql}")
            row
          }
        } finally r.close()
    }

  /** HOCON duration string (`10s`, `5 minutes`) or number - milliseconds, as for msg operations */
  private def duration(v: Any): FiniteDuration = v match {
    case null => null
    case n: java.lang.Number => n.longValue.millis
    case s: String => ConfigFactory.parseString(s"d = $s").getDuration("d").toNanos.nanos
    case d: java.time.Duration => d.toNanos.nanos
    case x => sys.error(s"cmd timeout must be duration string or number of milliseconds, got: $x")
  }
}
