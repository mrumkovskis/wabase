package org.wabase

import io.bullet.borer.Cbor
import org.scalatest.flatspec.{AnyFlatSpec => FlatSpec}
import org.scalatest.matchers.should.Matchers
import org.wabase.AppMetadata.Action
import org.wabase.AppMetadata.Action.{Cmd, Cmds, Evaluation, Foreach, Http, Op, Tresql}
import org.wabase.AppMetadata.Action.TresqlExtraction.{OpTresqlTraverser, State, StepTresqlTraverser,
  opTresqlTraverser, stepTresqlTraverser}

class CmdsOpParserSpecs extends FlatSpec with Matchers {
  // table metadata - invocation operation (tried on backtracking) checks table names
  private val parser = new OpParser("cmd_test",
    new TestQuerease("/querease-action-specs-metadata.yaml").tableMetadata, getClass.getClassLoader)
  private def op(s: String): Op = parser.parseOperation(s)
  private def cmds(s: String): Cmds = op(s) match {
    case c: Cmds => c
    case x => fail(s"Unexpected operation: $x")
  }
  // compare ignoring whitespace
  private def n(t: Tresql): String = if (t == null) null else t.tresql.replaceAll("\\s+", "")
  private def n(s: String): String = s.replaceAll("\\s+", "")

  behavior of "cmd"

  it should "parse single command" in {
    cmds("cmd 'ls -l'") shouldBe Cmds(List(Cmd(Tresql("'ls -l'"))))
    cmds("cmd :command") shouldBe Cmds(List(Cmd(Tresql(":command"))))
    cmds("cmd ('ls' || ' -l')") shouldBe Cmds(List(Cmd(Tresql("'ls' || ' -l'"))))
  }

  it should "parse all parameters" in {
    val c = cmds("cmd 'ls' env = {'A', :a, 'B', 'x'} wd = '/tmp' timeout = 10").pipeline.head
    n(c.cmd)     shouldBe n("'ls'")
    n(c.env)     shouldBe n("null{'A', :a, 'B', 'x'}")
    n(c.wd)      shouldBe n("'/tmp'")
    n(c.timeout) shouldBe n("10")
  }

  it should "parse pipeline" in {
    val c = cmds("cmd 'cat' wd = '/tmp' |> cmd 'sort' timeout = 10 |> cmd 'wc -l'")
    c.pipeline.map(c => n(c.cmd)) shouldBe List("'cat'", "'sort'", "'wc-l'")
    n(c.pipeline(0).wd) shouldBe n("'/tmp'")
    n(c.pipeline(1).timeout) shouldBe n("10")
    c.in shouldBe null
  }

  it should "parse input operation" in {
    cmds("cmd 'wc -l' from :data") shouldBe Cmds(List(Cmd(Tresql("'wc -l'"))), Tresql(":data"))
    val c = cmds("cmd 'sort' |> cmd 'wc -l' timeout = 10 from :data")
    c.pipeline.size shouldBe 2
    n(c.pipeline(1).timeout) shouldBe n("10")
    c.in shouldBe Tresql(":data")
    cmds("cmd 'wc -l' env = {'A', 'x'} from http 'http://example.com'").in shouldBe a[Http]
  }

  it should "parse env as parenthesized or arbitrary tresql" in {
    val c = cmds("cmd 'ls' env = ({'A', :a}) |> cmd 'wc'")
    n(c.pipeline.head.env) shouldBe n("null{'A', :a}")
    c.pipeline.size shouldBe 2
    n(cmds("cmd 'ls' env = :env").pipeline.head.env) shouldBe n(":env")
  }

  it should "reject odd number of env columns" in {
    intercept[RuntimeException](op("cmd 'ls' env = {'A', :a, 'B'} wd = '/tmp'"))
      .getMessage should include ("cmd env must have even number of columns")
    intercept[RuntimeException](op("cmd 'ls' env = ({'A'})"))
      .getMessage should include ("cmd env must have even number of columns")
  }

  it should "parse content type of pipeline output" in {
    val c = cmds("cmd 'jq' |> cmd 'sort' timeout = 10 content_type = 'application/json' from :data")
    c.pipeline.size shouldBe 2
    n(c.pipeline(1).timeout) shouldBe n("10")
    n(c.contentType) shouldBe n("'application/json'")
    c.in shouldBe Tresql(":data")
    n(cmds("cmd 'cat' content_type = :ct").contentType) shouldBe n(":ct")
    cmds("cmd 'cat'").contentType shouldBe null
  }

  it should "reject content type before the last command or parameters after it" in {
    intercept[RuntimeException](op("cmd 'a' content_type = 'text/plain' |> cmd 'b'"))
    intercept[RuntimeException](op("cmd 'a' content_type = 'text/plain' wd = '/tmp'"))
      .getMessage should include ("Illegal argument name - wd, allowed arguments - content_type")
  }

  it should "leave table named cmd to tresql with [] prefix" in {
    op("[]cmd {name}") shouldBe a[Tresql]
    op("cmd {name}") shouldBe a[Cmds]
  }

  it should "report illegal and duplicate parameters" in {
    intercept[RuntimeException](op("cmd 'ls' tmout = 1"))
      .getMessage should include ("Illegal argument name - tmout, allowed arguments - env, wd, timeout, content_type")
    intercept[RuntimeException](op("cmd 'ls' wd = '/a' wd = '/b'"))
      .getMessage should include ("Duplicate parameters (wd)")
  }

  it should "extract db names from tresql parameters" in {
    cmds("cmd 'ls' env = |mydb:env_vars{name, value}").pipeline.head.env.dbs.map(_.db) shouldBe List("mydb")
  }

  it should "be usable as operation of other operations" in {
    op("foreach :files cmd 'cat' wd = :dir") match {
      case f: Foreach =>
        f.action.steps.map(_._1) shouldBe List(Evaluation(None, Nil, Cmds(List(Cmd(Tresql("'cat'"),
          wd = Tresql(":dir"))))))
      case x => fail(s"Unexpected operation: $x")
    }
  }

  it should "be traversed by tresql traverser" in {
    lazy val opTrav: OpTresqlTraverser[List[String]] =
      opTresqlTraverser(opTrav, stepTrav)(_ => PartialFunction.empty)
    lazy val stepTrav: StepTresqlTraverser[List[String]] =
      stepTresqlTraverser(opTrav, stepTrav)(_ => PartialFunction.empty)
    val state = State[List[String]]("get", "cmd_test", Map(),
      tresqlExtractor = res => t => res :+ n(t), viewExtractor = res => _ => res, processed = Set(), value = Nil)
    opTrav(state)(op("cmd 'a' env = {'A', 1} wd = '/tmp' |> cmd 'b' timeout = 10 content_type = 'text/plain' from :data"))
      .value shouldBe List(":data", "'a'", "null{'A',1}", "'/tmp'", "'b'", "10", "'text/plain'")
  }

  it should "be serializable to action cache" in {
    import CacheIo._
    val action = Action(List(
      Evaluation(None, Nil, op("cmd 'ls' env = {'A', :a} wd = '/tmp' timeout = 10")),
      Evaluation(Some("r"), Nil, op("cmd 'sort' |> cmd 'wc -l' content_type = 'text/plain' from :data")),
    ).map(_ -> "src"))
    Cbor.decode(Cbor.encode(action).toByteArray).to[Action].value shouldBe action
  }
}
