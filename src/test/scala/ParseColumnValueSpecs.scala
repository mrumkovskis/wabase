package org.wabase

import org.scalatest.flatspec.{AnyFlatSpec => FlatSpec}
import org.scalatest.matchers.should.Matchers

class ParseColumnValueSpecs extends FlatSpec with Matchers {
  private class ParsingQuerease extends AppQuerease {
    def parse(value: String): Any = parseColumnValue(value, "column")
  }
  private val qe = new ParsingQuerease

  // U+0092 is a C1 control. JSON allows it inside a string. YAML does not (not in c-printable).
  private val jsonChar = "\u0092"

  it should "accept json characters that yaml rejects" in {
    val text = s"a${jsonChar}b"
    qe.parse(s""""$text"""") shouldBe text
    qe.parse(s"""{"text":"$text"}""") shouldBe Map("text" -> text)
    qe.parse(s"""["$text"]""") shouldBe List(text)
    qe.parse(s"""{"child":{"name":"$text"}}""") shouldBe Map("child" -> Map("name" -> text))
  }

  it should "accept yaml that is not json" in {
    qe.parse("hello") shouldBe "hello"
    qe.parse("text: hello") shouldBe Map("text" -> "hello")
    qe.parse("{text: hello}") shouldBe Map("text" -> "hello")
    qe.parse("- a\n- b\n") shouldBe List("a", "b")
    qe.parse("[a, b]") shouldBe List("a", "b")
    qe.parse("child:\n  name: Ada\n") shouldBe Map("child" -> Map("name" -> "Ada"))
  }
}
