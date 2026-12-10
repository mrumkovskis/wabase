package org.wabase

import org.scalatest.flatspec.{AnyFlatSpec => FlatSpec}
import org.scalatest.matchers.should.Matchers
import org.wabase.AppMetadata.Action
import org.wabase.AppMetadata.Action.{Conf, Op, StringConf, Template, Tresql, Unique}

import java.io.{ByteArrayInputStream, InputStream}
import java.nio.charset.StandardCharsets
import java.util.zip.ZipInputStream

import scala.concurrent.Await
import scala.concurrent.ExecutionContext.Implicits.global
import scala.concurrent.duration.DurationInt

class TemplateOpParserSpecs extends FlatSpec with Matchers {
  private val parser = new OpParser("template_test",
    new TestQuerease("/querease-action-specs-metadata.yaml").tableMetadata, getClass.getClassLoader)
  private def op(s: String): Op = parser.parseOperation(s)
  private def template(s: String): Template = op(s) match {
    case t: Template => t
    case x => fail(s"Unexpected operation: $x")
  }
  private def n(t: Tresql): String = if (t == null) null else t.tresql.replaceAll("\\s+", "")
  private def n(o: Op): String = o match {
    case t: Tresql => n(t)
    case null => null
    case x => x.toString
  }
  private def n(s: String): String = s.replaceAll("\\s+", "")

  behavior of "template"

  it should "parse a template without a converter" in {
    val t = template("template body='Hello'")
    n(t.body) shouldBe n("'Hello'")
    (t.converter == null) shouldBe true
    (t.name == null) shouldBe true
  }

  it should "parse converter name forms" in {
    n(template("template body='B' using 'pdf'").converter) shouldBe n("'pdf'")
    n(template("template body='B' using \"pdf\"").converter) shouldBe n("'pdf'")
    n(template("template body='B' using pdf").converter) shouldBe n("'pdf'")
    n(template("template body='B' using to-pdf").converter) shouldBe n("'to-pdf'")
    n(template("template body='B' using :format").converter) shouldBe n(":format")
    n(template("template body='B' using :format?").converter) shouldBe n(":format?")
    n(template("template body='B' using coalesce(:format, 'pdf')").converter) shouldBe
      n("coalesce(:format, 'pdf')")
    n(template("template body='B' using (:format || '-out')").converter) shouldBe
      n(":format || '-out'")
  }

  it should "keep a bare name from consuming the next argument" in {
    val named = template("template using=pdf body='Hello'")
    n(named.converter) shouldBe n("'pdf'")
    n(named.body) shouldBe n("'Hello'")
    val trailing = template("template body='B' {1 x} 'target' using pdf")
    n(trailing.body) shouldBe n("'B'")
    n(trailing.targetNameTresql) shouldBe n("'target'")
    trailing.dataOp shouldBe a[Tresql]
    n(trailing.converter) shouldBe n("'pdf'")
  }

  it should "accept keyword using only as the last clause" in {
    intercept[RuntimeException](op("template using pdf body='Hello'"))
    intercept[RuntimeException](op("template body='B' using pdf data={1 x}"))
    intercept[RuntimeException](op("template body='B' using pdf target_name='t'"))
    val last = template("template body='B' data={1 x} target_name='t' using pdf")
    n(last.converter) shouldBe n("'pdf'")
    n(last.targetNameTresql) shouldBe n("'t'")
  }

  it should "parse using as a named argument" in {
    n(template("template body='B' using=pdf").converter) shouldBe n("'pdf'")
    n(template("template body='B' using='pdf'").converter) shouldBe n("'pdf'")
    n(template("template body='B' using=coalesce(:format, 'pdf')").converter) shouldBe
      n("coalesce(:format, 'pdf')")
    val namedData = template("template body='B' using=pdf data=using[id = 1]")
    n(namedData.converter) shouldBe n("'pdf'")
    namedData.dataOp shouldBe a[Tresql]
  }

  it should "parse a non-tresql converter operation" in {
    template("template body='B' using conf string app.format").converter shouldBe
      Conf("app.format", StringConf)
    template("template body='B' using (conf string app.format)").converter shouldBe
      Conf("app.format", StringConf)
    template("template body='B' using unique {'pdf' x}").converter shouldBe a[Unique]
    template("template body='B' using (unique {'pdf' x})").converter shouldBe a[Unique]
  }

  it should "reject a duplicate using clause" in {
    intercept[RuntimeException](op("template body='B' using=pdf using to-pdf"))
      .getMessage should include ("Duplicate template parameter 'using'")
    intercept[RuntimeException](op("template body='B' using='pdf' using pdf"))
      .getMessage should include ("Duplicate template parameter 'using'")
  }

  it should "require a converter name after using" in {
    intercept[RuntimeException](op("template body='B' using"))
      .getMessage should include ("converter name expected after using")
    intercept[RuntimeException](op("template using"))
      .getMessage should include ("converter name expected after using")
  }

  it should "invoke a configured converter" in {
    Await.result(TemplateConverters.convert("upper", StringTemplateResult("Hello")), 5.seconds) shouldBe
      StringTemplateResult("HELLO")
    Await.result(TemplateConverters.convert("stream-upper", StringTemplateResult("Hello")), 5.seconds) shouldBe
      StringTemplateResult("HELLO")
    Await.result(TemplateConverters.convert("stream-upper",
      FileTemplateResult(null, "text/plain", "Hi".getBytes(StandardCharsets.UTF_8))), 5.seconds) shouldBe
      StringTemplateResult("HI")
    val pdf = Await.result(
      TemplateConverters.convert("pdf", StringTemplateResult("<html><body><p>Hi</p></body></html>")),
      30.seconds).asInstanceOf[FileTemplateResult]
    pdf.contentType shouldBe "application/pdf"
    pdf.content.take(5).map(_.toChar).mkString shouldBe "%PDF-"
    val docx = Await.result(
      TemplateConverters.convert("docx", StringTemplateResult("<p>Hi<br>there</p>")),
      30.seconds).asInstanceOf[FileTemplateResult]
    docx.contentType shouldBe "application/vnd.openxmlformats-officedocument.wordprocessingml.document"
    documentXml(docx.content) should include ("Hi")
    documentXml(docx.content) should include ("there")
    documentXml(Await.result(
      TemplateConverters.convert("docx", StringTemplateResult("Hello")),
      30.seconds).asInstanceOf[FileTemplateResult].content) should include ("Hello")
    intercept[RuntimeException] {
      TemplateConverters.convert("missing", StringTemplateResult("x"))
    }.getMessage should include ("not configured")
  }

  private def documentXml(docx: Array[Byte]): String = {
    val zip = new ZipInputStream(new ByteArrayInputStream(docx))
    try {
      Iterator.continually(zip.getNextEntry).takeWhile(_ != null)
        .find(_.getName == "word/document.xml")
        .map(_ => new String(zip.readAllBytes(), StandardCharsets.UTF_8))
        .getOrElse(fail("word/document.xml missing"))
    } finally zip.close()
  }
}

object TemplateConverterTestFns {
  def upper(s: String): String = s.toUpperCase
  def streamUpper(in: InputStream): String =
    new String(in.readAllBytes(), StandardCharsets.UTF_8).toUpperCase
}
