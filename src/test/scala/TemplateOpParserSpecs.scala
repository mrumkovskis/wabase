package org.wabase

import org.scalatest.flatspec.{AnyFlatSpec => FlatSpec}
import org.scalatest.matchers.should.Matchers
import org.wabase.AppMetadata.Action
import org.wabase.AppMetadata.Action.{Conf, Invocation, Op, StringConf, Template, Tresql, Unique}

import org.apache.pekko.http.scaladsl.model.{ContentTypes, HttpRequest}
import org.apache.pekko.http.scaladsl.model.headers.Accept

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
    n(template("template body='B' converter='pdf'").converter) shouldBe n("'pdf'")
    n(template("template body='B' converter=\"pdf\"").converter) shouldBe n("'pdf'")
    n(template("template body='B' converter=pdf").converter) shouldBe n("'pdf'")
    n(template("template body='B' converter=to-pdf").converter) shouldBe n("'to-pdf'")
    n(template("template body='B' converter=:format").converter) shouldBe n(":format")
    n(template("template body='B' converter=:format?").converter) shouldBe n(":format?")
    n(template("template body='B' converter=coalesce(:format, 'pdf')").converter) shouldBe
      n("coalesce(:format, 'pdf')")
    n(template("template body='B' converter=(:format || '-out')").converter) shouldBe
      n(":format || '-out'")
  }

  it should "parse converter before target_name" in {
    val positional = template("template body='B' {1 x} 'pdf' 'target'")
    n(positional.body) shouldBe n("'B'")
    positional.dataOp shouldBe a[Tresql]
    n(positional.converter) shouldBe n("'pdf'")
    n(positional.targetNameTresql) shouldBe n("'target'")
    val bare = template("template body='B' {1 x} pdf")
    n(bare.converter) shouldBe n("'pdf'")
    (bare.targetNameTresql == null) shouldBe true
    val beforeNamed = template("template body='B' {1 x} pdf target_name='target'")
    n(beforeNamed.converter) shouldBe n("'pdf'")
    n(beforeNamed.targetNameTresql) shouldBe n("'target'")
    val hyphen = template("template body='B' {1 x} to-pdf 'target'")
    n(hyphen.converter) shouldBe n("'to-pdf'")
    n(hyphen.targetNameTresql) shouldBe n("'target'")
  }

  it should "keep a bare name from consuming the next argument" in {
    val named = template("template converter=pdf body='Hello'")
    n(named.converter) shouldBe n("'pdf'")
    n(named.body) shouldBe n("'Hello'")
    val namedData = template("template body='B' converter=pdf data=using[id = 1]")
    n(namedData.converter) shouldBe n("'pdf'")
    namedData.dataOp shouldBe a[Tresql]
  }

  it should "parse a non-tresql converter operation" in {
    template("template body='B' converter=conf string app.format").converter shouldBe
      Conf("app.format", StringConf)
    template("template body='B' converter=(conf string app.format)").converter shouldBe
      Conf("app.format", StringConf)
    template("template body='B' converter=unique {'pdf' x}").converter shouldBe a[Unique]
    template("template body='B' converter=(unique {'pdf' x})").converter shouldBe a[Unique]
  }

  it should "reject a duplicate converter argument" in {
    intercept[RuntimeException](op("template body='B' converter=pdf converter=to-pdf"))
      .getMessage should include ("Duplicate parameters (converter)")
  }

  it should "resolve a converter name from the file extension and accept header" in {
    val t = template("template body=:template converter=(templateConverter(:filename)) target_name=:filename")
    t.converter match {
      case Invocation(cn, fn, args, _) =>
        cn shouldBe "org.wabase.TemplateConverters"
        fn shouldBe "resolve"
        args.map(n) shouldBe List(n(":filename"))
      case x => fail(s"Unexpected converter: $x")
    }
    n(t.targetNameTresql) shouldBe n(":filename")
    TemplateConverters.resolve("test.pdf", null) shouldBe "pdf"
    TemplateConverters.resolve("dir/File.PDF", null) shouldBe "pdf"
    TemplateConverters.resolve("""dir\out.docx""", null) shouldBe "docx"
    TemplateConverters.resolve("test.html", null) shouldBe "identity"
    TemplateConverters.resolve("archive.tar.gz", null) shouldBe "identity"
    TemplateConverters.resolve("noext", null) shouldBe "identity"
    TemplateConverters.resolve(null, null) shouldBe "identity"
    TemplateConverters.resolve("test.html", accept("application/pdf")) shouldBe "pdf"
    TemplateConverters.resolve("out.docx", accept("application/pdf")) shouldBe "pdf"
    TemplateConverters.resolve(null, accept("application/pdf")) shouldBe "pdf"
    TemplateConverters.resolve("test.pdf", accept("*/*")) shouldBe "pdf"
    TemplateConverters.resolve("test.html", accept("application/*")) shouldBe "identity"
    TemplateConverters.resolve("test.pdf", accept("text/html")) shouldBe "pdf"
    TemplateConverters.resolve("page.html", null) shouldBe "identity"
    TemplateConverters.resolve("page.html", accept("text/html, application/pdf")) shouldBe "pdf"
    TemplateConverters.resolve("noext", accept("text/html")) shouldBe "identity"
    TemplateConverters.resolve("test.html", accept(
      "application/pdf;q=0.2, application/vnd.openxmlformats-officedocument.wordprocessingml.document")) shouldBe "docx"
    TemplateConverters.resolve("test.pdf", accept("application/pdf;q=0")) shouldBe "pdf"
    Await.result(TemplateConverters.convert("identity", StringResult("Hello")), 5.seconds) shouldBe
      StringResult("Hello")
  }

  it should "invoke a configured converter" in {
    Await.result(TemplateConverters.convert("upper", StringResult("Hello")), 5.seconds) shouldBe
      StringResult("HELLO")
    Await.result(TemplateConverters.convert("stream-upper", StringResult("Hello")), 5.seconds) shouldBe
      StringResult("HELLO")
    Await.result(TemplateConverters.convert("stream-upper",
      HttpResult.file(null, ContentTypes.`text/plain(UTF-8)`, "Hi".getBytes(StandardCharsets.UTF_8))), 5.seconds) shouldBe
      StringResult("HI")
    val pdf = Await.result(
      TemplateConverters.convert("pdf", StringResult("<html><body><p>Hi</p></body></html>")),
      30.seconds).asInstanceOf[HttpResult]
    pdf.response.entity.contentType.toString shouldBe "application/pdf"
    HttpResult.strictBytes(pdf).take(5).map(_.toChar).mkString shouldBe "%PDF-"
    val docx = Await.result(
      TemplateConverters.convert("docx", StringResult("<p>Hi<br>there</p>")),
      30.seconds).asInstanceOf[HttpResult]
    docx.response.entity.contentType.toString shouldBe
      "application/vnd.openxmlformats-officedocument.wordprocessingml.document"
    documentXml(HttpResult.strictBytes(docx)) should include ("Hi")
    documentXml(HttpResult.strictBytes(docx)) should include ("there")
    documentXml(HttpResult.strictBytes(Await.result(
      TemplateConverters.convert("docx", StringResult("Hello")),
      30.seconds).asInstanceOf[HttpResult])) should include ("Hello")
    intercept[RuntimeException] {
      TemplateConverters.convert("missing", StringResult("x"))
    }.getMessage should include ("not configured")
  }

  private def accept(value: String): HttpRequest =
    Accept.parseFromValueString(value) match {
      case Right(header) => HttpRequest(headers = List(header))
      case Left(errors) => fail(errors.mkString("; "))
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
