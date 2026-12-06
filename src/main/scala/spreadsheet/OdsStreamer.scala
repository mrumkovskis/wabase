package org.wabase.spreadsheet.ods

import java.io._
import scala.io.Source
import org.wabase.Format
import java.util.zip._

class OdsStreamer(val zip: java.util.zip.ZipOutputStream, styles: List[OdsStyle] = Nil) {
  protected val writer = new OutputStreamWriter(zip)
  protected val contentStreamer = new OdsContentStreamer(writer, styles)
  protected def resourceToZip(resourceName: String) = {
    val source = Source.fromResource(resourceName)
    val value  = source.getLines().mkString("\n")
    source.close
    zip.write(value.getBytes("UTF-8"))
  }
  def startWorkbook: Unit = {
    zip.putNextEntry(new ZipEntry("META-INF/"))
    zip.putNextEntry(new ZipEntry("META-INF/manifest.xml"))
    resourceToZip("spreadsheet/ods/META-INF/manifest.xml")
    zip.putNextEntry(new ZipEntry("manifest.rdf"))
    resourceToZip("spreadsheet/ods/manifest.rdf")
    zip.putNextEntry(new ZipEntry("mimetype"))
    resourceToZip("spreadsheet/ods/mimetype")
    zip.putNextEntry(new ZipEntry("content.xml"))
    contentStreamer.startWorkbook
  }
  def startWorksheet =
    contentStreamer.startWorksheet
  def startTable(name: String) =
    contentStreamer.startTable(name, styles)
  def startTable(name: String, individualStyles: List[OdsStyle]) =
    contentStreamer.startTable(name, individualStyles)
  def startRow =
    contentStreamer.startRow(null)
  def startRow(style: String) =
    contentStreamer.startRow(style)
  def cell(value: Any, style: String = null, formula: String = null,
           colrep: Int = 1, colspan: Int = 1, rowspan: Int = 1) =
    contentStreamer.cell(value, style, formula, colrep, colspan, rowspan)
  def endRow = {
    contentStreamer.endRow
    writer.flush
  }
  def endTable = {
    contentStreamer.endTable
    writer.flush
  }
  def endWorksheet = {
    contentStreamer.endWorksheet
    writer.flush
  }
  def endWorkbook = {
    contentStreamer.endWorkbook
    writer.close
  }
}

case class OdsStyle(name: String, family: String, body: String)
class OdsContentStreamer(val out: Writer, styles: List[OdsStyle] = Nil) {
  def startWorkbook: Unit = {
    out write """|<?xml version="1.0" encoding="UTF-8"?>
                 |<office:document-content
                 |  xmlns:office="urn:oasis:names:tc:opendocument:xmlns:office:1.0"
                 |  xmlns:calcext="urn:org:documentfoundation:names:experimental:calc:xmlns:calcext:1.0"
                 |  xmlns:number="urn:oasis:names:tc:opendocument:xmlns:datastyle:1.0"
                 |  xmlns:style="urn:oasis:names:tc:opendocument:xmlns:style:1.0"
                 |  xmlns:table="urn:oasis:names:tc:opendocument:xmlns:table:1.0"
                 |  xmlns:text="urn:oasis:names:tc:opendocument:xmlns:text:1.0"
                 |  xmlns:fo="urn:oasis:names:tc:opendocument:xmlns:xsl-fo-compatible:1.0"
                 |  xmlns:of="urn:oasis:names:tc:opendocument:xmlns:of:1.2">
                 |""".stripMargin
    out write """|  <office:automatic-styles>
                 |     <number:date-style style:name="N1">
                 |        <number:year number:style="long" />
                 |        <number:text>-</number:text>
                 |        <number:month number:style="long" />
                 |        <number:text>-</number:text>
                 |        <number:day number:style="long" />
                 |     </number:date-style>
                 |     <number:date-style style:name="N2">
                 |        <number:year number:style="long" />
                 |        <number:text>-</number:text>
                 |        <number:month number:style="long" />
                 |        <number:text>-</number:text>
                 |        <number:day number:style="long" />
                 |        <number:text> </number:text>
                 |        <number:hours number:style="long" />
                 |        <number:text>:</number:text>
                 |        <number:minutes number:style="long" />
                 |        <number:text>:</number:text>
                 |        <number:seconds number:style="long" />
                 |     </number:date-style>
                 |     <number:time-style style:name="N3">
                 |        <number:hours number:style="long" />
                 |        <number:text>:</number:text>
                 |        <number:minutes number:style="long" />
                 |        <number:text>:</number:text>
                 |        <number:seconds number:style="long" />
                 |     </number:time-style>
                 |     <style:style style:name="N1" style:family="table-cell" style:data-style-name="N1" />
                 |     <style:style style:name="N2" style:family="table-cell" style:data-style-name="N2" />
                 |     <style:style style:name="N3" style:family="table-cell" style:data-style-name="N3" />
                 |""".stripMargin

    styles.filter(_.family=="table-cell").foreach{style =>
      out write
        s"""<style:style style:name="${style.name}" style:family="${style.family}">
           |${style.body}
           |</style:style>""".stripMargin
      out write
        s"""<style:style style:name="${style.name}_N1" style:family="${style.family}" style:data-style-name="N1">
           |${style.body}
           |</style:style>""".stripMargin
      out write
        s"""<style:style style:name="${style.name}_N2" style:family="${style.family}" style:data-style-name="N2">
           |${style.body}
           |</style:style>""".stripMargin
      out write
        s"""<style:style style:name="${style.name}_N3" style:family="${style.family}" style:data-style-name="N3">
           |${style.body}
           |</style:style>""".stripMargin
    }
    styles.filterNot(_.family=="table-cell").foreach{style =>
      out write
        s"""<style:style style:name="${style.name}" style:family="${style.family}">
           |${style.body}
           |</style:style>""".stripMargin
    }
    out write """|  </office:automatic-styles>
                 |""".stripMargin
    out write """|  <office:body>
                 |""".stripMargin
  }

  def startWorksheet: Unit = {
    out write s"""|    <office:spreadsheet>""".stripMargin
  }
  def startTable(name: String, individualStyles: List[OdsStyle] = Nil): Unit = {
    out write s"""|      <table:table table:name="$name"${
                    ( if (!individualStyles.filter(_.family=="table").isEmpty)
                        " table:style-name=\"" + individualStyles.filter(_.family=="table").head.name + "\""
                      else "")}>
                  |${ ( if (!individualStyles.filter(_.family=="table-column").isEmpty)
                        individualStyles.filter(_.family=="table-column").map(s => "        <table:table-column table:style-name=\"" + s.name + "\"/>").mkString("\n")
                        else "")}
                  |""".stripMargin
  }
  def startRow(style: String): Unit = {
    out write "        <table:table-row"
    if (style != null) {
      out write " table:style-name=\""
      out write style
      out write "\""
    }
    out write ">"
  }

  def cell(value: Any, style: String = null, formula: String = null,
           colrep: Int = 1, colspan: Int = 1, rowspan: Int = 1): Unit = {
    val (t, a, v, s, l) = cellValuePrimitives(value)
    writeCell(t, a, v, s, l, style, formula, colrep, colspan, rowspan)
  }

  protected def cellValuePrimitives(value: Any): (String, String, String, String, String) = {
    var t: String = null
    var a: String = null
    var v: String = null
    var s: String = null
    var l: String = null
    value match {
      case null =>
      // ok
      case b: Boolean =>
        t = "boolean"
        a = "office:boolean-value"
        v = b.toString
      case b: java.lang.Boolean =>
        t = "boolean"
        a = "office:boolean-value"
        v = b.toString
      case n: Number =>
        t = "float"
        a = "office:value"
        v = n.toString
      // Time extends Date. The date arm would write 1970-01-01.
      case time: java.sql.Time =>
        val nanos = time.toLocalTime.toNanoOfDay
        val hours = nanos / 3600000000000L
        val minutes = (nanos / 60000000000L) % 60
        val seconds = (nanos / 1000000000L) % 60
        t = "time"
        a = "office:time-value"
        v = s"PT${hours}H${minutes}M${seconds}S"
        s = "N3"
        l = time.toString
      case d: java.util.Date =>
        t = "date"
        a = "office:date-value"
        v = Format.timerDate(d)
        s = "N2"
        if (v endsWith "00:00:00") {
          v = Format.xsdDate(d)
          s = "N1"
        } else {
          l = Format.humanDateTime(d)
        }
      case s: Seq[_] =>
        t = "string"
        a = null // skip string-value attribute
        v = Option(s.mkString("; ")).filter(_ != "").map(Format.xmlEscape).orNull
      case x =>
        t = "string"
        a = null // skip string-value attribute
        v = Format.xmlEscape(x.toString) // TODO do not build escaped string, stream it!
    }
    if (l == null) l = v
    (t, a, v, s, l)
  }

  protected def writeCell(
      t: String = null, a: String = null,
      v: String = null, s: String = null, l: String = null,
      style: String = null, formula: String = null,
      colrep: Int = 1, colspan: Int = 1, rowspan: Int = 1): Unit = {

    out write "<table:table-cell"
    if (colrep > 1) {
      out write (" table:number-columns-repeated=\"")
      out write (colrep.toString)
      out write "\""
    }
    if (colspan > 1) {
      out write (" table:number-columns-spanned=\"")
      out write (colspan.toString)
      out write "\""
    }
    if (rowspan > 1) {
      out write " table:number-rows-spanned=\""
      out write (rowspan.toString)
      out write "\""
    }

    val styleName = List(style, s).filter(_!= null).mkString("_")
    if (styleName.nonEmpty) {
      out write " table:style-name=\""
      out write styleName
      out write "\""
    }
    if (formula != null) {
      out write " table:formula=\""
      out write formula
      out write "\""
    }
    if(t != null){
      out write " office:value-type=\""
      out write t
      out write "\" calcext:value-type=\""
      out write t
      out write "\""
    }
    if (a != null && v != null) {
      out write " "
      out write a
      out write "=\""
      out write v
      out write "\""
    }
    out write ">"
    if (l != null && l.nonEmpty) {
      out write "<text:p>"
      out write l
      out write "</text:p>"
    }
    out write "</table:table-cell>"
  }

  def endRow: Unit = {
    out write "</table:table-row>\n"
  }
  def endTable: Unit = {
    out write "      </table:table>\n"
  }
  def endWorksheet: Unit = {
    out write "    </office:spreadsheet>\n"
  }
  def endWorkbook: Unit = {
    out write "  </office:body>\n"
    out write "</office:document-content>\n"
  }
}
