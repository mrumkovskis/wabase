package org.wabase

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.wabase.spreadsheet.xlsxml.{NumberFormat, Style, XlsXmlStreamer}

import java.io.StringWriter
import java.sql.Time
import java.time.LocalDate

class XlsXmlStreamerSpecs extends AnyFlatSpec with Matchers {

  it should "write java.sql.Time as a fraction of a day" in {
    val writer = new StringWriter
    val renderer = new XlsXmlResultRenderer(writer)
    renderer.renderHeader()
    renderer.renderRowStart()
    renderer.renderCell(Time.valueOf("12:00:00"))
    renderer.renderCell(Time.valueOf("10:15:30"))
    renderer.renderCell(Time.valueOf("00:00:00"))
    renderer.renderCell(LocalDate.of(2020, 1, 1))
    renderer.renderRowEnd()
    renderer.renderFooter()

    val xml = writer.toString
    xml should include ("""ss:Format="hh:mm:ss"""")
    xml should include ("""<Cell ss:StyleID="st"><Data ss:Type="Number">0.5</Data></Cell>""")
    xml should include ("""<Cell ss:StyleID="st"><Data ss:Type="Number">0.427430555556</Data></Cell>""")
    xml should include ("""<Cell ss:StyleID="st"><Data ss:Type="Number">0</Data></Cell>""")
    xml should include (
      """<Cell ss:StyleID="sd"><Data ss:Type="DateTime">2020-01-01T00:00:00.000</Data></Cell>""")
  }

  it should "write a time cell with the hh:mm:ss number format" in {
    val writer = new StringWriter
    val streamer = new XlsXmlStreamer(writer)
    val timeStyle = Style("st", NumberFormat.TIME_HMS, null)
    streamer.startWorkbook(Seq(timeStyle))
    streamer.startWorksheet("dati")
    streamer.startTable
    streamer.startRow
    streamer.cell(Time.valueOf("10:42:00"), timeStyle)
    streamer.endRow
    streamer.endTable
    streamer.endWorksheet
    streamer.endWorkbook

    writer.toString should include (
      """<Cell ss:StyleID="st"><Data ss:Type="Number">0.445833333333</Data></Cell>""")
  }
}
