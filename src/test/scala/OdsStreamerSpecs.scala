package org.wabase

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.wabase.spreadsheet.ods.{OdsContentStreamer, OdsStyle}

import java.io.StringWriter
import java.sql.{Date, Time}

class OdsStreamerSpecs extends AnyFlatSpec with Matchers {

  it should "write java.sql.Time as a time of day" in {
    val writer = new StringWriter
    val streamer = new OdsContentStreamer(writer, List(
      OdsStyle("header", "table-cell", """<style:text-properties fo:font-weight="bold"/>""")))
    streamer.startWorkbook
    streamer.startWorksheet
    streamer.startTable("data")
    streamer.startRow(null)
    streamer.cell(Time.valueOf("10:15:30"), "header")
    streamer.cell(Time.valueOf("12:00:00"))
    streamer.cell(Time.valueOf("00:00:00"))
    streamer.cell(Date.valueOf("2020-01-01"))
    streamer.endRow
    streamer.endTable
    streamer.endWorksheet
    streamer.endWorkbook

    val xml = writer.toString
    xml should include ("""<number:time-style style:name="N3">""")
    xml should include ("""style:name="N3" style:family="table-cell" style:data-style-name="N3"""")
    xml should include ("""style:name="header_N3"""")
    xml should include ("""office:value-type="time"""")
    xml should include ("""office:time-value="PT10H15M30S"""")
    xml should include ("""table:style-name="header_N3"""")
    xml should include ("<text:p>10:15:30</text:p>")
    xml should include ("""office:time-value="PT12H0M0S"""")
    xml should include ("""table:style-name="N3"""")
    xml should include ("<text:p>12:00:00</text:p>")
    xml should include ("""office:time-value="PT0H0M0S"""")
    xml should include ("<text:p>00:00:00</text:p>")
    xml should include ("""office:date-value="2020-01-01"""")
    xml should include ("""table:style-name="N1"""")
  }
}
