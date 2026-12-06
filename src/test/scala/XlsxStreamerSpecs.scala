package org.wabase

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.wabase.spreadsheet.xlsx._

import java.io.{ByteArrayInputStream, ByteArrayOutputStream}
import java.sql.Time
import java.time.{LocalDate, LocalDateTime, ZoneOffset}
import java.util.zip.ZipInputStream

class XlsxStreamerSpecs extends AnyFlatSpec with Matchers {

  private def workbook(write: XlsxStreamer => Unit): Map[String, String] = {
    val buf = new ByteArrayOutputStream
    val zip = XlsxStreamer.zipStream(buf)
    val streamer = new XlsxStreamer(zip, List(XlsxStyle("header", bold = true)))
    write(streamer)
    zipEntries(buf.toByteArray)
  }

  private def zipEntries(bytes: Array[Byte]): Map[String, String] = {
    val flag = (bytes(6) & 0xff) | ((bytes(7) & 0xff) << 8)
    flag shouldBe 8 // data descriptor, not the UTF-8 language flag
    val zin = new ZipInputStream(new ByteArrayInputStream(bytes))
    val entries = scala.collection.mutable.Map.empty[String, String]
    var entry = zin.getNextEntry
    while (entry != null) {
      val out = new ByteArrayOutputStream
      val buf = new Array[Byte](4096)
      var n = zin.read(buf)
      while (n >= 0) {
        if (n > 0) out.write(buf, 0, n)
        n = zin.read(buf)
      }
      entries += entry.getName -> new String(out.toByteArray, "UTF-8")
      entry = zin.getNextEntry
    }
    zin.close()
    entries.toMap
  }

  it should "write a transitional workbook with inline strings and Excel date serials" in {
    val parts = workbook { s =>
      s.startWorkbook
      s.startWorksheet
      s.startTable("data")
      s.startRow
      s.cell("Name", "header")
      s.cell("When", "header")
      s.endRow
      s.startRow
      s.cell("Zoe <&>")
      s.cell(LocalDate.of(2020, 1, 1))
      s.cell(LocalDateTime.of(2020, 1, 1, 12, 0))
      s.cell(true)
      s.cell(42)
      s.cell(null)
      s.cell(" keep ")
      s.cell(Time.valueOf("12:00:00"))
      s.cell(Time.valueOf("10:15:30"))
      s.cell(Time.valueOf("00:00:00"))
      s.cell(Time.valueOf("12:00:00"), "header")
      s.endRow
      s.endTable
      s.startTable("more")
      s.startRow
      s.cell(1, formula = "SUM(A1)")
      s.cell("wide", colspan = 2)
      s.endRow
      s.endTable
      s.endWorksheet
      s.endWorkbook
    }

    val sheet = parts("xl/worksheets/sheet1.xml")
    sheet should include ("""xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"""")
    sheet should not include ("purl.oclc.org")
    sheet should include ("""t="inlineStr"><is><t>Zoe &lt;&amp;&gt;</t></is>""")
    sheet should include ("""s="1"><v>43831</v>""")
    sheet should include ("""s="2"><v>43831.5</v>""")
    sheet should include ("""t="b"><v>1</v>""")
    sheet should include ("<v>42</v>")
    sheet should include ("""xml:space="preserve"> keep </t>""")
    // 12:00:00 is exactly half a day. 10:15:30 is 36930/86400 at 12 decimal places.
    sheet should include ("""s="3"><v>0.5</v>""")
    sheet should include ("""s="3"><v>0.427430555556</v>""")
    sheet should include ("""s="3"><v>0</v>""")
    // header_N3 follows header, header_N1, header_N2
    sheet should include ("""s="7"><v>0.5</v>""")
    // 0 default, 1 N1, 2 N2, 3 N3, 4 header
    sheet should include ("""r="A1" s="4" t="inlineStr"""")

    val sheet2 = parts("xl/worksheets/sheet2.xml")
    sheet2 should include ("<f>SUM(A1)</f><v>1</v>")
    sheet2 should include ("""<mergeCell ref="B1:C1"/>""")

    parts("xl/workbook.xml") should include ("""name="data"""")
    parts("xl/workbook.xml") should include ("""name="more"""")
    parts("xl/styles.xml") should include ("""formatCode="yyyy-mm-dd"""")
    parts("xl/styles.xml") should include ("""formatCode="hh:mm:ss"""")
    parts("xl/styles.xml") should include ("<b/>")
    parts("[Content_Types].xml") should include (
      "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml")
    parts("xl/styles.xml") should not include ("purl.oclc.org")

    val instant = java.time.Instant.parse("2020-01-01T00:00:00Z")
    val fromInstant = workbook { s =>
      s.startTable("data")
      s.startRow
      s.cell(instant)
      s.cell(java.util.Date.from(instant))
      s.cell(java.sql.Date.valueOf("2020-01-01"))
      s.endRow
      s.endTable
      s.endWorkbook
    }
    val dates = fromInstant("xl/worksheets/sheet1.xml")
    dates should include ("""s="1"><v>43831</v>""")
    // midnight UTC is N1; a non-UTC default zone still uses the UTC instant for java.util.Date
    LocalDateTime.ofInstant(instant, ZoneOffset.UTC).toLocalDate shouldBe LocalDate.of(2020, 1, 1)
  }

  it should "reject an unknown style" in {
    an[IllegalArgumentException] should be thrownBy workbook { s =>
      s.startTable("data")
      s.startRow
      s.cell("x", "missing")
      s.endRow
      s.endTable
      s.endWorkbook
    }
  }
}
