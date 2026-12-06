package org.wabase.spreadsheet.xlsx

import org.wabase.Format

import java.io.{OutputStream, OutputStreamWriter, Writer}
import java.math.{BigDecimal => JBigDecimal}
import java.math.RoundingMode
import java.nio.charset.Charset
import java.time.{LocalDate, LocalDateTime, ZoneOffset}
import java.time.temporal.ChronoUnit
import java.util.zip.{ZipEntry, ZipOutputStream}
import scala.collection.mutable.{LinkedHashMap, ListBuffer}

/** Cell style for a transitional workbook. `numFmt` is an Excel format code; null is General.
  * Each style also gets `name_N1` (date), `name_N2` (date-time), and `name_N3` (time) variants.
  */
case class XlsxStyle(name: String, numFmt: String = null, bold: Boolean = false)

/** Streams a transitional OOXML workbook (the 2006 SpreadsheetML namespaces, inline strings).
  * Call [[XlsxStreamer.zipStream]] for the ZIP stream: the JDK's UTF-8 `ZipOutputStream` sets
  * the ZIP language-encoding flag, which Excel 2007 rejects.
  *
  * Dates are Excel serials (1900 date system). `N1` is `yyyy-mm-dd`, `N2` is `yyyy-mm-dd hh:mm:ss`,
  * `N3` is `hh:mm:ss` (a fraction of a day). A value written with style `header` uses
  * `header_N1` / `header_N2` / `header_N3` when that variant exists.
  */
class XlsxStreamer(val zip: ZipOutputStream, styles: List[XlsxStyle] = Nil) {
  protected val out: Writer = new OutputStreamWriter(zip, "UTF-8")

  private val MaxRows = 1048576
  private val MaxCols = 16384
  private val DateFormat = "yyyy-mm-dd"
  private val DateTimeFormat = "yyyy-mm-dd hh:mm:ss"
  private val TimeFormat = "hh:mm:ss"
  private val Epoch = LocalDate.of(1899, 12, 30)
  private val ExcelLeapDay = LocalDate.of(1900, 3, 1)
  private val NanosPerDay = new JBigDecimal(86400000000000L)

  private case class Xf(numFmtId: Int, fontId: Int)
  private val formatIds = LinkedHashMap.empty[String, Int]
  private var nextFormatId = 164
  private val xfs = ListBuffer.empty[Xf]
  private val styleIndex = LinkedHashMap.empty[String, Int]
  private val sheetNames = ListBuffer.empty[String]
  private val merges = ListBuffer.empty[String]

  private var sheetOpen = false
  private var rowOpen = false
  private var rowNum = 0
  private var colNum = 0

  xfs += Xf(0, 0)
  addStyle("N1", DateFormat, bold = false)
  addStyle("N2", DateTimeFormat, bold = false)
  addStyle("N3", TimeFormat, bold = false)
  styles.foreach(register)

  def startWorkbook: Unit = ()
  def startWorksheet: Unit = ()

  def startTable(name: String): Unit =
    startTable(name, Nil)

  def startTable(name: String, individualStyles: List[XlsxStyle]): Unit = {
    if (sheetOpen)
      throw new IllegalStateException("XLSX worksheet is already open")
    individualStyles.foreach(register)
    sheetNames += name
    merges.clear()
    rowNum = 0
    colNum = 0
    rowOpen = false
    putEntry(s"xl/worksheets/sheet${sheetNames.size}.xml")
    sheetOpen = true
    out write
      """|<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
         |<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships">
         |<sheetData>
         |""".stripMargin
  }

  def startRow: Unit =
    startRow(null)

  def startRow(style: String): Unit = {
    if (!sheetOpen)
      throw new IllegalStateException("XLSX startRow without an open worksheet")
    if (rowOpen)
      throw new IllegalStateException("XLSX row is already open")
    rowNum += 1
    if (rowNum > MaxRows)
      throw new IllegalArgumentException(
        s"XLSX row $rowNum is outside the sheet grid ($MaxRows rows)")
    colNum = 0
    rowOpen = true
    out write "<row r=\""
    out write rowNum.toString
    out write "\""
    if (style != null) {
      out write " s=\""
      out write styleId(style).toString
      out write "\" customFormat=\"1\""
    }
    out write ">"
  }

  def cell(value: Any, style: String = null, formula: String = null,
           colrep: Int = 1, colspan: Int = 1, rowspan: Int = 1): Unit = {
    if (!rowOpen)
      throw new IllegalStateException("XLSX cell without an open row")
    val spanCols = math.max(colspan, 1)
    val spanRows = math.max(rowspan, 1)
    val repeats = math.max(colrep, 1)
    var left = repeats
    while (left > 0) {
      writeCell(value, style, formula, spanCols, spanRows)
      left -= 1
    }
  }

  def endRow: Unit = {
    if (!rowOpen)
      throw new IllegalStateException("XLSX endRow without an open row")
    rowOpen = false
    out write "</row>\n"
    out.flush()
  }

  def endTable: Unit = {
    if (!sheetOpen)
      throw new IllegalStateException("XLSX endTable without an open worksheet")
    if (rowOpen)
      throw new IllegalStateException("XLSX endTable with an open row")
    out write "</sheetData>"
    if (merges.nonEmpty) {
      out write "<mergeCells count=\""
      out write merges.size.toString
      out write "\">"
      merges.foreach { ref =>
        out write "<mergeCell ref=\""
        out write ref
        out write "\"/>"
      }
      out write "</mergeCells>"
    }
    out write "\n</worksheet>\n"
    closeEntry()
    sheetOpen = false
  }

  def endWorksheet: Unit = ()

  def endWorkbook: Unit = {
    if (rowOpen) endRow
    if (sheetOpen) endTable
    writeStyles()
    writeWorkbook()
    writeWorkbookRels()
    writeRootRels()
    writeContentTypes()
    out.close()
  }

  private def register(style: XlsxStyle): Unit = {
    if (style == null || style.name == null)
      throw new IllegalArgumentException("XLSX style name must not be null")
    addStyle(style.name, style.numFmt, style.bold)
    addStyle(style.name + "_N1", DateFormat, style.bold)
    addStyle(style.name + "_N2", DateTimeFormat, style.bold)
    addStyle(style.name + "_N3", TimeFormat, style.bold)
  }

  private def addStyle(name: String, numFmt: String, bold: Boolean): Unit =
    if (!styleIndex.contains(name)) {
      styleIndex(name) = xfs.size
      xfs += Xf(formatId(numFmt), if (bold) 1 else 0)
    }

  private def formatId(code: String): Int =
    if (code == null) 0
    else formatIds.getOrElseUpdate(code, {
      val id = nextFormatId
      nextFormatId += 1
      id
    })

  private def styleId(name: String): Int =
    if (name == null) 0
    else styleIndex.getOrElse(name,
      throw new IllegalArgumentException(s"Unknown XLSX style: $name"))

  private def resolveStyle(explicit: String, auto: String): Int =
    if (explicit == null) styleId(auto)
    else if (auto == null) styleId(explicit)
    else styleIndex.get(explicit + "_" + auto)
      .orElse(styleIndex.get(explicit))
      .getOrElse(throw new IllegalArgumentException(s"Unknown XLSX style: $explicit"))

  private def writeCell(value: Any, style: String, formula: String,
                         spanCols: Int, spanRows: Int): Unit = {
    if (colNum >= MaxCols)
      throw new IllegalArgumentException(
        s"XLSX column ${colNum + 1} is outside the sheet grid ($MaxCols columns)")
    val ref = columnName(colNum) + rowNum
    val endCol = colNum + spanCols - 1
    val endRow = rowNum + spanRows - 1
    if (endCol >= MaxCols || endRow > MaxRows)
      throw new IllegalArgumentException(
        s"XLSX merged cell $ref is outside the sheet grid")
    val (auto, body) = cellBody(value, formula != null)
    val sid = resolveStyle(style, auto)
    out write "<c r=\""
    out write ref
    out write "\""
    if (sid != 0) {
      out write " s=\""
      out write sid.toString
      out write "\""
    }
    body._1 match {
      case null =>
      case t =>
        out write " t=\""
        out write t
        out write "\""
    }
    out write ">"
    if (formula != null) {
      out write "<f>"
      out write xmlText(formula)
      out write "</f>"
    }
    if (body._2 != null)
      out write body._2
    out write "</c>"
    if (spanCols > 1 || spanRows > 1) {
      merges += ref + ":" + columnName(endCol) + endRow
    }
    colNum = endCol + 1
  }

  /** `(auto style, (cell type or null, inner XML or null))`. */
  private def cellBody(value: Any, formula: Boolean): (String, (String, String)) = {
    value match {
      case null =>
        (null, (null, null))
      case b: java.lang.Boolean =>
        (null, ("b", "<v>" + (if (b) "1" else "0") + "</v>"))
      case n: java.lang.Double if n.isNaN || n.isInfinite =>
        inlineString(n.toString, formula)
      case n: java.lang.Float if n.isNaN || n.isInfinite =>
        inlineString(n.toString, formula)
      case n: Number =>
        (null, (null, "<v>" + n.toString + "</v>"))
      case d: LocalDate =>
        ("N1", (null, "<v>" + dateSerial(d).toString + "</v>"))
      case d: LocalDateTime =>
        dateTimeBody(d)
      case d: java.sql.Timestamp =>
        dateTimeBody(d.toLocalDateTime)
      case d: java.sql.Date =>
        ("N1", (null, "<v>" + dateSerial(d.toLocalDate).toString + "</v>"))
      // Time extends Date, and Time.toInstant throws.
      case time: java.sql.Time =>
        timeBody(time.toLocalTime)
      case d: java.time.Instant =>
        dateTimeBody(LocalDateTime.ofInstant(d, ZoneOffset.UTC))
      case d: java.util.Date =>
        dateTimeBody(LocalDateTime.ofInstant(d.toInstant, ZoneOffset.UTC))
      case s: Seq[_] =>
        inlineString(s.mkString("; "), formula)
      case x =>
        inlineString(x.toString, formula)
    }
  }

  private def dateTimeBody(d: LocalDateTime): (String, (String, String)) = {
    val midnight = d.toLocalTime.toNanoOfDay == 0
    val style = if (midnight) "N1" else "N2"
    (style, (null, "<v>" + dateTimeSerial(d) + "</v>"))
  }

  /** Time of day as a fraction of a day. `12:00:00` is `0.5`. */
  private def timeBody(t: java.time.LocalTime): (String, (String, String)) = {
    val nanos = t.toNanoOfDay
    val serial =
      if (nanos == 0) "0"
      else new JBigDecimal(nanos).divide(NanosPerDay, 12, RoundingMode.HALF_UP)
        .stripTrailingZeros.toPlainString
    ("N3", (null, "<v>" + serial + "</v>"))
  }

  private def inlineString(s: String, formula: Boolean): (String, (String, String)) = {
    val text = xmlText(s)
    if (text.isEmpty)
      (null, (null, null))
    else if (formula)
      (null, ("str", "<v>" + text + "</v>"))
    else {
      val preserve = needsPreserve(s)
      val t =
        if (preserve) "<is><t xml:space=\"preserve\">" + text + "</t></is>"
        else "<is><t>" + text + "</t></is>"
      (null, ("inlineStr", t))
    }
  }

  private def dateSerial(date: LocalDate): Long = {
    var days = ChronoUnit.DAYS.between(Epoch, date)
    if (date.isBefore(ExcelLeapDay)) days -= 1
    days
  }

  private def dateTimeSerial(d: LocalDateTime): String = {
    val days = dateSerial(d.toLocalDate)
    val nanos = d.toLocalTime.toNanoOfDay
    if (nanos == 0) days.toString
    else {
      val frac = new JBigDecimal(nanos).divide(NanosPerDay, 12, RoundingMode.HALF_UP)
      new JBigDecimal(days).add(frac).stripTrailingZeros.toPlainString
    }
  }

  private def columnName(col0: Int): String = {
    var n = col0 + 1
    val chars = new Array[Char](4)
    var i = chars.length
    while (n > 0) {
      n -= 1
      i -= 1
      chars(i) = ('A' + (n % 26)).toChar
      n /= 26
    }
    new String(chars, i, chars.length - i)
  }

  /** Drop XML 1.0-illegal controls, then escape. Excel rejects the package otherwise. */
  private def xmlText(s: String): String = {
    if (s == null) return ""
    val b = new java.lang.StringBuilder(s.length)
    var i = 0
    while (i < s.length) {
      val c = s.charAt(i)
      if (c == '\t' || c == '\n' || c == '\r' || c >= ' ')
        b.append(c)
      i += 1
    }
    Format.xmlEscape(b.toString)
  }

  private def needsPreserve(s: String): Boolean =
    s != null && s.length > 0 && (
      s.charAt(0) <= ' ' ||
      s.charAt(s.length - 1) <= ' ' ||
      s.indexOf('\n') >= 0 ||
      s.indexOf('\r') >= 0 ||
      s.indexOf('\t') >= 0)

  private def sheetName(name: String): String = {
    val raw = if (name == null || name.isEmpty) "Sheet" else name
    val b = new java.lang.StringBuilder(math.min(raw.length, 31))
    var i = 0
    while (i < raw.length && b.length < 31) {
      val c = raw.charAt(i)
      b.append(
        if (c == '\\' || c == '/' || c == '?' || c == '*' || c == '[' || c == ']' || c == ':') '_'
        else c)
      i += 1
    }
    Format.xmlEscape(b.toString)
  }

  private def putEntry(name: String): Unit = {
    out.flush()
    zip.putNextEntry(new ZipEntry(name))
  }

  private def closeEntry(): Unit = {
    out.flush()
    zip.closeEntry()
  }

  private def writeStyles(): Unit = {
    putEntry("xl/styles.xml")
    out write
      s"""|<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
          |<styleSheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">
          |<numFmts count="${formatIds.size}">
          |""".stripMargin
    formatIds.foreach { case (code, id) =>
      out write "<numFmt numFmtId=\""
      out write id.toString
      out write "\" formatCode=\""
      out write Format.xmlEscape(code)
      out write "\"/>"
    }
    out write
      s"""|</numFmts>
          |<fonts count="2">
          |<font><sz val="11"/><name val="Calibri"/><family val="2"/></font>
          |<font><b/><sz val="11"/><name val="Calibri"/><family val="2"/></font>
          |</fonts>
          |<fills count="2">
          |<fill><patternFill patternType="none"/></fill>
          |<fill><patternFill patternType="gray125"/></fill>
          |</fills>
          |<borders count="1">
          |<border><left/><right/><top/><bottom/><diagonal/></border>
          |</borders>
          |<cellStyleXfs count="1">
          |<xf numFmtId="0" fontId="0" fillId="0" borderId="0"/>
          |</cellStyleXfs>
          |<cellXfs count="${xfs.size}">
          |""".stripMargin
    xfs.foreach { xf =>
      out write "<xf numFmtId=\""
      out write xf.numFmtId.toString
      out write "\" fontId=\""
      out write xf.fontId.toString
      out write "\" fillId=\"0\" borderId=\"0\" xfId=\"0\""
      if (xf.numFmtId != 0) out write " applyNumberFormat=\"1\""
      if (xf.fontId != 0) out write " applyFont=\"1\""
      out write "/>"
    }
    out write "</cellXfs>\n</styleSheet>\n"
    closeEntry()
  }

  private def writeWorkbook(): Unit = {
    putEntry("xl/workbook.xml")
    out write
      """|<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
         |<workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships">
         |<sheets>
         |""".stripMargin
    sheetNames.zipWithIndex.foreach { case (name, i) =>
      val id = i + 1
      out write "<sheet name=\""
      out write sheetName(name)
      out write "\" sheetId=\""
      out write id.toString
      out write "\" r:id=\"rId"
      out write id.toString
      out write "\"/>"
    }
    out write "</sheets>\n</workbook>\n"
    closeEntry()
  }

  private def writeWorkbookRels(): Unit = {
    putEntry("xl/_rels/workbook.xml.rels")
    out write
      """|<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
         |<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">
         |""".stripMargin
    sheetNames.zipWithIndex.foreach { case (_, i) =>
      val id = i + 1
      out write "<Relationship Id=\"rId"
      out write id.toString
      out write "\" Type=\"http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet\" Target=\"worksheets/sheet"
      out write id.toString
      out write ".xml\"/>"
    }
    val stylesId = sheetNames.size + 1
    out write "<Relationship Id=\"rId"
    out write stylesId.toString
    out write "\" Type=\"http://schemas.openxmlformats.org/officeDocument/2006/relationships/styles\" Target=\"styles.xml\"/>"
    out write "\n</Relationships>\n"
    closeEntry()
  }

  private def writeRootRels(): Unit = {
    putEntry("_rels/.rels")
    out write
      """|<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
         |<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">
         |<Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" Target="xl/workbook.xml"/>
         |</Relationships>
         |""".stripMargin
    closeEntry()
  }

  private def writeContentTypes(): Unit = {
    putEntry("[Content_Types].xml")
    out write
      """|<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
         |<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">
         |<Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/>
         |<Default Extension="xml" ContentType="application/xml"/>
         |<Override PartName="/xl/workbook.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/>
         |<Override PartName="/xl/styles.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.styles+xml"/>
         |""".stripMargin
    sheetNames.zipWithIndex.foreach { case (_, i) =>
      val id = i + 1
      out write "<Override PartName=\"/xl/worksheets/sheet"
      out write id.toString
      out write ".xml\" ContentType=\"application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml\"/>"
    }
    out write "\n</Types>\n"
    closeEntry()
  }
}

object XlsxStreamer {
  /** ZIP charset that leaves the language-encoding flag unset. Entry names are ASCII. */
  val zipCharset: Charset = Charset.forName("IBM437")

  def zipStream(out: OutputStream): ZipOutputStream =
    new ZipOutputStream(out, zipCharset)
}
