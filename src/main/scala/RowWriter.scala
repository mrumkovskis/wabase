package org.wabase

import org.apache.pekko.stream.{Attributes, Materializer, Outlet, SourceShape}
import org.apache.pekko.stream.scaladsl.Source
import org.apache.pekko.stream.stage.{GraphStage, GraphStageLogic, OutHandler}
import org.apache.pekko.util.{ByteString, ByteStringBuilder}
import org.wabase.Format.{xlsxDateTime, xsdDate}
import spray.json.JsonFormat

import java.io.{OutputStreamWriter, Writer}
import java.util.zip.ZipOutputStream
import scala.collection.immutable.Seq
import scala.concurrent.{ExecutionContext, Future}

trait RowWriter {
  def header(): Unit
  def hasNext: Boolean
  def row(): Unit
  def footer(): Unit
  def close(): Unit
}

trait RowWriters { this: QuereaseProvider =>

  class JsonRowWriter[T: JsonFormat](val result: Iterator[T], writer: Writer) extends RowWriter {
    import spray.json._
    override def header() = writer write "["

    var first = true
    override def row(): Unit = {
      if(first) first = false else writer write ",\n"
      writer write result.next().toJson.compactPrint
    }

    override def footer() = writer write "]\n"

    def hasNext = result.hasNext
    def close() = result match {
      case cr: AutoCloseable => cr.close()
      case _ =>
    }
  }

  trait AbstractRowWriter extends RowWriter {
    type Row
    type Result <: Iterator[Row] with AutoCloseable

    def labels: Seq[String]
    def row(r: Row): Unit
    def result: Result
    protected def values(r: Row): Iterable[_]
    override def hasNext = result.hasNext
    override def row() = row(result.next())
    override def close() = result.close()
  }

  abstract class OdsRowWriter(zos: ZipOutputStream) extends AbstractRowWriter {

    import org.wabase.spreadsheet.ods._

    val streamer = new OdsStreamer(zos)

    override def header() = {
      streamer.startWorkbook
      streamer.startWorksheet
      streamer.startTable("dati")
      streamer.startRow
      labels foreach { h => streamer.cell(h) }
      streamer.endRow
    }
    override def row(r: Row) = {
      streamer.startRow
      values(r) foreach { (v: Any) => streamer.cell(v) }
      streamer.endRow
    }
    override def footer() = {
      streamer.endTable
      streamer.endWorksheet
      streamer.endWorkbook
    }
  }

  abstract class CsvRowWriter(writer: Writer) extends AbstractRowWriter {
    /** Escape a CSV field per RFC 4180: quote when the value contains comma, double quote, CR or LF;
      * escape embedded double quotes by doubling them. */
    def escapeValue(s: String): String = {
      if (s == null) return null
      var i = 0
      val n = s.length
      while (i < n) {
        val c = s.charAt(i)
        if (c == ',' || c == '"' || c == '\r' || c == '\n')
          return "\"" + s.replace("\"", "\"\"") + "\""
        i += 1
      }
      s
    }

    override def header() = {
      writer.write(labels.map(escapeValue).mkString("",",","\n"))
      writer.flush
    }
    override def row(r: Row) = {
      writer.write(values(r).map(csvValue).mkString("",",","\n"))
      writer.flush
    }
    override def footer() = {}

    def csvValue(v: Any): String = Option(v).map{
      case m: Map[String @unchecked, Any @unchecked] => ""
      case i: Iterable[Any] => ""
    //case l: Traversable[Any] @annotation.nowarn => "": @annotation.nowarn
      case n: java.lang.Number => String.valueOf(n)
      case t: Timestamp => xlsxDateTime(t)
      case t: java.sql.Time => t.toString
      case d: jDate => xsdDate(d)
      case x => x.toString
    }.map(escapeValue).getOrElse("")
  }

  // Use XlsxStreamer.zipStream so the ZIP UTF-8 flag stays off (Excel 2007).
  abstract class XlsxRowWriter(zos: ZipOutputStream) extends AbstractRowWriter {

    import org.wabase.spreadsheet.xlsx._

    val headerStyle = XlsxStyle("header", bold = true)
    val streamer = new XlsxStreamer(zos, List(headerStyle))

    override def header() = {
      streamer.startWorkbook
      streamer.startWorksheet
      streamer.startTable("dati")
      streamer.startRow
      labels foreach { h => streamer.cell(h, headerStyle.name) }
      streamer.endRow
    }
    override def row(r: Row) = {
      streamer.startRow
      values(r) foreach { (v: Any) => streamer.cell(v) }
      streamer.endRow
    }
    override def footer() = {
      streamer.endTable
      streamer.endWorksheet
      streamer.endWorkbook
    }
  }

  abstract class XlsXmlRowWriter(writer: Writer) extends AbstractRowWriter {

    import org.wabase.spreadsheet.xlsxml._

    val headerStyle = Style("header", null, Font.BOLD)
    val timeStyle   = Style("st", NumberFormat.TIME_HMS, null)
    val streamer = new XlsXmlStreamer(writer)

    private def cellStyle(value: Any): Style =
      value match {
        case _: java.sql.Time => timeStyle
        case _ => null
      }

    override def header() = {
      streamer.startWorkbook(Seq(headerStyle, timeStyle))
      streamer.startWorksheet("dati")
      streamer.startTable
      streamer.startRow
      labels foreach { h => streamer.cell(h, headerStyle) }
      streamer.endRow
    }
    override def row(r: Row) = {
      streamer.startRow
      values(r) foreach { (v: Any) => streamer.cell(v, cellStyle(v)) }
      streamer.endRow
    }
    override def footer() = {
      streamer.endTable
      streamer.endWorksheet
      streamer.endWorkbook
    }
  }
}

object RowSource {
  private class RowWriteSource (createRowWriter: Writer => RowWriter) extends GraphStage[SourceShape[ByteString]] {
    val out = Outlet[ByteString]("RowWriteSource")
    override val shape = SourceShape(out)
    override def createLogic(attrs: Attributes) = new GraphStageLogic(shape) {
      var buf: ByteStringBuilder = _
      var writer: OutputStreamWriter = _
      var src: RowWriter = _
      override def preStart() = {
        buf = new ByteStringBuilder
        writer = new OutputStreamWriter(buf.asOutputStream, "UTF-8")
        src = createRowWriter(writer)
        src.header()
        writer.flush()
      }
      override def postStop() = src.close()
      setHandler(out, new OutHandler {
        override def onPull() = {
          while (buf.isEmpty && src.hasNext) {
            src.row()
            writer.flush()
          }
          if (!src.hasNext) {
            src.footer()
            writer.flush()
          }
          val chunk = buf.result()
          buf.clear()
          push(out, chunk)
          if (!src.hasNext) completeStage()
        }
      })
    }
  }

  private class RowWriteZipSource(createRowWriter: ZipOutputStream => RowWriter) extends GraphStage[SourceShape[ByteString]] {
    val out = Outlet[ByteString]("RowWriteSource")
    override val shape = SourceShape(out)
    override def createLogic(attrs: Attributes) = new GraphStageLogic(shape) {
      var buf: ByteStringBuilder = _
      var zos: ZipOutputStream = _
      var src: RowWriter = _
      override def preStart() = {
        buf = new ByteStringBuilder
        zos = new ZipOutputStream(buf.asOutputStream)
        src = createRowWriter(zos)
        src.header()
        zos.flush()
      }
      override def postStop() = src.close()
      setHandler(out, new OutHandler {
        override def onPull() = {
          while (buf.isEmpty && src.hasNext) {
            src.row()
            zos.flush()
          }
          if (!src.hasNext) {
            src.footer()
            zos.close()
          }
          val chunk = buf.result()
          buf.clear()
          push(out, chunk)
          if (!src.hasNext) completeStage()
        }
      })
    }
  }
  import scala.language.implicitConversions
  /** Creates {{{RowWriteSource}}} and sets async boundary around. */
  implicit def createRowWriteSource(createRowWriter: Writer => RowWriter): Source[ByteString, _] =
    Source.fromGraph(new RowWriteSource(createRowWriter)).async

  /** Creates {{{RowWriteZipSource}}} and sets async boundary around. */
  implicit def createRowWriteZipSource(createRowWriter: ZipOutputStream => RowWriter): Source[ByteString, _] =
    Source.fromGraph(new RowWriteZipSource(createRowWriter)).async

  /** Runs {{{src}}} via {{{FileBufferedFlow}}} of {{{bufferSize}}} with {{{maxFileSize}}} to {{{CheckCompletedSink}}} */
  def value(bufferSize: Int,
            maxFileSize: Long,
            src: Source[ByteString, _])(implicit ec: ExecutionContext,
                                        mat: Materializer): Future[SerializedResult] = {
    src
      .via(FileBufferedFlow.create(bufferSize, maxFileSize))
      .runWith(new ResultCompletionSink())
      .map(_.head)
  }
}
