package org.wabase

import org.apache.pekko.util.ByteString
import org.wabase.Format.{xlsxDateTime, xsdDate}
import io.bullet.borer
import io.bullet.borer.{Cbor, Decoder, Encoder, Json, Tag, Target, Writer, DataItem => DI}
import io.bullet.borer.compat.pekko.ByteStringByteAccess
import io.bullet.borer.compat.pekko.ByteStringProvider

import java.io
import java.io.{OutputStream, OutputStreamWriter}
import java.math.{BigDecimal => JBigDecimal, BigInteger => JBigInteger}
import java.time.{Instant, LocalDate, LocalDateTime, LocalTime, OffsetDateTime, OffsetTime, ZonedDateTime}
import java.time.temporal.Temporal
import java.util.zip.ZipOutputStream
import org.mojoz.querease.FieldFilter
import org.mojoz.metadata.{Type, ViewDef}
import org.wabase.ResultEncoder.{ByteChunks, ChunkType, TextChunks}

import scala.collection.immutable.{ListMap, Seq}
import AppMetadata.AugmentedAppFieldDef
import org.apache.pekko.http.scaladsl.model.Uri.Query
import org.apache.pekko.http.scaladsl.model.{ContentType, ContentTypes, HttpCharsets, MediaTypes}
import org.wabase.ResultRenderers.EncoderFactoryCreator

import scala.annotation.tailrec
import scala.collection.mutable.ListBuffer

object ResultEncoder {
  type EncoderFactory = OutputStream => ResultEncoder
  trait ChunkType
  object TextChunks extends ChunkType
  object ByteChunks extends ChunkType

  /** Implement this type to create extendable json encoder from scala value.
    * See [[JsonEncoder.extendableJsValueEncoderPF]]
    */
  type JsValueEncoderPF = Writer => PartialFunction[Any, Writer]
  /**
    * Creates {{{io.bullet.borer.Encoder[Any]}}} encoder from [[JsValueEncoderPF]]
    * Designed to encode scala structure representing json value.
    * Primitive types: {{{String, Number, Boolean, null}}}
    * Complex types: {{{Iterable[_], Map[String, _]}}}
    * */
  implicit def jsValEncoder(implicit jsEncoderPF: JsValueEncoderPF): Encoder[Any] = jsEncoderPF(_)(_)

  def encodeToJsonBytes[T: Encoder](value: T): Array[Byte] = Json.encode(value).toByteArray

  def encodeToJsonByteString[T: Encoder](value: T): ByteString = ByteString.fromArrayUnsafe(encodeToJsonBytes(value))

  def encodeToJsonString[T: Encoder](value: T): String = new String(encodeToJsonBytes(value), "UTF-8")

  def encodeAnyToJsonBytes(value: Any): Array[Byte] = {
    import JsonEncoder._
    encodeToJsonBytes(value)
  }

  def encodeAnyToJsonByteString(value: Any): ByteString = {
    import JsonEncoder._
    ByteString.fromArrayUnsafe(encodeToJsonBytes(value))
  }

  def encodeAnyToJsonString(value: Any): String = {
    import JsonEncoder._
    encodeToJsonString(value)
  }

  object JsonEncoder {
    import scala.jdk.CollectionConverters._

    private val customEncoder: JsValueEncoderPF = {
      if (!config.hasPath("app.json-encoder-customization") || config.getIsNull("app.json-encoder-customization"))
        _ => PartialFunction.empty
      else {
        import scala.concurrent.ExecutionContext.Implicits.global
        invokeFunction(config.getString("app.json-encoder-customization"), Nil).asInstanceOf[JsValueEncoderPF]
      }
    }

    /**
      * Default scala value json encoder as a partial function.
      * */
    implicit lazy val jsValueEncoderPF: JsValueEncoderPF =
      extendableJsValueEncoderPF(jsValueEncoderPF)(customEncoder)
    /**
      * Creates json value encoder as partial function, see [[jsValueEncoderPF]].
      * Default implemention encodes scala values - {{{String, Number, Boolean, null, Map[String, Any], Iterable[Any]}}}.
      * @param encoder        value returned by this method, used for recursive calls for nested structures.
      * @param customEncoder  custom value encoder. Can be used to encode non standard values like
      *                       `java.sql.Date` etc.
      * */
    def extendableJsValueEncoderPF(encoder: => JsValueEncoderPF)(customEncoder: JsValueEncoderPF): JsValueEncoderPF = {
      lazy val borerEncoder = jsValEncoder(encoder)
      w => {
        val structuresEncoder: JsValueEncoderPF = w => {
            case v: Map[Any@unchecked, Any@unchecked] => w.writeMap(v)(borerEncoder, borerEncoder)
            case v: scala.collection.mutable.Map[_, _] => borerEncoder.write(w, v.toMap)
            case v: java.util.Map[_, _] => borerEncoder.write(w, v.asScala)
            case v: Iterable[Any@unchecked] => w.writeIterator(v.iterator)(borerEncoder)
            case v: Iterator[Any@unchecked] => w.writeIterator(v)(borerEncoder)
            case v: java.lang.Iterable[Any@unchecked] => w.writeIterator(v.iterator.asScala)(borerEncoder)
            case v: java.util.Iterator[Any@unchecked] => w.writeIterator(v.asScala)(borerEncoder)
            case v: Array[_] => borerEncoder.write(w, v.iterator)
          }
        customEncoder(w) orElse new BorerValueEncoder(w).knownValueEncoder orElse
          structuresEncoder(w) orElse ResultSerializer.anyToStringValueEncoder(w)
      }
    }
  }
}

import ResultEncoder._
trait ResultEncoder {
  def writeStartOfInput():      Unit
  def writeArrayStart():        Unit
  def writeMapStart():          Unit
  def writeValue(value: Any):   Boolean
  def startChunks(
        chunkType: ChunkType):  Unit
  def writeChunk(chunk: Any):   Unit
  def writeBreak():             Unit
  def writeEndOfInput():        Unit
}

abstract class ResultRenderer(
  isCollection: Boolean,
  resultFilter: ResultRenderer.ResultFilter,
  hasHeaders: Boolean,
) extends ResultEncoder {
  import ResultRenderer.Context
  protected var contextStack: List[Context] = Nil
  protected var chunkType: ChunkType = null
  protected var buffer: ByteString = null
  protected var level = 0
  protected var unwrapJson = false
  protected def renderHeader(): Unit      = {}
  protected def renderHeaderData(): Unit  = {}
  protected def renderArrayStart(): Unit  = {}
  protected def renderMapStart(): Unit    = {}
  protected def renderKey(key: Any): Unit = renderValue(key)
  protected def renderValue(value: Any): Unit
  protected def renderBreak(): Unit       = {}
  protected def renderFooter(): Unit      = {}
  protected def renderRawValue(value: Any): Unit = value match {
    case bytes: Array[Byte] =>
      renderValue(java.util.Base64.getEncoder.encodeToString(bytes))
    case _ => renderValue(value)
  }
  protected def shouldRender(name: String): Boolean = {
    val context = contextStack.head
    context.resultFilter == null || context.resultFilter.shouldInclude(name)
  }
  protected def childFilter(resFilter: ResultRenderer.ResultFilter, fieldName: String) =
    if (resFilter != null)
      resFilter.childFilter(fieldName)
    else null
  protected def impliedNames(resFilter: ResultRenderer.ResultFilter): List[String] = {
    if  (hasHeaders || resFilter == null) Nil
    else resFilter.unfilteredNames
  }
  protected def nextName(context: Context) = {
    if (context.names.nonEmpty) {
      val name = context.names.head
      context.names = context.names.tail
      name
    } else null
  }
  override def writeStartOfInput(): Unit = {
    val allNames = impliedNames(resultFilter)
    contextStack = new Context(isForRows = true, resultFilter, allNames, isCollection = isCollection) :: contextStack
    renderHeader()
    if (!hasHeaders) {
      renderHeaderData()
    }
  }
  override def writeArrayStart(): Unit = {
    level += 1
    val context = contextStack.head
    if (context.isForRows) {
      val isHeaderRow = context.index == 0 && hasHeaders
      val shouldRender_ = context.shouldRender && !isHeaderRow
      contextStack = new Context(
        isForRows = false, context.resultFilter, context.names, shouldRender = shouldRender_) :: contextStack
      if (isHeaderRow) {
        contextStack.head.readingNames = true
      } else {
        contextStack.head.namesToHide = context.namesToHide
        if (shouldRender_) {
          renderMapStart()
          context.hadContent = true
        }
      }
    } else {
      val name = nextName(context)
      val resFilter = context.resultFilter
      val isCollection = resFilter == null || resFilter.isCollection(name)
      val shouldRender_ = context.shouldRender && !context.namesToHide.contains(name)
      val childFilter =
        if (shouldRender_ && resFilter != null && Option(resFilter.type_(name)).exists(_.isComplexType))
          resFilter.childFilter(name)
        else null
      val allNames = impliedNames(childFilter)
      if (shouldRender_) {
        renderKey(name)
        if (isCollection)
          renderArrayStart()
      }
      contextStack = new Context(isForRows = true, childFilter, allNames, isCollection, shouldRender_) :: contextStack
    }
  }
  override def writeMapStart(): Unit = {
    throw new NotImplementedError("writeMapStart() in ResultRenderer is not implemented yet") // TODO
  }
  protected def shouldRenderAsJson(name: String, context: Context) =
    unwrapJson && context.resultFilter != null && (context.resultFilter.type_(name) match {
      case null => false
      case t => t.isComplexType || t.name == "json"
    })

  /** Tresql reads the JDBC class. A temporal view field is converted to its mojoz scala class
    * so [[Format.convertToType]] applies `data.timezone`. Strings and non-temporal values stay as read.
    */
  protected def temporalViewValue(name: String, value: Any, context: Context): Any = {
    if (value == null || name == null || context.resultFilter == null || !ResultRenderer.isTemporalValue(value))
      value
    else {
      val tpe = context.resultFilter.type_(name)
      if (tpe == null || tpe.isComplexType) value
      else ResultRenderer.typeNameToTemporalClass.get(tpe.name) match {
        case Some(cls) if !cls.isInstance(value) => Format.convertToType(value, cls)
        case _ => value
      }
    }
  }
  override def writeValue(value: Any): Boolean = {
    val context = contextStack.head
    if (context.readingNames) {
      context.names = ("" + value) :: context.names
    } else if (!context.isForRows) {
      val name = nextName(context)
      val shouldRender_ = context.shouldRender && !context.namesToHide.contains(name)
      if (shouldRender_) {
        renderKey(name)
        value match {
          case null => renderRawValue(null)
          case jsonString: String if shouldRenderAsJson(name, context) =>
            new ResultRenderer.JsonForwarder(this).forwardJson(ByteString(jsonString))
          case _ => renderRawValue(temporalViewValue(name, value, context))
        }
      }
    } else  {
      renderRawValue(value)
    }
    context.index += 1
    true
  }
  override def startChunks(chunkType: ChunkType): Unit = {
    this.chunkType = chunkType
    buffer = ByteString.empty
  }
  override def writeChunk(chunk: Any): Unit = {
    chunk match {
      case bytes: ByteString =>
        buffer = ByteStringByteAccess.concat(buffer, bytes)
      case x => sys.error("Unsupported chunk class: " + x.getClass.getName)
    }
  }
  override def writeBreak(): Unit = {
    if (chunkType != null) {
      chunkType match {
        case TextChunks => writeValue(buffer.utf8String)
        case ByteChunks => writeValue(buffer.toArrayUnsafe())
        case _ => sys.error("Unsupported ChunkType: " + chunkType)
      }
      chunkType = null
      buffer = null
    } else {
      val context = contextStack.head
      contextStack = contextStack.tail
      if (context.readingNames) {
        val parent = contextStack.head
        parent.names = context.names.reverse
        if (parent.shouldRender) {
          parent.namesToHide = parent.names.filterNot(shouldRender).toSet
          renderHeaderData()
        }
      } else {
        if (context.shouldRender)
          if (context.isCollection)
            renderBreak()
          else if (!context.hadContent)
            renderValue(null)
      }
      level -= 1
    }
    contextStack.head.index += 1
  }
  override def writeEndOfInput(): Unit = {
    if (hasHeaders && contextStack.head.index == 0) // when no rows - handle missing headers
      renderHeaderData()
    renderFooter()
    contextStack = contextStack.tail
  }
}

object ResultRenderer {
  private val temporalScalaClasses: Set[Class[_]] = Set(
    classOf[java.sql.Date], classOf[java.sql.Time], classOf[java.sql.Timestamp],
    classOf[Instant], classOf[LocalDate], classOf[LocalDateTime], classOf[LocalTime],
    classOf[OffsetDateTime], classOf[OffsetTime], classOf[ZonedDateTime],
  )
  private def isTemporalValue(value: Any): Boolean = value match {
    case _: java.util.Date => true
    case _: Temporal => true
    case _ => false
  }
  private lazy val typeNameToTemporalClass: Map[String, Class[_]] = {
    import org.mojoz.metadata.TypeMetadata
    import org.mojoz.querease.ValueConverter.supportedClassNameToClass
    TypeMetadata.customizedTypeDefs.flatMap { td =>
      td.targetNames.get("scala").flatMap { scalaName =>
        supportedClassNameToClass.get(scalaName).filter(temporalScalaClasses.contains).map(td.name -> _)
      }
    }.toMap
  }
  class Context(
    val isForRows:    Boolean,
    val resultFilter: ResultRenderer.ResultFilter,
    val allNames:     List[String]  = Nil,
    val isCollection: Boolean       = true,
    val shouldRender: Boolean       = true,
  ) {
    var index:        Int           = 0
    var hadContent:   Boolean       = false
    var readingNames: Boolean       = false
    var names:        List[String]  = allNames
    var namesToHide:  Set[String]   = Set.empty
  }

  trait ResultFilter extends FieldFilter {
    override def shouldInclude(field: String): Boolean
    override def childFilter  (field: String): ResultFilter
    def name: String
    def isCollection(field: String): Boolean
    def type_       (field: String): Type
    def unfilteredNames: List[String]
    def includedNames:   List[String]
  }

  class ViewFieldFilter(viewName: String, nameToViewDef: Map[String, ViewDef]) extends ResultFilter {
    protected val viewDef =
      nameToViewDef.getOrElse(viewName, sys.error(s"View $viewName not found - can not render result"))
    override def name = viewName
    override def shouldInclude(field: String)= viewDef.fieldOpt(field).exists(!_.api.excluded)
    override def isCollection(field: String) = viewDef.fieldOpt(field).exists(_.isCollection)
    override def type_       (field: String) = viewDef.fieldOpt(field).map(_.type_).orNull
    override def childFilter (field: String) = viewDef.fieldOpt(field)
      // TODO prepare, maybe cache
      .map(_.type_.name)
      .map(new ViewFieldFilter(_, nameToViewDef))
      .orNull
    override def unfilteredNames = viewDef.fields.map(_.fieldName).toList
    override def includedNames   = viewDef.fields.map(_.fieldName).filter(shouldInclude).toList
  }

  object NoAccess extends ResultFilter {
    override def name: String = null
    override def shouldInclude(field: String): Boolean = false
    override def isCollection(field: String):  Boolean = false
    override def type_(field: String): Type = null
    override def childFilter(field: String):   ResultFilter = this
    override def unfilteredNames: List[String] = Nil
    override def includedNames:   List[String] = Nil
  }

  object NoFilter extends ResultFilter {
    override def name: String = null
    override def shouldInclude(field: String): Boolean = true
    override def isCollection(field: String): Boolean = true
    override def type_(field: String): Type = null
    override def childFilter(field: String): ResultFilter = this
    override def unfilteredNames: List[String] = Nil
    override def includedNames:   List[String] = Nil
  }

  class IntersectionFilter(filter1: ResultFilter, filter2: ResultFilter) extends ResultFilter {
    override def name = s"(${filter1.name}, ${filter2.name})"
    override def shouldInclude(field: String) = filter1.shouldInclude(field) && filter2.shouldInclude(field)
    override def isCollection(field: String) = filter2.isCollection(field)
    override def type_       (field: String) = filter2.type_(field)
    override def childFilter (field: String) =
      new IntersectionFilter(filter1.childFilter(field), filter2.childFilter(field))
    override def unfilteredNames = filter1.unfilteredNames
    override def includedNames   = filter1.includedNames.filter(filter2.shouldInclude)
  }

  class JsonForwarder(renderer: ResultRenderer) {
    lazy val cborDecodingConfig: Cbor.DecodingConfig = BorerDecodeConfig.defaultCbor
    lazy val jsonDecodingConfig: Json.DecodingConfig = BorerDecodeConfig.defaultJson

    val anyValueForwarder: Decoder[Any] = Decoder { r =>
      import renderer.{renderRawValue => wv, renderArrayStart => wa, renderBreak => wb}
      import BorerDatetimeDecoders._
      r.dataItem() match {
        case DI.Null          => wv(r.readNull())
        case DI.Undefined     => wv{r.readUndefined(); null}
        case DI.Boolean       => wv(r[Boolean])
        case DI.Int           => wv(r[Int])
        case DI.Long          => wv(r[Long])
        case DI.OverLong      => wv(r[JBigInteger])
        case DI.Float16       => wv(r[Float])
        case DI.Float         => wv(r[Float])
        case DI.Double        => wv(r[Double])
        case DI.NumberString  => wv(r[JBigDecimal])
        case DI.String        => wv(r[String])
        case DI.Chars         => wv(r[String])
        case DI.Text          => wv(r[String])
        case DI.TextStart     => wv(r[String])
        case DI.Bytes         => wv(r[Array[Byte]])
        case DI.BytesStart    => wv(r[Array[Byte]])
        case DI.ArrayHeader   => implicit val d = anyValueForwarder; wa(); r[Array[Any]]; wb()
        case DI.ArrayStart    => implicit val d = anyValueForwarder; wa(); r[Array[Any]]; wb()
        case DI.MapHeader     => implicit val d = mapForwarder;      r[Any];
        case DI.MapStart      => implicit val d = mapForwarder;      r[Any];
        case DI.Tag           =>
          if      (r.hasTag(Tag.PositiveBigNum))   wv(r[JBigInteger])
          else if (r.hasTag(Tag.NegativeBigNum))   wv(r[JBigInteger])
          else if (r.hasTag(Tag.DecimalFraction))  wv(r[JBigDecimal])
          else if (r.hasTag(Tag.DateTimeString)) {
            r.readTag()
            wv(BorerDatetimeDecoders.readDateTimeString(r.readString()))
          }
          else if (r.hasTag(BorerDatetimeEncoders.TimeStringTag)) {
            r.readTag()
            wv(BorerDatetimeDecoders.readTimeString(r.readString()))
          }
          else if (r.hasTag(BorerDatetimeEncoders.DateTag)) wv(r[LocalDate])
          else if (r.hasTag(BorerDatetimeEncoders.ExtendedTimeTag)) {
            r.readTag()
            wv(BorerDatetimeDecoders.readExtendedAny(r))
          }
          else if (r.hasTag(Tag.EpochDateTime)) {
            r.readTag()
            wv(BorerDatetimeDecoders.readEpochInstant(r))
          }
          else if (r.hasTag(BorerDatetimeEncoders.TimeTag)) wv(r[LocalTime])
          else wv(r[String])
        case DI.SimpleValue   => wv(r[Int])
      }
      null
    }

    val mapForwarder: Decoder[Any] = Decoder { r =>
      import renderer.{renderKey, renderMapStart, renderBreak}
      def forwardKeyValue(): Unit = {
        renderKey(r.readString())
        r[Any](anyValueForwarder)
      }
      if (r.hasMapHeader) {
        @tailrec def rec(remaining: Int): Any = {
          if (remaining > 0) { forwardKeyValue(); rec(remaining - 1) } else null
        }
        val size = r.readMapHeader()
        renderMapStart()
        if (size <= Int.MaxValue) rec(size.toInt)
        else r.overflow(s"Cannot deserialize Map with size $size (> Int.MaxValue)")
        renderBreak()
      } else if (r.hasMapStart) {
        @tailrec def rec(): Unit =
          if (r.tryReadBreak()) ()
          else { forwardKeyValue(); rec() }
        r.readMapStart()
        renderMapStart()
        rec()
        renderBreak()
      } else r.unexpectedDataItem(expected = "Map")
    }

    protected def reader(data: ByteString, decodeFrom: Target) = decodeFrom match {
      case _: Cbor.type => Cbor.reader(data, cborDecodingConfig)
      case _: Json.type => Json.reader(data, jsonDecodingConfig)
    }

    def forwardJson(
      data:       ByteString,
      decodeFrom: Target = Json,
    ): Unit = {
      implicit val decoder = anyValueForwarder
      reader(data, decodeFrom)[Any]
    }
  }
}

class CborOrJsonResultRenderer(
  w: borer.Writer,
  isCollection: Boolean,
  resultFilter: ResultRenderer.ResultFilter,
  hasHeaders: Boolean = true,
) extends ResultRenderer(isCollection, resultFilter, hasHeaders) {
  val valueEncoder = new BorerValueEncoder(w)
  unwrapJson = !w.writingCbor // TODO unwrap json for cbor, too
  override protected def renderHeader()             = if (isCollection && level <= 1) renderArrayStart()
  override protected def renderFooter()             = if (isCollection) renderBreak()
  override protected def renderArrayStart()         = w.writeArrayStart()
  override protected def renderMapStart()           = w.writeMapStart()
  override protected def renderBreak()              = w.writeBreak()
  override protected def renderValue(value: Any)    = valueEncoder.writeValue(value)
  override protected def renderRawValue(value: Any) = value match {
    case bytes: Array[Byte] if w.writingCbor => w.writeBytes(bytes)
    case _ => super.renderRawValue(value)
  }
  override def startChunks(chunkType: ChunkType): Unit = {
    if (w.writingCbor) {
      chunkType match {
        case TextChunks => if (w.writingCbor && contextStack.head.shouldRender) w.writeTextStart()
        case ByteChunks => if (w.writingCbor && contextStack.head.shouldRender) w.writeBytesStart()
        case _ => sys.error("Unsupported ChunkType: " + chunkType)
      }
      this.chunkType = chunkType
    } else super.startChunks(chunkType)
  }
  override def writeChunk(chunk: Any): Unit = {
    if (w.writingCbor) {
      chunk match {
        case bytes: ByteString =>
          chunkType match {
            case TextChunks => if (contextStack.head.shouldRender) w.writeText(bytes)
            case ByteChunks => if (contextStack.head.shouldRender) w.writeBytes(bytes)
            case _ => sys.error("Unsupported ChunkType: " + chunkType)
          }
        case x => sys.error("Unsupported chunk class: " + x.getClass.getName)
      }
    } else super.writeChunk(chunk)
  }
  override def writeBreak(): Unit = {
    if (chunkType != null && w.writingCbor) {
      if (contextStack.head.shouldRender)
        w.writeBreak()
      chunkType = null
      contextStack.head.index += 1
    } else {
      super.writeBreak()
    }
  }
}

object CborResultRenderer {
  def apply(outputStream: OutputStream, isCollection: Boolean, resultFilter: ResultRenderer.ResultFilter) =
    new CborOrJsonResultRenderer(BorerNestedArraysEncoder.createWriter(outputStream, Cbor), isCollection, resultFilter)
}

object JsonResultRenderer {
  def apply(outputStream: OutputStream, isCollection: Boolean, resultFilter: ResultRenderer.ResultFilter) =
    new CborOrJsonResultRenderer(BorerNestedArraysEncoder.createWriter(outputStream, Json), isCollection, resultFilter)
}

class FlatTableResultRenderer(
  renderer: TableResultRenderer,
  resultFilter: ResultRenderer.ResultFilter,
  viewDef: ViewDef = null,
  labels: Seq[String] = null,
  hasHeaders: Boolean = true,
) extends ResultRenderer(false, resultFilter, hasHeaders) {
  import renderer._
  private lazy val nameToLabel: Map[String, String] =
    if (viewDef != null)
      viewDef.fields.map { f =>
        f.fieldName -> Option(f.label).getOrElse(f.fieldName)
      }.toMap
    else Map.empty
  protected def label(name: String): String = nameToLabel.getOrElse(name, name)
  override protected def renderHeaderData(): Unit =
    if (level <= 1) {
      val labels =
        if  (this.labels != null)
             this.labels
        else contextStack.head.names.filter(shouldRender).map(label)
      if (labels.nonEmpty) {
        renderRowStart()
        labels foreach { label =>
          renderHeaderCell(label)
        }
        renderRowEnd()
      }
    }
  override protected def shouldRender(name: String): Boolean = {
    val context = contextStack.head
    val rf = context.resultFilter
    rf == null || (rf.shouldInclude(name) && !rf.isCollection(name) && !Option(rf.type_(name)).exists(_.isComplexType))
  }
  override protected def renderHeader():  Unit = renderer.renderHeader()
  override protected def renderKey(key: Any): Unit = {}
  override protected def renderValue(value: Any): Unit = {
    if (level == 1) {
      renderCell(value)
    }
  }
  override protected def renderBreak():   Unit = if (level == 1) renderRowEnd()
  override protected def renderFooter():  Unit = renderer.renderFooter()
  override def writeArrayStart(): Unit = {
    super.writeArrayStart()
    if (level == 1 && contextStack.head.shouldRender) {
      renderRowStart()
    }
    if (level == 2 && resultFilter == null)
      renderCell("") // placeholder for nested when structure unknown
  }
}

class FormUrlEncoder(
  os: OutputStream,
  isCollection: Boolean,
  resultFilter: ResultRenderer.ResultFilter,
  hasHeaders: Boolean = true
) extends ResultRenderer(isCollection, resultFilter, hasHeaders) {
  private[this] val data: ListBuffer[(String, String)] = ListBuffer()
  private[this] var param: String = null

  override def renderKey(key: Any): Unit = param = String.valueOf(key)
  override def renderValue(value: Any): Unit = {
    data += (param -> String.valueOf(value))
    param = null
  }
  override def renderFooter(): Unit = {
    os.write(Query(data.toSeq: _*).toString.getBytes("UTF8"))
  }
}

trait TableResultRenderer {
  def renderHeader()                = {}
  def renderRowStart()              = {}
  def renderHeaderCell(value: Any)  = { renderCell(value) }
  def renderCell(value: Any): Unit
  def renderRowEnd(): Unit
  def renderFooter()                = {}
}

object CsvWithBom {
  private val byteOrderMarkArray: Array[Byte] = Array(0xEF.toByte, 0xBB.toByte, 0xBF.toByte)
  val byteOrderMark = ByteString(byteOrderMarkArray)

  final class BomPrefixOutputStream(delegate: OutputStream) extends OutputStream {
    private var written = false
    private def ensureBom(): Unit =
      if (!written) {
        delegate.write(byteOrderMarkArray)
        written = true
      }
    override def write(b: Int): Unit = { ensureBom(); delegate.write(b) }
    override def write(b: Array[Byte], off: Int, len: Int): Unit = { ensureBom(); delegate.write(b, off, len) }
    override def flush(): Unit = delegate.flush()
    override def close(): Unit = delegate.close()
  }

  def outputStream(delegate: OutputStream, withBom: Boolean): OutputStream =
    if (withBom) new BomPrefixOutputStream(delegate) else delegate
}

class CsvResultRenderer(writer: io.Writer) extends TableResultRenderer {
  protected var isAtRowStart = true
  /** Escape a CSV field per RFC 4180: quote when the value contains comma, double quote, CR or LF;
    * escape embedded double quotes by doubling them. */
  protected def escapeValue(s: String): String = {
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
  protected def csvValue(v: Any): String = Option(v).map{
    case n: java.lang.Number => String.valueOf(n)
    case t: Timestamp => xlsxDateTime(t)
    case t: java.sql.Time => t.toString
    case d: jDate => xsdDate(d)
    case x => x.toString
  }.map(escapeValue).getOrElse("")
  override def renderCell(value: Any) = {
    if (!isAtRowStart)
      writer.write(",")
    writer.write(csvValue(value))
    isAtRowStart = false
  }
  override def renderRowEnd() = {
    writer.write("\n")
    isAtRowStart = true
  }
  override def renderFooter() =
    writer.flush
}

class OdsResultRenderer(zos: ZipOutputStream, worksheetName: String = "data") extends TableResultRenderer {
  import org.wabase.spreadsheet.ods._
  val streamer = new OdsStreamer(zos)
  override def renderHeader() = {
    streamer.startWorkbook
    streamer.startWorksheet
    streamer.startTable(worksheetName)
  }
  override def renderRowStart()             = streamer.startRow
  override def renderHeaderCell(value: Any) = streamer.cell(value) // TODO ods headerStyle
  override def renderCell(value: Any)       = streamer.cell(value)
  override def renderRowEnd()               = streamer.endRow
  override def renderFooter() = {
    streamer.endTable
    streamer.endWorksheet
    streamer.endWorkbook
  }
}

class XlsxResultRenderer(zos: ZipOutputStream, worksheetName: String = "data") extends TableResultRenderer {
  import org.wabase.spreadsheet.xlsx._
  val headerStyle = XlsxStyle("header", bold = true)
  val streamer = new XlsxStreamer(zos, List(headerStyle))
  override def renderHeader() = {
    streamer.startWorkbook
    streamer.startWorksheet
    streamer.startTable(worksheetName)
  }
  override def renderRowStart()             = streamer.startRow
  override def renderHeaderCell(value: Any) = streamer.cell(value, headerStyle.name)
  override def renderCell(value: Any)       = streamer.cell(value)
  override def renderRowEnd()               = streamer.endRow
  override def renderFooter() = {
    streamer.endTable
    streamer.endWorksheet
    streamer.endWorkbook
  }
}

class XlsXmlResultRenderer(writer: io.Writer, worksheetName: String = "data") extends TableResultRenderer {
  import org.wabase.spreadsheet.xlsxml._
  val headerStyle   = Style("header", null, Font.BOLD)
  val dateStyle     = Style("sd",     NumberFormat.DATE_YMD, null)
  val dateTimeStyle = Style("sdt",    NumberFormat.DATE_TIME_HMS_MS, null)
  val timeStyle     = Style("st",     NumberFormat.TIME_HMS, null)
  lazy val styles: Seq[Style] = Seq(headerStyle, dateStyle, dateTimeStyle, timeStyle)
  def cellStyle(value: Any) = value match {
    case d: java.time.LocalDate     => dateStyle
    case d: java.time.LocalDateTime => dateTimeStyle
    case d: java.sql.Timestamp      => dateTimeStyle
    case d: java.sql.Date           => dateStyle
    case d: java.sql.Time           => timeStyle
    case d: java.time.Instant       => dateTimeStyle
    case d: java.util.Date          => dateTimeStyle
    case _                          => null
  }
  val streamer = new XlsXmlStreamer(writer)
  override def renderHeader() = {
    streamer.startWorkbook(styles)
    streamer.startWorksheet(worksheetName)
    streamer.startTable
  }
  override def renderRowStart()             = streamer.startRow
  override def renderHeaderCell(value: Any) = streamer.cell(value, headerStyle)
  override def renderCell(value: Any)       = streamer.cell(value, cellStyle(value))
  override def renderRowEnd()               = streamer.endRow
  override def renderFooter() = {
    streamer.endTable
    streamer.endWorksheet
    streamer.endWorkbook
    writer.flush
  }
}

class ResultRenderers {
  def renderers: ListMap[ContentType, EncoderFactoryCreator] = ResultRenderers.renderers
}

object ResultRenderers {
  type EncoderFactoryCreator = (Boolean, ResultRenderer.ResultFilter, ViewDef) => EncoderFactory

  import org.apache.pekko.http.scaladsl.model.MediaTypes._
  val textCsvUtf8WithBom: ContentType =
    MediaTypes.`text/csv`.withParams(Map("bom" -> "true")).withCharset(HttpCharsets.`UTF-8`)

  val renderers: ListMap[ContentType, EncoderFactoryCreator] =
    ListMap(
      (`application/json`,                                createJsonEncoderFactory),
      (`application/cbor`,                                createCborEncoderFactory),
      (ContentTypes.`text/csv(UTF-8)`,                           createCsvEncoderFactory(withBom = false)),
      (textCsvUtf8WithBom,                                createCsvEncoderFactory(withBom = true)),
      (`application/vnd.oasis.opendocument.spreadsheet`,  createOdsEncoderFactory),
      (`application/vnd.ms-excel`,                        createXlsXmlEncoderFactory),
      (`application/vnd.openxmlformats-officedocument.spreadsheetml.sheet`, createXlsxEncoderFactory),
      (`application/x-www-form-urlencoded`,               createFormUrlEncodedFactory),
    )
  def createJsonEncoderFactory(isCollection: Boolean, resultFilter: ResultRenderer.ResultFilter,
                               viewDef: ViewDef): EncoderFactory =
    JsonResultRenderer(_, isCollection, resultFilter)

  def createCborEncoderFactory(isCollection: Boolean, resultFilter: ResultRenderer.ResultFilter,
                               viewDef: ViewDef): EncoderFactory =
    CborResultRenderer(_, isCollection, resultFilter)

  def createCsvEncoderFactory(withBom: Boolean)(isCollection: Boolean, resultFilter: ResultRenderer.ResultFilter,
                                              viewDef: ViewDef): EncoderFactory =
    os => new FlatTableResultRenderer(
      new CsvResultRenderer(new OutputStreamWriter(CsvWithBom.outputStream(os, withBom), "UTF-8")),
      resultFilter, viewDef)

  def createOdsEncoderFactory(isCollection: Boolean, resultFilter: ResultRenderer.ResultFilter,
                              viewDef: ViewDef): EncoderFactory =
    os => new FlatTableResultRenderer(new OdsResultRenderer(new ZipOutputStream(os)),
      resultFilter, viewDef)

  def createXlsXmlEncoderFactory(isCollection: Boolean, resultFilter: ResultRenderer.ResultFilter,
                                 viewDef: ViewDef): EncoderFactory =
    os => new FlatTableResultRenderer(new XlsXmlResultRenderer(new OutputStreamWriter(os, "UTF-8")),
      resultFilter, viewDef)

  def createXlsxEncoderFactory(isCollection: Boolean, resultFilter: ResultRenderer.ResultFilter,
                               viewDef: ViewDef): EncoderFactory =
    os => new FlatTableResultRenderer(
      new XlsxResultRenderer(org.wabase.spreadsheet.xlsx.XlsxStreamer.zipStream(os)),
      resultFilter, viewDef)
  def createFormUrlEncodedFactory(isCollection: Boolean, resultFilter: ResultRenderer.ResultFilter,
                                  viewDef: ViewDef): EncoderFactory =
    new FormUrlEncoder(_, isCollection, resultFilter)
}

trait ResultRenderersFactory {
  def createResultRenderers: ResultRenderers
}

object ResultRenderersFactory extends ResultRenderersFactory {
  override def createResultRenderers: ResultRenderers = new ResultRenderers
}
