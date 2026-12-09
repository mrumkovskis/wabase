package org.wabase

import com.typesafe.config.{Config, ConfigFactory}
import org.apache.pekko.stream.scaladsl.{Flow, Sink, Source}
import org.apache.pekko.stream.connectors.csv.scaladsl.{CsvParsing, CsvToMap}
import org.apache.pekko.stream.connectors.json.scaladsl.JsonReader
import org.apache.pekko.stream.connectors.xml.scaladsl.XmlParsing
import org.apache.pekko.util.ByteString
import io.bullet.borer.compat.pekko.ByteStringProvider
import io.bullet.borer.encodings.BaseEncoding
import io.bullet.borer.{Borer, Cbor, Decoder, DecodingSetup, Input, Json, Tag, Target, DataItem => DI}
import org.apache.pekko.http.scaladsl.model.HttpEntity
import org.apache.pekko.NotUsed
import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.http.scaladsl.common.JsonEntityStreamingSupport
import org.mojoz.metadata.{Type, TypeDef, ViewDef}
import org.w3c.dom.{Element, Node, NodeList}
import org.wabase.BorerDatetimeDecoders._

import java.io.InputStream
import java.lang.{Boolean => JBoolean, Double => JDouble, Long => JLong, Short => JShort}
import java.math.{BigDecimal => JBigDecimal, BigInteger => JBigInteger}
import java.nio.charset.Charset
import java.time.{LocalDate, LocalDateTime, LocalTime}
import scala.annotation.tailrec
import scala.collection.immutable.{ListMap, Map, Seq}
import scala.concurrent.Await
import scala.concurrent.duration.{Duration, DurationInt}
import scala.jdk.CollectionConverters._
import scala.language.{higherKinds, postfixOps}
import scala.reflect.ClassTag

/** Builds borer [[io.bullet.borer.Cbor.DecodingConfig]] / [[io.bullet.borer.Json.DecodingConfig]] from HOCON. */
object BorerDecodeConfig {
  def cbor(cfg: Config): Cbor.DecodingConfig = Cbor.DecodingConfig(
    readIntegersAlsoAsFloatingPoint       = cfg.getBoolean("read-integers-also-as-floating-point"),
    readDoubleAlsoAsFloat                 = cfg.getBoolean("read-double-also-as-float"),
    maxTextStringLength                   = cfg.getInt("max-text-string-length"),
    maxByteStringLength                   = cfg.getInt("max-byte-string-length"),
    maxArrayLength                        = cfg.getLong("max-array-length"),
    maxMapLength                          = cfg.getLong("max-map-length"),
    maxNestingLevels                      = cfg.getInt("max-nesting-levels"),
  )
  def json(cfg: Config): Json.DecodingConfig = Json.DecodingConfig(
    readIntegersAlsoAsFloatingPoint       = cfg.getBoolean("read-integers-also-as-floating-point"),
    readDecimalNumbersOnlyAsNumberStrings = cfg.getBoolean("read-decimal-numbers-only-as-number-strings"),
    maxNumberAbsExponent                  = cfg.getInt("max-number-abs-exponent"),
    maxStringLength                       = cfg.getInt("max-string-length"),
    maxNumberMantissaDigits               = cfg.getInt("max-number-mantissa-digits"),
    initialCharbufferSize                 = cfg.getInt("initial-charbuffer-size"),
    allowBufferCaching                    = cfg.getBoolean("allow-buffer-caching"),
    allowDirectParsing                    = cfg.getBoolean("allow-direct-parsing"),
  )
  val defaultCbor: Cbor.DecodingConfig = cbor(config.getConfig("borer.cbor.decoding"))
  val defaultJson: Json.DecodingConfig = json(config.getConfig("borer.json.decoding"))
}

/** Decodes cbor or json according to view and type metadata */
class CborOrJsonDecoder(typeDefs: Seq[TypeDef], nameToViewDef: Map[String, ViewDef]) {
  lazy val cborDecodingConfig: Cbor.DecodingConfig = BorerDecodeConfig.defaultCbor
  lazy val jsonDecodingConfig: Json.DecodingConfig = BorerDecodeConfig.defaultJson

  lazy val typeNameToScalaTypeName =
    typeDefs
      .map(td => td.name -> td.targetNames.get("scala").orNull)
      .filter(_._2 != null)
      .toMap
  def simpleValueDecoder(type_ : Type): Decoder[Any] =
    (typeNameToScalaTypeName.get(type_.name).orNull match {
      case "String"             => Decoder.forString
      case "java.lang.Short"    => Decoder.forBoxedShort
      case "java.lang.Long"     => Decoder.forBoxedLong
      case "java.lang.Integer"  => Decoder.forBoxedInt
      case "java.sql.Date"      => javaSqlDateDecoder
      case "java.sql.Time"      => javaSqlTimeDecoder
      case "java.sql.Timestamp" => javaSqlTimestampDecoder
      case "java.time.Instant"        => javaTimeInstantDecoder
      case "java.time.LocalDate"      => localDateDecoder
      case "java.time.LocalTime"      => localTimeDecoder
      case "java.time.LocalDateTime"  => localDateTimeDecoder
      case "java.time.OffsetDateTime" => offsetDateTimeDecoder
      case "java.time.OffsetTime"     => offsetTimeDecoder
      case "java.time.ZonedDateTime"  => zonedDateTimeDecoder
      case "scala.math.BigInt"     => Decoder.forBigInt
      case "scala.math.BigDecimal" => Decoder.forBigDecimal
      case "java.lang.Double"   => Decoder.forBoxedDouble
      case "java.lang.Boolean"  => Decoder.forBoxedBoolean
      case "Array[Byte]"        => Decoder { r =>
        r.dataItem() match {
          case DI.Null          => r.readNull()
          case DI.Bytes  |
               DI.BytesStart    => r[Array[Byte]]
          case _                => BaseEncoding.base64.decode(r.readChars())
        }
      }
      case _                    => Decoder.forString
    }).asInstanceOf[Decoder[Any]]

  protected def toSeq[T](array: Array[T]): Seq[T] = array.toList
  protected def anyJsonMapZero: Map[String, Any]  = ListMap[String, Any]() // Preserve ordering? No TreeSeqMap in scala 2.12

  def toMapDecoder[M <: Map[String, Any] : ClassTag](
    viewName: String,
    viewNameToMapZero: String => M,
  ): Decoder[M] = Decoder { r => try {
    val view = nameToViewDef(viewName)
    def updated(map: Map[String, Any]): Map[String, Any] = {
      val key = r.readString()
      view.fieldOpt(key) match {
        case Some(field) =>
          try {
            if (r.dataItem() == DI.Null)
              map.updated(key, r.readNull())
            else if (field.type_.isComplexType) {
              implicit val decoder: Decoder[M] = toMapDecoder(field.type_.name, viewNameToMapZero)
              map.updated(key, if (field.isCollection) toSeq(r[Array[M]]) else r[M])
            } else if (field.type_.name == "json") {
              implicit val decoder: Decoder[Any] = CborOrJsonAnyValueDecoder.anyValueDecoder(() => anyJsonMapZero)
              map.updated(key,
                (if (field.isCollection) toSeq(r[Array[Any]]) else r[Any]) match {
                  case s: String => Json.encode(s).toUtf8String
                  case x => x
                }
              )
            } else {
              implicit val decoder: Decoder[Any] = simpleValueDecoder(field.type_)
              map.updated(key, if (field.isCollection) toSeq(r[Array[Any]]) else r[Any])
            }
          } catch {
            case util.control.NonFatal(ex) =>
              throw new BusinessException(
                "Failed to read %1$s of type %2$s: %3$s", ex, field.name, field.type_.name, ex.getMessage)
          }
        case None =>
          r.skipElement() // no such field in this view - skip
          map
      }
    }
    if (r.hasMapHeader) {
      @tailrec def rec(remaining: Int, map: Map[String, Any]): M = {
        if (remaining > 0) rec(remaining - 1, updated(map)) else map.asInstanceOf[M]
      }
      val size = r.readMapHeader()
      if (size <= Int.MaxValue) rec(size.toInt, viewNameToMapZero(viewName))
      else r.overflow(s"Cannot deserialize Map with size $size (> Int.MaxValue)")
    } else if (r.hasMapStart) {
      r.readMapStart()
      @tailrec def rec(map: Map[String, Any]): M =
        if (r.tryReadBreak()) map.asInstanceOf[M] else rec(updated(map))
      rec(viewNameToMapZero(viewName))
    } else r.unexpectedDataItem(expected = "Map")
  } catch {
    case util.control.NonFatal(ex) =>
      throw new BusinessException("Failed to read to map for %1$s: %2$s", ex, viewName, ex.getMessage)
  }}

  protected def decoding(data: ByteString, decodeFrom: Target): DecodingSetup.Api[_] = decodeFrom match {
    case _: Cbor.type => Cbor.decode(data).withConfig(cborDecodingConfig)
    case _: Json.type => Json.decode(data).withConfig(jsonDecodingConfig)
  }

  protected def to[T: Decoder](decoding: DecodingSetup.Api[_]): T =
    try decoding.to[T].value catch {
      case boer: Borer.Error[_] => boer.getCause match {
        case biex: BusinessException => throw biex
        case _ => throw new BusinessException("Failed to decode data: %1$s", boer, boer.getMessage)
      }
      case util.control.NonFatal(ex) => throw ex
    }

  def decodeToMap[M <: Map[String, Any] : ClassTag](
    data:       ByteString,
    viewName:   String,
    decodeFrom: Target = Json,
  )(viewNameToMapZero: String => M): M = {
    implicit val decoder: Decoder[M] = toMapDecoder(viewName, viewNameToMapZero)
    to[M](decoding(data, decodeFrom))
  }

  def decodeToSeqOfMaps[M <: Map[String, Any] : ClassTag](
    data:       ByteString,
    viewName:   String,
    decodeFrom: Target = Json,
  )(viewNameToMapZero: String => M): Seq[M] = {
    implicit val decoder: Decoder[M] = toMapDecoder(viewName, viewNameToMapZero)
    toSeq(to[Array[M]](decoding(data, decodeFrom)))
  }
}

/** Decodes cbor or json according to view and type metadata,
 *  accepts and decodes strings to booleans and numbers
 */
class CborOrJsonLenientDecoder(typeDefs: Seq[TypeDef], nameToViewDef: Map[String, ViewDef])
  extends CborOrJsonDecoder(typeDefs, nameToViewDef) {
  private val lenientBigIntDecoder: Decoder[BigInt] =
    Decoder(r => if (r.hasString) BigInt(r.readString()) else r[BigInt])
  private val lenientBigDecimalDecoder: Decoder[BigDecimal] =
    Decoder(r => if (r.hasString) BigDecimal(r.readString()) else r[BigDecimal])
  override def simpleValueDecoder(type_ : Type): Decoder[Any] =
    (typeNameToScalaTypeName.get(type_.name).orNull match {
      case "java.lang.Short"    => Decoder.StringNumbers.shortDecoder.asInstanceOf[Decoder[JShort]]
      case "java.lang.Long"     => Decoder.StringNumbers.longDecoder.asInstanceOf[Decoder[JLong]]
      case "java.lang.Integer"  => Decoder.StringNumbers.intDecoder.asInstanceOf[Decoder[Integer]]
      case "java.lang.Double"   => Decoder.StringNumbers.doubleDecoder.asInstanceOf[Decoder[JDouble]]
      case "java.lang.Boolean"  => Decoder.StringBooleans.booleanDecoder.asInstanceOf[Decoder[JBoolean]]
      case "scala.math.BigInt"     => lenientBigIntDecoder
      case "scala.math.BigDecimal" => lenientBigDecimalDecoder
      case _                    => super.simpleValueDecoder(type_)
    }).asInstanceOf[Decoder[Any]]
}

/** Decodes cbor or json - unrestricted structure and value types, string keys for maps.
 *  When decoding from json, dates and similar will be decoded as strings
 */
class CborOrJsonAnyValueDecoder(borerConfig: Config) {
  def this() = this(ConfigFactory.empty)
  lazy val cborDecodingConfig: Cbor.DecodingConfig =
    if (borerConfig.isEmpty) BorerDecodeConfig.defaultCbor
    else BorerDecodeConfig.cbor(borerConfig.withFallback(config.getConfig("borer.cbor.decoding")))
  lazy val jsonDecodingConfig: Json.DecodingConfig =
    if (borerConfig.isEmpty) BorerDecodeConfig.defaultJson
    else BorerDecodeConfig.json(borerConfig.withFallback(config.getConfig("borer.json.decoding")))

  def anyValueDecoder[M <: Map[String, Any] : ClassTag](
    mapZero: () => M,
  ): Decoder[Any] = Decoder { r =>
    import BorerDatetimeDecoders._
    r.dataItem() match {
      case DI.Null          => r.readNull()
      case DI.Undefined     => r.readUndefined(); null
      case DI.Boolean       => r[Boolean]
      case DI.Int           => r[Int]
      case DI.Long          => r[Long]
      case DI.OverLong      => r[JBigInteger]
      case DI.Float16       => r[Float]
      case DI.Float         => r[Float]
      case DI.Double        => r[Double]
      case DI.NumberString  => r[JBigDecimal]
      case DI.String        => r[String]
      case DI.Chars         => r[String]
      case DI.Text          => r[String]
      case DI.TextStart     => r[String]
      case DI.Bytes         => r[Array[Byte]]
      case DI.BytesStart    => r[Array[Byte]]
      case DI.ArrayHeader   => implicit val d: Decoder[Any] = anyValueDecoder(mapZero); toSeq(r[Array[Any]])
      case DI.ArrayStart    => implicit val d: Decoder[Any] = anyValueDecoder(mapZero); toSeq(r[Array[Any]])
      case DI.MapHeader     => implicit val d: Decoder[M]   = toMapDecoder(mapZero);    r[M]
      case DI.MapStart      => implicit val d: Decoder[M]   = toMapDecoder(mapZero);    r[M]
      case DI.Tag           =>
        if      (r.hasTag(Tag.PositiveBigNum))   r[JBigInteger]
        else if (r.hasTag(Tag.NegativeBigNum))   r[JBigInteger]
        else if (r.hasTag(Tag.DecimalFraction))  r[JBigDecimal]
        else if (r.hasTag(Tag.DateTimeString)) {
          r.readTag()
          BorerDatetimeDecoders.readDateTimeString(r.readString())
        }
        else if (r.hasTag(BorerDatetimeEncoders.TimeStringTag)) {
          r.readTag()
          BorerDatetimeDecoders.readTimeString(r.readString())
        }
        else if (r.hasTag(BorerDatetimeEncoders.DateTag)) r[LocalDate]
        else if (r.hasTag(BorerDatetimeEncoders.ExtendedTimeTag)) {
          r.readTag()
          BorerDatetimeDecoders.readExtendedAny(r)
        }
        else if (r.hasTag(Tag.EpochDateTime)) {
          r.readTag()
          BorerDatetimeDecoders.readEpochInstant(r)
        }
        else if (r.hasTag(BorerDatetimeEncoders.TimeTag)) r[LocalTime]
        else r[String]
      case DI.SimpleValue   => r[Int]
    }
  }

  protected def toSeq[T](array: Array[T]): Seq[T] = array.toList

  def toMapDecoder[M <: Map[String, Any] : ClassTag](
    mapZero: () => M,
  ): Decoder[M] = Decoder { r =>
    def updated(map: Map[String, Any]): Map[String, Any] = {
      val key = r.readString()
      r.dataItem() match {
        case DI.MapStart =>
          implicit val decoder: Decoder[M] = toMapDecoder(mapZero)
          map.updated(key, r[M])
        case DI.ArrayStart =>
          implicit val decoder: Decoder[Any] = anyValueDecoder(mapZero)
          map.updated(key, toSeq(r[Array[Any]]))
        case _ =>
          implicit val decoder: Decoder[Any] = anyValueDecoder(mapZero)
          map.updated(key, r[Any])
      }
    }
    if (r.hasMapHeader) {
      @tailrec def rec(remaining: Int, map: Map[String, Any]): M = {
        if (remaining > 0) rec(remaining - 1, updated(map)) else map.asInstanceOf[M]
      }
      val size = r.readMapHeader()
      if (size <= Int.MaxValue) rec(size.toInt, mapZero())
      else r.overflow(s"Cannot deserialize Map with size $size (> Int.MaxValue)")
    } else if (r.hasMapStart) {
      r.readMapStart()
      @tailrec def rec(map: Map[String, Any]): M =
        if (r.tryReadBreak()) map.asInstanceOf[M] else rec(updated(map))
      rec(mapZero())
    } else r.unexpectedDataItem(expected = "Map")
  }

  protected def decoding[T: Input.Provider](data: T, decodeFrom: Target) = decodeFrom match {
    case _: Cbor.type => Cbor.decode(data).withConfig(cborDecodingConfig)
    case _: Json.type => Json.decode(data).withConfig(jsonDecodingConfig)
  }

  protected def to[T: Decoder](decoding: DecodingSetup.Api[_]): T =
    try decoding.to[T].value catch {
      case boer: Borer.Error[_] => boer.getCause match {
        case biex: BusinessException => throw biex
        case _ => throw new BusinessException("Failed to decode data: %1$s", boer, boer.getMessage)
      }
      case util.control.NonFatal(ex) => throw ex
    }

  def decode[M <: Map[String, Any] : ClassTag](
    data:       ByteString,
    decodeFrom: Target = Json,
    mapZero:    () => M = () => Map.empty[String, Any],
  ): Any = {
    implicit val decoder: Decoder[Any] = anyValueDecoder(mapZero)
    to[Any](decoding(data, decodeFrom))
  }

  def decodeFromInputStream[M <: Map[String, Any] : ClassTag](
    data:       InputStream,
    decodeFrom: Target = Json,
    mapZero:    () => M = () => Map.empty[String, Any],
  ): Any = {
    implicit val decoder: Decoder[Any] = anyValueDecoder(mapZero)
    to[Any](decoding(data, decodeFrom))
  }

  def decodeToMap[M <: Map[String, Any] : ClassTag](
    data:       ByteString,
    decodeFrom: Target = Json,
    mapZero:    () => M = () => Map.empty[String, Any],
  ): M = {
    implicit val decoder: Decoder[M] = toMapDecoder(mapZero)
    to[M](decoding(data, decodeFrom))
  }

  def decodeToSeqOfMaps[M <: Map[String, Any] : ClassTag](
    data:       ByteString,
    decodeFrom: Target = Json,
    mapZero:    () => M = () => Map.empty[String, Any],
  ): Seq[M] = {
    implicit val decoder: Decoder[M] = toMapDecoder(mapZero)
    toSeq(to[Array[M]](decoding(data, decodeFrom)))
  }
}

object CborOrJsonAnyValueDecoder extends CborOrJsonAnyValueDecoder

/** Creates stream decoder for configured request data parser.
  * Factory is configured by 'factory-class' setting of parser conf, inherited from format conf by default. */
trait StreamDecoderFactory {
  def createStreamDecoder(n: String, cfg: Config): Flow[ByteString, Any, NotUsed]
}

/** Decodes csv stream to stream of maps. */
object CsvDecoderFactory extends StreamDecoderFactory {
  def createStreamDecoder(n: String, csvCfg: Config): Flow[ByteString, Map[String, String], NotUsed] = {
    def getByte(setting: String) =
      csvCfg.getString(setting) match {
        case b if b.length == 1 => b.toCharArray.head.toByte
        case x => throw new RuntimeException(s"Unsupported $setting for csv parser $n: '$x'. Expecting single byte")
      }
    val delimiter  = getByte("delimiter")
    val quoteChar  = getByte("quote-char")
    val escapeChar = getByte("escape-char")
    val maxLineLen = csvCfg.getInt("maximum-line-length")
    val charset    = Charset.forName(csvCfg.getString("charset"))
    val headersOpt = Option("headers").filter(csvCfg.hasPath).map(csvCfg.getStringList).map(_.asScala.toSeq)
    val toMapConverter = headersOpt match {
      case Some(headers) => CsvToMap.withHeadersAsStrings(charset, headers: _*)
      case None          => CsvToMap.toMapAsStrings(charset)
    }
    Flow[ByteString]
      .via(CsvParsing.lineScanner(delimiter, quoteChar, escapeChar, maxLineLen))
      .via(toMapConverter)
  }
}

/** Frames json stream on objects, i.e. decodes stream of json objects to stream of maps. */
object JsonDecoderFactory extends StreamDecoderFactory {
  def createStreamDecoder(n: String, jsonCfg: Config): Flow[ByteString, Map[String, Any], NotUsed] = {
    val maxObjectSize = jsonCfg.getInt("max-object-size")
    val ess = new JsonEntityStreamingSupport(maxObjectSize = maxObjectSize)
    val decoder = new CborOrJsonAnyValueDecoder(jsonCfg)
    Flow[ByteString].via(ess.framingDecoder).map(decoder.decodeToMap(_))
  }
}

/** Frames json stream on array elements, so that scalars and arrays, not only objects, can be decoded.
  * Json null elements are not supported - stream elements must not be null (reactive streams rule 2.13). */
object JsonScalarDecoderFactory extends StreamDecoderFactory {
  def createStreamDecoder(n: String, jsonCfg: Config): Flow[ByteString, Any, NotUsed] = {
    val decoder = new CborOrJsonAnyValueDecoder(jsonCfg)
    Flow[ByteString]
      .via(JsonReader.select("$[*]"))
      .map { data =>
        decoder.decode(data) match {
          case null => throw new BusinessException(
            "Failed to decode data: json null is not supported as element of json array for parser %1$s", null, n)
          case x => x
        }
      }
  }
}

/** Decodes xml stream to stream of maps. */
object XmlDecoderFactory extends StreamDecoderFactory {
  def nodeListToMap(nodeList: NodeList): Map[String, Any] = {
    val children = (0 until nodeList.getLength).map(nodeList.item)

    // Concatenate all text nodes into a single string
    val textContent = children
      .filter(_.getNodeType == Node.TEXT_NODE)
      .map(_.getTextContent)
      .filter(_.trim.nonEmpty)  // Ignore whitespace-only text nodes
      .mkString("")
      .trim

    // Filter out element children
    val elementChildren = children.filter(_.getNodeType == Node.ELEMENT_NODE)

    // Build a map from element children
    val elementsMap = elementChildren.foldLeft(Map[String, Any]()) { (acc, node) =>
      val elem = node.asInstanceOf[Element]
      val name = elem.getTagName
      val childMap = elementToMap(elem)
      // Unwrap child element if it contains only "#text"
      val childValue = if (childMap.size == 1 && childMap.contains("#text")) childMap("#text") else childMap

      acc.get(name) match {
        case Some(existing) =>
          existing match {
            case vector: Vector[_] =>
              acc.updated(name, vector :+ childValue)
            case _ =>
              acc.updated(name, Vector(existing, childValue))
          }
        case None =>
          acc + (name -> childValue)
      }
    }

    // Include text content in the map if non-empty
    if (textContent.nonEmpty) {
      elementsMap + ("#text" -> textContent)
    } else {
      elementsMap
    }
  }
  def attributesToMap(element: Element) =
    element.getAttributes match {
      case null => Map.empty[String, Any]
      case attrs =>
        (0 until attrs.getLength)
          .map(attrs.item)
          .map(attr => attr.getNodeName -> attr.getNodeValue)
          .toMap
    }
  def elementToMap(element: Element): Map[String, Any] =
    attributesToMap(element) ++ nodeListToMap(element.getChildNodes)
  def createStreamDecoder(n: String, xmlCfg: Config): Flow[ByteString, Map[String, Any], NotUsed] = {
    val path = xmlCfg.getStringList("path").asScala.toVector
    Flow[ByteString]
      .via(XmlParsing.parser)
      .via(XmlParsing.subtree(path))
      .map(elementToMap)
  }
}

object RequestDecoders {
  /** Decodes http entity according to view structure (can be null) */
  type RequestDecoder = String => HttpEntity => Source[Any, _]
  type Decoders       = Map[String, RequestDecoder]

  private val confPath = "request-decoders"

  /** Format confs, i.e. child confs of request-decoders conf */
  lazy val formatConfs: ComponentConfs = ComponentConf.getConfigs(confPath)
  /** Parser confs by format name and decoder name */
  lazy val decoderConfs: Map[String, Map[String, Config]] =
    formatConfs.confs.map { case (format, _) =>
      format -> ComponentConf.getConfigs(s"$confPath.$format").confs
    }
  /** Stream decoder factories by format name and decoder name */
  @annotation.nowarn("msg=Manifest")
  lazy val streamDecoderFactories: Map[String, Map[String, StreamDecoderFactory]] =
    decoderConfs.map { case (format, confs) =>
      format -> confs.map { case (n, cfg) =>
        n -> getObjectOrNewInstance[StreamDecoderFactory](
          cfg, "factory-class", s"$format stream decoder factory for '$n'")
      }
    }
  /** Stream decoders by format name and decoder name */
  lazy val streamDecoders: Map[String, Map[String, Flow[ByteString, Any, NotUsed]]] =
    decoderConfs.map { case (format, confs) =>
      format -> confs.map { case (n, cfg) =>
        n -> streamDecoderFactories(format)(n).createStreamDecoder(n, cfg)
      }
    }
  /** Stream decoders by decoder name. Decoder names must be unique across all formats. */
  lazy val flatStreamDecoders: Map[String, Flow[ByteString, Any, NotUsed]] = {
    val byName = streamDecoders.toSeq.flatMap { case (format, ds) => ds.toSeq.map { case (n, d) => (n, format, d) } }
    byName.groupBy(_._1).filter(_._2.size > 1).foreach { case (n, ds) =>
      sys.error(s"Duplicate request decoder name '$n' in formats: ${ds.map(_._2).sorted.mkString(", ")}")
    }
    byName.map { case (n, _, d) => n -> d }.toMap
  }

  def decoders(qe: AppQuerease): Decoders = {
    def requestDecoder(transformer: Flow[ByteString, Any, _]): RequestDecoder = {
      viewName => httpEnt => {
        val vd = Option(viewName).map(qe.viewDef).orNull
        httpEnt.dataBytes.via(transformer)
          .map {
            case map: Map[String@unchecked, _] if vd != null => qe.toCompatibleMap(map, vd)
            case data => data
          }
      }
    }
    flatStreamDecoders.map { case (n, d) => (n, requestDecoder(d)) }
  }
  def sourceToIterator[T](src: Source[T, _])(implicit as: ActorSystem): Iterator[T] = new Iterator[T] {
    private var currentSource = src
    private var hasNextElement: Boolean = true
    private var nextElement: Option[T] = None

    private def fetchNext(): Unit = {
      if (hasNextElement) {
        // source timeout to 1 day, expecting that upstream rate or downstream demand will timeout quicker
        val currentF = currentSource.idleTimeout(1.day).prefixAndTail(1).runWith(Sink.head)
        Await.result(currentF, Duration.Inf) match {
          case (Seq(element), tailSource) =>
            nextElement = Some(element)
            currentSource = tailSource
          case _ =>
            hasNextElement = false
            nextElement = None
        }
      }
    }

    override def hasNext: Boolean = {
      if (nextElement.isEmpty && hasNextElement) fetchNext()
      nextElement.isDefined
    }

    override def next(): T = {
      if (!hasNext) throw new NoSuchElementException("End of iterator")
      val elem = nextElement.get
      nextElement = None
      elem
    }
  }
}

trait RequestDecodersFactory {
  def createRequestDecoders(qe: AppQuerease): RequestDecoders.Decoders
}

object RequestDecodersFactory extends RequestDecodersFactory {
  override def createRequestDecoders(qe: AppQuerease): RequestDecoders.Decoders = RequestDecoders.decoders(qe)
}
