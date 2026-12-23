package org.wabase.swagger

import io.swagger.v3.core.util.{Json31, Yaml31}
import io.swagger.v3.oas.models.media.Schema
import org.mojoz.metadata.{Type, TypeDef}
import org.mojoz.querease.Querease
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class SwaggerSchemaSpecs extends AnyFlatSpec with Matchers {

  private def typeDef(name: String, scalaName: String): TypeDef =
    TypeDef(name, Map("scala" -> scalaName), Map.empty, Nil, Map.empty, null, Nil, Map.empty)

  /** Whole-string match. Scala 2.12 `Regex` has no `matches`. */
  private def matches(re: scala.util.matching.Regex, value: String): Boolean =
    re.pattern.matcher(value).matches

  private def generator(types: (String, String)*): WabaseSwaggerGenerator = {
    val defs = types.map { case (name, scalaName) => typeDef(name, scalaName) }.toList
    val qe = new Querease {
      override lazy val typeDefs = defs
    }
    new WabaseSwaggerGenerator(Seq(qe), "http://localhost", (_, _, _) => Right("get"))
  }

  private def schema(types: (String, String)*)(typeName: String): Schema[_] =
    generator(types: _*).schemaFromType(new Type(typeName))

  private val localDateTime = "dateTime" -> "java.time.LocalDateTime"

  behavior of "schemaFromType"

  it should "describe LocalDateTime as a zone-less local date-time string" in {
    val s = schema(localDateTime)("dateTime")
    s.getType shouldBe "string"
    s.getFormat shouldBe null
    val pattern = s.getPattern
    pattern shouldBe "^[0-9]{4}-[0-9]{2}-[0-9]{2}[ T_][0-9]{2}:[0-9]{2}(:[0-9]{2}(\\.[0-9]{1,9})?)?$"
    val re = pattern.r
    matches(re, "2024-03-15 10:15:30") shouldBe true
    matches(re, "2024-10-12 06:11:08.382568") shouldBe true
    matches(re, "2024-12-31 23:59:59.123") shouldBe true
    matches(re, "2024-03-15T10:15:30") shouldBe true
    matches(re, "2024-03-15_10:15") shouldBe true
    matches(re, "2024-03-15T10:15:30Z") shouldBe false
    matches(re, "2024-03-15T10:15:30+02:00") shouldBe false
    matches(re, "2024-03-15T10:15:30+02:00[Europe/Riga]") shouldBe false
    matches(re, "2024-03-15") shouldBe false
  }

  it should "use the same local date-time pattern for Timestamp and java.util.Date" in {
    val timestamp = schema("sql_timestamp" -> "java.sql.Timestamp")("sql_timestamp")
    val utilDate = schema("util_date" -> "java.util.Date")("util_date")
    timestamp.getPattern shouldBe schema(localDateTime)("dateTime").getPattern
    utilDate.getPattern shouldBe timestamp.getPattern
    timestamp.getFormat shouldBe null
  }

  it should "use a custom type's scala class rather than its type name" in {
    val s = schema("l_dateTime" -> "java.time.LocalDateTime")("l_dateTime")
    s.getType shouldBe "string"
    s.getPattern should not be null
    s.getFormat shouldBe null
  }

  it should "map the other mojoz date-time scala classes" in {
    schema("date" -> "java.time.LocalDate")("date").getFormat shouldBe "date"
    schema("sql_date" -> "java.sql.Date")("sql_date").getFormat shouldBe "date"
    val localTime = schema("time" -> "java.time.LocalTime")("time")
    localTime.getFormat shouldBe null
    val localTimeRe = localTime.getPattern.r
    localTime.getPattern shouldBe schema("sql_time" -> "java.sql.Time")("sql_time").getPattern
    matches(localTimeRe, "10:15:30") shouldBe true
    matches(localTimeRe, "06:11:08") shouldBe true
    matches(localTimeRe, "10:15") shouldBe true
    matches(localTimeRe, "10:15:30.123456789") shouldBe true
    matches(localTimeRe, "10:15:30+02:00") shouldBe false
    matches(localTimeRe, "10:15:30Z") shouldBe false

    val offsetTime = schema("timetz" -> "java.time.OffsetTime")("timetz")
    offsetTime.getFormat shouldBe "time"
    val offsetTimeRe = offsetTime.getPattern.r
    matches(offsetTimeRe, "10:15:30+02:00") shouldBe true
    matches(offsetTimeRe, "06:11:08.382568+03:00") shouldBe true
    matches(offsetTimeRe, "23:59:59Z") shouldBe true
    matches(offsetTimeRe, "10:15:30") shouldBe false

    schema("timestamptz" -> "java.time.OffsetDateTime")("timestamptz").getFormat shouldBe "date-time"
    schema("instant" -> "java.time.Instant")("instant").getFormat shouldBe "date-time"

    val zoned = schema("zonedDateTime" -> "java.time.ZonedDateTime")("zonedDateTime")
    zoned.getFormat shouldBe null
    val zonedRe = zoned.getPattern.r
    matches(zonedRe, "2024-03-15T10:15:30+02:00[Europe/Riga]") shouldBe true
    matches(zonedRe, "2024-10-12T06:11:08.382568+03:00[Europe/Riga]") shouldBe true
    matches(zonedRe, "2024-03-15T10:15:30Z[UTC]") shouldBe true
    matches(zonedRe, "2024-03-15T10:15:30+02:00") shouldBe true
    matches(zonedRe, "2024-10-12T06:11:08.382568+07:00") shouldBe true
    matches(zonedRe, "2024-03-15T08:15:30Z") shouldBe true
    matches(zonedRe, "2024-10-11T23:11:08.382568Z") shouldBe true
    matches(zonedRe, "2024-03-15T10:15:30") shouldBe false
    matches(zonedRe, "2024-03-15 10:15:30+02:00[Europe/Riga]") shouldBe false
  }

  it should "keep the type-name schema when no scala class is known" in {
    val s = generator().schemaFromType(new Type("dateTime"))
    s.getFormat shouldBe "date-time"
    s.getPattern shouldBe null
    val time = generator().schemaFromType(new Type("time"))
    time.getFormat shouldBe null
    time.getPattern shouldBe schema("time" -> "java.time.LocalTime")("time").getPattern
    val stringSchema = generator("string" -> "java.lang.String")
      .schemaFromType(new Type("string", 24))
    stringSchema.getType shouldBe "string"
    stringSchema.getMaxLength shouldBe 24
  }

  it should "ignore the scala class of a complex type" in {
    val qe = new Querease {
      override lazy val typeDefs = List(typeDef("child", "java.time.LocalDateTime"))
    }
    val g = new WabaseSwaggerGenerator(Seq(qe), "http://localhost", (_, _, _) => Right("get"))
    val s = g.schemaFromType(new Type("child", true))
    s.get$ref shouldBe "#/components/schemas/child"
  }

  it should "serialize a LocalDateTime field schema with a pattern" in {
    val s = schema(localDateTime)("dateTime")
    val yaml = Yaml31.pretty().writeValueAsString(s).trim
    val json = Json31.pretty().writeValueAsString(s).trim
    yaml shouldBe
      """type: string
        |pattern: "^[0-9]{4}-[0-9]{2}-[0-9]{2}[ T_][0-9]{2}:[0-9]{2}(:[0-9]{2}(\\.[0-9]{1,9})?)?$"""".stripMargin
    json shouldBe
      """{
        |  "type" : "string",
        |  "pattern" : "^[0-9]{4}-[0-9]{2}-[0-9]{2}[ T_][0-9]{2}:[0-9]{2}(:[0-9]{2}(\\.[0-9]{1,9})?)?$"
        |}""".stripMargin
  }
}
