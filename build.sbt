val scalaV    = "2.13.18" // "3.3.7"

val pekkoV    = "1.7.1"
val pekkoConnV= "1.3.0"
val pekkoHttpV= "1.4.2"

// In-process SMTP server for email tests. Exclusions - jakarta mail api and implementation
// are already provided by simple-java-mail (as jakarta.mail-api and angus-mail).
val greenmailDependency = ("com.icegreen" % "greenmail" % "2.1.17")
  .exclude("org.eclipse.angus", "jakarta.mail")
  .exclude("junit", "junit")

// S3 storage: pekko-connectors-s3 is Optional in wabase, in-process S3Proxy server for S3 storage tests.
val pekkoS3Dependency = "org.apache.pekko" %% "pekko-connectors-s3" % pekkoConnV
val s3ProxyDependency = "org.gaul"          % "s3proxy"             % "2.8.0"

// Kafka messaging provider: pekko-connectors-kafka is Optional in wabase, in-process Kafka broker for messaging tests.
// Kafka 3.9.x is the last line running on Java 11, embedded-kafka version must match kafka-clients of pekko-connectors-kafka.
val pekkoKafkaDependency    = "org.apache.pekko"         %% "pekko-connectors-kafka" % "1.2.0"
val embeddedKafkaDependency = "io.github.embeddedkafka" %% "embedded-kafka"         % "3.9.2"
// Kafka broker is built for scala 2.13 only, for scala 3 its scala 2.13 dependencies conflict with scala 3 ones of wabase
def embeddedKafkaDependencyFor(scalaVersion: String) =
  if (scalaVersion startsWith "3.")
    embeddedKafkaDependency.exclude("com.typesafe.scala-logging", "scala-logging_2.13")
  else embeddedKafkaDependency

javacOptions ++= Seq("-source", "11", "-target", "11", "-Xlint")
initialize := {
  val _ = initialize.value
  val javaVersion = sys.props("java.specification.version")
  if (javaVersion != "11")
    sys.error("Java 11 is required for this project. Found " + javaVersion + " instead")
}

ThisBuild / versionScheme          := Some("semver-spec")
ThisBuild / versionPolicyIntention := Compatibility.BinaryCompatible

lazy val commonSettings = Seq(
  organization := "org.wabase",
  name := "wabase",
  scalaVersion := scalaV,
  crossScalaVersions := Seq(
    "3.3.9",
    "2.13.18",
    "2.12.21",
  ),
  scalacOptions ++= Seq("-unchecked", "-deprecation", "-feature"),
  resolvers += "snapshots" at "https://central.sonatype.com/repository/maven-snapshots/",
  libraryDependencies ++= {
    val borerV    = scalaVersion.value match {
      case v if v startsWith "2.12" => "1.7.2"
      case v if v startsWith "2.13" => "1.8.0"
      case v if v startsWith "3"    => "1.19.0"
    }
    (
      if (scalaVersion.value.startsWith("3."))
        Seq(
          "io.bullet"              %% "borer-compat-pekko"    % borerV,
        )
      else Nil
    ) ++
    Seq(
      "com.samskivert"              % "jmustache"             % "1.17",
      "org.apache.pekko"           %% "pekko-actor"           % pekkoV,
      "org.apache.pekko"           %% "pekko-actor-typed"     % pekkoV,
      "org.apache.pekko"           %% "pekko-http"            % pekkoHttpV,
      "org.apache.pekko"           %% "pekko-connectors-csv"  % pekkoConnV, //      % Optional?
      "org.apache.pekko"           %% "pekko-connectors-xml"  % pekkoConnV, //      % Optional?
      "org.apache.pekko"           %% "pekko-connectors-json-streaming" % pekkoConnV,
      "org.apache.pekko"           %% "pekko-http-spray-json" % pekkoHttpV,
      "org.apache.pekko"           %% "pekko-slf4j"           % pekkoV,
      "org.apache.pekko"           %% "pekko-stream"          % pekkoV,
      "com.typesafe.scala-logging" %% "scala-logging"         % "3.9.6",
      "com.typesafe"               %% "ssl-config-core"       % "0.7.2",
      "com.zaxxer"                  % "HikariCP"              % "7.1.0",
      "ch.qos.logback"              % "logback-classic"       % "1.6.8",
      "org.mojoz"                  %% "mojoz"                 % "7.2.3",
      "org.mojoz"                  %% "querease"              % "11.0.0-SNAPSHOT",
      "commons-validator"           % "commons-validator"     % "1.11.0",
      "org.postgresql"              % "postgresql"            % "42.7.15",
      "com.lambdaworks"             % "scrypt"                % "1.4.0",
      "org.tresql"                 %% "tresql"                % "14.0.0-SNAPSHOT",
      "io.bullet"                  %% "borer-core"            % borerV,
      "io.bullet"                  %% "borer-derivation"      % borerV,
      "org.bouncycastle"            % "bcprov-jdk18on"        % "1.87"              % Optional,
      "org.bouncycastle"            % "bcpkix-jdk18on"        % "1.87"              % Optional,
      "com.github.jwt-scala"       %% "jwt-core"              % "11.0.4"            % Optional,
      "com.github.jwt-scala"       %% "jwt-json-common"       % "11.0.4"            % Optional,
      "io.github.samueleresca"     %% "pekko-quartz-scheduler"% "1.3.0-pekko-1.1.x" % Optional,
      "io.swagger.core.v3"          % "swagger-jaxrs2-jakarta"% "2.2.56"            % Optional,
      "org.xhtmlrenderer"           % "flying-saucer-pdf"     % "9.5.2"             % Optional,
      // HTML/XHTML to DOCX. ImportXHTML is LGPL (openhtmltopdf). JAXB reference impl and jsoup go with it.
      "org.docx4j"                  % "docx4j-ImportXHTML-core" % "17.3.8"          % Optional,
      "org.docx4j"                  % "docx4j-JAXB-ReferenceImpl" % "17.3.8"        % Optional,
      "org.jsoup"                   % "jsoup"                 % "1.24.1"            % Optional,
      "org.simplejavamail"          % "simple-java-mail"      % "9.3.11"            % Optional,
      "org.graalvm.js"              % "js"                    % "22.3.5"            % Optional,
      "org.graalvm.js"              % "js-scriptengine"       % "22.3.5"            % Optional,
      pekkoS3Dependency                                                             % Optional,
      pekkoKafkaDependency                                                          % Optional,
      "org.apache.pekko"           %% "pekko-http-xml"        % pekkoHttpV          % Optional,
    ) ++ Seq( // for test
      "org.scalatest"              %% "scalatest"             % "3.2.20"  %     Test,
      "org.apache.pekko"           %% "pekko-http-testkit"    % pekkoHttpV%     Test,
      "org.apache.pekko"           %% "pekko-testkit"         % pekkoV    %     Test,
      "org.apache.pekko"           %% "pekko-stream-testkit"  % pekkoV    %     Test,
      "org.hsqldb"                  % "hsqldb"                % "2.7.4"   %     Test,
      "com.vladsch.flexmark"        % "flexmark-all"          % "0.64.8"  %     Test,
      greenmailDependency                                                 %     Test,
      s3ProxyDependency                                                   %     Test,
      embeddedKafkaDependencyFor(scalaVersion.value)                      %     Test,
    )
  },
)

lazy val wabase = (project in file("."))
  .settings(commonSettings: _*)
  .settings(
    // Explicit Scaladoc base URLs for Apache Pekko jars (sbt-api-mappings does not
    // cover these). Match by Maven path so third-party "pekko-*" artifacts are skipped.
    apiMappings ++= {
      val jars = (Compile / fullClasspath).value.files
        .filter(_.getPath.replace('\\', '/').contains("/org/apache/pekko/"))
      def baseUrl(jarName: String): Option[String] =
        if (jarName.startsWith("pekko-http") || jarName.startsWith("pekko-parsing"))
          Some(s"https://pekko.apache.org/api/pekko-http/$pekkoHttpV/")
        else if (jarName.startsWith("pekko-connectors"))
          Some(s"https://pekko.apache.org/api/pekko-connectors/$pekkoConnV/")
        else
          Some(s"https://pekko.apache.org/api/pekko/$pekkoV/")
      jars.flatMap(j => baseUrl(j.getName).map(u => j -> url(u))).toMap
    },
    updateOptions := updateOptions.value.withLatestSnapshots(true),
  )
  /*
  .settings(
    initialCommands in console := s"""
      |import org.apache.pekko.actor._
      |import org.apache.pekko.stream._
      |import scaladsl._
      |import stage._
      |import Attributes._
      |import org.apache.pekko.http._
      |import scala.concurrent._
      |import duration._
      |import org.apache.pekko.http.scaladsl.model._
      |import org.apache.pekko.http.scaladsl.server._
      |import Directives._
      |import org.apache.pekko.http.scaladsl.client.RequestBuilding._
      |//import org.apache.pekko.http.scaladsl.testkit._
      |//import org.scalatest.{FlatSpec, Matchers, WordSpec}
      |import org.wabase._
      |//implicit val system = ActorSystem("test-system") //creates problems with scalatest call from test:console
      |//implicit val materializer = ActorMaterializer()
      |//implicit val executionContext = system.dispatcher""".stripMargin
)
*/
  .settings(
    Compile / unmanagedSourceDirectories ++= {
      val sharedSourceDir = (ThisBuild / baseDirectory).value / "compat"
      if (scalaVersion.value.startsWith("2.12."))
        Seq(sharedSourceDir / "scala-2.12")
      else Nil
    },
    Compile / unmanagedSourceDirectories ++= {
      val sharedSourceDir = (ThisBuild / baseDirectory).value / "compat"
      if (scalaVersion.value.startsWith("2."))
        Seq(sharedSourceDir / "scala-2")
      else Nil
    },
  )
  .settings(
    Compile / doc / scalacOptions ++= (baseDirectory map { bd =>
      Seq("-sourcepath", bd.getAbsolutePath,
        "-doc-source-url", "https://github.com/mrumkovskis/wabase/blob/develop€{FILE_PATH}.scala")
    }).value)
  .settings(
    publishTo := {
      val centralSnapshots = "https://central.sonatype.com/repository/maven-snapshots/"
      if (isSnapshot.value)
        Some("central-snapshots" at centralSnapshots)
      else
        localStaging.value
    },
    publishMavenStyle := true,
    Test / publishArtifact := true,
    Test / packageBin / mappings ~= { _.filter { m =>
      !m._1.getName.endsWith(".conf")       &&
      !m._1.getName.endsWith(".properties") &&
      !m._1.getName.endsWith(".xml")        &&
      !m._2.startsWith("routes")            &&
      !m._2.startsWith("tables")            &&
      !m._2.startsWith("views")
    }}
  )
  .settings(
    pomIncludeRepository := { _ => false },
    pomExtra := <url>https://github.com/mrumkovskis/wabase</url>
      <licenses>
        <license>
          <name>MIT</name>
          <url>http://www.opensource.org/licenses/MIT</url>
          <distribution>repo</distribution>
        </license>
      </licenses>
      <scm>
        <url>git@github.com:mrumkovskis/wabase.git</url>
        <connection>scm:git:git@github.com:mrumkovskis/wabase.git</connection>
      </scm>
      <developers>
        <developer>
          <id>mrumkovskis</id>
          <name>Martins Rumkovskis</name>
          <url>https://github.com/mrumkovskis/</url>
        </developer>
        <developer>
          <id>guntiso</id>
          <name>Guntis Ozols</name>
          <url>https://github.com/guntiso/</url>
        </developer>
        <developer>
          <id>muntis</id>
          <name>Muntis Grube</name>
          <url>https://github.com/muntis/</url>
        </developer>
        <developer>
          <id>janqis</id>
          <name>Janis Birgelis</name>
          <url>https://github.com/janqis/</url>
        </developer>
      </developers>
  )

// Shared by it / it_legacy: resources dir is used for both Compile and Test, but
// logback-test.xml must only appear once on the test classpath (Logback warns if it
// is also copied to Compile/classes).
// Forked tests do not see the sbt JVM's -D flags. Copy business-scenarios.* so
// `sbt -Dbusiness-scenarios.exclude=.*-pg "it/test"` reaches the test JVM.
def businessScenariosJavaOptions: Seq[String] =
  sys.props.iterator.collect {
    case (k, v) if k.startsWith("business-scenarios.") => s"-D$k=$v"
  }.toSeq

// itPg and itOther set this for one it/test run. Empty means it/test is unfiltered.
lazy val businessScenarioSelection = settingKey[Seq[String]](
  "Extra business-scenarios -D flags for itPg and itOther."
)

def withoutScenarioSelection(options: Seq[String]): Seq[String] =
  options.filterNot { opt =>
    opt.startsWith("-Dbusiness-scenarios.test-only=") ||
      opt.startsWith("-Dbusiness-scenarios.exclude=")
  }

lazy val itResourceSettings = Seq(
  Compile / resourceDirectory := baseDirectory.value / "resources",
  // Keep app config/routes/views on compile classpath; exclude test-only Logback config.
  Compile / unmanagedResources / excludeFilter := {
    (Compile / unmanagedResources / excludeFilter).value ||
      new SimpleFileFilter(_.getName == "logback-test.xml")
  },
  Test / resourceDirectory := baseDirectory.value / "resources",
  // Test must not inherit Compile's logback-test.xml exclusion (scope delegation).
  Test / unmanagedResources / excludeFilter := HiddenFileFilter,
  Test / scalaSource       := baseDirectory.value / "scala",
  Test / fork := true,
  businessScenarioSelection := Nil,
  Test / javaOptions := {
    val selection = businessScenarioSelection.value
    val copied =
      if (selection.isEmpty) businessScenariosJavaOptions
      else withoutScenarioSelection(businessScenariosJavaOptions)
    Seq("-Xmx2G") ++ copied ++ selection
  },
  Test / parallelExecution := false,
  Test / testOptions += Tests.Argument(TestFrameworks.ScalaTest, "-h", name.value + "-it-report"),
)

lazy val it = (project in file("src/it"))
  .dependsOn(wabase)
  .settings(commonSettings: _*)
  .settings(itResourceSettings: _*)
  .settings(
    libraryDependencies += "org.scalatest" %% "scalatest" % "3.2.20",
    libraryDependencies += greenmailDependency,
    libraryDependencies += pekkoS3Dependency, // s3 file streamer on in-process S3Proxy server (org.wabase.S3TestServer)
    libraryDependencies += s3ProxyDependency,
    libraryDependencies += pekkoKafkaDependency, // kafka messaging provider on in-process broker (embedded kafka)
    libraryDependencies += embeddedKafkaDependencyFor(scalaVersion.value) % Test,
    publish / skip := true,
    Compile / run / mainClass   := Some("org.wabase.WabaseServer"),
    Compile / unmanagedSources  += baseDirectory.value / ".." / "test" / "scala" / "BusinessScenariosBaseSpecs.scala",
    Compile / unmanagedSources  += baseDirectory.value / ".." / "test" / "scala" / "GreenMailServer.scala",
    Compile / unmanagedSources  += baseDirectory.value / ".." / "test" / "scala" / "S3TestServer.scala",
    Compile / unmanagedSources  += baseDirectory.value / ".." / "test" / "scala" / "TemplateUtil.scala",
  )

lazy val it_legacy = (project in file("src/it_legacy"))
  .dependsOn(wabase)
  .settings(commonSettings: _*)
  .settings(itResourceSettings: _*)
  .settings(
    libraryDependencies += "org.scalatest" %% "scalatest" % "3.2.20",
    libraryDependencies += greenmailDependency,
    publish / skip := true,
    Compile / run / mainClass   := Some("org.wabase.WabaseServer"),
    Compile / unmanagedSources  += baseDirectory.value / ".." / "test" / "scala" / "BusinessScenariosBaseSpecs.scala",
    Compile / unmanagedSources  += baseDirectory.value / ".." / "test" / "scala" / "GreenMailServer.scala",
    Compile / unmanagedSources  += baseDirectory.value / ".." / "test" / "scala" / "TemplateUtil.scala",
  )

Test            / testOptions += Tests.Argument(TestFrameworks.ScalaTest, "-h", "report")

// Unit tests share the sbt JVM. These libraries write expected noise outside logback.
Test / testOptions += Tests.Setup { loader =>
  // Printed by SLF4J itself when the backend binds, after early calls were buffered.
  sys.props.getOrElseUpdate("slf4j.internal.verbosity", "ERROR")
  // openhtmltopdf installs its own JUL handler. Its flag is the switch that actually silences it.
  val xrLog = loader.loadClass("com.openhtmltopdf.util.XRLog")
  xrLog.getMethod("setLoggingEnabled", classOf[Boolean]).invoke(null, java.lang.Boolean.FALSE)
}

Test            / testOptions += Tests.Argument(TestFrameworks.ScalaTest, "-oDSF")

// One it/test run with a fixed scenario selection. The selection is not saved in the session.
def itScenarioCommand(name: String, brief: String, flags: Seq[String]): Command =
  Command.command(name, brief, brief) { state =>
    val extracted = Project.extract(state)
    val key = it / businessScenarioSelection
    val previous = extracted.get(key)
    val selected = extracted.appendWithoutSession(Seq(key := flags), state)
    val ran = Project.runTask(it / Test / test, selected)
    val after = ran.map(_._1).getOrElse(selected)
    val restored = Project.extract(after).appendWithoutSession(Seq(key := previous), after)
    ran match {
      case Some((_, Value(_))) => restored
      case _                    => if (restored.interactive) restored else restored.fail
    }
  }

commands ++= Seq(
  itScenarioCommand(
    "itPg",
    "Run it/test for scenario directories whose names end with -pg.",
    Seq("-Dbusiness-scenarios.test-only=.*-pg", "-Dbusiness-scenarios.exclude="),
  ),
  itScenarioCommand(
    "itOther",
    "Run it/test for scenario directories whose names do not end with -pg.",
    Seq(
      "-Dbusiness-scenarios.exclude=.*-pg",
      "-Djdbc.cp.wabase_pg.disabled=true",
    ),
  ),
)
