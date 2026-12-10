package org.wabase

import com.typesafe.config.ConfigFactory
import org.apache.pekko.http.scaladsl.model.{HttpMethod, Uri}
import org.mojoz.metadata.{FieldDef, TableMetadata, Type, ViewDef}
import org.mojoz.metadata.in._
import org.mojoz.metadata.io.MdConventions
import org.mojoz.metadata.out.DdlGenerator.SimpleConstraintNamingRules
import org.mojoz.querease.FilterType._
import org.mojoz.querease.{FilterType, QuereaseMetadata, TresqlJoinsParser, TresqlMetadata, ViewNotFoundException}
import org.tresql.{Cache, CacheBase, QueryParser, SimpleCache, SimpleCacheBase, ast}
import org.tresql.ast.{Exp, Variable}
import org.wabase.AppMetadata.JobCall
import org.wabase.AppMetadata.Action.TresqlExtraction.{OpTresqlTraverser, State, StepTresqlTraverser, opTresqlTraverser, stepTresqlTraverser}
import org.wabase.AppMetadata.Action.{OpTraverser, StepTraverser, Validations, ViewCall, traverseAction}

import java.io.InputStream
import java.util.concurrent.TimeUnit
import scala.collection.immutable.{ListMap, Map, Seq, Set}
import scala.concurrent.duration.FiniteDuration
import scala.jdk.CollectionConverters._
import scala.util.Try
import scala.util.control.NonFatal
import scala.util.matching.Regex

trait AppMetadata extends QuereaseMetadata { this: AppQuerease =>

  import AppMetadata._

  val knownApiMethods: Set[String] = AppMetadata.Action() - AppMetadata.Action.Job
  private val fullKeyOps = Set("get",/*insert*/ "update", "update+", "upsert", "save", "delete", "put")
  override lazy val yamlMetadata = YamlMd.fromPaths(Seq("jobs", "routes", "tables", "views")) ++
    AppMetadata.loadExtraMetadata()
  override lazy val uninheritableExtras: Seq[String] = Seq("api")
  lazy val knownViewExtras = KnownViewExtras()
  lazy val knownPrefixes = Set(KnownViewExtras.Auth)
  val knownAuthOps = KnownAuthOps()
  lazy val knownFieldExtras = KnownFieldExtras()

  lazy val defaultCpName = TresqlResourcesConf.DefaultCpName

  /** Set to false to compile actions when invocation target classes are not (yet) available, defaults to true for runtime to fail fast */
  lazy val checkInvocations = true

  /** Get macro class from 'main' tresql resources config */
  override lazy val macrosClass: Class[_] =
    TresqlResourcesConf.confs.get(null)
      .flatMap(c => Option(c.macros))
      .map(_.getClass)
      .getOrElse(classOf[Macros])
  override lazy val joinsParser: JoinsParser =
    new TresqlJoinsParser(
      // to avoid stack overflow cannot use directly field tresqlMetadata,
      // since it is initialized with viewDefs (for cursor table metadata)
      TresqlMetadata(tableMetadata.tableDefs, typeDefs, macrosClass, resourceClassLoader, aliasToDb),
      createJoinsParserCache(_)
    )
  override protected lazy val macrosInstance = Option(macrosClass).map(getObjectOrNewInstance(_, "metadata macros")).orNull
  override lazy val metadataConventions: AppMdConventions = new DefaultAppMdConventions(resourceLoader)()
  override lazy val viewDefLoader: YamlViewDefLoader =
    new YamlViewDefLoader(tableMetadata, yamlMetadata, joinsParser, metadataConventions, uninheritableExtras, typeDefs) {
      override protected def isViewDef(m: Map[String, _]) = {
        !m.contains("columns") && !m.contains("on") && !m.contains("type")
      }
    }
  override lazy val nameToViewDef: Map[String, ViewDef] =
    toAppViewDefs(viewDefLoader.nameToViewDef)

  private lazy val publicViewsLocationPattern = config.getString("app.public-api.views-location-pattern").r
  private lazy val publicViewNames: Set[String] = {
    yamlMetadata
      .filter(md => publicViewsLocationPattern.pattern.matcher(md.filename).matches())
      .flatMap(_.parsed.flatMap(_.get("name").toSeq).filter(_ != null).map(_.toString)).toSet
      .filter(viewDefLoader.nameToViewDef.contains)
  }
  def isPublicView(viewName: String) = publicViewNames.contains(viewName)

  /** Join views-api (or public) uri-prefix with a view segment.
    * Empty prefix keeps the path relative (`person`); `/` or absolute prefixes stay absolute. */
  private def pathWithPrefix(prefix: String, segment: String): Uri.Path =
    if (prefix == null || prefix.isEmpty) Uri.Path(segment)
    else Uri.Path(prefix) ?/ segment

  /* view paths are calculated outside of toAppViewDef method because of config parameters usage which
  * are not available in sbt-mojoz plugin. */
  private lazy val viewPaths: Map[String, Seq[Uri.Path]] = {
    nameToViewDef.map { case (n, vd) =>
      val pathPrefix = config.getString("app.views-api.uri-prefix")
      val publicPrefix = config.getString("app.public-api.views-uri-prefix")
      val paths = vd.paths match {
        case Nil =>
          val prefix = if (isPublicView(vd.name)) publicPrefix else pathPrefix
          def maybePaths(apis: Seq[String]) = apis.collect {
            case api if vd.apiMethodToRoles.contains(api) => pathWithPrefix(prefix, s"${vd.name}:$api")
          }
          Seq(pathWithPrefix(prefix, vd.name)) ++ maybePaths(Seq(Action.Count, Action.New))
        case paths  => paths.map(p => if (p.startsWith("/")) Uri.Path(p) else pathWithPrefix(pathPrefix, p))
      }
      (n, paths)
    }
  }

  def allowedPaths(viewName: String): Seq[Uri.Path] = viewPaths.getOrElse(viewName,
    throw ViewNotFoundException(s"View definition for $viewName not found"))

  def isPathForCount(path: Uri.Path): Boolean = {
    val s = path.toString
    s.endsWith(":count") || s.contains(":count/")
  }
  def isPathForNew(path: Uri.Path): Boolean = {
    val s = path.toString
    s.endsWith(":new") || s.contains(":new/")
  }

  /** Resource paths for a view, excluding count/new variants. */
  def rootPaths(viewName: String): Seq[Uri.Path] =
    allowedPaths(viewName).filterNot(p => isPathForCount(p) || isPathForNew(p))

  def primaryRootPath(viewName: String): Uri.Path =
    rootPaths(viewName).headOption.getOrElse(Uri.Path(viewName))

  /** Longest root path of `viewName` that is a prefix of `requestPath`. */
  def matchedRootPath(viewName: String, requestPath: Uri.Path): Option[Uri.Path] =
    Option(requestPath).flatMap { rp =>
      rootPaths(viewName)
        .filter(rp.startsWith)
        .sortBy(_.toString.length)
        .lastOption
    }

  /** Path used for redirects/Location for `viewName`.
    * Prefer request attribute (set while routing), then path matched from the request URI, then primary root path. */
  def redirectPath(viewName: String, httpReq: org.apache.pekko.http.scaladsl.model.HttpRequest = null): Uri.Path = {
    import AppQuerease.ViewApiPathAttribute
    def fromAttr =
      Option(httpReq).flatMap(_.attribute(ViewApiPathAttribute)).filter { p =>
        rootPaths(viewName).exists(rp => rp == p)
      }
    fromAttr
      .orElse(matchedRootPath(viewName, Option(httpReq).map(_.uri.path).orNull))
      .getOrElse(primaryRootPath(viewName))
  }

  /** `app.crud-redirects`: `absolute` uses full view path; `relative` (default) uses last path segment. */
  lazy val crudRedirectsAbsolute: Boolean =
    config.getString("app.crud-redirects").toLowerCase(java.util.Locale.ROOT) match {
      case "absolute" => true
      case "relative" => false
      case other =>
        throw new IllegalArgumentException(
          s"Unsupported app.crud-redirects value '$other', expected 'absolute' or 'relative'")
    }

  private def pathSegmentCount(path: Uri.Path): Int = {
    @annotation.tailrec
    def count(p: Uri.Path, n: Int): Int = p match {
      case Uri.Path.Empty => n
      case Uri.Path.Slash(tail) => count(tail, n)
      case Uri.Path.Segment(_, tail) => count(tail, n + 1)
    }
    count(path, 0)
  }

  /** Format view path for Location / redirect according to [[crudRedirectsAbsolute]].
    * In relative mode, if the original request path is longer than the view path (key in path),
    * prefixes `../` so RFC 3986 resolution against the request URI still targets the view. */
  def redirectPathString(
    path: Uri.Path,
    httpReq: org.apache.pekko.http.scaladsl.model.HttpRequest = null,
  ): String = {
    val raw = path.toString match {
      case s if s.length > 1 && s.endsWith("/") => s.dropRight(1)
      case s => s
    }
    if (crudRedirectsAbsolute) raw
    else {
      val stripped = raw.stripPrefix("/").stripSuffix("/")
      val i = stripped.lastIndexOf('/')
      val lastSeg = if (i < 0) stripped else stripped.substring(i + 1)
      val originalPath =
        Option(httpReq)
          .flatMap(_.attribute(AppQuerease.OriginalRequestUriAttribute))
          .map(_.path)
          .orElse(Option(httpReq).map(_.uri.path))
      val extraKeySegments = originalPath.map { op =>
        math.max(0, pathSegmentCount(op) - pathSegmentCount(path))
      }.getOrElse(0)
      if (extraKeySegments > 0) ("../" * extraKeySegments) + lastSeg
      else lastSeg
    }
  }

  /** Build TresqlUri for view key redirect / Location header
    * (respects `app.crud-redirects` and `app.key-in-query` via [[TresqlUri]]). */
  def redirectTresqlUri(kr: KeyResult, httpReq: org.apache.pekko.http.scaladsl.model.HttpRequest = null): TresqlUri.Uri = {
    val pathStr = redirectPathString(redirectPath(kr.viewName, httpReq), httpReq)
    TresqlUri.Uri(Seq(pathStr), kr.key)
  }

  lazy val routeDefLoader = {
    val actionParser: String => String => Map[String, Any] => Action =
      objectName => dataKey => dataMap => {
        val opParser = new OpParser(objectName, tableMetadata, resourceClassLoader)
        parseOrCacheAction(ViewDefExtrasUtils.getSeq(dataKey, dataMap), opParser)
      }
    new YamlRouteDefLoader(yamlMetadata, actionParser)
  }
  lazy val routeDefs: Seq[RouteDef] = routeDefLoader.routeDefs

  protected def isActionCacheUpdatable: Boolean = false
  /** This cache is updated on view metadata loading if isActionCacheUpdatable */
  protected lazy val actionCache: CacheBase[Action] =
    ActionCache.createCache(ActionCache.loadSerializedCache(resourceLoader), parserCacheSize)

  protected lazy val joinsParserCache: Map[String, Map[String, Exp]] =
    loadJoinsParserCache(resourceLoader)
  override lazy val viewNameToQueryVariablesCache: Map[String, Seq[ast.Variable]] =
    loadViewNameToQueryVariablesCache(resourceClassLoader)

  def toAppViewDefs(mojozViewDefs: Map[String, ViewDef]) = {
    val viewDefs = transformAppViewDefs {
      val inlineViewDefNames =
        mojozViewDefs.values.flatMap { viewDef =>
          viewDef.fields.filter { field =>
            field.type_.isComplexType &&
              field.type_.name == viewDef.name + "_" + field.name // XXX
          }.map(_.type_.name)
        }.toSet
      mojozViewDefs.transform { (_, v) => toAppViewDef(v, isInline = inlineViewDefNames.contains(v.name)) }
    }
    checkInvocations(viewDefs)
    viewDefs
  }

  protected def transformAppViewDefs(viewDefs: Map[String, ViewDef]): Map[String, ViewDef] =
    Option(viewDefs)
      .map(resolveViewDbAccessKeys)
      .orNull

  override def viewNameFromMf[T <: AnyRef](implicit mf: Manifest[T]): String =
    classToViewNameMap.getOrElse(mf.runtimeClass, mf.runtimeClass.getSimpleName)

  def dtoMappingClassName = "dto.DtoMapping"
  def defaultApiRoleName  = "ADMIN"

  lazy val viewNameToClassMap: Map[String, Class[_ <: Dto]] = {
    val objectClass = Class.forName(dtoMappingClassName + "$")
    val module = objectClass.getField("MODULE$").get(objectClass)
    module.getClass.getMethod("viewNameToClass").invoke(module)
      .asInstanceOf[Map[String, Class[_ <: Dto]]]
  }

  lazy val classToViewNameMap: Map[Class[_], String] = viewNameToClassMap.map(_.swap)

  lazy val viewNameToApiKeyFields: Map[String, Seq[FieldDef]] =
    viewNameToKeyFields.map { case (name, fields) => (name, fields.filterNot(_.api.excluded)) }
  lazy val viewNameToApiKeyColNames: Map[String, Seq[String]] =
    viewNameToApiKeyFields.map { case (name, fields) => (name, fields.map(_.name)) }
  lazy val viewNameToApiKeyFieldNames: Map[String, Seq[String]] =
    viewNameToApiKeyFields.map { case (name, fields) => (name, fields.map(_.fieldName)) }

  def splitToLabelAndComments(s: String): (String, String) = {
    def clear(s: String) = Option(s).filter(_ != "").orNull
    def unescape(s: String) = s.replace("--", "-")
    Option(s).map(_.trim.split("(^|\\s+)-(\\s+|$)", 2).toList match {
      case List(label) => (clear(unescape(label)), null)
      case List(label, comments) => (clear(unescape(label)), clear(comments))
      case x => throw new IllegalStateException("impossible: " + x)
    }) getOrElse (null, null)
  }

  def collectViews[A](f: PartialFunction[ViewDef, A]): Iterable[A] = nameToViewDef.values.collect(f)

  protected val handledViewExtras = KnownViewExtras() - KnownViewExtras.QuereaseViewExtrasKey
  protected val handledFieldExtras = KnownFieldExtras() - KnownFieldExtras.QuereaseFieldExtrasKey
  lazy val knownInlineViewExtras = knownViewExtras ++ knownFieldExtras

  protected def isSortableField(viewDef: ViewDef, f: FieldDef) = {
    FieldDefExtrasUtils.getBooleanExtraOpt(viewDef, f, KnownFieldExtras.Sortable) getOrElse {
      if (f.orderBy != null && viewDef.table != null && (
        !f.type_.isComplexType || viewDefOption(f.type_.name).exists { childView =>
          childView.table == null && (childView.joins == null || childView.joins == Nil)
        }
      )) true
      else
      if (f.isExpression || f.isCollection || viewDef.table == null) false
      else f.table == viewDef.table && {
        val td = tableMetadata.tableDef(f.table, viewDef.db)
        td .pk.exists(_.cols(0) == f.name) ||
        td .uk.exists(_.cols(0) == f.name) ||
        td.idx.exists(_.cols(0) == f.name)
      }
      // TODO follow inner joins?
    }
  }

  protected def toAppFieldDef(viewDef: ViewDef, f: FieldDef): FieldDef = {
      import KnownFieldExtras._
      import ViewDefExtrasUtils.getStringSeq
      import FieldDefExtrasUtils._

      val (label, comments) =
        Option(f.comments).map(splitToLabelAndComments).map{
          case (null, c) => (fieldLabelFromName(f), c)
          case lc => lc
        } getOrElse (fieldLabelFromName(f), null)
      val fieldName = f.fieldName
      def isPk = viewDef.table != null &&
        tableMetadata.tableDefOption(viewDef).flatMap(_.pk).map(_.cols).contains(Seq(f.name))

      val fieldApiKnownOps = Set(Readwrite, Readonly, NoInsert, NoUpdate, Excluded)
      val fieldApi = getStringSeq(FieldApi, f.extras) match {
        case api =>
          val ops = api.flatMap(_.trim.split(",").toList).map(_.trim).filter(_ != "").toSet
          val opt = fieldOptionsSelf(f)
          def op(opkey: String) = (ops contains opkey) || api.isEmpty && (opkey match {
            case Excluded => false
            case Readonly => opt != null &&  (opt contains "!")
            case NoInsert => opt != null && !(opt contains "+")
            case NoUpdate => opt != null && !(opt contains "=") || isPk
          })
          val unknownOps = ops -- fieldApiKnownOps
          if (unknownOps.nonEmpty)
            sys.error(
              s"Unknown $FieldApi value(s), viewDef field ${viewDef.name}.${fieldName}, value(s): ${unknownOps.mkString(", ")}")
          val ro = op(Readonly)
          FieldApiOps(
            insertable = !ro && !op(Excluded) && !op(NoInsert),
            updatable  = !ro && !op(Excluded) && !op(NoUpdate),
            excluded   = op(Excluded),
          )
      }

      val required = getBooleanExtraOpt(viewDef, f, Required)
                        .getOrElse(viewDef.table == f.table && !f.nullable && !isPk &&
                                   !fieldApi.readonly && !fieldApi.excluded)
      val sortable = isSortableField(viewDef, f)
      val hiddenOpt = getBooleanExtraOpt(viewDef, f, Hidden)
      val visibleOpt = getBooleanExtraOpt(viewDef, f, Visible)
      if (hiddenOpt.isDefined && visibleOpt.isDefined && hiddenOpt == visibleOpt)
        sys.error(s"Conflicting values of visible and hidden, viewDef field: ${viewDef.name}.${fieldName}")
      val visible = hiddenOpt.map(! _).getOrElse(visibleOpt getOrElse true)

      val knownExtras =
        if (f.type_.isComplexType) knownFieldExtras ++ knownViewExtras ++
          Option(f.extras).map(_.keySet).getOrElse(Set.empty).filter(k =>
            knownPrefixes.exists(k startsWith _ + " ")) // auth can be used as prefix, too
        else knownFieldExtras
      val handledExtras =
        if (f.type_.isComplexType) handledFieldExtras ++ handledViewExtras ++
          Option(f.extras).map(_.keySet).getOrElse(Set.empty).filter(k =>
            knownPrefixes.exists(k startsWith _ + " ")) // auth can be used as prefix, too
        else handledFieldExtras
      val extras =
        Option(f.extras)
          .map(_ -- handledExtras)
          .map { x =>
            val normalizedSwagger =
              f.extras.get(KnownViewExtras.Swagger).map {
                case m: java.util.Map[String @unchecked, _] => Map(KnownViewExtras.Swagger -> MapUtils.javaMapToMap(m))
                case x => Map(KnownViewExtras.Swagger -> x)
              }.getOrElse(Map.empty)
            x ++ normalizedSwagger
          }
          .orNull
      val unknownKeys =
        Option(extras)
          .map(_ -- knownExtras)
          .map(_.keySet.filterNot(_.toLowerCase startsWith "todo"))
          .filterNot(_.isEmpty).orNull
      if (unknownKeys != null)
        sys.error(
          s"Unknown or misplaced properties for viewDef field ${viewDef.name}.${fieldName}: ${unknownKeys.mkString(", ")}")

      import f._
      FieldDef(table, tableAlias, name, alias, options, isOverride, isCollection,
        isExpression, expression, f.saveTo, resolver, nullable,
        type_, enum_, joinToParent, orderBy,
        comments, extras)
      .updateWabaseExtras(_ => AppFieldDef(fieldApi, label, required, sortable, visible))
  }

  protected def toAppViewDef(vd: ViewDef, isInline: Boolean): ViewDef = {
    import KnownViewExtras._
    import ViewDefExtrasUtils._
    val viewDef = toQuereaseViewDef(vd)
    val appFields = viewDef.fields.map(toAppFieldDef(viewDef, _))

    val keyFields = Option(viewDef.keyFields).map(_.map(toAppFieldDef(viewDef, _))).orNull

    import viewDef._
    val (auth, actionAuth) = toAuthAndActionAuth(viewDef, Auth, knownAuthOps)
    if (actionAuth.isEmpty) actionAuthByView.remove(name)
    else actionAuthByView.update(name, actionAuth)

    def badApiStructure = s"Unexpected API methods and roles structure for view ${viewDef.name}"
    val api =
      (getSeq(Api, viewDef.extras).map {
        case m: java.util.Map[_, _] =>
          if (m.size == 1) {
            val entry = m.entrySet.asScala.toList(0)
            s"${entry.getValue.toString} ${entry.getKey.toString}"
          } else sys.error(badApiStructure)
        case x => x.toString
      }).flatMap { s =>
       val parts = s.trim.split("[\\s,]+").toList.filter(_ != "")
       val lastOpt = parts.lastOption
       if (lastOpt.nonEmpty && !lastOpt.exists(knownApiMethods.contains))
          sys.error(badApiStructure)
       parts
      }

    val apiToRoles = api.foldLeft((Map[String, Set[String]](), Set(defaultApiRoleName), true)) {
      case ((apiToRoles, roles, canReset), x) =>
        if (knownApiMethods contains x)
          if (apiToRoles contains x)
                sys.error(s"Duplicate API method definition: ${viewDef.name}.$x")
          else (apiToRoles + (x -> roles), roles, true)
        else if (canReset)
          (apiToRoles, Set(x), false)
        else
          (apiToRoles, roles + x, false)
    }._1

    val limit = getIntExtra(Limit, viewDef) getOrElse 100
    val paths = getStringSeq(Paths, viewDef.extras)
    val explicitDb = getBooleanExtra(ExplicitDb, viewDef)
    val (decoder, maxContentSize) = getStringExtra(Decoder, viewDef)
      .map(parseDecoder(viewDef.name, _)).getOrElse((DefaultDecoder, null))
    val timeout = parseTimeout(viewDef.name, getStringExtra(Timeout, viewDef).orNull)
    val sqlTimeout = parseTimeout(viewDef.name, getStringExtra(SqlTimeout, viewDef).orNull)
    val opParser = new OpParser(viewDef.name, tableMetadata, resourceClassLoader)
    val actions = Action().foldLeft(Map[String, Action]()) { (res, actionName) =>
      val a = parseOrCacheAction(getSeq(actionName, viewDef.extras), opParser)
      if (a.steps.isEmpty) res
      else res + (actionName -> a)
    }
    val maxKeySize            = viewDef.keyFieldNames.size
    val hasFullKeyOps         = fullKeyOps.exists(apiToRoles.contains)
    val (minKeySizeForCollection, maxKeySizeForCollection) =
      if  (!hasFullKeyOps || viewDef.minSearchKeyFieldCount != maxKeySize)
           (viewDef.minSearchKeyFieldCount,
            if (hasFullKeyOps) math.max(0, maxKeySize - 1) else maxKeySize)
      else (0, 0)

    val extras =
      Option(viewDef.extras)
        .map(_ -- handledViewExtras)
        .map(_.filterNot(e => knownPrefixes.exists(e._1 startsWith _ + " "))) // auth can be used as prefix, too
        .map { x =>
          val normalizedSwagger =
            viewDef.extras.get(KnownFieldExtras.Swagger).map {
              case m: java.util.Map[String @unchecked, _] => Map(KnownFieldExtras.Swagger -> MapUtils.javaMapToMap(m))
              case x => Map(KnownFieldExtras.Swagger -> x)
            }.getOrElse(Map.empty)
          x ++ normalizedSwagger
        }
        .orNull
    val unknownKeys =
      Option(extras)
        .map(_ -- (if (isInline) knownInlineViewExtras else knownViewExtras))
        .map(_.keySet.filterNot(_.toLowerCase startsWith "todo"))
        .filterNot(_.isEmpty).orNull
    if (unknownKeys != null)
      sys.error(
        s"Unknown properties for viewDef ${viewDef.name}: ${unknownKeys.mkString(", ")}")

    ViewDef(name, db, table, tableAlias, column, distinct, joins, filter,
      viewDef.groupBy, viewDef.having, orderBy, extends_,
      comments, appFields, viewDef.saveTo, extras)
      .updateExtras(_.copy(keyFields = keyFields))
      .updateWabaseExtras(_ =>
        AppViewDef(limit, paths, explicitDb, decoder, maxContentSize, timeout, sqlTimeout,
          auth, apiToRoles, actions, Map.empty, minKeySizeForCollection, maxKeySizeForCollection))
  }

  /** Step-only auth (`auth count`, `auth upsert`, `auth update+`, `auth head`, …) and
    * unqualified `auth`. Step-only expressions are not copied into [[AuthFilters]]. */
  private val actionAuthByView =
    scala.collection.concurrent.TrieMap.empty[String, Map[String, Seq[String]]]

  /** Expressions of one step-only auth specifier for `viewName`. */
  protected def actionAuthExpressions(viewName: String, actionName: String): Seq[String] =
    actionAuthByView.get(viewName).flatMap(_.get(actionName)).getOrElse(Nil)

  /** Unqualified `auth` expressions. Already included in the persistence filters, so the auth
    * step adds them only for actions that do not read those filters. */
  private def unqualifiedAuthExpressions(viewName: String): Seq[String] =
    actionAuthByView.get(viewName).flatMap(_.get(UnqualifiedAuthOp)).getOrElse(Nil)

  /** Auth expressions for an action name. Unqualified `auth` applies to every action.
    * `save` uses expressions shared by insert and update (`auth` and `auth save`).
    * `upsert` uses that intersection plus `auth upsert`.
    * `list` uses list auth. `count` uses list auth plus `auth count`.
    * `update+` uses update auth plus `auth update+`.
    * `head`, `options`, `post`, `put`, `new` and `job` use unqualified `auth` plus their own specifier.
    * Override to change which expressions are checked; persistence filters are unaffected. */
  protected def authExpressions(actionName: String, auth: AuthFilters, viewName: String): Seq[String] = {
    import Action._
    val sharedSave = {
      val updateAuth = auth.forUpdate.toSet
      auth.forInsert.filter(updateAuth)
    }
    val exprs = actionName match {
      case Get => auth.forGet
      case List => auth.forList
      case Count => auth.forList ++ actionAuthExpressions(viewName, Count)
      case Insert => auth.forInsert
      case Update => auth.forUpdate
      case UpdatePlus => auth.forUpdate ++ actionAuthExpressions(viewName, UpdatePlus)
      case Delete => auth.forDelete
      case Save => sharedSave
      case Upsert => sharedSave ++ actionAuthExpressions(viewName, Upsert)
      case _ => unqualifiedAuthExpressions(viewName) ++ actionAuthExpressions(viewName, actionName)
    }
    exprs.filter(_ != null).map(_.trim).filter(_.nonEmpty)
  }

  override protected def keyFields(view: ViewDef): Seq[FieldDef] =
    Option(view.keyFields).getOrElse(super.keyFields(view).map { f =>
      if (f.extras != null && f.extras.contains(WabaseFieldExtrasKey)) f
      else toAppFieldDef(view, f)
    })

  override protected def serializedCaches: Map[String, Array[Byte]] = {
    import io.bullet.borer._
    val joinData: Map[String, Map[String, Exp]] =
      joinsParser.asInstanceOf[TresqlJoinsParser].dbToCompilerAndCache.map {
        case (db, (_, c)) => Option(db).getOrElse("null") -> c.map(_.toMap).getOrElse(Map[String, Exp]())
      }

    import CacheIo.expCodec
    val serializedJoins = Map(JoinsCompilerCacheName -> Cbor.encode(joinData).toByteArray)

    val serializedQeParserCache = parser.cache.map { cache =>
      Map(AppQuereaseParserCacheName -> Cbor.encode(cache.toMap).toByteArray)
    }.getOrElse(Map.empty)

    super.serializedCaches ++
      serializedQeParserCache ++
      ActionCache.serializeCache(actionCache) ++
      serializedJoins
  }

  protected def createJoinsParserCache(db: String): Option[Cache] =
    joinsParserCacheFactory(joinsParserCache, parserCacheSize)(db)

  private def resolveDbAccessKeys(
    action: String, name: String,
    viewDefs: Map[String, ViewDef],
    fun: (=>StepTresqlTraverser[Seq[DbAccessKey]]) => State[Seq[DbAccessKey]] => State[Seq[DbAccessKey]]
  ): State[Seq[DbAccessKey]] = {
    lazy val opTresqlTrav: OpTresqlTraverser[Seq[DbAccessKey]] =
      opTresqlTraverser(opTresqlTrav, stepTresqlTrav)(state => {
        case Action.Db(action, _, dbs) =>
          traverseAction(action)(stepTresqlTrav)(state.copy(value = state.value ++ dbs))
      })

    lazy val stepTresqlTrav: StepTresqlTraverser[Seq[DbAccessKey]] =
      stepTresqlTraverser(opTresqlTrav, stepTresqlTrav)(state => {
        case Validations(_, _, dbkey) => state.copy(value = state.value ++ dbkey.toList)
        case Action.Auth =>
          // |db: inside auth expressions; do not build the auth query here (nameToViewDef is initializing)
          val dbPrefix = """\|(\w+):""".r
          val dbs = state.viewDefs.get(state.name).toList.flatMap { vd =>
            authExpressions(state.action, vd.auth, state.name).flatMap { e =>
              dbPrefix.findAllMatchIn(e).map(m => DbAccessKey(m.group(1))).toList
            }
          }
          state.copy(value = state.value ++ dbs)
      })

    val state = State[Seq[DbAccessKey]](action, name, viewDefs,
      tresqlExtractor = dbKeys => tresql => dbKeys ++ tresql.dbs
        .filter(_.db != null).map(d => DbAccessKey(d.db)),
      viewExtractor = dbkeys => vd =>
        dbkeys ++ (if (vd.db != null) Seq(DbAccessKey(vd.db)) else Nil),
      processed = Set(), value = Nil
    )
    fun(stepTresqlTrav)(state)
  }

  protected def resolveViewDbAccessKeys(
    viewDefs: Map[String, ViewDef],
  ): Map[String, ViewDef] = {
    viewDefs.transform { case (viewName, viewDef) =>
      import Action._
      import TresqlExtraction._
      val actionToDbAccessKeys = Action().map { case action =>
        val action_ = viewDef.actions.get(action).map(_ => action).getOrElse(action match {
          case Action.Insert | Action.Update | Action.Upsert if (viewDef.actions.get(Action.Save).nonEmpty) =>
            Action.Save
          case _ =>
            action
        })
        val st = resolveDbAccessKeys(action_, viewName, viewDefs, processView[Seq[DbAccessKey]])
        val dbkeys = st.value.distinct
        (action, dbkeys)
      }.toMap
      viewDef.updateWabaseExtras(_.copy(actionToDbAccessKeys = actionToDbAccessKeys))
    }
  }

  protected def checkInvocations(viewDefs: Map[String, ViewDef]): Unit = {
    if (checkInvocations) {
      lazy val opTrav: OpTraverser[Unit] =
        Action.opTraverser(opTrav, stepTrav)(_ => {
          case Action.Invocation(cn, fn, args, _) =>
            getObjAndFunction(cn, fn)
            args foreach opTrav(())
        })
      lazy val stepTrav: StepTraverser[Unit] =
        Action.stepTraverser(opTrav, stepTrav)(_ => PartialFunction.empty)
      viewDefs.foreach { case (viewName, viewDef) =>
        viewDef.actions.foreach { case (actionName, action) =>
          try Action.traverseAction(action)(stepTrav)(()) catch {
            case NonFatal(e) => throw new RuntimeException(
              s"Unable to resolve invocation in $viewName.$actionName: '${e.getMessage}'", e
            )
          }
        }
      }
    }
  }

  protected def parseOrCacheAction(stepData: Seq[Any], opParser: OpParser): Action = {
    val objectHash = AppMetadata.sha256(Map(opParser.viewName -> stepData))
    actionCache.get(objectHash).getOrElse {
      val act = parseAction(objectHash, stepData, opParser)
      checkRethrowScope(opParser.viewName, act)
      if (isActionCacheUpdatable) actionCache.put(objectHash, act)
      act
    }
  }

  /** 'rethrow' has no Throwable to rethrow unless it is inside 'recover' step action,
    * so such actions are rejected at parsing stage. State of traversal indicates whether
    * 'recover' step action is being traversed. */
  protected def checkRethrowScope(viewName: String, action: Action): Unit = {
    import Action._
    def opTrav: OpTraverser[Boolean] = opTraverser(opTrav, stepTrav) { inRecover => {
      case Throw(null) if !inRecover =>
        sys.error(s"'$viewName' parsing error. 'rethrow' must be inside '$RecoverKey' step action, " +
          s"use 'throw <expression>' to fail action with Throwable or message returned by expression")
    }}
    def stepTrav: StepTraverser[Boolean] = stepTraverser(opTrav, stepTrav) { inRecover => {
      case s: Recover =>
        traverseAction(s.action)(stepTrav)(true)
        inRecover // restore state for steps following 'recover' step
    }}
    traverseAction(action)(stepTrav)(false)
  }

  /** `msg multi send` block - source operation steps followed by `to` block with destinations - `msg send`
    * operations (operation optional, see [[OpParser.parseMsgSendDestination]]) without `restart`.
    */
  protected def msgMultiSendBlock(
    objectName: String,
    op: Action.MsgMultiSend,
    block: List[Any],
    opParser: OpParser,
  ): Action.MsgMultiSend = {
    def error(msg: String) = sys.error(s"'$objectName' parsing error. msg multi send $msg")
    def isMsgSend(s: String) = s.matches("(?s)\\s*msg\\s+send\\b.*")
    def destination(d: Any): (Action.Step, String) = {
      val (src, send): (String, Action.MsgSend) = d match {
        case s: String if isMsgSend(s) => (s, opParser.parseMsgSendDestination(s, isBlock = false))
        case jm: java.util.Map[String@unchecked, _] if jm.size == 1 => jm.asScala.head match {
          case (s, al: java.util.List[_]) if isMsgSend(s) =>
            (s, opParser.parseMsgSendDestination(s, isBlock = true)
              .copy(action = parseAction(objectName, al.asScala.toList, opParser)))
          case (s, _) => error(s"destination must be msg send operation, found: $s")
        }
        case x => error(s"destination must be msg send operation, found: $x")
      }
      if (send.restart != null) error(s"destination must not have 'restart' - specify it on msg multi send: $src")
      (Action.Evaluation(None, Nil, send), src)
    }
    block.lastOption match {
      case Some(jm: java.util.Map[String@unchecked, _]) if jm.size == 1 && jm.containsKey("to") =>
        if (block.size < 2) error("requires source operation steps before 'to' block")
        val dests = jm.get("to") match {
          case al: java.util.List[_] if !al.isEmpty => al.asScala.toList
          case _ => error("'to' block requires msg send destinations")
        }
        op.copy(action = parseAction(objectName, block.init, opParser), destinations = Action(dests.map(destination)))
      case _ => error("block must end with 'to' block with msg send destinations")
    }
  }

  protected def parseAction(objectName: String, stepData: Seq[Any], opParser: OpParser): Action = {
    // matches - 'validations validation_name [db:cp]'
    val validationRegex = new Regex(s"(?U)${Action.ValidationsKey}(?:\\s+(\\w+))?(?:\\s+\\[(?:\\s*(\\w+)?\\s*(?::\\s*(\\w+)\\s*)?)\\])?")
    import ViewDefExtrasUtils._
    val steps = stepData.map { step =>
      def parseStep(anyStep: Any): (Action.Step, String) = {
        anyStep match {
          case s: String => (opParser.parseStep(s), s)
          case n: java.lang.Number => (opParser.parseStep(n.toString), n.toString)
          case b: java.lang.Boolean => (opParser.parseStep(b.toString), b.toString)
          case null => (opParser.parseStep("null"), "null")
          case jm: java.util.Map[String, Any]@unchecked if jm.size() == 1 =>
            val m = jm.asScala.toMap
            val (operationString, value) = m.head
            if (validationRegex.pattern.matcher(operationString).matches()) {
              val validationRegex(vn, db, cp) = operationString: @unchecked
              val validations = getSeq(operationString, m).map(_.toString)
              (Action.Validations(
                Option(vn),
                validations,
                if (db == null) None else Option(DbAccessKey(db))
              ), "validation" + Option(vn).map(n => s" [$n]").mkString)
            } else {
              value match {
                case jm: java.util.Map[String@unchecked, _] =>
                  // may be 'if', 'foreach', 'db ...' step
                  parseStep(jm)
                case al: java.util.ArrayList[_] if operationString == Action.RecoverKey =>
                  // 'recover' step - handles failure of preceding steps of enclosing block
                  (Action.Recover(parseAction(objectName, al.asScala.toList, opParser)), operationString)
                case al: java.util.ArrayList[_] =>
                  // 'if', 'foreach', 'db ...' step
                  def pa = parseAction(objectName, al.asScala.toList, opParser)
                  def addBlock(op: Action.Op) = op.asInstanceOf[Action.BlockOp] match {
                    case bl: Action.If      => if (bl.action == null) bl.copy(action = pa) else bl.copy(elseAct = pa)
                    case bl: Action.Foreach => bl.copy(action = pa)
                    case bl: Action.Db      => bl.copy(action = pa)
                    case bl: Action.MsgSend => bl.copy(action = pa)
                    case bl: Action.MsgMultiSend => msgMultiSendBlock(objectName, bl, al.asScala.toList, opParser)
                    case bl: Action.Else    => bl.copy(action = pa)
                    case bl: Action.Block   => bl.copy(action = pa)
                    case null               => Action.Block(pa)
                  }
                  val step = opParser.parseStep(operationString, isBlock = true) match {
                    case st: Action.Evaluation  => st.copy(op     = addBlock(st.op))
                    case st: Action.SetEnv      => st.copy(value  = addBlock(st.value))
                    case st: Action.Return      => st.copy(value  = addBlock(st.value))
                    case st                     => sys.error(s"Unexpected operation: $operationString")
                  }
                  (step, operationString)
                case _ => // the same as evaluation step like <variable_name> = <expression>
                  (opParser.parseStep(s"$operationString = $value"), s"$operationString = $value")
              }
            }
          case x =>
            sys.error(s"'$objectName' parsing error. Unable to parse value: '$x'")
        }
      }
      parseStep(step)
    }.toList
    //coalesce else op into if
    def stepOp(step: Action.Step): Action.Op = step match {
      case Action.Evaluation(_, _, op) => op
      case Action.SetEnv(_, _, op, _)  => op
      case Action.Return(_, _, op)     => op
      case _                           => null
    }
    def stepWithOp(step: Action.Step, op: Action.Op): Action.Step = step match {
      case st: Action.Evaluation => st.copy(op    = op)
      case st: Action.SetEnv     => st.copy(value = op)
      case st: Action.Return     => st.copy(value = op)
      case st                    => st
    }
    val coalesced_block_steps = if (steps.isEmpty) Nil else
      (steps.tail.foldLeft(steps.head -> List[(Action.Step, String)]()) { case ((prev_st, r), (s, src)) =>
        // merge current step block op into previous step op, current step is dropped
        def coalesce(keyword: String, mustFollow: String)(merge: PartialFunction[Action.Op, Action.Op]) = {
          val (p, psrc) = prev_st
          val pop = stepOp(p)
          if (merge.isDefinedAt(pop)) (null, (stepWithOp(p, merge(pop)), psrc) :: r)
          else sys.error(s"$keyword statement must follow $mustFollow statement, instead found '$p'")
        }
        s match {
          case Action.Evaluation(_, _, elseOp: Action.Else) =>
            coalesce("else", "if") { case ifOp: Action.If => ifOp.copy(elseAct = elseOp.action) }
          case _ => ((s, src), if (prev_st != null) prev_st :: r else r)
        }
      } match {
        case (null, r) => r
        case (x, r) => x :: r
      }).reverse
    // 'recover' step must have steps to guard, otherwise it can never be executed
    coalesced_block_steps.map(_._1) match {
      case (_: Action.Recover) :: _ =>
        sys.error(s"'$objectName' parsing error. '${Action.RecoverKey}' must not be the first step of a block")
      case stepList => stepList.sliding(2).foreach {
        case List(_: Action.Recover, _: Action.Recover) =>
          sys.error(s"'$objectName' parsing error. '${Action.RecoverKey}' must not follow another " +
            s"'${Action.RecoverKey}' step")
        case _ =>
      }
    }
    Action(coalesced_block_steps)
  }

  protected def parseDecoder(viewName: String, decStr: String): (RequestDecoder, jLong) = {
    val decPattern = new Regex(s"(none|default|${OpParser.InvocationRegex})(.*)")
    if (decPattern.pattern.matcher(decStr).matches()) {
      val decPattern(dec, _, size) = decStr: @unchecked
      (dec match {
        case "default" => DefaultDecoder
        case "none" => NoneDecoder
        case x =>
          val idx = x.lastIndexOf('.')
          CustomDecoder(x.substring(0, idx), x.substring(idx + 1))
      }, if (size.trim.isEmpty) null else {
        val propName = s"wabase.$viewName.upload.size.limit"
        val cf = ConfigFactory.parseString(s"$propName = ${size.trim}").withFallback(config).resolve()
        cf.getBytes(propName)
      })
    } else throw new IllegalArgumentException(s"Decoder string does not match pattern: " +
    s"<none|default|<custom function>> [<max content size>]")
  }

  protected def parseTimeout(viewName: String, timeoutStr: String): FiniteDuration = {
    if (timeoutStr == null) null
    else {
      val propName = s"wabase.$viewName.timeout"
      val d = ConfigFactory.parseString(s"$propName = $timeoutStr").withFallback(config).resolve()
        .getDuration(propName)
      FiniteDuration(d.toSeconds, TimeUnit.SECONDS)
    }
  }

  val AppQuereaseParserCacheName  = "app-querease-parser-cache.cbor"
  override protected def createParserCache: Option[Cache] = {
    def loadAppQuereaseParserCache(getResourceAsStream: String => InputStream): Map[String, Exp] = {
      val res = getResourceAsStream(s"/$AppQuereaseParserCacheName")
      if (res == null) {
        logger.debug(s"No app querease parser cache resource - '/$AppQuereaseParserCacheName' found")
        Map()
      } else {
        import io.bullet.borer._
        import CacheIo.expCodec
        val cache = try Cbor.decode(res).to[Map[String, Exp]].value catch {
          case NonFatal(e) => throw new RuntimeException(
            s"Error reading parsed view cache from /$AppQuereaseParserCacheName. " +
              s"Please delete file explicitly or by calling 'sbt clean'", e)
        }
        logger.debug(s"App querease parser cache loaded for ${cache.size} expressions")
        cache
      }
    }
    val cache = new SimpleCache(parserCacheSize)
    cache.load(loadAppQuereaseParserCache(resourceLoader))
    Some(cache)
  }

  private val vname = "[_\\p{IsLatin}][_\\p{IsLatin}0-9]*"
  private val ContainsOpFilterDef = s"^.*%~+%\\s*:($vname)\\??$$".r
  private val EndsWithOpFilterDef = s"^.*%~+\\s*:($vname)\\??$$".r
  private val StartsWithOpFilterDef = s"^.*~+%\\s*:($vname)\\??$$".r
  def filterFieldLabel(name: String, colLabel: String, filterType: FilterType): FilterLabel = {
    import org.mojoz.querease.FilterType._
    filterType match {
      case ComparisonFilter(col, op, name, opt) =>
        op match {
          // TODO more operators?
          case "%~~~%" | "%~~%" | "%~%" => FilterLabel(colLabel, "contains")
          case "%~~~" | "%~~" | "%~" => FilterLabel(colLabel, "ends with")
          case "~~~%" | "~~%" | "~%" => FilterLabel(colLabel, "begins with")
          case _ => FilterLabel(colLabel, null)
        }
      case IntervalFilter(nameFrom, optFrom, opFrom, col, opTo, nameTo, optTo) =>
        if (name == nameFrom) FilterLabel(colLabel.replace(" from", ""), "from")
        else if (name == nameTo) FilterLabel(colLabel.replace(" to", ""), "to")
        else FilterLabel(colLabel, null)
      case OtherFilter(fExpr) => fExpr match {
        case ContainsOpFilterDef(vName) if vName == name => FilterLabel(colLabel, "contains")
        case EndsWithOpFilterDef(vName) if vName == name => FilterLabel(colLabel, "ends with")
        case StartsWithOpFilterDef(vName) if vName == name => FilterLabel(colLabel, "begins with")
        case _ => FilterLabel(colLabel, null)
      }
      case _ => FilterLabel(colLabel, null)
    }
  }
  def filterToParameterNamesAndCols(filter: FilterType): Seq[(String, String)] = filter match {
    case BooleanFilter(b) =>
      Nil
    case IdentFilter(col, name, opt) =>
      Seq(name -> col)
    case ComparisonFilter(col, op, name, opt) =>
      Seq(name -> col)
    case IntervalFilter(nameFrom, optFrom, opFrom, col, opTo, nameTo, optTo) =>
      Seq(nameFrom -> col, nameTo -> col)
    case RefFilter(col, name, opt, refViewName, refFieldName, refCol) =>
      Seq(name -> col)
    case OtherFilter(_) =>
      Nil
    case _ =>
      Nil
  }
  def filterToParameterNames(filter: FilterType): Seq[String] = filter match {
    case BooleanFilter(b) =>
      Nil
    case IdentFilter(col, name, opt) =>
      Seq(name)
    case ComparisonFilter(col, op, name, opt) =>
      Seq(name)
    case IntervalFilter(nameFrom, optFrom, opFrom, col, opTo, nameTo, optTo) =>
      Seq(nameFrom, nameTo)
    case RefFilter(col, name, opt, refViewName, refFieldName, refCol) =>
      Seq(name)
    case OtherFilter(fExpr) =>
      parser.extractVariables(fExpr)
        .map(_.variable)
    case _ =>
      Nil
  }
  private val filterParametersParserCache = new SimpleCache(parserCacheSize)
  def filterParameters(view: ViewDef): Seq[FilterParameter] = {
    def fieldNameToLabel(n: String) =
      n.replace("_", " ").capitalize
    val v = view
    val hasTableOrJoins = v.table != null || v.joins != null && v.joins.nonEmpty
    if (v.apiMethodToRoles != null && v.apiMethodToRoles.nonEmpty &&
          (hasTableOrJoins || Option(v.filter).getOrElse(Nil).nonEmpty)) {
      val filters =
        Option(v.filter).getOrElse(Nil) flatMap { f =>
          analyzeFilter(f, v, v.tableAlias)
        }

      // TODO duplicate code, reuse querease code!
      def simpleName(name: String) = if (name == null) null else name.lastIndexOf('.') match {
        case -1 => name
        case  i => name.substring(i + 1)
      }
      def tailists[B](l: List[B]): List[List[B]] =
        if (l.isEmpty) Nil else l :: tailists(l.tail)
      val (needsBaseTable, parsedJoins) =
        Option(v.joins)
          .map(joins =>
            Try(joinsParser(v.db, null, joins)).toOption
              .map(joins => (false, joins))
              .getOrElse((true, joinsParser(v.db, tableAndAlias(v), joins))))
          .getOrElse((false, Nil))
      val joinAliasToTables: Map[String, Set[String]] =
        parsedJoins.map(j => Option(j.alias).getOrElse(j.table) -> j.table).toSet
          .filter(_._1 != null)
          .flatMap { case (n, t) => tailists(n.split("\\.").toList).map(_.mkString(".") -> t) }
          .groupBy(_._1)
          .map { kkv => kkv._1 -> kkv._2.map(_._2).toSet }
      val baseQualifier = baseFieldsQualifier(view)
      val aliasToTable = collection.mutable.Map[String, String]()
      if (baseQualifier != null) {
        if (view.table != null)
          // FIXME exclude clashing simple names from different qualified names!
          aliasToTable += (baseQualifier -> view.table)
          aliasToTable += (simpleName(baseQualifier) -> view.table)
      }
      aliasToTable ++= joinAliasToTables.filter(_._2.size == 1).map { case (n, t) => n -> t.head }
      // -----------------------------------------

      val parameterNameToCol =
        filters.flatMap(filterToParameterNamesAndCols).toMap
      val parameterNameToFilterType =
        filters.flatMap(filter => filterToParameterNames(filter).map(_ -> filter)).toMap
      val allVariables =
        viewNameToQueryVariablesCache.getOrElse(v.name, {
          val q =
            if (hasTableOrJoins) queryStringAndParams(v, Map.empty)._1
            else                 s"null${where(v, null)}"
          new QueryParser(macroResources, filterParametersParserCache).extractVariables(q)
        })
      // TODO? fromAndPathToAlias(v): (String, Map[List[String], String])
      val groupedVariables = allVariables.groupBy(_.variable)
      allVariables
        .map(_.variable)
        .distinct
        .map(name => groupedVariables(name).maxBy(_.opt))
        .map { v =>
          val colQName = parameterNameToCol.getOrElse(v.variable, "")
          val filterType = parameterNameToFilterType.get(v.variable).orNull
          val refViewName = Option(filterType).map {
            case RefFilter(col, name, opt, refViewName, refFieldName, refCol) => refViewName
            case _ => null
          }.orNull
          val tableAlias =
            if (colQName.indexOf(".") > 0)
              colQName.substring(0, colQName.indexOf("."))
            else Option(view.tableAlias).getOrElse(view.table)
          val colName =
            if (colQName.indexOf(".") > 0)
              colQName.substring(colQName.indexOf(".") + 1)
            else colQName
          val col = aliasToTable
            .get(tableAlias)
            .map(tableName => tableMetadata.tableDefOption(tableName, view.db).map(_.cols) getOrElse Nil)
            .flatMap(_.find(_.name == colName))
            .orNull
          val name = v.variable
          val conventionsType =
            metadataConventions.typeFromExternal(name, None)
          val table = aliasToTable.getOrElse(tableAlias, null)
          val label = Option(col)
            .map(_.comments)
            .filter(_ != null)
            .filter(_ != "")
            .map(splitToLabelAndComments(_)._1)
            .filter(_ != null)
            .orElse(Option(fieldNameToLabel(name)))
            .map(filterFieldLabel(name, _, filterType))
            .orNull
          val nullable = v.opt
          val required = !v.opt
          val type_ = Option(col)
            .filter { col =>
              filterType.isInstanceOf[IdentFilter] ||
              filterType.isInstanceOf[ComparisonFilter] ||
              filterType.isInstanceOf[IntervalFilter]
            }
            .map(_.type_)
            .getOrElse(conventionsType)
          val enum_ = Option(col).map(_.enum_).orNull
          FilterParameter(name, table, label, nullable, required, type_, enum_, refViewName, filterType)
        }
    } else Nil
  }
}

class OpParser(val viewName: String, tmd: TableMetadata, cl: ClassLoader)
  extends TresqlUriParsers { self =>
  import AppMetadata.Action._
  import AppMetadata.Action

  /** View action must be end with whitespace regexp so that no match is if space(s) is omitted between action and
    * view name since spaces are eliminated at the beginning of input before applying parser */
  val ActionRegex = new Regex(Action().map(a => if (a == Action.Job) JobCall else a)
    .mkString("(?U)(", "|", """)(?=\s+)"""))
  val ViewNameRegex = "(?U)\\w+".r
  val ConfPropRegex = """\p{javaJavaIdentifierStart}\p{javaJavaIdentifierPart}*(?:[.-]\p{javaJavaIdentifierStart}\p{javaJavaIdentifierPart}*+)*""".r
  /** Name of configured resource - http client, file streamer, messaging provider */
  val ResourceNameRegex = """\w+(-\w+)*""".r
  val RedirectOpRegex = """redirect\s+""".r
  val RedirectToKeyRegex = """[_\p{IsLatin}][_\p{IsLatin}0-9]*$""".r

  def parseStep(step: String): Step = parseStep(step, isBlock = false)

  def parseStep(step: String, isBlock: Boolean): Step =
    phrase(this.step(isBlock))(new scala.util.parsing.input.CharSequenceReader(step)) match {
      case Success(r, _) => r
      case x => sys.error(x.toString)
    }

  def step(isBlock: Boolean): Parser[Step] = { // returns Parser not MemParser because is dependant on parameter
    def op: Parser[Op] = if (isBlock) blockOp else operation
    def opWithOptVarTransforms: Parser[(List[VariableTransform], Op)] = {
      def value: Parser[ast.Exp] = (variable | const | "this") ^^ {
        case "this" => ast.Ident("this" :: Nil)
        case e: ast.Exp => e
        case other => sys.error(s"Unexpected value expression: $other")
      }
      def val_concat: Parser[List[ast.Exp]] = rep1sep(value, "++")
      def varTransform: Parser[(Option[String], List[ast.Exp])] = {
        (variable | "this" | ("(" ~> qualifiedIdent ~ "=" ~ val_concat <~ ")")) ^^ {
          case v: Variable => (None, v :: Nil)
          case "this" => (None, ast.Ident("this" :: Nil) :: Nil)
          case (v1: ast.Ident) ~ _ ~ (vc: List[ast.Exp@unchecked]) => (Option(v1.tresql), vc)
          case other => sys.error(s"Unexpected variable transform: $other")
        }
      } named "vars-transform"
      def tupleToVarTransform(t: (Option[String], List[ast.Exp])) =
        VariableTransform(ValueConcats(t._2), t._1)
      def varsTransformsOrVar: Parser[Op] = rep1sep(varTransform, "+") <~
        "$".r /*end of input*/ ^^ {
          case (None, ast.Ident("this" :: Nil) :: Nil) :: Nil => This()
          case (None, v :: Nil) :: Nil => Tresql(v.tresql)
          case vts => VariableTransforms(vts map tupleToVarTransform)
        } named "vt-or-v"
      def opWithVarsTransforms: Parser[(List[VariableTransform], Op)] = {
        def varsTransforms: Parser[VariableTransforms] =
          rep1sep(varTransform, "+") ^^
            (vts => VariableTransforms(vts map tupleToVarTransform)) named "vars-transforms"
        ((varsTransforms <~ "->") ~ op) ^^ {
          case ovts ~ op => ovts.transforms -> op
        } named "op-with-vars-transforms"
      }
      (opWithVarsTransforms |
        ((varsTransformsOrVar | op) ^^ (Nil -> _))) named "op-with-opt-vts"
    }
    def setEnvOrReturn: Parser[Step] = {
      (("(setenv|addenv|return)\\b".r ~ opWithOptVarTransforms) ^^ {
        case cmd ~ step =>
          val (transforms, op) = step
          if (cmd == "setenv" || cmd == "addenv") SetEnv(None, transforms, op, add = cmd == "addenv")
          else Return(None, transforms, op)
      }) named "set-env-or-return"
    }

    def removeVar: Parser[RemoveVar] = ((ident | stringLiteral) <~ "-=") ^^ {
      v => RemoveVar(Option(v))
    } named "remove-var"

    /** One step 'recover' step, i.e. "recover 'from recover'". Equivalent of 'recover' block op with
      * single step action. */
    def recoverStep: Parser[Recover] =
      ("recover\\b".r ~> actionFromOp) ^^ (Recover(_)) named "recover-step"

    /** Whole step `auth`. Placed before evaluation so `auth = ...` and `author` stay evaluations. */
    def authStep: Parser[Step] =
      (s"${AuthKey}\\s*$$".r ^^^ Auth) named "auth-step"

    def evaluation: Parser[Evaluation] =
      (opt(varName <~ "=") ~ opWithOptVarTransforms) ^^ {
        case variable ~ tr_op =>
          Evaluation(variable, tr_op._1, tr_op._2)
      } named "evaluation"
    def namedBlock(isBlock: Boolean): Parser[Evaluation] =
      (if (isBlock) varName ^^ { n => Evaluation(Option(n), Nil, null) }
      else failure("Not block")) named "named-block"
    (removeVar | setEnvOrReturn | recoverStep | authStep | evaluation | namedBlock(isBlock)) named "step"
  }

  /** Variable name. Accepts quoted names so that keywords and non-ident names can be assigned,
   * mirroring tresql variable reference, i.e. `'my-key' = ...` is readable as `:'my-key'`. */
  def varName: MemParser[String] = rep1sep(ident | stringLiteral, ".") ^? ({
    case segs if !segs.exists(_.contains(".")) => segs.mkString(".")
  }, segs => s"Variable name segment must not contain '.': ${segs.mkString(".")}"
  ) named "var-name"

  def parseOperation(op: String): Op =
    phrase(operation)(new scala.util.parsing.input.CharSequenceReader(op)) match {
      case Success(r, _) => r
      case x => sys.error(x.toString)
    }

  /** Parses `msg multi send` destination - `msg send` with optional operation, or block header (`msg send ...:`)
    * whose operation is the block.
    */
  def parseMsgSendDestination(dest: String, isBlock: Boolean): MsgSend =
    phrase(if (isBlock) msgSendBlockOp else msgSendDestinationOp)(
      new scala.util.parsing.input.CharSequenceReader(dest)) match {
      case Success(r, _) => r
      case x => sys.error(x.toString)
    }

  // operation parsers
  def tresqlOp: MemParser[Tresql] = opt(opResultType) ~ expr ^^ { case rt ~ e =>
    val te = transformer {
      case f@ast.Fun("build_cursors",
        (o@ast.Obj(ast.Ident("this" :: Nil), _, _, _, _)) :: tail, false, None, None
      ) => f.copy(parameters = o.copy(obj = ast.Ident(viewName :: Nil)) :: tail)
    }(e)
    val dbs = traverser(dbExtractor)(Nil)(e)
    Tresql(te.tresql, dbs, rt)
  } named "tresql-op"
  def viewOp: MemParser[ViewCall] = opt(opResultType) ~ ActionRegex ~ ViewNameRegex ~ opt(operation) ^^ {
    case rt ~ action ~ view ~ op => ViewCall(action, view, op.orNull, rt)
  }  named "view-op"
  def uniqueOp: MemParser[Unique] = opt(opResultType) ~ ("(unique_opt|unique)\\b".r ~ operation) ^^ {
    case rt ~ (mode ~ op) => Unique(op, mode == "unique_opt", rt)
  } named "unique-op"
  def invocationOp: MemParser[Invocation] = Parser { in =>
    val p = opt(opResultType) ~ OpParser.InvocationRegex ~
      opt("(" ~> rep1sep(operation, ",") <~ ")") ~ opt(operation)
    p(in) match {
      case Success(rt ~ res ~ args ~ arg, next) =>
        def resolveFunction(name: String) = try {
          val (cn, fn) = classNameFunctionNameNoCheck(name, cl)
          Success(Action.Invocation(cn, fn, args.getOrElse(Nil) ++ arg.toList, rt), next)
        } catch {
          case NonFatal(_) => Failure(s"Function not found: $name", next)
        }
        resolveFunctionAliasOpt(res, cl)   // if function alias found resolve function
          .map(resolveFunction)
          .orElse(tmd.tableDefOption(res, null) // if table def found return failure - function not found
            .map(_ => Failure(s"Function not found: $res", next)))
          .getOrElse(resolveFunction(res))      // resolve function
      case e: NoSuccess => e
    }
  } named "invocation-op"
  def resourceOp: MemParser[Resource] = "resource\\s+".r ~> tresqlOp ~ opt(tresqlOp) ^^ {
    case nameTresql ~ ctTresql => Resource(nameTresql, ctTresql.orNull)
  } named "resource-op"
  def fileOp: MemParser[File] = opt(opResultType) ~
    ("file\\s+".r ~> resourceName ~ tresqlOp) ^^ {
    case conformTo ~ (fileStreamer ~ e) => File(e, conformTo, fileStreamer.orNull)
  } named "file-op"
  def toFileOp: MemParser[ToFile] = {
    val Filename = Arg("filename", tresqlOp)
    val ContentType = Arg("content_type", tresqlOp)
    "to file" ~> resourceName ~ operation ~
      namedArgs(Nil, positional = positional(Filename, ContentType)) ^^ {
      case fileStreamer ~ op ~ args =>
        ToFile(op, args.orNull(Filename), args.orNull(ContentType), fileStreamer.orNull)
    } named "to-file-op"
  }
  /**
   * Converter clause. A quoted string (`'pdf'`), a bare identifier (`pdf`) or a hyphenated word
   * (`to-pdf`) is the converter name. Anything else is an operation evaluated to the name
   * (`:format`, `coalesce(:format, 'pdf')`, `conf string app.format`, `(unique …)`).
   * A bare identifier is the name when the clause ends (end of input or the next `ident =`),
   * so `pdf body='…'` stays the name `pdf`.
   */
  def converterNameOp: MemParser[Op] = {
    def toTresql(e: ast.Exp): Tresql = {
      val v = uriComponentValue(e)
      Tresql(v.tresql, traverser(dbExtractor)(Nil)(v))
    }
    def stringName: Parser[ast.Exp] = stringLiteral ^^ (ast.StringConst(_))
    /**
     * Clause ends: end of input, the next named argument, or keyword `using`.
     * Does not consume input. Keyword `using` is a boundary so `using=pdf using to-pdf`
     * keeps the name `pdf`.
     */
    def atBoundary: Parser[Any] =
      guard("""\s*(?:$|using\b(?!\s*=)|\p{javaJavaIdentifierStart}\p{javaJavaIdentifierPart}*\s*=)""".r)
    def identName: Parser[ast.Exp] =
      qualifiedIdent <~ atBoundary ^^ (id => ast.StringConst(id.ident.mkString(".")))
    def hyphenName: Parser[ast.Exp] =
      (ident | wholeNumber) ~ rep1("-" ~> (ident | wholeNumber)) ^^ {
        case h ~ t => ast.StringConst((h :: t).mkString("-"))
      }
    ((hyphenName | stringName | identName) ^^ toTresql | operation) named "converter-name"
  }
  def templateOp: MemParser[Template] = {
    val converterParser = converterNameOp
    val Body = Arg("body", operation)
    val Name = Arg("name", operation)
    /** Keyword `using <name>`, distinct from the named argument `using = <name>`. */
    def keywordUsingAhead: Parser[Any] = guard("using\\b".r ~ not("="))
    val notKeywordUsing = not(keywordUsingAhead)
    /** Positional value stops before keyword `using`. A named value (`data = using …`) is an operation. */
    def argValue[T](p: Parser[T]): Parser[T] = Parser { in =>
      def afterEquals: Boolean = {
        val src = in.source
        var i = in.offset - 1
        while (i >= 0 && src.charAt(i).isWhitespace) i -= 1
        i >= 0 && src.charAt(i) == '='
      }
      (if (afterEquals) p else notKeywordUsing ~> p)(in)
    }
    val Data = Arg("data", argValue(operation))
    val TargetName = Arg("target_name", argValue(tresqlOp))
    val Using = Arg("using", converterParser)
    def keywordUsing: Parser[Op] =
      keywordUsingAhead ~> "using\\b".r ~> (converterParser | err("converter name expected after using"))
    // first argument must be named since it can be either body or name
    // keyword `using` is only the last clause; `using=` may stand among named arguments
    "template\\s+".r ~> namedArgs(Seq(Body, Name, Using), positional = Map(1 -> Data, 2 -> TargetName)) ~ opt(keywordUsing) ^^ { case args ~ trailing =>
      val body = args.get(Body)
      val name = args.get(Name)
      require((body.isEmpty && name.nonEmpty) || (body.nonEmpty && name.isEmpty), s"Exactly one of template parameters 'body' or 'name' must be specified")
      val usings = args.get(Using).toList ++ trailing.toList
      if (usings.size > 1)
        sys.error("Duplicate template parameter 'using'")
      Template(body.orNull, name.orNull, args.orNull(Data), args.orNull(TargetName), usings.headOption.orNull)
    } named "template-op"
  }
  def emailOp: MemParser[Email] = {
    def dataOp = extractEntityOp | tresqlOp
    // word boundary so that attachment tresql starting with 'embedded...' is not mistaken for option
    def embedded = "embedded\\b".r
    // embedded option can be placed either inside or outside attachment braces
    def attachmentOp: Parser[Email.Attachment] = (
      (("(" ~> embedded ~> operation <~ ")") | (embedded ~> operation)) ^^ (Email.Attachment(_, isEmbeddedImage = true)) |
      operation ^^ (Email.Attachment(_, isEmbeddedImage = false))
    ) named "email-attachment-op"
    // braces allow recipients to be followed by named arguments
    val Recipients = Arg("recipients", ("(" ~> dataOp <~ ")") | dataOp)
    val Subject = Arg("subject", operation)
    val Body = Arg("body", operation)
    // attachments are parsed until next named argument
    val Attachments = Arg("attachments", rep1(not(ident ~ "=") ~> attachmentOp))
    // word boundary so that recipient tresql starting with 'html...' is not mistaken for option
    "email\\b".r ~> opt("batch\\b".r) ~ opt("html\\b".r) ~
      namedArgs(Nil, mandatory = Set(Recipients.name, Subject.name, Body.name),
        positional = positional(Recipients, Subject, Body, Attachments)) ^^ {
      case batch ~ html ~ args =>
        Email(args(Recipients), args(Subject), args(Body), args.get(Attachments).getOrElse(Nil),
          batch.isDefined, html.isDefined)
    } named "email-op"
  }
  def httpOp: MemParser[Http] = {
    def tu(uri: Tresql) = TresqlUri.Tresql(uri.tresql)
    val Uri = Arg("uri", bracesUriTresql)
    val Body = Arg("body", operation)
    val Headers = Arg("headers", bracesTresql)
    def args(positionalArgs: Arg[_]*) =
      namedArgs(Nil, mandatory = Set(Uri.name), positional = positional(positionalArgs: _*))
    def http_no_entity: MemParser[Http] = {
      opt("(get|delete|head|options|trace|connect)\\b".r) ~ resourceName ~ args(Uri, Headers) ^^ {
        case method ~ client ~ args =>
          Http(method.getOrElse("get"), tu(args(Uri)), args.orNull(Headers),
            body = null, httpClientName = client.orNull)
      } named "http-get-delete-op"
    }
    def http_with_entity: MemParser[Http] = {
      "(post|put|patch)\\b".r ~ resourceName ~ args(Uri, Body, Headers) ^^ {
        case method ~ client ~ args =>
          Http(method, tu(args(Uri)), args.orNull(Headers), args.orNull(Body), httpClientName = client.orNull)
      } named "http-post-put-op"
    }

    opt(opResultType) ~ ("(http|http_proxy)\\b".r ~ (http_with_entity | http_no_entity)) ^^ {
      case conformTo ~ (mode ~ http) => http.copy(conformTo = conformTo, isProxy = mode == "http_proxy")
    } named "http-op"
  }
  /** Tresql argument, optionally enclosed in parentheses. Must be enclosed in parentheses if expression would
    * continue into the following argument or operation. */
  def bracesTresql: MemParser[Tresql] = (("(" ~> expr <~ ")") | expr) ^^ { e =>
    Tresql(e.tresql, traverser(dbExtractor)(Nil)(e))
  } named "braces-tresql-op"
  /** Optional resource name in brackets, i.e. `http [client]`, `file [streamer]`, `msg read [provider]` */
  def resourceName: MemParser[Option[String]] = opt("[" ~> ResourceNameRegex <~ "]") named "resource-name"
  def msgReadOp: MemParser[MsgRead] = {
    val From = Arg("from", bracesTresql)
    val named = Seq("group", "to", "timeout", "committer", "commit_metadata", "using", "restart", "at_most_once",
      "decode_error")
      .map(Arg(_, bracesTresql))
    ("msg\\s+read\\b".r ~> resourceName ~
      namedArgs(named, mandatory = Set(From.name), positional = positional(From)) <~
      noIllegalArg(From +: named)) ^^ {
      case provider ~ args =>
        def a(n: String) = args.values.getOrElse(n, null).asInstanceOf[Tresql]
        val op = MsgRead(provider.orNull, a("from"), a("group"), a("to"), a("timeout"), a("committer"),
          a("commit_metadata"), a("using"), a("restart"), a("at_most_once"), a("decode_error"))
        if (op.committer != null && op.atMostOnce != null && op.atMostOnce.tresql.trim == "true")
          sys.error("msg read parameters 'committer' and 'at_most_once' are mutually exclusive")
        op
    }
  } named "msg-read-op"
  def msgSendBlockOp: MemParser[MsgSend] = {
    val To = Arg("to", bracesTresql)
    val named = Seq("key", "headers", "using", "restart", "filter").map(Arg(_, bracesTresql))
    ("msg\\s+send\\b".r ~> resourceName ~
      namedArgs(named, mandatory = Set(To.name), positional = positional(To)) <~
      noIllegalArg(To +: named)) ^^ {
      case provider ~ args =>
        def a(n: String) = args.values.getOrElse(n, null).asInstanceOf[Tresql]
        MsgSend(provider.orNull, a("to"), a("key"), a("headers"), a("using"), a("restart"), a("filter"))
    }
  } named "msg-send-block-op"
  def msgSendOp: MemParser[MsgSend] = msgSendBlockOp ~ (actionFromOp | ("\\z".r ~> err(
    "msg send requires operation, only msg multi send destination may have no operation"))) ^^ {
    case send ~ act => send.copy(action = act)
  } named "msg-send-op"
  /** `msg multi send` destination - msg send with optional operation */
  def msgSendDestinationOp: MemParser[MsgSend] = msgSendBlockOp ~ opt(actionFromOp) ^^ {
    case send ~ act => send.copy(action = act.orNull)
  } named "msg-send-destination-op"
  def msgMultiSendBlockOp: MemParser[MsgMultiSend] = {
    val Restart = Arg("restart", bracesTresql)
    ("msg\\s+multi\\s+send\\b".r ~> namedArgs(Seq(Restart)) <~ noIllegalArg(Seq(Restart))) ^^ { args =>
      MsgMultiSend(args.orNull(Restart))
    }
  } named "msg-multi-send-block-op"
  /** Multi send has no single operation form - it requires block with source and destinations */
  def msgMultiSendOp: MemParser[MsgMultiSend] =
    "msg\\s+multi\\s+send\\b".r ~> err(
      "msg multi send requires block - source operation steps followed by 'to' block with msg send destinations"
    ) named "msg-multi-send-op"
  def msgAdminOp: MemParser[MsgAdmin] = {
    val Command = MsgAdmin.Commands.map(_.replace(" ", "\\s+")).mkString("msg\\s+(", "|", ")\\b").r
    (Command ~ resourceName) >> { case cmd ~ provider =>
      val command = cmd.replaceFirst("^msg\\s+", "").replaceAll("\\s+", " ")
      if (command == MsgAdmin.Topics) success(MsgAdmin(command, provider.orNull))
      else bracesTresql ^^ (args => MsgAdmin(command, provider.orNull, args))
    }
  } named "msg-admin-op"
  def dbOp: MemParser[Db] = dbBlockOp ~ actionFromOp ^^ {
    case db ~ act => db.copy(action = act)
  } named "db-op"
  def dbBlockOp: MemParser[Db] = (Action.DbUseKey | Action.TransactionKey) ~ opt("[" ~> ident <~ "]") ^^ {
    case op_type ~ db => Db(null, op_type == Action.DbUseKey, db.map(AppMetadata.DbAccessKey.apply).toList)
  } named "db-block-op"
  def jsonCodecOp: MemParser[JsonCodec] = "(from|to)\\b".r ~ "json\\b".r ~ operation ^^ {
    case mode ~ _ ~ op => JsonCodec(mode == "to", op)
  } named "json-op"
  def confOp: MemParser[Conf] = {
    val parType = new Regex(ConfTypes.types.map(_.name).mkString("|"))
    "conf" ~> opt(parType) ~ ConfPropRegex ^^ {
      case pt ~ param => Conf(param, ConfTypes.parse(pt.orNull))
    }
  } named "conf-op"
  def httpHeaderOp: MemParser[Op] = ("extract\\b".r ~> opt("optional\\b".r) <~ "header\\b".r) ~ "[^:\\s]+".r ~ opt(httpOp | tresqlOp) ^^ {
    case opt ~ h ~ httpOp => HttpHeader(h, httpOp.orNull, opt.isDefined)
  } named "http-hop"
  def httpCookieOp: MemParser[Op] = ("extract\\b".r ~ "cookie\\b".r) ~> ".*".r ^^ (Cookie(_)) named "http-cop"
  def extractPartsOp: MemParser[ExtractParts] =
    ("extract\\s+parts".r ~> resourceName) ~ opt("from\\b".r ~> operation) ^^ {
      case fs ~ op => ExtractParts(fs.orNull, op.orNull)
    } named "extract-parts"
  def extractEntityOp: MemParser[ExtractHttpEntity] =
    (opt(opResultType) <~ "extract\\s+entity".r) ~ opt("from\\b".r ~> operation) ~ opt("using\\b".r ~> ident) ^^ {
      case conformTo ~ op ~ decoder => ExtractHttpEntity(conformTo, decoder.orNull, op.orNull)
    } named "extract-entity"
  def cmdsOp: MemParser[Cmds] = {
    /** Environment variables as name, value pairs - `{'NAME_1', value_1, 'NAME_2', value_2, ...}`.
      * Column count of literal query must be even, other expressions are checked at runtime. */
    def envParser: MemParser[Tresql] = (("(" ~> expr <~ ")") | expr) ^? ({
      case e if (e match {
        case ast.Query(_, _, ast.Cols(cols, _), _, _, _, _) => cols.size % 2 == 0
        case _ => true
      }) => Tresql(e.tresql, traverser(dbExtractor)(Nil)(e))
    }, e => s"cmd env must have even number of columns - name, value pairs, found: ${e.tresql}") named "env-parser"
    val Env = Arg("env", envParser)
    val Wd = Arg("wd", bracesTresql)
    val Timeout = Arg("timeout", bracesTresql)
    val args = Seq(Env, Wd, Timeout)
    /** Content type of pipeline output - argument of the whole pipeline, follows the last command */
    val ContentType = Arg("content_type", bracesTresql)
    val pipelineArgs = Seq(ContentType)
    def cmdOp: MemParser[Cmd] =
      "cmd\\b".r ~> bracesTresql ~ namedArgs(args) <~ noIllegalArg(args, following = pipelineArgs) ^^ {
        case cmd ~ a => Cmd(cmd, env = a.orNull(Env), wd = a.orNull(Wd), timeout = a.orNull(Timeout))
      } named "cmd-op"
    rep1sep(cmdOp, "|>") ~ (namedArgs(pipelineArgs) <~ noIllegalArg(pipelineArgs)) ~
      opt("from\\b".r ~> operation) ^^ {
        case cmds ~ a ~ in => Cmds(cmds, in.orNull, a.orNull(ContentType))
      }
  } named "cmds-op"
  def foreachFoldOp: MemParser[FoldOp] = ("fold" ~ "(") ~> (varName <~ ",") ~ (varName <~ ")") ~ operation ^^ {
    case res ~ el ~ op => FoldOp(res, el, op)
  } named "foreach-fold-op"
  def foreachOp: MemParser[Foreach] = foreachBlockOpBase ~ actionFromOp ~ opt(foreachFoldOp) ^^ {
    case coll ~ act ~ foldOp => coll.copy(action = act, foldOp = foldOp.orNull)
  } named "foreach-op"
  def foreachBlockOpBase: MemParser[Foreach] = "foreach\\b".r ~> opt(varName <~ "in\\b".r) ~ operation ^^ {
    case vn ~ op => Foreach(op, null, null, vn.orNull)
  } named "foreach-block-op-base"
  def foreachBlockOp: MemParser[Foreach] = foreachBlockOpBase ~ opt(foreachFoldOp) ^^ {
    case coll ~ foldOp => coll.copy(action = null, foldOp = foldOp.orNull)
  } named "foreach-block-op"
  def ifElseOp: MemParser[If] = ifBlockOp ~ actionFromOp ~ opt(elseOp) ^^ {
      case cond ~ ifAct ~ elseOp => cond.copy(action = ifAct, elseAct = elseOp.map(_.action).orNull)
    } named "if-else-op"
  // parsers must be named, MemParser memoizes results by parser name and input offset
  def elseOp: MemParser[Else] = elseBlockOp ~> actionFromOp ^^ (Else(_)) named "else-op"
  def ifBlockOp: MemParser[If] = "if\\b".r ~> operation ~ opt(actionFromOp <~ (elseBlockOp ~ "$".r)) ^^ {
    case cond ~ ifActElseBl => If(cond, ifActElseBl.orNull)
  } named "if-block-op"
  def elseBlockOp: MemParser[Else] = "else\\b".r ^^^ Else(null) named "else-block-op"
  def blockOp: MemParser[BlockOp] =
    ifBlockOp | elseBlockOp | dbBlockOp | foreachBlockOp | msgSendBlockOp | msgMultiSendBlockOp named "block-op"
  def thisOp: MemParser[This] = opt(opResultType) <~ "this" ^^ This.apply named "this-op"

  def bracesOp: MemParser[Op] = "(" ~> operation <~ ")" named "braces-op"

  /** Uri in url like syntax `path/:id?par=:v` or column list syntax `{'path', :id, '?', :v par}`.
    * Must be enclosed in parentheses if followed by named arguments. */
  def bracesUriTresql: MemParser[Tresql] = (("(" ~> uriParser <~ ")") | uriParser) ^^ { u =>
    Tresql(u.tresql, traverser(dbExtractor)(Nil)(u))
  } named "braces-tresql-uri-op"

  def redirect: MemParser[Op] = {
    (RedirectOpRegex ~> ((RedirectToKeyRegex ^^ (s => RedirectToKey(s))) | ((setHttpHeadersOps ~ bracesUriTresql) ^^ {
      case hops ~ tr => Response(Tresql("303"), true, hops, tr)
    }))) named "redirect-op"
  }
  def response: MemParser[Response] = {
    val StResp = "(status|response)\\b".r
    // body of redirection is uri, for variable code it is known only at runtime so parsed as operation
    def body(code: Any): Parser[Op] = code match {
      case c: String if c.matches("3\\d\\d") => bracesUriTresql
      case _ => operation
    }
    (StResp ~ (("ok" | "\\d+".r | variable) into { c =>
      setHttpHeadersOps ~ opt(body(c)) ^^ { case hops ~ b => (c, hops, b) }
    })) ^? {
      case StResp(sor) ~ ((c, hops, body)) =>
        val code = c match {
          case "ok" => Tresql("200")
          case v: ast.Variable => Tresql(v.tresql)
          case _ => Tresql(String.valueOf(c))
        }
        Action.Response(code, sor == "status", hops, body.orNull)
    } named "response-op"
  }
  /* Cannot be named mem parser since depends on parameter. */
  def setOrDeleteCookie(cmd: String, mandatoryPars: Set[String] = Set()): Parser[SetHttpHeadersOp] =
    ((cmd ~ "(") ~> namedArgs(allowedCookiePars.toList.map(Arg(_, operation)),
      mandatoryPars, ",") <~ ")") ^^ (_.values) ^? ({
      case pars if pars.forall(_._2.isInstanceOf[Tresql]) =>
        def pt =
          Tresql(pars.map { case (n, p) => s"(${p.asInstanceOf[Tresql].tresql}) $n" }.mkString("{", ", ", "}"))
        cmd match {
          case "set_cookie" => SetCookie(pt)
          case "delete_cookie" => DeleteCookie(pt)
          case x => sys.error(s"Knipis: allowed 'set_cookie' or 'delete_cookie', found: '$x'")
        }
    }, {
      p => sys.error(s"$cmd operation must have 'name' parameteter and currently operation allows only tresql" +
        s" parameters, found: $p")
    }) named "set-or-delete-cookie"
  def setCookie: MemParser[SetCookie] =
    setOrDeleteCookie("set_cookie", Set("name", "value")) ^^ (_.asInstanceOf[SetCookie]) named "set-cookie-op"
  def deleteCookie: MemParser[DeleteCookie] =
    setOrDeleteCookie("delete_cookie") ^^ (_.asInstanceOf[DeleteCookie]) named "delete-cookie-op"
  def setHttpHeaders: MemParser[SetHttpHeaders] = (("set_headers" ~ "(") ~> tresqlOp <~ ")") ^^ {
    SetHttpHeaders(_)
  } named "set-http-headers-op"
  def setUserAttributes: MemParser[SetUserAttributes] = (("user_attrs" ~ "(") ~> tresqlOp <~ ")") ^^ {
    SetUserAttributes(_)
  } named "set-user-attributes-op"
  def setHttpHeadersOps: MemParser[List[SetHttpHeadersOp]] =
    rep(setCookie | deleteCookie | setHttpHeaders | setUserAttributes) named "set-http-headers-ops"
  def commit: MemParser[Commit.type] = "commit\\s*$".r ^^^ Commit named "commit-op"
  def rollback: MemParser[Rollback.type] = "rollback\\s*$".r ^^^ Rollback named "rollback-op"
  /** Expression is not parsed as tresql operation so that Throwable value is not passed
    * to query result processing */
  def throwOp: MemParser[Throw] = {
    val th = "throw\\b".r ~> expr ^^ { e => Throw(e.tresql) }
    ("rethrow\\b".r ^^^ Throw()) | th
  } named "throw-op"
  def operation: MemParser[Op] = (commit | rollback | throwOp | redirect | response | viewOp | confOp | uniqueOp |
    httpOp | dbOp | foreachOp | ifElseOp | elseOp | msgReadOp | msgSendOp | msgMultiSendOp | msgAdminOp |
    resourceOp | fileOp | toFileOp | templateOp | emailOp |
    jsonCodecOp | httpHeaderOp | httpCookieOp | extractPartsOp | extractEntityOp | cmdsOp |
    thisOp | bracesOp | invocationOp | tresqlOp) named "operation"

  private def opResultType: MemParser[OpResultType] = {
    sealed trait ResType
    case object NoType extends ResType
    case object NoBindType extends ResType
    case class ViewType(vn: String) extends ResType
    def noType: Parser[ResType] = "any\\b".r ^^^ NoType
    def nonBindableType: Parser[ResType] = "result\\b".r ^^^ NoBindType
    def viewType: Parser[ResType] = opt("`") ~> ViewNameRegex <~ opt("`") ^^ ViewType.apply

    "as\\b".r ~> ((noType | nonBindableType | viewType) ~ opt("*")) ^^ {
      case NoType ~ isColl => ViewResultType(null, isColl.nonEmpty)
      case NoBindType ~ _ => NonBindableResultType
      case ViewType(typ) ~ isColl => ViewResultType(typ, isColl.nonEmpty)
      case x => sys.error(s"Knipis, unexpected op result type: $x")
    } named "op-result-type"
  }
  /** Operation argument. Argument value type is defined by argument parser. */
  case class Arg[T](name: String, parser: Parser[T])
  /** Parsed operation arguments in order of appearance. */
  class Args(val values: ListMap[String, Any]) {
    def get[T](arg: Arg[T]): Option[T] = values.get(arg.name).map(_.asInstanceOf[T])
    def apply[T](arg: Arg[T]): T = get(arg).getOrElse(sys.error(s"Knipis: parameter ${arg.name} not found"))
    def orNull[T >: Null](arg: Arg[T]): T = get(arg).orNull
  }
  /** Positional arguments starting from index 0 without gaps */
  private def positional(args: Arg[_]*): Map[Int, Arg[_]] = args.zipWithIndex.map(_.swap).toMap
  /** Checks that arguments are not followed by `<ident> =` - misspelled argument name is an error instead of being
    * parsed as following operation, which therefore must be enclosed in parentheses if it starts with `<ident> =`.
    * Consumes no input.
    */
  private def noIllegalArg(allowed: Seq[Arg[_]], following: Seq[Arg[_]] = Nil): Parser[Unit] =
    opt(guard(ident <~ "=")) >> {
      case Some(n) if !following.exists(_.name == n) =>
        err(s"Illegal argument name - $n, allowed arguments - ${(allowed ++ following).map(_.name).mkString(", ")}")
      case _ => success(())
    }
  /** Parses operation arguments - named `name = value` or positional.
    * Argument which is neither named nor positional ends arguments, it is left for the following parser,
    * i.e. operation following arguments - `msg send` operation, `foreach` operation, argument of enclosing
    * operation (e.g. `email` argument after nested `template` operation) etc.
    * Illegal argument name is a failure, so that enclosing operation can continue with it, operations which must
    * report misspelled argument names use [[noIllegalArg]] after arguments.
    * Value of named argument is committed - its parse error is reported (e.g. reserved word as bind variable).
    * @param namedOnly       arguments which can be specified only by name
    * @param positional      arguments by position, they can be specified also by name
    */
  private def namedArgs(
    namedOnly: Seq[Arg[_]],
    mandatory: Set[String] = Set(),
    separator: String = null,
    positional: Map[Int, Arg[_]] = Map(),
  ): Parser[Args] = { // do not make mem parser since name may depend on parameters
    val allowed = (namedOnly ++ positional.values).map(a => a.name -> a).toMap[String, Arg[_]]
    val named: Parser[(String, Any)] =
      (ident <~ "=") into { n =>
        // value of known argument is committed - its parse failure is reported, not hidden by ending arguments
        allowed.get(n).map(a => commit((a.parser: Parser[Any]) ^^ (n -> _))).getOrElse {
          failure(s"Illegal argument name - $n, allowed arguments - ${allowed.keys.mkString(", ")}")
        }
      }
    // the argument's position picks its parser; resolution to a name stays in the ^^ below
    def arg(i: Int): Parser[(String, Any)] = {
      val positionalArg: Parser[Any] =
        positional.get(i).map(_.parser).getOrElse(failure(s"No positional argument at index $i"))
      named | (positionalArg ^^ (null.asInstanceOf[String] -> _))
    }
    val sep: Parser[Any] = if (separator == null) success(()) else literal(separator)
    def argsFrom(i: Int): Parser[List[(String, Any)]] =
      arg(i) ~ opt(sep ~> argsFrom(i + 1)) ^^ { case a ~ rest => a :: rest.getOrElse(Nil) }
    opt(argsFrom(0)) ^^ (_.getOrElse(Nil)) ^^ { pars =>
      val resolvedPars = pars.zipWithIndex.map { case (no@(n, o), i) =>
        if (n != null) no
        else positional(i).name -> o // unnamed argument is parsed only by positional argument parser
      }
      val names = resolvedPars.map(_._1)
      val duplicateNames = names.diff(names.distinct).distinct
      if (duplicateNames.nonEmpty)
        sys.error(s"Duplicate parameters (${duplicateNames.mkString(",")}) specified - (${names.mkString(",")})")
      val missing = mandatory -- names
      if (missing.nonEmpty)
        sys.error(s"Missing mandatory parameters (${missing.mkString(",")}) - specified (${names.mkString(",")})")
      new Args(ListMap(resolvedPars: _*))
    }
  } named "named-args"

  def actionFromOp: MemParser[Action] = new Parser[Action] {
    def apply(in: Input): ParseResult[Action] = {
      val start = in.offset
      operation(in).flatMapWithNext(op => next =>
        Success(Action((Evaluation(None, Nil, op), in.source.subSequence(start, next.offset).toString.trim) :: Nil),
          next)
      )
    }
  }
}

object OpParser extends Loggable {
  val InvocationRegex = """(?U)\p{javaJavaIdentifierStart}\p{javaJavaIdentifierPart}*(\.\p{javaJavaIdentifierStart}\p{javaJavaIdentifierPart}*)*""".r
}
object AppMetadata extends Loggable {

  sealed trait RequestDecoder
  case object DefaultDecoder extends RequestDecoder
  case object NoneDecoder extends RequestDecoder
  case class CustomDecoder(className: String, function: String) extends RequestDecoder

  case class AuthFilters(
    forGet: Seq[String],
    forList: Seq[String],
    forInsert: Seq[String],
    forUpdate: Seq[String],
    forDelete: Seq[String]
  )

  case class FilterLabel(fieldName: String, filterName: String)
  case class FilterParameter(
    name: String, table: String, label: FilterLabel,
    nullable: Boolean, required: Boolean,
    type_ : Type, enum_ : Seq[String],
    refViewName: String, filterType: FilterType,
  )

  val AuthEmpty = AuthFilters(Nil, Nil, Nil, Nil, Nil)

  val JoinsCompilerCacheName  = "joins-compiler-cache.cbor"
  def loadJoinsParserCache(getResourceAsStream: String => InputStream): Map[String, Map[String, Exp]] = {
    val res = getResourceAsStream(s"/$JoinsCompilerCacheName")
    if (res == null) {
      logger.debug(s"No joins compiler cache resource - '/$JoinsCompilerCacheName' found")
      Map()
    } else {
      import io.bullet.borer._
      import CacheIo.expCodec
      val cache =
        Cbor.decode(res).to[Map[String, Map[String, Exp]]].value
      logger.debug(s"Joins compiler cache loaded for databases: ${
        cache.map { case (db, c) => s"$db - ${c.size}" }.mkString("(", ", ", ")") }")
      cache
    }
  }

  val ViewNameToQueryVariablesCacheName  = "view-query-variables-cache.cbor"
  private def loadViewNameToQueryVariablesCache(classLoader: ClassLoader): Map[String, Seq[ast.Variable]] = {
    val res = Option(classLoader).getOrElse(getClass.getClassLoader)
      .getResourceAsStream(ViewNameToQueryVariablesCacheName)
    if (res == null) {
      logger.debug(s"Query variables cache resource not found: '$ViewNameToQueryVariablesCacheName'")
      Map()
    } else {
      import io.bullet.borer._
      import CacheIo.varCodec
      val cache =
        Cbor.decode(res).to[Map[String, Seq[ast.Variable]]].value
      logger.debug(s"Query variables cache loaded for ${cache.size} views")
      cache
    }
  }

  def joinsParserCacheFactory(joinsParserCache: Map[String, Map[String, Exp]], cacheSize: Int)(db: String): Option[Cache] = {
    joinsParserCache.get(Option(db).getOrElse("null")).map { data =>
      val cache = new SimpleCache(cacheSize)
      cache.load(data)
      cache
    }.orElse(Some(new SimpleCache(cacheSize)))
  }

  def joinsParserCacheFactory(getResourceAsStream: String => InputStream, cacheSize: Int)(db: String): Option[Cache] =
    joinsParserCacheFactory(loadJoinsParserCache(getResourceAsStream), cacheSize)(db)

  val JobCall = "call"

  object Action {
    val Get    = "get"
    val List   = "list"
    val Save   = "save"
    val Insert = "insert"
    val Update = "update"
    val Upsert = "upsert"
    val Delete = "delete"
    val New    = "new"
    val Count  = "count"
    val Job    = "job"
    val Head   = "head"
    val Options= "options"
    val Post   = "post"
    val Put    = "put"
    val UpdatePlus = "update+" // Update with key update - post to old key uri, new key in body
    def apply() =
      Set(Get, List, Save, Insert, Update, Upsert, Delete, New, Count, Job, Head, Options, Post, Put, UpdatePlus)

    val ValidationsKey = "validations"
    val RecoverKey = "recover"
    val AuthKey = "auth"
    val DbUseKey = "db use"
    val TransactionKey = "transaction"
    val OffsetKey = "offset"
    val LimitKey  = "limit"
    val OrderKey  = "sort"

    val allowedCookiePars =
      Set("name", "value", "expires", "max_age", "domain", "path", "secure", "http_only", "extension")

    object ConfTypes {
      def types: Set[ConfType] = Set(NumberConf, StringConf, BooleanConf)
      def parse(name: String): ConfType = types.find(_.name == name).getOrElse {
        if (name == null) null
        else throw new IllegalArgumentException(s"Wrong name: '$name', supported names: '${
          types.map(_.name).mkString(", ")}'")
      }
    }
    sealed trait ConfType { def name: String }
    case object NumberConf extends ConfType { def name = "number" }
    case object StringConf extends ConfType { def name = "string" }
    case object BooleanConf extends ConfType { def name = "boolean" }

    sealed trait SetHttpHeadersOp { def tresql: Tresql }
    case class SetHttpHeaders(tresql: Tresql) extends SetHttpHeadersOp
    /** For argument names see: {{{https://pekko.apache.org/api/pekko-http/current/org/apache/pekko/http/scaladsl/model/headers/HttpCookie$.html}}} */
    case class SetCookie(tresql: Tresql) extends SetHttpHeadersOp
    case class DeleteCookie(tresql: Tresql) extends SetHttpHeadersOp
    case class SetUserAttributes(tresql: Tresql) extends SetHttpHeadersOp

    sealed trait Op
    sealed trait OpResultType
    sealed trait BlockOp extends Op {
      def action: Action
    }
    sealed trait CastableOp extends Op {
      def conformTo: Option[OpResultType]
    }
    sealed trait Step {
      def name: Option[String]
    }

    case class VariableTransform(from: ValueConcats, to: Option[String] = None)
    case class ValueConcats(vals: List[ast.Exp])
    case class ViewResultType(viewName: String = null, isCollection: Boolean = false) extends OpResultType
    case object NonBindableResultType extends OpResultType
    case class FoldOp(resVar: String, elVar: String, op: Op)

    case class Tresql(tresql: String,
                      dbs: List[ast.Db] = Nil,
                      conformTo: Option[OpResultType] = None) extends CastableOp
    case class ViewCall(method: String, view: String, data: Op = null, conformTo: Option[OpResultType] = None) extends Op
    case class RedirectToKey(name: String) extends Op
    case class Unique(innerOp: Op, opt: Boolean, conformTo: Option[OpResultType] = None) extends CastableOp
    case class Invocation(className: String,
                          function: String,
                          args: List[Op] = Nil,
                          conformTo: Option[OpResultType] = None) extends CastableOp
    case class Response(
      codeTresql: Tresql,
      statusMode: Boolean, // if status mode = true, body op must be tresql and is executed as unique[String]
      setHttpHeaders: List[SetHttpHeadersOp] = Nil,
      body: Op = null,
    ) extends Op
    case class VariableTransforms(transforms: List[VariableTransform]) extends Op
    case class Foreach(initOp: Op, action: Action, foldOp: FoldOp = null, itVar: String = null) extends BlockOp
    case class If(cond: Op, action: Action, elseAct: Action = null) extends BlockOp
    case class Resource(nameTresql: Tresql, contentTypeTresql: Tresql = null) extends Op
    case class File(
      idShaTresql: Tresql,
      conformTo: Option[OpResultType] = None,
      fileStreamerName: String = null
    ) extends CastableOp
    case class ToFile(
      contentOp: Op,
      nameTresql: Tresql = null,
      contentTypeTresql: Tresql = null,
      fileStreamerName: String = null,
    ) extends Op
    /** `converter` is the optional `using` clause: an operation evaluated to a converter name. */
    case class Template(body: Op = null, name: Op = null, dataOp: Op = null, targetNameTresql: Tresql = null, converter: Op = null) extends Op
    case class Email(recipients: Op, subject: Op, body: Op, attachmentsOp: List[Email.Attachment] = Nil,
                     isBatch: Boolean = false, isHtml: Boolean = false) extends Op
    object Email {
      /** Email attachment operation. If isEmbeddedImage is set, attachment is embedded into html body.
        * Content id of embedded image is attachment file name,
        * i.e. it can be referenced as `<img src="cid:file name">` */
      case class Attachment(op: Op, isEmbeddedImage: Boolean = false)
    }
    case class Http(method: String,
                    uriTresql: TresqlUri.Tresql,
                    headerTresql: Tresql = null,
                    body: Op = null,
                    conformTo: Option[OpResultType] = None,
                    httpClientName: String = null,
                    isProxy: Boolean = false) extends CastableOp
    case class HttpHeader(name: String, httpOp: Op = null, isOpt: Boolean = false) extends Op
    case class Cookie(name: String) extends Op
    case class ExtractHttpEntity(conformTo: Option[OpResultType] = None, decoder: String = null, source: Op = null) extends Op
    /** This op can be used if view property 'decode request' is false, for multipart request it extracts parts,
     * for simple request creates one part with body as a Source.
     * File streamer name indicates which file streamer to use for parts serialization.
     * Source op result entity is used instead of http request entity if 'from' clause is specified.
     * */
    case class ExtractParts(fileStreamerName: String = null, source: Op = null) extends Op
    case class Db(action: Action, doRollback: Boolean, dbs: List[DbAccessKey]) extends BlockOp
    /** Reads messages from messaging provider, see `org.wabase.msg`. Tresql parameters not specified are `null`.
      * @param providerName  messaging provider name, default provider if `null`
      * @param from          subscription rows - `{topic, partition, offset, timestamp, pattern} ++ ...`
      * @param group         subscription group
      * @param to            evaluated for each message, message for which it returns true is the last one
      * @param timeout       `{within, idle}` durations
      * @param committer     committer settings `{delivery, max_batch, max_interval, parallelism, commit_when}`
      * @param commitMetadata evaluated for each message, committed together with offset
      * @param using         codec names `{key, value}` or value codec name
      * @param restart       `{min_backoff, max_backoff, random_factor, max_restarts, max_restarts_within}` or boolean
      * @param atMostOnce    messages are committed before they are emitted
      * @param decodeError   `'fail'` (default) or `'skip'` - message which cannot be decoded is skipped (committed)
      */
    case class MsgRead(
      providerName: String = null, // defaults for null values - fields with default values are not written to cache
      from: Tresql = null,
      group: Tresql = null,
      to: Tresql = null,
      timeout: Tresql = null,
      committer: Tresql = null,
      commitMetadata: Tresql = null,
      using: Tresql = null,
      restart: Tresql = null,
      atMostOnce: Tresql = null,
      decodeError: Tresql = null,
    ) extends Op
    /** Sends messages - result of action (source, messaging result, tresql result or single value) to messaging provider.
      * Tresql parameters not specified are `null`.
      * @param providerName  messaging provider name, default provider if `null`
      * @param to            `{topic, partition, timestamp}`
      * @param key           `{name, value, should_remove}`
      * @param headers       header rows `{name, value} ++ ...`
      * @param using         codec names `{key, value}` or value codec name
      * @param restart       restart of whole pipeline (action - msg read, processing, send, commit) on failure
      *                      `{min_backoff, max_backoff, random_factor, max_restarts, max_restarts_within}` or boolean
      * @param filter        boolean evaluated for each outgoing element with element bind variables,
      *                      element is sent only if true
      * @param action        action producing message values
      */
    case class MsgSend(
      providerName: String = null,
      to: Tresql = null,
      key: Tresql = null,
      headers: Tresql = null,
      using: Tresql = null,
      restart: Tresql = null,
      filter: Tresql = null,
      action: Action = null,
    ) extends BlockOp
    /** Sends each element of source operation result to several destinations (fan-out).
      * @param restart       restart of whole pipeline on failure, see [[MsgSend.restart]]
      * @param action        source operation steps
      * @param destinations  `to` block - steps with [[MsgSend]] operations without restart, operation of destination
      *                      (if any) is executed for each source element
      */
    case class MsgMultiSend(
      restart: Tresql = null,
      action: Action = null,
      destinations: Action = null,
    ) extends BlockOp
    /** Messaging provider metadata call.
      * @param command       one of [[MsgAdmin.Commands]]
      * @param providerName  messaging provider name, default provider if `null`
      * @param args          command argument rows, `null` for `topics` command
      */
    case class MsgAdmin(command: String, providerName: String = null, args: Tresql = null) extends Op
    object MsgAdmin {
      val Topics            = "topics"
      val TopicPartitions   = "topic partitions"
      val BeginningOffsets  = "beginning offsets"
      val EndOffsets        = "end offsets"
      val CommittedOffsets  = "committed offsets"
      val Commands: Seq[String] = Seq(Topics, TopicPartitions, BeginningOffsets, EndOffsets, CommittedOffsets)
    }
    case class Conf(param: String, paramType: ConfType = null) extends Op
    case class JsonCodec(encode: Boolean, op: Op) extends Op
    case class Cmd(cmd: Tresql, env: Tresql = null, wd: Tresql = null, timeout: Tresql = null)
    case class Cmds(pipeline: List[Cmd], in: Op = null, contentType: Tresql = null) extends Op
    /** This operation exists only in parsing stage for if operation */
    case class Else(action: Action) extends BlockOp
    case class Block(action: Action) extends BlockOp
    case object Commit extends Op
    case object Rollback extends Op
    /** Fails action with a Throwable.
      * If tresql is null, Throwable handled by enclosing 'recover' step is rethrown, i.e. 'rethrow'.
      * Otherwise tresql is evaluated - action is failed with result if it is Throwable,
      * i.e. 'throw :my_error', or with BusinessException with result as message,
      * i.e. "throw 'not allowed'". */
    case class Throw(tresql: String = null) extends Op

    case class This(conformTo: Option[OpResultType] = None) extends Op
    /**
     * @param name - optional variable name i.e. variable = ...
     * @param varTrans - variable transformation for operation
     * @param op - step operation
     * */
    case class Evaluation(name: Option[String], varTrans: List[VariableTransform], op: Op) extends Step
    case class SetEnv(name: Option[String], varTrans: List[VariableTransform], value: Op, add: Boolean = false) extends Step
    case class Return(name: Option[String], varTrans: List[VariableTransform], value: Op) extends Step
    case class Validations(name: Option[String], validations: Seq[String], db: Option[DbAccessKey]) extends Step
    case class RemoveVar(name: Option[String]) extends Step
    /** Action is executed if some of preceding steps of enclosing block throws an exception,
      * see {{{Action.regionsOf}}} */
    case class Recover(action: Action) extends Step {
      override def name: Option[String] = None
    }
    /** Checks respective auth of the executing action. Does not change action data. */
    case object Auth extends Step {
      override def name: Option[String] = None
    }

    /** Steps to be executed and 'recover' step handling their failure - null if region is not guarded. */
    case class Region(steps: List[(Step, String)], handler: Recover, handlerSrc: String)

    /** Splits steps into regions at 'recover' steps. Each 'recover' step handles failure of preceding
      * steps up to previous 'recover' step or block start. Trailing steps not followed by 'recover' step
      * form unguarded region with null handler.
      * 'recover' step with no steps to guard can never be executed, so no region is created for it.
      * Such steps are rejected at parsing stage, this is a defensive measure for action loaded from cache. */
    def regionsOf(steps: List[(Step, String)]): List[Region] = {
      def split(rest: List[(Step, String)], cur: List[(Step, String)], res: List[Region]): List[Region] =
        rest match {
          case Nil => (if (cur.isEmpty) res else Region(cur.reverse, null, null) :: res).reverse
          case (_: Recover, _) :: tail if cur.isEmpty => split(tail, Nil, res)
          case (r: Recover, src) :: tail => split(tail, Nil, Region(cur.reverse, r, src) :: res)
          case s :: tail => split(tail, s :: cur, res)
        }
      split(steps, Nil, Nil)
    }

    type OpTraverser[T] = T => PartialFunction[Op, T]
    type StepTraverser[T] = T => PartialFunction[Step, T]

    def opTraverser[T](opTrav: => OpTraverser[T], stepTrav: => StepTraverser[T])(
        extractor: OpTraverser[T]): OpTraverser[T] = {
      def traverse(state: T): PartialFunction[Op, T] = {
        case _: Tresql | _: RedirectToKey | _: Response |
             _: VariableTransforms | _: File | _: Conf | _: Cookie |
             _: This | _: Resource | _: Throw | Commit | Rollback | _: MsgRead | _: MsgAdmin | null => state
        case o: ViewCall => opTrav(state)(o.data)
        case Unique(o, _, _) => opTrav(state)(o)
        case Foreach(o, a, foldOp, _) =>
          val ns = traverseAction(a)(stepTrav)(opTrav(state)(o))
          if (foldOp == null) ns else opTrav(ns)(foldOp.op)
        case If(o, a, e) =>
          val r = traverseAction(a)(stepTrav)(opTrav(state)(o))
          if (e == null) r else traverseAction(e)(stepTrav)(r)
        case o: ToFile => opTrav(state)(o.contentOp)
        case o: Template => opTrav(opTrav(opTrav(opTrav(state)(o.body))(o.name))(o.dataOp))(o.converter)
        case Email(r, s, b, a, _, _) =>
          a.foldLeft(opTrav(opTrav(opTrav(state)(r))(s))(b))((st, at) => opTrav(st)(at.op))
        case o: Http => opTrav(state)(o.body)
        case h: HttpHeader => if (h.httpOp == null) state else opTrav(state)(h.httpOp)
        case Db(a, _, _) => traverseAction(a)(stepTrav)(state)
        case Block(a) => traverseAction(a)(stepTrav)(state)
        case MsgSend(_, _, _, _, _, _, _, a) => if (a == null) state else traverseAction(a)(stepTrav)(state)
        case MsgMultiSend(_, a, d) => traverseAction(d)(stepTrav)(traverseAction(a)(stepTrav)(state))
        case JsonCodec(_, o) => opTrav(state)(o)
        case i: Invocation => i.args.foldLeft(state)(opTrav(_)(_))
        case ExtractHttpEntity(_, _, o) => opTrav(state)(o)
        case ExtractParts(_, o) => opTrav(state)(o)
        case Cmds(_, in, _) => opTrav(state)(in)
      }
      state => extractor(state) orElse traverse(state)
    }

    def stepTraverser[T](opTrav: => OpTraverser[T], stepTrav: => StepTraverser[T])(
        extractor: StepTraverser[T]): StepTraverser[T] = {
      def traverse(state: T): PartialFunction[Step, T] = {
        case _: Validations | _: RemoveVar | Auth => state
        case s: Evaluation => opTrav(state)(s.op)
        case s: SetEnv => opTrav(state)(s.value)
        case s: Return => opTrav(state)(s.value)
        case s: Recover => traverseAction(s.action)(stepTrav)(state)
      }
      state => extractor(state) orElse traverse(state)
    }

    def traverseAction[T](action: Action)(stepTraverser: StepTraverser[T]): T => T =
      action.steps.map(_._1).foldLeft(_) { stepTraverser(_)(_) }

    object TresqlExtraction {
      type ViewExtractor[T] = T => ViewDef => T
      type TresqlExtractor[T] = T => Tresql => T
      type StepTresqlTraverser[T] = StepTraverser[State[T]]
      type OpTresqlTraverser[T] = OpTraverser[State[T]]

      case class State[T](
        action: String, name: String,
        viewDefs: Map[String, ViewDef],
        tresqlExtractor: TresqlExtractor[T],
        viewExtractor: ViewExtractor[T],
        processed: Set[(String, String)],
        value: T
      )

      def processView[T](stepTresqlTrav: => StepTresqlTraverser[T])(s: State[T]): State[T] = {
        if (s.processed(s.action -> s.name)) s else {
          def process(vn: String, initVal: T, processed: Set[String]): T = {
            if (processed(vn)) initVal else {
              val vd = s.viewDefs(vn)
              val newVal = s.viewExtractor(initVal)(vd)
              vd.fields
                .collect { case f if f.type_.isComplexType => f.type_.name }
                .foldLeft(newVal -> (processed + vn)) {
                  case ((res, pr), fName) => process(fName, res, pr) -> (pr + fName)
                }._1
            }
          }

          val newVal = process(s.name, s.value, Set())
          val s1 = s.copy(value = newVal, processed = s.processed + (s.action -> s.name))
          val vd = s1.viewDefs(s.name)
          vd.actions.get(s1.action).map { a =>
            traverseAction(a)(stepTresqlTrav)(s1)
          }.getOrElse(s1)
        }
      }

      def opTresqlTraverser[T](opTresqlTrav: => OpTresqlTraverser[T],
        stepTresqlTrav: => StepTresqlTraverser[T])(extractor: OpTresqlTraverser[T]):
          OpTresqlTraverser[T] = {
        def traverse(state: State[T]): PartialFunction[Op, State[T]]= {
          val nv: T => Tresql => T = v => t => Option(t).map(state.tresqlExtractor(v)(_)).getOrElse(v)
          def opTrTr = opTresqlTrav(state)
          def us(s: State[T], v: T) = { s.copy(value = v) }
          {
            case t: Tresql => us(state, nv(state.value)(t))
            case Response(codeTresql, _, hops, body) =>
              val s = us(state, nv(state.value)(codeTresql))
              hops.foldLeft(opTresqlTrav(s)(body)){ (resSt, hdop) =>
                us(resSt, nv(resSt.value)(hdop.tresql))
              }
            case Resource(nameTresql, contentTypeTresql) =>
              val s1 = us(state, nv(state.value)(nameTresql))
              us(s1, nv(s1.value)(contentTypeTresql))
            case File(idShaTresql, _, _) => us(state, nv(state.value)(idShaTresql))
            case ToFile(contentOp, nameTresql, contentTypeTresql, _) =>
              val s1 = opTrTr(contentOp)
              val s2 = us(s1, nv(s1.value)(nameTresql))
              us(s2, nv(s2.value)(contentTypeTresql))
            case Template(body, name, dataOp, filenameTresql, converter) =>
              val s = opTresqlTrav(opTresqlTrav(opTresqlTrav(opTresqlTrav(state)(body))(name))(dataOp))(converter)
              us(s, nv(s.value)(filenameTresql))
            case Email(r, s, b, a, _, _) =>
              a.foldLeft(
                opTresqlTrav(opTresqlTrav(opTresqlTrav(state)(r))(s))(b)
              )((st, at) => opTresqlTrav(st)(at.op))
            case Http(_, uriTresql, headerTresql, body, _, _, _) =>
              val s1 = us(state, nv(state.value)(Tresql(uriTresql.uriTresql)))
              val s2 = us(s1, nv(s1.value)(headerTresql))
              opTresqlTrav(s2)(body)
            case HttpHeader(_, httpOp, _) => opTresqlTrav(state)(httpOp)
            case r: MsgRead =>
              Seq(r.from, r.group, r.to, r.timeout, r.committer, r.commitMetadata, r.using, r.restart,
                r.atMostOnce, r.decodeError).foldLeft(state)((s, t) => us(s, nv(s.value)(t)))
            case s: MsgSend =>
              val s1 = Seq(s.to, s.key, s.headers, s.using, s.restart, s.filter).foldLeft(state)((st, t) => us(st, nv(st.value)(t)))
              if (s.action == null) s1 else traverseAction(s.action)(stepTresqlTrav)(s1)
            case m: MsgMultiSend =>
              val s1 = us(state, nv(state.value)(m.restart))
              traverseAction(m.destinations)(stepTresqlTrav)(traverseAction(m.action)(stepTresqlTrav)(s1))
            case a: MsgAdmin => us(state, nv(state.value)(a.args))
            case ViewCall(method, view, data, _) =>
              val vn = if (view == "this") state.name else view
              val ns = opTrTr(data)
              processView(stepTresqlTrav)(ns.copy(action = method, name = vn))
            case Invocation(_, _, o, _) => o.foldLeft(state)(opTresqlTrav(_)(_))
            case ExtractHttpEntity(_, _, o) => opTrTr(o)
            case ExtractParts(_, o) => opTrTr(o)
            case Cmds(pipeline, in, contentType) =>
              val s = pipeline.foldLeft(opTrTr(in)) { (s, c) =>
                Seq(c.cmd, c.env, c.wd, c.timeout).foldLeft(s)((st, t) => us(st, nv(st.value)(t)))
              }
              us(s, nv(s.value)(contentType))
          }
        }
        opTraverser(opTresqlTrav, stepTresqlTrav) { state => extractor(state) orElse traverse(state) }
      }

      def stepTresqlTraverser[T](opTresqlTrav: => OpTresqlTraverser[T],
        stepTresqlTrav: => StepTresqlTraverser[T])(
        extractor: StepTresqlTraverser[T]): StepTresqlTraverser[T] = {
        def traverse(state: State[T]): PartialFunction[Step, State[T]] = {
          {
            case Validations(_, validations, _) =>
              val nv = validations.foldLeft(state.value) { (v, s) =>
                state.tresqlExtractor(v)(Tresql(s))
              }
              state.copy(value = nv)
          }
        }
        stepTraverser(opTresqlTrav, stepTresqlTrav)(state => extractor(state) orElse traverse(state))
      }
    }
  }

  case class Action(steps: List[(Action.Step, String)]) {
    /** Action steps split into regions at 'recover' steps, see {{{Action.regionsOf}}} */
    lazy val regions: List[Action.Region] = Action.regionsOf(steps)
  }

  /** Database name (as used in mojoz metadata) and corresponding connection pool name */
  case class DbAccessKey(
    db: String,
  )

  trait AppViewDefExtras {
    val limit: Int
    val paths: Seq[String]
    val explicitDb: Boolean
    val decoder: RequestDecoder
    val maxContentSize: jLong
    val timeout: FiniteDuration
    val sqlTimeout: FiniteDuration
    val auth: AuthFilters
    val apiMethodToRoles: Map[String, Set[String]]
    val actions: Map[String, Action]
    val actionToDbAccessKeys: Map[String, Seq[DbAccessKey]]
    val minKeySizeForCollection: Int
    val maxKeySizeForCollection: Int
  }

  private [wabase] case class AppViewDef(
    limit: Int = 1000,
    paths: Seq[String] = Nil,
    explicitDb: Boolean = false,
    decoder: RequestDecoder = DefaultDecoder,
    maxContentSize: jLong = null,
    timeout: FiniteDuration = null,
    sqlTimeout: FiniteDuration = null,
    auth: AuthFilters = AuthFilters(Nil, Nil, Nil, Nil, Nil),
    apiMethodToRoles: Map[String, Set[String]] = Map(),
    actions: Map[String, Action] = Map(),
    actionToDbAccessKeys: Map[String, Seq[DbAccessKey]] = Map.empty,
    minKeySizeForCollection: Int = 0,
    maxKeySizeForCollection: Int = 0,
  ) extends AppViewDefExtras

  case class FieldApiOps(
    insertable: Boolean,
    updatable: Boolean,
    excluded: Boolean,
  ) {
    val readonly = !insertable && !updatable || excluded
  }

  trait AppFieldDefExtras {
    val api: FieldApiOps
    val label: String
    val required: Boolean
    val sortable: Boolean
    val visible: Boolean
  }

  private [wabase] case class AppFieldDef(
    api:  FieldApiOps = FieldApiOps(insertable = false, updatable = false, excluded = false),
    label:     String = null,
    required: Boolean = false,
    sortable: Boolean = false,
    visible:  Boolean = true,
  ) extends AppFieldDefExtras

  val WabaseViewExtrasKey = "wabase-view-extras"
  val WabaseFieldExtrasKey = "wabase-field-extras"
  implicit class AugmentedAppViewDef(viewDef: ViewDef)
         extends QuereaseMetadata.AugmentedQuereaseViewDef(viewDef)
            with AppViewDefExtras {
    private val defaultExtras = AppViewDef()
    private val appExtras = extras(WabaseViewExtrasKey, defaultExtras)
    override val limit = appExtras.limit
    override val paths = appExtras.paths
    override val explicitDb = appExtras.explicitDb
    override val decoder = appExtras.decoder
    override val maxContentSize = appExtras.maxContentSize
    override val timeout = appExtras.timeout
    override val sqlTimeout = appExtras.sqlTimeout
    override val auth = appExtras.auth
    override val apiMethodToRoles = appExtras.apiMethodToRoles
    override val actions = appExtras.actions
    override val actionToDbAccessKeys = appExtras.actionToDbAccessKeys
    override val minKeySizeForCollection = appExtras.minKeySizeForCollection
    override val maxKeySizeForCollection = appExtras.maxKeySizeForCollection
    def updateWabaseExtras(updater: AppViewDef => AppViewDef): ViewDef =
      updateExtras(WabaseViewExtrasKey, updater, defaultExtras)

    override protected def updateExtrasMap(extras: Map[String, Any]) = viewDef.copy(extras = extras)
    override protected def extrasMap = viewDef.extras
  }
  implicit class AugmentedAppFieldDef(fieldDef: FieldDef)
         extends QuereaseMetadata.AugmentedQuereaseFieldDef(fieldDef)
            with AppFieldDefExtras {
    private val defaultExtras = AppFieldDef()
    val appExtras = extras(WabaseFieldExtrasKey, defaultExtras)
    override val api = appExtras.api
    override val label = appExtras.label
    override val required = appExtras.required
    override val sortable = appExtras.sortable
    override val visible = appExtras.visible
    def updateWabaseExtras(updater: AppFieldDef => AppFieldDef): FieldDef =
      updateExtras(WabaseFieldExtrasKey, updater, defaultExtras)

    override protected def updateExtrasMap(extras: Map[String, Any]): Any = fieldDef.copy(extras = extras)
    override protected def extrasMap = fieldDef.extras
  }

  case class PathNameAndParameters(
    name: String,
    parameters: Seq[PathParameter]
  )

  case class PathParameter(
    name: String,
    typeName: String,
    pattern: String,
  )

  case class RouteDef(
    methods: Set[HttpMethod],
    path: Regex,
    requestHandler: Action.Invocation,
    errorHandler: Action.Invocation,
    pathNamesAndParameters: Seq[PathNameAndParameters],
    extras: Map[String, Any],
  )

  trait AppMdConventions extends MdConventions {
    def isIntegerName(name: String) = false
    def isDecimalName(name: String) = false
  }

  import MdConventions._
  class DefaultAppMdConventions(resourceLoader: String => InputStream)(
    integerNamePatternStrings: Seq[String] =
      namePatternsFromResource("/md-conventions/integer-name-patterns.txt", Nil, resourceLoader),
    decimalNamePatternStrings: Seq[String] =
      namePatternsFromResource("/md-conventions/decimal-name-patterns.txt", Nil, resourceLoader),
  ) extends SimplePatternMdConventions(resourceLoader) with AppMdConventions {

  def this() = this(classOf[DefaultAppMdConventions].getResourceAsStream _)()

  val integerNamePatterns = integerNamePatternStrings.map(pattern).toSeq
  val decimalNamePatterns = decimalNamePatternStrings.map(pattern).toSeq

  override def isIntegerName(name: String) =
    integerNamePatterns exists matches(name)
  override def isDecimalName(name: String) =
    decimalNamePatterns exists matches(name)
  }

  object AppConstraintNamingRules extends SimpleConstraintNamingRules {
    override val maxNameLen = 63 // default maximum identifier length on postgres
  }

  /** Map key for unqualified `auth` expressions kept beside the step-only specifiers. */
  private[wabase] val UnqualifiedAuthOp = "auth.*"

  object KnownAuthOps {
    val Get    = Action.Get
    val List   = Action.List
    val Save   = Action.Save
    val Insert = Action.Insert
    val Update = Action.Update
    val Delete = Action.Delete
    /** Every action name. `get`, `list`, `save`, `insert`, `update` and `delete` fill
      * persistence filters. The other names are checked by the auth step only. */
    def apply(): Set[String] = Action()
  }

  object KnownViewExtras {
    val Api = "api"
    val Auth = "auth"
    val Key   = "key"
    val Limit = "limit"
    val Paths = "paths"
    val Validations = "validations"
    val ExplicitDb = "explicit db"
    val Decoder = "decoder"
    val Timeout = "timeout"
    val SqlTimeout = "sql-timeout"
    val Swagger = "swagger"
    val QuereaseViewExtrasKey = QuereaseMetadata.QuereaseViewExtrasKey
    val WabaseViewExtrasKey = AppMetadata.WabaseViewExtrasKey
    def apply() =
      Set(Api, Auth, Key, Limit, Paths, Validations, ExplicitDb,
          Decoder, Timeout, SqlTimeout, Swagger, QuereaseViewExtrasKey, WabaseViewExtrasKey,
          "dto", // for plugin - should dto be generated for this view
      ) ++
        Action()
  }
  object KnownFieldExtras {
    val FieldApi = "field api" // avoid name clash with "api"

    val Excluded = "excluded"
    val Readonly = "readonly"
    val Readwrite = "readwrite"
    val NoInsert = "no insert"
    val NoUpdate = "no update"

    val Domain = "domain" // legacy, not ported, ignored
    val Required = "required"
    val Sortable = "sortable"
    val Hidden = "hidden"
    val Visible = "visible"
    val Initial = "initial"
    val Swagger = "swagger"
    val QuereaseFieldExtrasKey = QuereaseMetadata.QuereaseFieldExtrasKey
    val WabaseFieldExtrasKey = AppMetadata.WabaseFieldExtrasKey
    def apply() = Set(
      Domain, Hidden, Sortable, Visible, Required,
      FieldApi, Initial, Swagger, QuereaseFieldExtrasKey, WabaseFieldExtrasKey)
  }


  object ViewDefExtrasUtils {
    def getStringSeq(name: String, extras: Map[String, Any]): Seq[String] = {
      getSeq(name, extras) map {
        case s: java.lang.String => s
        case m: java.util.Map[_, _] =>
          if (m.size == 1) m.entrySet.asScala.toList.head.getKey.toString
          else m.toString // TODO error?
        case x => x.toString
      }
    }
    def getSeq(name: String, extras: Map[String, Any]): Seq[_] =
      Option(extras).flatMap(_ get name) match {
        case Some(s: java.lang.String) => Seq(s)
        case Some(a: java.util.ArrayList[_]) => a.asScala.toList
        case None => Nil
        case Some(null) => Seq("")
        case Some(x) => Seq(x)
      }
    def getIntExtra(name: String, viewDef: ViewDef) =
      Option(viewDef.extras).flatMap(_ get name).map {
        case i: Int => i
        case x => sys.error(
          s"Expecting int value, viewDef, key: ${viewDef.name}, $name")
      }
    def getStringExtra(name: String, viewDef: ViewDef) =
      Option(viewDef.extras).flatMap(_ get name).map {
        case s: String => s
        case x => sys.error(
          s"Expecting string value, viewDef, key: ${viewDef.name}, $name")
      }
    def getBooleanExtraOpt(name: String, viewDef: ViewDef) =
      Option(viewDef.extras).flatMap(_ get name).map {
        case b: Boolean => b
        case s: String if s == name => true
        case x => sys.error(
          s"Expecting boolean value or no value, viewDef, key: ${viewDef.name}.$name")
      }
    def getBooleanExtra(name: String, viewDef: ViewDef) =
      getBooleanExtraOpt(name, viewDef) getOrElse false

    def toAuth(viewDef: ViewDef, authPrefix: String, knownAuthOps: Set[String]): AuthFilters =
      toAuthAndActionAuth(viewDef, authPrefix, knownAuthOps)._1

    /** Persistence filters, and auth expressions that belong to the auth step only.
      * Step-only specifiers are `count`, `upsert`, `update+`, `head`, `options`, `post`,
      * `put`, `new` and `job`. Unqualified `auth` is included only when an action outside
      * the persistence filters has steps; those actions do not read [[AuthFilters]]. */
    def toAuthAndActionAuth(
      viewDef: ViewDef, authPrefix: String, knownAuthOps: Set[String],
    ): (AuthFilters, Map[String, Seq[String]]) = {
      import KnownAuthOps._
      val (filters, extra) = viewDef.extras.keySet
        .filter(k => k == authPrefix || k.startsWith(authPrefix + " "))
        .foldLeft((AuthEmpty, Map.empty[String, Seq[String]])) { case ((a, extra), k) =>
          val exprs = getStringSeq(k, viewDef.extras)
          if (k == authPrefix)
            (a.copy(
              forGet = a.forGet ++ exprs,
              forList = a.forList ++ exprs,
              forInsert = a.forInsert ++ exprs,
              forUpdate = a.forUpdate ++ exprs,
              forDelete = a.forDelete ++ exprs),
              extra + (UnqualifiedAuthOp -> (extra.getOrElse(UnqualifiedAuthOp, Nil) ++ exprs)))
          else {
            val ops = k.substring(authPrefix.length).trim.split("[\\s,]+").toList.filter(_ != "")
            val unknownAuthOps = ops.toSet -- knownAuthOps
            if (unknownAuthOps.nonEmpty)
              sys.error(
                s"Unknown auth specifier(s), viewDef: ${viewDef.name}, specifier(s): ${unknownAuthOps.mkString(", ")}")
            ops.foldLeft((a, extra)) { case ((a, extra), op) =>
              op match {
                case Get => (a.copy(forGet = a.forGet ++ exprs), extra)
                case List => (a.copy(forList = a.forList ++ exprs), extra)
                case Save => (a.copy(
                  forInsert = a.forInsert ++ exprs,
                  forUpdate = a.forUpdate ++ exprs), extra)
                case Insert => (a.copy(forInsert = a.forInsert ++ exprs), extra)
                case Update => (a.copy(forUpdate = a.forUpdate ++ exprs), extra)
                case Delete => (a.copy(forDelete = a.forDelete ++ exprs), extra)
                case _ => (a, extra + (op -> (extra.getOrElse(op, Nil) ++ exprs)))
              }
            }
          }
        }
      val unqualified = extra.getOrElse(UnqualifiedAuthOp, Nil).filter(s => s != null && s.trim.nonEmpty)
      val stepOnly = extra - UnqualifiedAuthOp
      val needsUnqualified =
        unqualified.nonEmpty && Action().exists { action =>
          !readsPersistenceAuth(action) && getSeq(action, viewDef.extras).nonEmpty
        }
      (filters, if (needsUnqualified) stepOnly + (UnqualifiedAuthOp -> unqualified) else stepOnly)
    }

    /** Actions whose auth step reads [[AuthFilters]], which already include unqualified `auth`. */
    private def readsPersistenceAuth(action: String): Boolean = {
      import Action._
      action match {
        case Get | List | Count | Insert | Update | UpdatePlus | Delete | Save | Upsert => true
        case _ => false
      }
    }
  }

  object FieldDefExtrasUtils {
    def fieldNameToLabel(n: String) =
      n.replace("_", " ").capitalize
    def fieldLabelFromName(f: FieldDef) = fieldNameToLabel(f.fieldName)
    def getExtraOpt(viewDef: ViewDef, f: FieldDef, key: String) =
      Option(f.extras).flatMap(_ get key).map {
        case s: String => s
        case i: Int => i.toString
        case l: Long => l.toString
        case d: Double => d.toString
        case bd: BigDecimal => bd.toString
        case b: Boolean => b.toString
        case null => null
        case x => sys.error(
          s"Expecting String, AnyVal, BigDecimal value or no value, viewDef field, key: ${viewDef.name}.${f.name}, $key")
      }
    def getBooleanExtraOpt(viewDef: ViewDef, f: FieldDef, key: String) =
      Option(f.extras).flatMap(_ get key).map {
        case b: Boolean => b
        case s: String if s == key => true
        case x => sys.error(
          s"Expecting boolean value or no value, viewDef field, key: ${viewDef.name}.${f.name}, $key")
      }
    def getBooleanExtra(viewDef: ViewDef, f: FieldDef, key: String) =
      getBooleanExtraOpt(viewDef, f, key) getOrElse false
  }

  object ActionCache {
    val QuereaseActionCacheName = "querease-action-cache.cbor"
    import io.bullet.borer._
    import CacheIo.actionCodec

    def loadSerializedCache(getResourceAsStream: String => InputStream): Map[String, Action] = {
      val res = getResourceAsStream(s"/$QuereaseActionCacheName")
      if (res == null) {
        logger.debug(s"No querease view action cache resource - '/$QuereaseActionCacheName' found")
        Map()
      } else {
        val cache =
          Cbor.decode(res).to[Map[String, Action]].value
        logger.debug(s"Querease action cache loaded for ${cache.size} views.")
        cache
      }
    }

    def serializeCache(cache: CacheBase[Action]): Map[String, Array[Byte]] = {
      Map(QuereaseActionCacheName -> Cbor.encode(cache.toMap).toByteArray)
    }

    def createCache(initData: Map[String, Action], maxSize: Int): CacheBase[Action] = {
      val cache = new SimpleCacheBase[Action](maxSize, "Action cache")
      cache.load(initData)
      cache
    }
  }

  import org.apache.pekko.http.scaladsl.server.PathMatcher
  import org.apache.pekko.http.scaladsl.server.PathMatchers._
  /**
   * Path matcher can be used to extract fragments from swagger section in route or view definitions
   * */
  def swaggerPathToPathMatcher(path: String): PathMatcher[Unit] = {
    val isParam = """\{[^}]+\}""".r
    val swaggerSegments = path.stripPrefix("/").split("/", -1)  // negative second parameter ensures empty string(s) at the end of array if path ends with slash(es)
    swaggerSegments.foldLeft[PathMatcher[Unit]](Neutral) {
      (pm, seg) =>
        if (isParam.pattern.matcher(seg).matches()) (pm / Segment).tmap(_ => ())
        else (pm / seg).tmap(_ => ())
    }
  }
  def isFullMatch(path: Uri.Path, matcher: PathMatcher[Unit]): Boolean = {
    matcher(path) match {
      case m: PathMatcher.Matched[_] => m.pathRest.isEmpty
      case _ => false
    }
  }

  def sha256(data: Any): String = {
    java.security.MessageDigest.getInstance("SHA-256")
      .digest(ResultEncoder.encodeAnyToJsonBytes(data))
      .map("%02x".format(_)).mkString
  }

  def loadExtraMetadata(): Seq[YamlMd] =
    invokeFunction(config.getString("app.wabase-extra-metadata.loader"), Nil)(
      scala.concurrent.ExecutionContext.global).asInstanceOf[Seq[YamlMd]]

  def metadataFromFiles(): Seq[YamlMd] = config.getStringList("app.wabase-extra-metadata.paths")
    .asScala.toList.flatMap(YamlMd.fromFiles(_))
}
