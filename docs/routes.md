# Route processing

- [Handlers](#handlers)
  - [Tresql parameters](#tresql-parameters)
    - [Request body](#request-body)
  - [Handler implementation](#handler-implementation)
  - [Handler aliases](#handler-aliases)
- [Provided handlers](#provided-handlers)
  - [Audit](#audit)
  - [CSRF defence](#csrf-defence)
  - [I18n](#i18n)
  - [Metadata](#metadata)
  - [Action](#action)
  - [Authentication](#authentication)
  - [Deferred](#deferred)
  - [File](#file)
  - [Event notifications](#event-notifications)
  - [Request](#request)
  - [Response](#response)
  - [Security headers](#security-headers)
- [Error handling](#error-handling)
  - [Provided error handlers](#provided-error-handlers)
  - [Custom error handler](#custom-error-handler)

Routes are defined in YAML files under `routes/`:

```
on: [<space separated http method(s)>] <path regexp> | <openapi style path>
do: <handler expression>
[recover: error handler]
```

## Handlers

Handler as a type:

```scala
type RequestHandler = WabaseRequestContext => Future[HttpResponse]
```

Handler as a handler chain member in handler expression:

```
<member 1> <member 2> … <member N>
```

Handler chain resulting type is `RequestHandler`.

Handlers can have ordered and injectable (implicit) parameters. Ordered parameters
must be specified in route `do` expression, injectable parameters are provided
automatically.

An ordered parameter can be a string constant, a number constant, `null`, a
reference to a path regexp group like `$<group nr>`, or a tresql expression, see
[Tresql parameters](#tresql-parameters). Such parameters are put in comma
separated parentheses, for example `response(200, 'slow done')`.

The last ordered parameter can instead be an inner handler invocation. It is written
after the parentheses rather than inside them — that is what forms a handler chain, so
in `maybeDeferred sleepAndRespond(500)` the handler `sleepAndRespond(500)` is the last
ordered parameter of `maybeDeferred`.

Example:

```yaml
on: /data/(\w+(?::(?:new|count))?)(/.+)?
do: authenticateOpt doAction $1

on: GET /slow-respond
do: authenticateOpt maybeDeferred sleepAndRespond(500) response(200, 'slow done')

on: POST PUT /request-info
do: wabase.app.BusinessScenariosSpecs.requestInfo
```

`sleepAndRespond` above is not a wabase handler — it is an application defined alias, as
declared in the integration test `reference.conf`. See [Handler aliases](#handler-aliases).

### Tresql parameters

Any ordered parameter that is not a constant or a lone group ref is evaluated
as a tresql expression for each request, before the handler is invoked.
Bind variables available in the expression:

- request parameters, for example `:name` from `?name=Ann`
- `:__path` – path segments, indexed from 0, for example for `/person/7`
  `:__path.0` is `person`, `:__path.1` is `7` and `:__path.size` is `2`
- `$<group nr>` – path regexp group, bound as a variable (it can be repeated
  and used in any order, request parameters cannot override it)
- action environment – application state, session, `:current_user`
  (request parameters cannot override these either)
- `:__body` – decoded request body, see [Request body](#request-body)

The result is converted to the handler parameter type:

| Parameter type | Value |
|---|---|
| scalar (`String`, `Long`, …) | single value (first column of the first row) |
| `Dto` or `Map[String, Any]` | single row, `null` if no rows, error if more than one |
| `Array`/`Seq` of `Dto` or maps | all rows |
| `Iterator`, `Result` | not supported – the result is closed after evaluation |

A DML expression (insert, update, delete) gives the inserted id if available, otherwise the
affected row count.

Each tresql parameter is evaluated in its own transaction, which is committed after the
evaluation, or rolled back if it fails. It is not part of a transaction of the handler, other
parameters or the rest of the chain – a later failure does not roll back the changes. Use view
actions (`doAction`) for data changes which need validation, auditing or a common transaction.

Child queries with a database prefix (`|db:…`) get a connection to that
database.

Example:

```yaml
on: /greet/(\w+)
do: greet('Hello ' || :name || ' from ' || $1, :current_user.name)
```

#### Request body

If a tresql parameter references `:__body`, the request body is read and decoded before the
handler is invoked, and bound to `:__body`:

- JSON or CBOR body – map, array or scalar value, for example `:__body.name` for an object,
  `id in (:__body)` for an array
- `application/x-www-form-urlencoded` or `multipart/form-data` – map of form fields
- empty body – `null`. `:__body.name?` is then undefined, `:__body.name` is bound to `null`

Request parameters cannot override `:__body`. The body is read only if `:__body` is referenced in
the expression itself, not in a tresql macro it calls.

The body is read into memory. The entity size limit applies – pekko
`pekko.http.server.parsing.max-content-length` or a limit set earlier in the chain by
`withReqMaxContentSize` or `withViewReqMaxContentSize`. A larger body fails with `413`. The
read must complete within the request timeout (`Timeout-Access` header, can be changed by
`withReqTimeout` or `withViewReqTimeout`), or, if the request timeout is infinite, within
`app.strict-entity-timeout` (default `pekko.http.server.idle-timeout`).

After the body is read, the handler and the rest of the chain get the request with an
in-memory (strict) entity, so it can be decoded again, for example by a `Map[String, Any]`
handler parameter or by `doAction`.

```yaml
on: POST /person/(\w+)/rename
do: withReqMaxContentSize('64k') rename($1, :__body.name)
```

### Handler implementation

Handlers are implemented as scala/java functions.

Since handlers can be chained, each chain element can be a context transformer,
response transformer, handler with inner handler or simple handler.

Handlers can have following parameters:

1. `WabaseRequestContext`
2. `HttpRequest`
3. `HttpResponse` or `Future[HttpResponse]` — this is response transformer
4. `ActorSystem`
5. `ExecutionContext`
6. `RequestHandler`
7. `WabaseUser`
8. `ApplicationState`
9. `Uri`
10. `Map[String, Any]`, `Seq[Any]`, `java.util.Map[_, _]`, `java.util.List[_]`, `String` — as decoded request entity

Context transformer handlers can return values of following types or `Future` of them:

1. `WabaseRequestContext`
2. `HttpRequest`
3. `Uri`
4. `ApplicationState`
5. `WabaseUser`

Other types of handler can return following types or `Future` of them:

1. `HttpResponse`
2. `String`
3. Different types of scala and java collections — `Map`, `List`, `Iterable`, `Option` …
4. `Dto`
5. `RequestHandler`

Handler with inner handler typically returns handler.

### Handler aliases

Default handler aliases are defined in `reference.conf` parameter section
`app.wabase-call-alias`. Application can define its own handler aliases.

An alias without a dot is looked up in `app.wabase-call-alias`, and resolution is
recursive, so an alias may point to another alias. A name containing a dot is treated
as a fully qualified `<class or object>.<function>` and used as is — that is why
`do: wabase.app.BusinessScenariosSpecs.requestInfo` in the examples above needs no
alias.

Note that scala default parameter values are not applied, because handlers are invoked
reflectively. Every ordered parameter must be given explicitly, for example
`hstsHeaders(31536000, 'true')`.

## Provided handlers

Handlers below are grouped as in `app.wabase-call-alias`. Unless stated otherwise they
are implemented in `org.wabase.handlers`. The miscellaneous block of
`app.wabase-call-alias` does not hold route handlers, it holds functions callable from view
action definitions, see [action functions](action-functions.md). The error handlers block
holds route `recover` handlers, see [Error handling](#error-handling).

### Audit

`org.wabase.audit.Audit`

| Alias | Description |
| --- | --- |
| `audit` | Takes inner handler, records request and response of the wrapped chain to the audit db pool (`audit-pool-name`). |

Records are not inserted during the request. They are appended to a buffer, and a background reader
inserts them into the audit database. `app.audit-queue.implementation` selects the buffer:

- `file` (default) appends to files under `app.audit-queue.path`. That directory must be local disk,
  not a network or temporary path, and must not be shared by several nodes.
- `message` publishes each record to `app.audit-queue.topic` through messaging provider
  `app.audit-queue.provider` (default `main`) and reads it back with consumer group
  `app.audit-queue.group`. The provider is configured under `msg-provider`, see
  [messaging](messaging.md). Several nodes can share one topic. The reader inserts a batch and
  commits it before saving the next batch. Delivery is at least once: a record can be inserted
  again when it was saved but not yet committed. `AuditBuffer.writeRecord` returns a future that completes when the buffer has
  accepted the record. For the message buffer that is provider acceptance, and the future fails
  after `app.audit-queue.send-timeout`. Optional `app.audit-queue.partition` pins every record to
  one partition. Other `app.audit-queue` keys configure the reader and override `msg-provider`
  settings, for example `consumer.kafka-clients`. By default a group with no committed offset reads
  from the start of the topic (`consumer.kafka-clients.auto.offset.reset = earliest`), so records
  written before the reader joined are not skipped.

A write that the buffer does not accept stops the process, and so does a buffer that cannot be
created on the first audit record (for example, the messaging provider is not configured). The file reader keeps the same behavior.

The buffer and its reader start on the first audit record after the process starts. Records left in
the buffer by the previous run are saved to the audit database after that.

### CSRF defence

`CSRFHandlers`

| Alias | Description |
| --- | --- |
| `checkCsrfToken` | Request transformer. Requires `XSRF-TOKEN` cookie to match `X-XSRF-TOKEN` header, throws `CSRFException` otherwise. |
| `checkSameOrigin` | Request transformer. Requires request `Origin` or `Referer` to match `app.host` (or `X-Forwarded-Host` when `app.host` is not set). |
| `setCsrfCookie` | Response transformer. Sets `XSRF-TOKEN` cookie to a fresh unique value. Cookie can be adjusted via `app.csrf.cookie-transformer`. |
| `deleteCsrfCookie` | Response transformer. Deletes `XSRF-TOKEN` cookie. |

### I18n

`I18nHandlers`

| Alias | Description |
| --- | --- |
| `setLanguage(lang)` | Response transformer. Sets application state language cookie. |
| `i18nTranslate(name, key, params)` | Translates `key` from bundle `name` in current locale. `params` is a slash separated segment list. |
| `i18nResources` | Returns all i18n resources for current locale. |
| `i18nResourcesFromBundle(bundleName)` | Returns i18n resources of one bundle for current locale. |

Current locale comes from application state, so these are normally preceded by
`extractState` or by an action handler that extracts state itself.

### Metadata

`MetadataHandlers`

| Alias | Description |
| --- | --- |
| `api` | Returns json of api available to current user. |
| `metadata(viewName)` | Returns view metadata json. `*` returns metadata of the whole api. |
| `swaggerJson` | Returns generated `swagger.json`. |
| `swaggerYaml` | Returns generated `swagger.yaml`. |

`metadata`, `swaggerJson` and `swaggerYaml` are conditional — they respond `304` on
matching `If-None-Match` / `If-Modified-Since`, using metadata version and application
startup time. Generation, overrides and merge for swagger are described in
[swagger](swagger.md).

### Action

`ActionHandlers`

| Alias | Description |
| --- | --- |
| `doAction(view_action)` | Main crud entry point. Resolves view, action and key from `view_action`, request path and http method, then runs the view action and marshals its result. |
| `doRequest(handlerName)` | Invokes handler `handlerName` with key taken from path after the handler name segment. |
| `startJob(jobName)` | `POST` only. Starts named job with query and entity parameters. Responds `200` when the job started, `202` when it was queued (`app.job.queue-size`), `409` when it is already running and was not queued, `404` when the job is not found. The default database queue also queues a run when another node holds the running lock. The in-memory queue rejects that request. See [job queue](view-actions.md#job-queue). |

`view_action` is `<view name>` optionally suffixed with `:count` or `:new`. Without
a suffix the action is chosen by http method — `GET` to get, `DELETE` to delete, `HEAD`
to head, `OPTIONS` to options, and `POST` / `PUT` according to `app.action-for-http.post`
and `app.action-for-http.put`.

### Authentication

`AuthenticationHandlers`

| Alias | Description |
| --- | --- |
| `authenticate` | Takes inner handler. Requires valid session, fails with `AuthenticationException` otherwise. Renews session cookie on successful response. |
| `authenticateOpt` | Same, but a missing or invalid session is not an error — inner handler simply runs without user. |
| `authenticateDomainAndPath(domain, path)` | `authenticate` with explicit session cookie domain and path. |
| `authenticateDomainAndPathOpt(domain, path)` | `authenticateOpt` with explicit session cookie domain and path. |
| `checkRole(role)` | Context transformer. `401` when there is no user, `403` when user does not have the role. |
| `extractBasicHttpCredentials` | Returns `WabaseUser` holding credentials from `Authorization: Basic` header. |
| `extractFormDataCredentials` | Returns `WabaseUser` holding credentials from request entity. |
| `extractJwtTokenCredentials` | Returns `WabaseUser` holding claims of `Authorization: Bearer` jwt token. |
| `setSessionCookie` | Response transformer. Sets encrypted session cookie. |
| `setSessionCookieOpt` | Same, but does nothing when there is no user. |
| `setDomainAndPathSessionCookie(domain, path)` | `setSessionCookie` with explicit cookie domain and path. |
| `setDomainAndPathSessionCookieOpt(domain, path)` | `setSessionCookieOpt` with explicit cookie domain and path. |
| `removeSessionCookie` | Response transformer. Deletes session cookie. |
| `setAnonSessionCookie` | Response transformer. Sets session cookie holding a new anonymous session id. |

The `extract*Credentials` handlers only build a `WabaseUser` carrying credentials — they
do not verify them. Verification belongs to the login view action, which is typically
followed by `setSessionCookie`.

Session cookies are set only on a successful response status.

### Deferred

`DeferredHandlers`

| Alias | Description |
| --- | --- |
| `doDeferred` | Takes inner handler. Always defers — responds `202` with `{"deferred": "<hash>"}` and runs the inner handler in the deferred module. |
| `maybeDeferred` | Takes inner handler. Defers only when request path or request headers ask for it, otherwise runs the inner handler directly. |
| `doDeferredModule(module)` | `doDeferred` in deferred module `module`, configured in `app.deferred-requests.modules` with its own workers. Fails if module is not configured. |
| `maybeDeferredModule(module)` | `maybeDeferred` in deferred module `module`. |
| `deferredResult(deferred_id)` | Returns result of a previously deferred request. |

All require deferred requests to be enabled (`app.deferred-requests.enabled`).

Deferred request statuses are published to the user who made the request; subscribe to them with
`subscribeToUserServerSentEvents` or `subscribeToUserWebSocketMessages`. Deferred requests are
registered under the authenticated user name, so authenticate before deferring - deferred requests
of anonymous users share one user.

### File

`FileHandlers`

| Alias | Description |
| --- | --- |
| `fileUpload(name)` | Streams request entity into the default file streamer, returns file info map. `name` defaults to `file` when empty. |
| `fileUploadUsing(name, fsName)` | `fileUpload` using named file streamer. |
| `fileDownload(id, hash)` | Responds with file from the default file streamer, `404` when not found. |
| `fileDownloadUsing(id, hash, fsName)` | `fileDownload` using named file streamer. |

`doFileCleanup` is listed in the same block, but it is `org.wabase.FileCleanup.doCleanup`
and takes querease, resources and file streamers (with implicit execution context and actor
system, also injected) and returns `Future[Unit]` — it is a view action function, not a
route handler. Its view definition must have `explicit db: true`.

### Event notifications

`EventNotificationsHandlers`

| Alias | Description |
| --- | --- |
| `subscribeToServerSentEvents(topic)` | Subscribes to topic and responds with a server sent events stream. |
| `subscribeToWebSocketMessages(topic)` | Subscribes to topic and upgrades the request to a web socket. |
| `subscribeToUserServerSentEvents` | Subscribes the authenticated user to own notifications (deferred request statuses) and responds with a server sent events stream. Current deferred request statuses of the user are sent on connect. Responds `401` if the user is not authenticated. |
| `subscribeToUserWebSocketMessages` | Like `subscribeToUserServerSentEvents`, but upgrades the request to a web socket. |

### Request

`RequestHandlers`

| Alias | Description |
| --- | --- |
| `extractState` | Context transformer. Builds `ApplicationState` from request cookies named `current_*`, resolving locale from the language cookie or from `Accept-Language`. |
| `keyFromQueryToPath` | Context transformer. Moves key from the special query string form `?/key/parts` into the request path. |
| `viewActionKey(viewAndAction)` | Context transformer. Sets view name, action and key from the view name (optionally with `:count` or `:new`) and the request path, as `doAction` does. |
| `withViewReqMaxContentSize` | Context transformer. Applies the view's max content size (the size part of view extra `decoder`) to the request entity. Needs the view name in context, see `viewActionKey`. |
| `withViewReqTimeout` | Context transformer. Applies the view's `timeout` to the request. Needs the view name in context, see `viewActionKey`. |
| `withReqMaxContentSize(maxSize)` | Context transformer. Applies max content size to the request entity. `maxSize` is a HOCON size string, for example `'10MiB'`, or a number of bytes. |
| `withReqTimeout(timeout)` | Context transformer. Updates the request timeout. `timeout` is a HOCON duration string, for example `'30s'`, or a number of milliseconds. |

`doAction` applies `extractState` and `keyFromQueryToPath` itself when they have not
been applied earlier in the chain, so they are needed only in chains that do not go
through `doAction`. `doAction` also always applies `withViewReqMaxContentSize` and
`withViewReqTimeout`. Use them earlier in the chain, after `viewActionKey`, when a
handler before `doAction` reads the request entity, so that the view's limits already apply
to it.

The request timeout can be updated only when the `Timeout-Access` header is present,
that is, when `pekko.http.server.request-timeout` is not `infinite`. Otherwise a warning is
logged and the timeout is not changed.

### Response

`ResponseHandlers`

| Alias | Description |
| --- | --- |
| `ok` | Responds `200` with empty entity. |
| `status(statusCode)` | Responds with given status and empty entity. |
| `response(statusCode, text)` | Responds with given status and text entity. |
| `responseWithContentType(statusCode, contentType, content)` | Responds with given status, content type and content. |
| `contentResponse(statusCode, content)` | Responds with given status and content encoded as json, empty entity if content is `null`. Intended for tresql handler args, e.g. `contentResponse(201, +person {id, name} [:__body.id, :__body.name])`. |
| `getFromResource(resourcesRootPath, resourcePathAndName)` | Serves a classpath resource, `404` when not found. Supports `If-None-Match` / `If-Modified-Since`. |

### Security headers

`SecurityHeaderHandlers` — all are response transformers. This is the handler chain
counterpart of `org.wabase.SecurityHeaderDirectives`.

| Alias | Description |
| --- | --- |
| `frameHeader(option)` | Adds `X-Frame-Options`, for example `SAMEORIGIN` or `DENY`. |
| `xssHeaders` | Adds `X-XSS-Protection: 1; mode=block` and `X-Content-Type-Options: nosniff`. |
| `hstsHeaders(maxAge, includeSubDomains)` | Adds `Strict-Transport-Security`. |
| `noCacheHeaders` | Adds `Cache-Control: no-cache, no-store, must-revalidate`. |

Example:

```yaml
on: GET /security-headers
do: noCacheHeaders xssHeaders frameHeader('SAMEORIGIN') hstsHeaders(31536000, 'true') response(200, 'ok')
```

## Error handling

Failures of a route handler chain are turned into http responses by the route error
handler, specified by the optional `recover` property:

```yaml
on: /localized-data/(\w+(?::(?:new|count))?)(/.+)?
do: authenticateOpt audit doAction $1
recover: localizedErrorHandler
```

Error handler as a type:

```scala
type ErrorHandler = PartialFunction[Throwable, Future[HttpResponse]]
```

`recover` value is a function invocation returning `WabaseService.ErrorHandler`. The
function can have only one parameter — `WabaseRequestContext`, ordered parameters are
not supported. Handler aliases are resolved the same way as for `do`, see
[Handler aliases](#handler-aliases).

When `recover` is not specified, error handler from `app.wabase-error-handler` is used,
by default `errorHandler`. Error handler is created only when an error occurs.

Error handler is always sealed — exceptions not handled by it are logged and responded
with `500`.

Related configuration:

| Parameter | Description |
| --- | --- |
| `app.wabase-error-handler` | Default error handler for routes without `recover`. |
| `app.wabase-error-handler-and-then` | Optional `WabaseRequestContext => HttpResponse => Future[HttpResponse]` function applied to error handler response, for example for error auditing. |
| `app.error-handler.log-raw-request-body` | Log raw (length capped, not redacted) request body on error. For development troubleshooting only. |
| `app.error-handler.expose-internal-messages` | Return internal exception messages (for example missing bind variable) to the client. |

### Provided error handlers

`org.wabase.WabaseErrorHandler`

| Alias | Description |
| --- | --- |
| `errorHandler` | Default error handler, maps known exceptions to responses, see below. |
| `localizedErrorHandler` | Translates `BusinessException` and `ValidationException` messages to request locale, other exceptions are passed to `errorHandler`. |

`errorHandler` main mappings:

| Exception | Response |
| --- | --- |
| `HttpException` | Exception status and message. |
| `AuthenticationException` | `401` |
| `AuthorizationException` | `403` |
| `EntityStreamSizeException` | `413` |
| `UnprocessableEntityException` | `422` with message. |
| `BusinessException` | `400` with message. |
| `ValidationException` | `400` with json validation details, or message when there are no details. |
| `ViewNotFoundException`, `NotFoundException` | `404` |
| `MissingBindVariableException`, `QuereaseEnvException` | `400`, message returned only when `app.error-handler.expose-internal-messages` is set. |
| `CSRFException` | `400` |
| db constraint violation | `400` with translated friendly message. |
| PostgreSQL statement timeout | `500` with translated message. |

`QuereaseActionException` and `TresqlException` are unwrapped and their causes are
handled as above. See `WabaseErrorHandler` for the details.

`localizedErrorHandler` translates `BusinessException` message template with exception
parameters and each `ValidationException` detail message with its parameters. Therefore
messages should be thrown as untranslated templates, for example
`new BusinessException("Order %s is closed", null, orderNr)`. `UnprocessableEntityException`
is responded with `422`, other business exceptions with `400`.

### Custom error handler

Custom error handler is a function taking `WabaseRequestContext` and returning
`WabaseService.ErrorHandler`. Typically it handles application specific exceptions and
chains to one of provided handlers with `orElse`:

```scala
package my.app

import org.apache.pekko.http.scaladsl.model.{HttpResponse, StatusCodes}
import org.wabase.{WabaseErrorHandler, WabaseRequestContext, WabaseService}
import scala.concurrent.Future

object MyErrorHandler {
  def errorHandler(ctx: WabaseRequestContext): WabaseService.ErrorHandler = {
    val eh: PartialFunction[Throwable, HttpResponse] = {
      case e: OrderLockedException => HttpResponse(StatusCodes.Conflict, entity = e.getMessage)
    }
    eh.andThen(Future.successful(_)) orElse WabaseErrorHandler.localizedErrorHandler(ctx)
  }
}
```

Handler order matters — the first handler defined for the exception is used. Put custom
cases before provided handler to add or override mappings.

Custom error handler can be used in route directly or via alias:

```yaml
on: /orders/(\w+)
do: authenticate doAction $1
recover: my.app.MyErrorHandler.errorHandler
```

```
app.wabase-call-alias.myErrorHandler = my.app.MyErrorHandler.errorHandler
```

To use it for all routes without `recover`, set `app.wabase-error-handler`:

```
app.wabase-error-handler = myErrorHandler
```
