# Changelog
All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

Business scenario YAML tests support `not_contains()` array checks at response and field
level. No element of the array may match any listed element. An empty array passes, and so
does an empty list. Optional capture uses the same arrow: `-> excluded = not_contains()`.
Documented in `docs/business-scenarios.md`.

## [9.0.0] - 2026-12-25
OpenAPI schemas for date and time fields follow the mojoz scala class when the type def has one.
`java.time.LocalDateTime`, `java.sql.Timestamp`, and `java.util.Date` are strings with a pattern
for `yyyy-MM-dd HH:mm:ss` and an optional fraction (`T` or `_` may replace the space). `Instant` and
`OffsetDateTime` stay `format: date-time`. `ZonedDateTime` is a string with an optional `[zone id]`
(omitted when the zone is an offset). `LocalTime` and `java.sql.Time` are strings with a local-time
pattern (`HH:mm:ss`, optional fraction); `format: time` is RFC 3339 full-time and is kept for
`OffsetTime` only, with an offset. Documented in `docs/swagger.md`.

A JDBC pool with `disabled = true` under `jdbc.cp.<name>` is not opened. Startup logs a warning
that the pool is disabled. `sbt itOther` sets `jdbc.cp.wabase_pg.disabled`, so excluded
PostgreSQL scenarios do not connect.

`business-scenarios.exclude` is a regular expression matched against the whole scenario
directory name. A scenario is skipped when the name matches. Unset, nothing is excluded.
`.*-pg` skips `date-time-types-pg` and leaves `date-time-types`. `sbt -Dbusiness-scenarios.*`
is copied into the forked `it` and `it_legacy` test JVM. Documented in
`docs/business-scenarios.md`.

Template action accepts an optional `converter` argument, before `target_name`. The argument is
an operation evaluated to a converter name. A quoted string, an unquoted identifier (`pdf`) or a hyphenated
word (`to-pdf`) is the name itself. The name selects a function from
`app.template.converters.<name>` (built-in `pdf` is `org.wabase.ToPdfConverter.convert`), which
converts the rendered template. The function may take that template as a `String`, a `byte[]`,
an `InputStream`, a `StringResult`, or an `HttpResult`. A rendered template is a `StringResult`.
A file (`target_name`, or bytes from a converter) is an `HttpResult` with the file name in
`Content-Disposition`. A following step receives the string, or an `InputStream` of the file.
`TemplateResult` is removed. `MustacheAndPdfTemplateRenderer` is removed. Produce a PDF with
`converter=pdf`. Built-in `docx` is `org.wabase.ToDocxConverter.convert`:
it turns the rendered HTML into a Word document and needs the optional dependencies
`docx4j-ImportXHTML-core` and `docx4j-JAXB-ReferenceImpl` 17.3.9, and `jsoup` 1.24.1.
Built-in `identity` (`org.wabase.IdentityConverter.convert`) returns the rendered template unchanged.
`templateConverter` (`org.wabase.TemplateConverters.resolve`) takes a file name and the current
request; either may be null. A concrete `Accept` type selects the converter when that type's
extension is configured (`application/pdf` selects `pdf`). A wildcard, a missing header, or a
null request keeps the file-name rule: the lower-case extension when that converter is configured,
otherwise `identity`.
Documented in `docs/view-actions.md`. Since `Action.Template` has
a new field, previously generated querease action cache (`querease-action-cache.cbor`) must be
regenerated.

View actions support a `cmd` operation that runs external commands without a shell. The command is a tresql
row of program and arguments, e.g. `cmd {'ls', '-l', :dir}`. Commands can be piped with `|>`. `env` sets or
removes (`null` value) environment variables, given as name, value column pairs. `wd` sets the working
directory and `timeout` kills the process. `content_type` sets the content type of the pipeline output
(default `application/octet-stream`). `from <operation>` streams the operation result to stdin of the first
command. The result is an http entity streamed from stdout of the last command. A non zero exit code or
timeout of any command fails the result, with the stderr tail in the error message. Timeout, a cancelled
output stream and output not consumed within the request timeout or `app.strict-entity-timeout` kill the
commands and their child processes - with SIGTERM, and SIGKILL after `app.cmd.kill-grace-period` (default
`2s`); a killed command fails even if it exits with 0. stderr is buffered in a temp file, its size is not limited. stdin and
stdout are streamed on the new `app.cmd.io-dispatcher`, which uses up to two threads per running pipeline
(`fixed-pool-size = 256`, threads are created on demand). The error message contains the program name
and pipeline stage, not the arguments, which are logged at debug level. Documented in `docs/view-actions.md`.
Breaking: `cmd` is a keyword at the start of an operation - a tresql query of a table named `cmd` must be
written with the `[]` prefix, e.g. `[]cmd {name}`.

A step without a variable whose result is an http entity (`http`, `extract entity`, `cmd`) now completes
after the entity has been read. Before, the entity was discarded in the background and the next step
started at once, and read failures were ignored. Now a read failure fails the step, an entity that was
already read fails it too, and an endless stream (e.g. server sent events) blocks it - such entities
should not be results of steps without a variable. An entity assigned to a variable is read within the
request timeout, or within `app.strict-entity-timeout` if there is no request or its timeout is infinite.
Before, the limit was 1 second. `app.strict-entity-timeout` can be `infinite` for these entities (100
days, `AppQuerease.InfiniteStrictEntityTimeout`). `AppQuerease.strictEntityTimeout` and
`strictEntityTimeoutFallback` can be overridden.

Fixed: request bodies read into memory (e.g. for `:__body`) failed with a configuration error when
`app.strict-entity-timeout` was `infinite` - its default when `pekko.http.server.idle-timeout` is infinite.
`WabaseService.StrictEntityTimeoutFallback` now uses `AppQuerease.strictEntityTimeoutFromConfig`, the same
rule as result entities: `infinite`, `inf`, `off` mean 100 days.

XLSX export. `Accept: application/vnd.openxmlformats-officedocument.spreadsheetml.sheet`
streams a transitional workbook (`XlsxStreamer`): one ZIP entry per worksheet, inline
strings, Excel date serials (`N1` / `N2`). `application/vnd.ms-excel` stays SpreadsheetML 2003.

HTTP audit can buffer records in a messaging provider. `app.audit-queue.implementation = message`
sends each record to `app.audit-queue.topic` through `app.audit-queue.provider` (default `main`)
and a background reader in group `app.audit-queue.group` inserts a batch into the audit database
and commits that batch before it saves the next one. Delivery is at least once. Other
`app.audit-queue` keys configure the reader, and a group with no committed offset reads from
the start of the topic (`consumer.kafka-clients.auto.offset.reset = earliest`). `AuditBuffer.writeRecord` returns a future that
completes when the buffer has accepted the record. The file queue remains the default
(`implementation = file`, path `app.audit-queue.path`). Documented in `docs/routes.md`.
Breaking: `Audit.audit(ctx, response)` and `Audit.bufferedAuditWriteRecord` return `Future[Unit]`
(was `Unit`), completed when the buffer has accepted the record - overrides must return the future.
`Audit.bufferedAudit` is `AuditBuffer` (was `BufferedAudit`), it has no `writer` and `reader` -
use `bufferedAudit.writeRecord`, or match on `BufferedAudit` / `MessageBufferedAudit` for them.

View actions support an `auth` step. The step builds a tresql check from the auth expressions
of the executing action and fails with `AuthorizationException` (http `403`) when the check
returns no row, or a single value that is false or null. Bind-variable and literal auth is
checked on tresql `null` (one row). Auth that references columns is checked against the view
query; `get`, `update`, `update+` and `delete` also require the key. `save` and `upsert` check
expressions shared by insert and update auth. The check runs only from an explicit `auth` step.
`insert`, `update` and `upsert` that run `save` steps check the requested action.
Unqualified `auth` applies to every action.
Auth specifiers `count`, `upsert`, `update+`, `head`, `options`, `post`, `put`, `new` and `job`
are checked by the auth step only. `count` also checks list auth, `update+` also checks update auth, and
`upsert` also checks the shared save expressions. Persistence auth on get, list, count, insert,
update and delete is unchanged.
A `recover` step does not turn this failure into success. Documented in `docs/view-actions.md`.

Uri argument of `http`, `http_proxy`, `redirect` and `status` / `response` with a `3xx` code
can be written in url like syntax, e.g. `/http_forest/:nr?:owner&area=12.4` instead of
`{ '/http_forest', :nr, '?', :owner owner, 12.4 area }`. Identifiers and hyphenated words are
strings, variables and other expressions are evaluated, `?/` starts resource key:
`data/path?/:id` (quoted `'?/'` path segment is also supported), `?/:id` is key only uri.
Last path segment variable followed by `?` and query parameters or by `?/` and key is mandatory,
`??` keeps it optional: `/http_forest/:nr??:owner`, `/http_forest/:nr??/:id`. Optional variable
in the middle of the path must be enclosed in braces: `/http_forest/(:nr?)/trees`.
Uri as tresql query returning uri components is still supported. Uri followed by other
arguments must be enclosed in braces, `http post (/a) { :x x }`; uri which has consumed a
following named argument, `{…}` or `[…]` is reported as a parse error. `status` / `response`
body is parsed as uri only for a `3xx` code written as a number. Syntax and mapping from tresql
query form are documented in `docs/view-actions.md` (uri section).

Jobs already running on this node can be queued. `app.job.queue-size` (default `0`,
queue disabled) is the maximum number of waiting runs kept per job name. The run in
progress does not take a slot. A waiting run with the same parameters is kept once;
a duplicate is not added. When the running job finishes, the oldest waiting run of
that job name is started. `startJob` / `startJobAction` return `202` when the request
was queued (including a duplicate of a run already waiting) and `409` when it was not
queued (queue disabled or full, or, with the in-memory queue, the running lock is
held on another node).

Database-backed job queue is the default (`app.job.queue = org.wabase.WabaseDbJobQueueFactory`).
Waiting runs are stored in `cron_job_queue` (pool `app.job.job-status-cp`) so any node can start them.
`cron_job_queue_seq` is one row: `next_id` allocates ids and updating the row locks
queue changes. `org.wabase.InMemoryWabaseJobQueueFactory` keeps the queue on this
node and rejects a running lock held on another node. With the database queue, a running
lock held on another node is queued (until `app.job.queue-size`) instead of rejected.
Nodes look for waiting runs every `app.job.queue-poll-interval` (default 5 seconds;
`0` disables polling). The node that finishes a job starts the next waiting run
without waiting for the poll. Use `DefaultWabaseJobStatusController` so the same
job name does not run on two nodes. Parameters are stored in `cron_job_queue.params`
(`bytes`) with `ObjectOutputStream`, the same way a deferred request is stored.
Object keys are sorted, so map key order does not matter. Values must be
`Serializable`. `app.job.clean-jobs-on-start` does not delete
queued runs. Documented in `docs/view-actions.md`.

Swagger `components.schemas` includes only types `$ref`'d from generated paths
(and nested `$ref`s of those schemas). Views with `api` whose paths are skipped
and which no route `$ref`s are omitted. Documented in `docs/swagger.md`.

`update+` action is now handled by the `save` handler (was `simpleAction`), so field and script
validations, readonly value protection, old value lookup (by old key) and friendly constraint error
messages now apply to it as for `update`.

No-op job status controller added (`org.wabase.NoOpWabaseJobStatusController`).
Always allows the job to start and does not use `cron_job_status`. Intended for
a single node when a lock / status table is not needed. Set
`app.job.status-controller = org.wabase.NoOpWabaseJobStatusController`.
`WabaseJobStatusController` and `DefaultWabaseJobStatusController` documented.

`DefaultWabaseJobStatusController` uses the `cron_job_status` schema with `job_name`,
status `running` / `success` / `error`, run counts, last run times and details.
The previous implementation is `LegacyWabaseJobStatusController` (`cron_name`,
`RUN` / `SUCC` / `ERR`). `updateCronJobStatus` takes a `details` argument
(stored in `last_success_details` / `last_error_details`, trimmed to 2000 characters).
The two-argument form is deprecated.
A successful job whose result is a string stores that result as details.
Legacy status codes `RUN`, `SUCC` and `ERR` are accepted and stored as `running`,
`success` and `error`. Job run history is recorded by `WabaseJobStatusLogger`
(`app.job.status-logger`, default `NoOpWabaseJobStatusLogger`).
`WabaseJobStatusHistoryLogger` writes `cron_job_history` (`uuid`, `job_name`,
`start_time`, `end_time`, `status`, `details`). The actor assigns a UUID per run.

Fixed-rate job scheduler added (`org.wabase.scheduler.FixedRateScheduler`). Set
`app.job.scheduler-initializer = org.wabase.scheduler.FixedRateScheduler.init` and define jobs under
`app.job.schedules.<job-name>` with required `interval` and optional `enabled`, `initial-delay` and
`params`. Unless `initial-delay` is set, the first run is delayed by a random 1 to min(interval, 59)
seconds so jobs do not all start at once after process start.

Job executor and name validator are configurable (`app.job.executor`, `app.job.name-validator`).
The job is identified by name; the name is checked before the status lock is taken.

`columnPairsToMap` action function converts a single-row tresql result to a map, taking odd
columns as keys and even columns as values. Nested query results and array queries (`|[…]`)
are converted recursively. Documented in `docs/action-functions.md`.

View action `create` renamed to `new`. View definitions and `api` lists that used `create`
must be updated. Previously generated querease action cache (`querease-action-cache.cbor`)
must be regenerated.

`extract entity` and `extract parts` take the source in a `from` clause. `extract entity`
accepts `StringResult`.

`rethrow` is argumentless and must be inside a `recover` step. New `throw` op fails the
action with a `Throwable` or message returned by the expression.

Email action op has new `html` option - `email [batch] [html] <recipients> <subject> <body> (<attachment> [...])`.
Body is sent as html instead of plain text (no plain text alternative part is added).
Embedded image attachments are supported. Since `Action.Email` has new fields, previously
generated querease action cache (`querease-action-cache.cbor`) must be regenerated.

`unique` and `unique_opt` action ops throw specific exceptions instead of generic ones.
Empty row set for `unique` throws `org.mojoz.querease.NotFoundException` (previously
`NoSuchElementException`), which is mapped to http status 404 by default exception handlers.
More than one row for `unique` and `unique_opt` throws new `org.wabase.NotUniqueException`
(previously `org.tresql.TooManyRowsException` or `RuntimeException`), which is not mapped to
any status code, i.e. results in http status 500. Applications can map it to some other
status code, for example 409, by adding own exception handler.
Also `unique` and `unique_opt` on stream (`foreach`) result throw on more than one element
instead of silently returning the first one.

Querease upgraded to 11.0.0. Validations accept error message parameter expressions following the
error message expression - `[<cursor definitions>, ] <require condition>, <error message> [, <message parameter> …]`.
Parameters are intended for i18n - error message is a static template with `%1$s`, `%2$s`, … placeholders,
which are replaced with parameter values on translation.
Validation messages are returned as objects with message and parameters instead of plain strings -
`org.mojoz.querease.ValidationResult.messages` is `List[ValidationMessage]` (previously `List[String]`),
where `ValidationMessage` has fields `msg` and `params`. Accordingly, json body of `400 Bad Request`
validation error response changed from `[{"location": [...], "messages": ["..."]}]` to
`[{"location": [...], "messages": [{"msg": "...", "params": [...]}]}]`, clients must be updated.
All messages of one validations step or view have the same parameter count, missing parameters are padded
with nulls. Parameters at the same position must be of compatible types across validations of a step or view.

Script (javascript) validation messages support parameters. Validation message may evaluate to string - message template
without parameters, array - message template followed by parameters, i.e. `['Should be %1$s, found %2$s', 43, my_int_field]`,
or object with `msg` and optional `params`, i.e. `{msg: 'Should be %1$s', params: [43]}`. Message which is not valid
javascript is used as is. Validation expression may evaluate to `true` - validation passes, `false` - fails with validation
message, array or object - fails with this message, validation message is not used, string - fails with two messages,
validation message followed by expression result as message template without parameters (previously message text was
concatenated). Message parameters are always a flat list.
Wrong validation definition is developer error and throws `RuntimeException` (http status `500 Internal Server Error`,
logged as error) instead of reporting validation error - expression evaluating to other value (i.e. `null`, `undefined`,
number), expression evaluation failure (previously `BusinessException`), message evaluating to other value or malformed
array or object. `BusinessException` thrown by custom function is propagated as is.
Custom functions `current_date()` and `now()` return strings in the format of date and timestamp variables, so they can be
compared with them (previously `java.sql.Date` and `java.sql.Timestamp` objects, which could not be compared in javascript).
Script validation documented in `docs/script-validation.md`.
Unused i18n resource `Validation error " %1$s ": Wrong validation result type: %2$s` removed.

Error messages are translated when error response is created instead of when exception is thrown. New error handler
`org.wabase.WabaseErrorHandler.localizedErrorHandler` (set as route `recover` handler) translates `BusinessException`
message template with parameters and each validation message with parameters to request language, validation response
messages are returned with empty parameters. `UnprocessableEntityException` is mapped to http status `422`, other
`BusinessException`s to `400`. Default error handlers do not translate - validation messages are returned as templates with
parameters, `BusinessException` message is returned formatted with parameters, but not translated.
Messages which previously were translated on throw are no longer translated with default error handlers - field validation
messages, friendly constraint violation messages, ldap authentication messages and `Record not found, cannot edit`.
Field validation message methods of `AppBase` - `fieldRequiredErrorMessage`, `fieldValueTooLongErrorMessage`,
`fieldValueNotInEnumErrorMessage`, `badEmailAddressErrorMessage`, `validationErrorMessage` - return `ValidationMessage`
(previously translated `String`) and have no implicit `Locale` parameter. Implicit `Locale` parameter removed also from
`DbConstraintMessage.friendlyConstraintErrorMessage`, `PostgreSqlConstraintMessage.raiseFriendlyConstraintErrorMessage` and
`LdapAuthentication.ldapLogin`, `Locale` parameter removed from `WabaseApp.throwOldValueNotFound`.
`PostgreSqlConstraintMessage` no longer requires `I18n` self type. Applications overriding or calling these methods must be
updated.
`BusinessException` messages built by string concatenation are replaced with message templates and parameters, so they can
be translated by application resource bundle (message text is not changed). `ValidationException` message contains
validation message templates formatted with parameters (previously templates without parameters), it is intended for logging.
`I18n.translate` and `I18n.translateFromBundle` parameters changed from `String*` to `Any*` and are formatted with translation
locale, so format specifiers other than `%s`, i.e. `%d`, `%.2f`, can be used.
Script validation constant `WabaseScriptValidation.StringResultMessage` removed.
User facing message templates are available as constants - `AppBase.RecordNotFoundCannotEditMessage`,
`FieldRequiredMessage`, `FieldValueTooLongMessage`, `FieldValueNotInEnumMessage`, `BadEmailAddressMessage`,
`Authentication.WrongPasswordOrUsernameMessage`, `AuthenticationFailedMessage`, `UnexpectedAuthenticationErrorMessage`,
`AppFileStreamer.CannotProcessFileMessage`.
Fixed i18n resource key `Field "%1$s" value must be from available value list.` (had redundant `$`, so enum validation
message was not translated) and removed invalid key `Error (validation "%1$s")` (unescaped `:` in key).
`FieldRequiredMessage` key is `Field "%1$s" is mandatory.` Quotes around the field name match the other field
validation messages. English and Latvian translation values are unchanged. The previous key
`Field %1$s is mandatory.` is no longer used.

Tresql upgraded to 13.6.0. `Result.rowView` exposes the current row as `RowLike` that is not a
`Result`, so nested results can be distinguished when traversing from outside.
Array select (`|[…]`) with more than one column returns a map per element instead of a vector.

Mojoz upgraded to 7.2.3. View fields keep their table when `column` is set and a column of that
name exists on the table. Querease 10.2.1 CRUD for column-stored views is included.

Extra view metadata can be loaded via `app.wabase-extra-metadata.loader` (default
`org.wabase.AppMetadata.metadataFromFiles`) and `app.wabase-extra-metadata.paths`.

Request decoders are configured under `request-decoders` with a factory per format.
Scalar json decoder frames a json stream on array elements so scalars and arrays, not only
objects, can be decoded.

`app.file-cleanup.min-age` (default 25 h) — files and `file_info` records younger than this
are not cleaned.

Action context moved to `AppQuerease` object and is available in the injection parameters
context.

View actions, routes and action functions documented in `docs/view-actions.md`,
`docs/routes.md` and `docs/action-functions.md`. Business scenario configuration,
YAML step checks, and the default `/backdoor` paths are documented in
`docs/business-scenarios.md`.

Business scenario YAML tests support `not_null()` and array size checks at response and field
level: `size(n)`, `size(>n)`, `size(>=n)`, `size(<n)`,
`size(<=n)`, `size(!=n)` (or `size(<>n)`), `size(=n)`, and inclusive range
`size(a..b)`. Optional capture works the same way: `-> captured_items = size(3)`.

Business scenario YAML tests support `contains()` array checks at response and field level.
The value is a list of elements the array must include, in any order; further response
elements are allowed. Each listed element consumes one response element. Optional capture
uses the same arrow: `-> captured_items = contains()`.

Business scenario YAML test value capture is written as a prefix. `-> name` stores the value
in the scenario context without comparing it (unchanged), `-> name = <expectation>` compares
`<expectation>` as usual and stores the value if the comparison succeeds. The expectation after
`=` can be data (`-> sha_256 = f0ca7ef6`), `not_null()`, a size check
(`-> captured_items = size(3)`) or, as a key, `contains()` (`-> captured_roles = contains():`).
The trailing arrow forms (`f0ca7ef6 -> sha_256`, `not_null() -> captured_token`,
`size(3) -> captured_items`, `contains() -> captured_roles`) are not supported any more, so an
expectation may contain `->` as data. Data that starts with `->` is compared when captured,
`-> _ = -> b`, because everything after `=` is the expectation. An expectation that starts with
`->` and is not a valid capture fails the step.

File streamer storage is pluggable: `file-streamer.files.storage-class` (default
`org.wabase.fs.FsStorage`) implements `org.wabase.fs.Storage`. File streamer config
`files.path` is renamed to `files.root`. `files.path-format` (`days` - default, `hours`,
`minutes`) sets the date path of stored files: `yyyy/MM/dd`, `yyyy/MM/dd/HH` or
`yyyy/MM/dd/HH/mm`, in UTC (was local time) so that the path period does not change with daylight
saving time. In time zones east of UTC new files may be stored in a directory written before upgrade,
so file cleanup should not run for UTC offset plus `app.file-cleanup.min-age` after upgrade. Stored file paths are kept in `file_body_info`, so the format can be
changed for existing storage; file cleanup handles all formats. Invalid value is reported as
`ConfigException.BadValue` at startup. `app.file-cleanup.min-age` must not be shorter than the
path format period (day, hour or minute), so that an aged file is never stored again at the same
path while file cleanup moves it to trash; file streamer fails at startup with
`ConfigException.BadValue` otherwise, and logs a warning if `min-age` is longer than the period by less
than 1 h (`FileCleanup.checkMinAge`, `FileCleanup.ClockSkewMargin`, `DatePathStorage.pathPeriod`). `files.tmp-path` sets the temporary upload directory
(default `files.root/tmp`, should be on the same file system as `files.root`).
Deferred request storage uses a named file streamer: `app.deferred-requests.storage.file-streamer`
is the name of a `file-streamer` entry (default `deferred-requests`) instead of a config block.
Breaking: `FileInfoHelper.path` is relative to file streamer root (was absolute),
`FileInfoHelper` takes a source function as an additional parameter and `FileInfoHelper.source`
is `Source[ByteString, Any]` (was `Source[ByteString, Future[IOResult]]`),
`AppFileStreamer.copy` / `FileStreamer.copy` take paths relative to file streamer root, take implicit
`ExecutionContext` and `Materializer`, always create missing parent directories (`mkdirs` parameter
removed) and return `Future[Unit]`. Temporary upload file is deleted when storing fails.

S3 file storage added: `files.storage-class = org.wabase.fs.S3Storage` (requires `pekko-connectors-s3`
dependency). `files.root` is `bucket[/prefix]`, `files.tmp-path` is mandatory (local directory for
temporary upload files). Optional `files.s3` block holds pekko-connectors-s3 settings (endpoint,
credentials, region, access style) and falls back to `pekko.connectors.s3`. `files.s3-checksum`
(default `true`) sends `x-amz-checksum-sha256` with single part upload so that S3 rejects corrupted
upload, disable it for S3 compatible storages without checksum support. Files larger than
`files.s3-multipart-threshold` (default 16 MiB) are uploaded using multipart upload, without checksum.
Deduplication verifies stored file with a single metadata (HEAD) request.
`Storage.storeFile` takes file sha-256 as file name.

File streamer deduplicates uploaded file only if `file_info` with the same sha was uploaded within
`app.file-cleanup.min-age` minus 1 h (half of `min-age` if it is shorter than 2 h,
`FileCleanup.dedupWindow`). Such file body can not be removed by file cleanup until deduplicated
`file_info` is inserted. Older file body is not verified but stored again, file body info refers to the new
copy and the old copy is removed by file cleanup. Stored file body which fails verification (missing,
corrupt or not accessible) is replaced by the uploaded file with a warning logged, instead of
rejecting the upload with "Cannot process file" (`AppFileStreamer.CannotProcessFileMessage` is kept
for applications). File cleanup re-checks file age before moving it
to trash and skips files which are removed meanwhile. File cleanup relies on `file_info` records
being deleted only by file cleanup (older than `min-age` and not referenced). Index on
`file_info.sha_256` is recommended.

File cleanup works through file streamer storage, S3 storage is supported. Only stored files
named `yyyy/MM/dd[/HH[/mm]]/sha256` (any path format) under storage root are cleaned, other files
are never touched. File streamers with equal storage location (`Storage.location`, e.g.
`file:/data/files`, `s3://bucket/prefix`) are cleaned as one storage, nested storage roots are
supported. Trash is `trash/` under storage root (on S3 file is copied and deleted). Unreferenced
files are moved to trash `app.file-cleanup.parallelism` (default 4) at a time per storage.
Failure of one storage (e.g. missing file system root, unreachable S3) is logged, other storages
are cleaned and cleanup fails at the end. `files_on_disk.path` holds storage location followed by
file name (was absolute file path) - check that column is long enough (512 is enough).
`files_on_disk` is read in pages ordered by path, so cleanup memory use does not depend on file
count, and it is emptied when cleanup of stored files is done. `app.file-cleanup.batch-size`
(default 500) sets `files_on_disk` insert batch and page size.
Temporary files are cleaned in local `files.tmp-path` as before.
Breaking: `FileCleanup.doCleanup` and `AppFileCleanup.doCleanup` take implicit `ExecutionContext`
and `ActorSystem` and return `Future[Unit]` (injected when invoked as view action function, e.g.
`doFileCleanup`); `AppFileCleanup` protected steps `cleanTrash`, `cleanupFiles`, `fillCompareTable`,
`compareDataAndMoveFilesToTrash` are asynchronous, `fillCompareTable` has no batch size parameter
(see `batchSize`), `batchSizeOpt` renamed to `deleteLimitOpt`, `fileFilter(file)` removed.
`AppFileStreamerConfig` has `storage`. `Storage` has file cleanup operations `location`,
`listAged`, `trashAged`, `cleanTrash`.

Breaking: `invokeFunction` overloads with fallback parameters are removed -
`invokeFunction(className, function, fallbackParameters, parameterFun)` and
`invokeFunction(classAndFunctionName, fallbackParameters, parameterFun)`. Compose the parameter
function instead: `invokeFunction(classAndFunctionName, parameterFun orElse
invocationParameterFun(fallbackParameters))`. `invocationParameterFun` (package `org.wabase`)
turns a parameter list into an `InvocationParameterFun` that fails when no parameter type matches,
so it must come last. `AppQuerease.actionInvocationParameterFun` returns the parameter function
used for action function invocation (step data, injection parameters provider and context
resources).

Querease 11.0.0, tresql 14.0.0. Pekko HTTP 1.5.0, logback-classic 1.6.10, simple-java-mail 9.3.13.
Tests: greenmail 2.1.18.

## [8.1.4] - 2026-12-14
sbt 1.13.2. Mojoz 7.2.3, querease 10.2.2. PostgreSQL JDBC 42.7.15,
logback-classic 1.6.8, simple-java-mail 9.3.11, swagger-jaxrs2-jakarta 2.2.56.
Borer 1.19.0 (Scala 3).

## [8.1.3] - 2026-10-29
BorerNestedArraysTransformer decodes with `borer.transform.cbor.decoding` and
`borer.transform.json.decoding` (same defaults as request decoding).

`acquireIsRunningLock` is the job status lock method. `acquireIsRunnningLock` remains and is deprecated.

File cleanup minimum age is `app.file-cleanup.min-age` (default 24 h).

`fold` variables use the same name parser as other op variables.

Op keywords match at a word boundary, so an identifier that starts with a keyword is left as an identifier.

Script validation binds a value whose name is not a JavaScript identifier, such as `old key`, as `this['old key']`.

`I18nService.applicationLocale` parses a language tag with a script, region, or variant (`en-US`, `zh-Hant-TW`). A tag that does not match this shape fails.

Audit of extra fields from a view stored in a non-default database uses that database name as the tresql prefix.

Tresql primary-key filters name the column. Audit extra-field load compares the single primary-key column, or `id`. Deferred request result update filters on `request_hash`.

`getObjectOrNewInstance` rethrows an exception thrown by the class constructor instead of trying other class name variants.

Audit `request_time` is the request start time stored on the request.

A JDBC pool whose startup initialization failed is created on a later use. Concurrent first use initializes it once.

Pekko upgraded to 1.7.1, Pekko HTTP to 1.4.2. Scala 3.3.9. sbt 1.13.1.
Mojoz 7.2.1, querease 10.2.1. PostgreSQL JDBC 42.7.14, logback-classic 1.6.6,
ssl-config-core 0.7.2, simple-java-mail 9.3.9, swagger-jaxrs2-jakarta 2.2.55.

## [8.1.2] - 2026-09-02
`AppFileCleanup` optimized for NFS — fewer metadata operations on networked file stores.

## [8.1.1] - 2026-09-01
`AppFileCleanup` logs more detail under logger `wabase.file-cleanup`.

## [8.1.0] - 2026-08-22
Job status controller is configurable (`app.job.status-controller`, default
`org.wabase.DefaultWabaseJobStatusController`). The default implementation uses
`cron_job_status` to lock a job name across nodes.

`foreach` action op supports an iteration variable and scalar collection elements.
`Action.Foreach` has a new field; previously generated querease action cache
(`querease-action-cache.cbor`) must be regenerated.

`QuereaseProvider.initQuerease` uses `wabase.querease.class` (default
`org.wabase.DefaultAppQuerease`).

Pekko upgraded to 1.7.0. Mojoz 7.2.0, querease 10.2.0. sbt 1.13.0.
simple-java-mail 9.3.2, swagger-jaxrs2-jakarta 2.2.54, logback-classic 1.6.3.

## [8.0.0] - 2026-08-12
Major release. Apache Pekko replaces Akka (Pekko 1.6.0, Pekko HTTP 1.4.0, Pekko Connectors
1.3.0). Cross-built for Scala 3.3.8, 2.13.18 and 2.12.21. Java 11 is required at build time.

Mojoz upgraded from 5.3.3 to 7.1.1, querease from 7.0.1 to 10.1.0, tresql from 12.0.1 to
13.5.1. Tresql 13 includes array select (`|[…]`) and macros `if_empty`, `if_empty_or_else`,
`if_nonempty`, `split_to_array`.

YAML route definitions and `WabaseService` / `WabaseServer` are the request pipeline —
handlers are composed from `app.wabase-call-alias` (authentication, CSRF, i18n, metadata,
actions, deferred, files, notifications). `WabaseServer` binds Pekko HTTP, optional SSL,
and loads routes from a folder.

View actions expanded: jobs (`job` / `call` / `startJob`), `try` / `recover` / `rethrow`,
`foreach`, http client ops, email, templates (filesystem and classpath, PDF assets with
allowed directories and prefixes), extract entity and extract parts, set/delete cookie and
headers, user attributes, `if` / `else`, response and redirect ops. Deprecated by-name
paths and actions (`getByNameAction`, `getByNamePath`, `viewWithNamePath`) removed.

Jobs are view actions. Scheduler is started from `WabaseServer`; Quartz schedules may set
`pekko.quartz.schedules.<job>.enabled` and `params`. `app.job.clean-jobs-on-start` clears
finished rows in `cron_job_status`.

Script (javascript) validation replaces `ValidationEngine`. JWT decoder and `KeyLoader` for
HMAC/PEM/DER/PKCS12 keys. Swagger is generated from routes and views, with overrides and
merger. Request decoders for json, csv and xml. `ComponentConf` and factories for
filestreamers, http clients, deferred storage, result renderers.

`app.key-in-query` (default true) encodes resource keys in the query string (`?/key/parts`).
`app.crud-redirects` (default `relative`) controls Location / redirect path style.
Deferred requests return http 202 Accepted. `KeyResult` marshalling defaults to http 200
with the key as json.

Rest client cookie jar is thread-safe and follows RFC domain, path and `Secure` matching;
expired cookies are evicted; redirects 301/302 use GET and drop content headers.
`throwHttpErrors` and `followRedirects` are per-request.

`Authentication.checkPassword` throws `AuthenticationException` instead of
`BusinessException` and no longer accepts MD5 hashes. Session crypto uses a constant-time
MAC, random IV and a valid AES key length. Error handler redacts request body and URI in
logs and does not expose internal messages to the client by default (`app.error-handler`).
Hidden values redact secrets in audit and email debug logs.

HikariCP 7.1.0, logback-classic 1.6.2, postgresql 42.7.13, borer 1.17.0 (Scala 3),
simple-java-mail 9.3.1, jwt-scala 11.0.4.

## [7.0.0] - 2024-12-25
Scala 3 support (cross-built for 3.3.4, 2.13.15, 2.12.20). Mojoz 5.3.3, querease 7.0.1,
tresql 12.0.1.

View actions gain http, file, email, template, job, `db` / transaction, `conf`, json codec,
extract header / entity, `keep` result, invocation with parameter injection, multiple roles
per api method, and field filter (`cols`). Wabase scheduler and `cron_job_status` job lock.
Mustache templates (loader / renderer). Buffered audit. File streamer without a user.
Result renderers. Evaluator connection pool (`app.wabase.evaluator.pool`) when no db block
is open. Cursors (`build_cursors`). `java.time` types (`LocalDate`, `LocalDateTime`,
`OffsetDateTime`, `Instant`). Horizontal authorization tests for get and list.

Akka 2.6.21, Akka HTTP 10.2.10.

## [6.4.6] - 2025-12-12
Connection pool initialization error handling fix.

## [6.4.5] - 2024-12-04
Mojoz 4.3.3, querease 6.3.4. sbt 1.10.6.

## [6.4.4] - 2024-11-29
Mojoz 4.3.2, querease 6.3.3.

## [6.4.3] - 2024-11-28
Mojoz 4.3.1, querease 6.3.2. Scala 2.13.15, hsqldb 2.7.4, sbt 1.10.5.

## [6.4.2] - 2024-09-23
Buffered audit reader improvement and fix.

## [6.4.1] - 2024-09-13
Querease 6.3.1. Scala 2.12.20, postgresql 42.7.4.

## [6.4.0] - 2024-08-16
CSRF errors include the requested URL; CSRF error message is customizable again.
`wsNotificationsAction` undeprecated. Scala 2.13.14.

## [6.3.0] - 2024-04-07
Mojoz 4.3.0, querease 6.3.0. `uploadMultipleAsSource` directive. CSRF throws exceptions
instead of rejections. JDBC drivers loaded sequentially from one place.
Akka 2.6.21, Akka HTTP 10.2.10, HikariCP 4.0.3, logback-classic 1.3.14, postgresql 42.7.3.

## [6.2.1] - 2024-03-05
Querease 6.2.2. Do not validate readonly fields. Result serializer string chunker fix.
Scala 2.13.13 / 2.12.19, logback-classic 1.2.13, postgresql 42.5.5.

## [6.2.0] - 2023-02-24
Buffered streams fixes. Do not reflect HTML from a bad URI (XSS).

## [6.1.2] - 2023-02-03
Business tests `full_compare` option for result filter testing. Rest client accepts
HTTP 206 Partial Content.

## [6.1.1] - 2022-11-16
Querease 6.2.1, tresql 11.2.2.

## [6.1.0] - 2022-11-10
Mojoz 4.2.0, querease 6.2.0, tresql 11.2.1.

## [6.0.4] - 2022-10-16
Update does not use savable as filter for the old-value getter. Querease 6.1.4 with save
fix for recursive hierarchy. Scala 2.13.10.

## [6.0.3] - 2022-09-23
`NoResult` as null; unwrap `IdResult` if key is defined. Number-like string keys.
Variable removal from action data. FileBufferedFlow starts a new buffer file after
downstream catches up. Querease 6.1.3, tresql 11.1.3. Akka 2.6.20, Akka HTTP 10.2.10.

## [6.0.2] - 2022-08-17
Tresql 11.1.2.

## [6.0.1] - 2022-08-16
Querease 6.1.2. Optional millis for timestamps in serializer and business tests.
Rest client allows key and query in path. `afterWabaseAction` call fix.
XlsXml / CSV renderer flush fix.

## [6.0.0] - 2022-08-09
View actions (querease actions) become the main way to define get / list / insert / update /
save / delete / count / create: `if` / `foreach`, `status`, `redirect this`, `this` view,
`commit`, named steps, invocation. CRUD by key in the path or query string; `count:view`
and `create:view` URI segments; hidden (api-excluded) keys; datetime keys.
`useLegacyFlow(viewName, actionName)` for applications that still use the old handlers.

Querease 6.1.1, tresql 11.1.1. Marshalling of querease results according to the view
without spray-json DTOs. `java.time.LocalDate` / `LocalTime` / `LocalDateTime` and
`java.sql.Time`. Datasource initialization from factory functions. `NotFoundException`
on missing row for save/delete, handled by exception handlers (http 400 for
`BusinessException`). `authFieldNames` automagic (`is_update_relevant`,
`is_delete_relevant`) removed. `getByNamePath` detached and deprecated.
`defaultApiRoleName` already `ADMIN` from 2.0.0.

Scala 2.13.8 / 2.12.16, Akka 2.6.19, Akka HTTP 10.2.9.

## [5.5.0] - 2024-04-07
`uploadMultipleAsSource` directive. Querease 5.1.0. Akka 2.6.21, Akka HTTP 10.2.10,
HikariCP 4.0.3, logback-classic 1.3.14, postgresql 42.7.3. Scala 2.13.13 / 2.12.19.
JDBC drivers loaded sequentially from one place.

## [5.4.1] - 2024-01-22
CSRF errors include the requested URL.

## [5.4] - 2024-01-18
CSRF throws exceptions instead of rejections; CSRF exceptions logged at info.

## [5.3.2] - 2022-07-27
Business tests SQL date format fix.

## [5.3.1] - 2022-01-18
`BusinessException` message auto-format for `printStackTrace()`; use `messageTemplate`
for the unformatted message. `Dto.fill(JsObject)` error handling and type conversion
improvements. Audit does not log business exceptions as errors.

## [5.2.0] - 2021-09-03
Rest client: explicit timeout on HTTP requests and better timeout error handling.

## [5.1.1] - 2021-07-22
Akka 2.6.15, postgresql 42.2.23, Scala 2.12.14.

## [5.1.0] - 2021-06-01
Querease 5.0.1. Unwrap `SqlException` from `ChildSaveException` for constraint messages.
Handle `PostgresTimeoutException` wrapped in `TresqlException`. Rest client redirect
logging and errors. Scala 2.13.6, Akka 2.6.14, Akka HTTP 10.2.4.

## [5.0.1] - 2021-05-21
Tresql 10.1.2. `uploadMultiple` directive (fixed content type, default filename).
CSFR renamed to CSRF. CSV export escapes field labels. Executor removed from list
methods and list context. Akka 2.6.11, Akka HTTP 10.2.3.

## [4.0.5] - 2021-05-21
Reverts closing the list connection on service failure (4.0.4) to restore binary
compatibility with 4.0.3.

## [4.0.4] - 2021-05-20
Close list connection on service failure (reverted in 4.0.5).

## [4.0.3] - 2021-03-06
Audit `viewContext` refactoring. Error-on-error processing.

## [4.0.2] - 2021-02-24
`SameSite` attribute on cookies. JSON converter preserves field order. Scala 2.12.13.

## [4.0.0] - 2021-01-20
Deferred request timeout limit (`deferredTimeout`, `extractTimeout` on crud action).
Content-Disposition header fixes; fallback filename strips accents.
`decodeParam` sanitizes the message on exception (reflected XSS).
Get with implied id if list api is not defined. OdsStreamer flexibility.

## [3.0.2] - 2020-12-14
Scala 2.13.4, Akka HTTP 10.2.2. sbt-version-policy / `versionPolicyCheck`, semver.

## [3.0.1] - 2020-11-24
Tresql 10.1.1.

## [3.0.0] - 2020-11-24
Rest client method rename: `httpGet` / `httpPost` / `httpGetAsync` / `httpPostAsync` to
`httpGetAwait` / `httpPostAwait` / `httpGet` / `httpPost`. Rest client errors bubble the
causing status. Db constraint message localization (`PostgreSqlConstraintMessage`).
Tresql resources re-initialized from template when taking a connection from the pool.
Child-view save uses the proper field when parent and child share a name.
Akka 2.6.10, Akka HTTP 10.2.1, HikariCP 3.4.5.

## [2.0.0] - 2020-09-22
I18n: property bundles, chaining, UTF-8 `.properties`, `initI18n`, locale on validation.
Default api role name `ADMIN` (`defaultApiRoleName`). `ApplicationState` case class instead
of a raw `Map`. Querease 5.0.0, validations as query strings (stack overflow protection).
Validation exception handler. Child view validation. Dynamic error messages (javascript if
the message starts with a quote). `getByNameAction` uses application get instead of list.
Akka 2.6.9, Akka HTTP 10.2.0. Cross-build Scala 2.12.12.

## [1.0.0] - 2020-08-03
Initial release. Akka HTTP JSON REST services on querease / tresql SQL. File upload and
download, deferred requests, request audit, stateless session, field validations, pluggable
business logic. Scala 2.13.3, Akka 2.6.5, Akka HTTP 10.1.12, mojoz 1.2.1, querease 4.0.0,
tresql 10.0.0.
