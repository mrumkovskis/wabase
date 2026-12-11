# View actions

- [Actions](#actions)
  - [Action names](#action-names)
  - [Action resolution](#action-resolution)
  - [Http method mapping](#http-method-mapping)
- [View action execution steps](#view-action-execution-steps)
  - [Variable name](#variable-name)
  - [Evaluation](#evaluation)
  - [Remove variable](#remove-variable)
  - [Set env](#set-env)
  - [Named block](#named-block)
  - [Recover](#recover)
  - [Auth](#auth)
  - [Validation](#validation)
  - [Return](#return)
- [View action operations](#view-action-operations)
  - [Result type](#result-type)
  - [Braces](#braces)
  - [Named arguments](#named-arguments)
  - [Tresql](#tresql)
  - [unique, unique_opt](#unique-unique_opt)
  - [Invocation](#invocation)
  - [View call](#view-call)
  - [response (status)](#response-status)
  - [redirect](#redirect)
  - [if else](#if-else)
  - [foreach](#foreach)
  - [Variable transformations](#variable-transformations)
  - [resource](#resource)
  - [file (read, write)](#file-read-write)
  - [Template processing](#template-processing)
  - [email](#email)
  - [uri](#uri)
  - [http](#http)
  - [Http request processing (headers, cookie, entity, parts)](#http-request-processing-headers-cookie-entity-parts)
  - [cmd](#cmd)
  - [db use, transaction, commit, rollback](#db-use-transaction-commit-rollback)
  - [msg read](#msg-read)
  - [msg send](#msg-send)
  - [msg multi send](#msg-multi-send)
  - [msg admin calls](#msg-admin-calls)
  - [conf](#conf)
  - [Json processing](#json-processing)
  - [job](#job)
  - [rethrow](#rethrow)
  - [throw](#throw)
  - [this](#this)

## Actions

An action is a named sequence of [steps](#view-action-execution-steps) in a view definition.
The action name is a top level key of the view definition, the `api` extra lists the actions
exposed over http together with the roles allowed to call them.

A view definition may declare actions without defining their steps — such actions use their
default implementation:

```yaml
name:   person
table:  person
api:    count, new, get, list, upsert, delete
key:    code
fields:
- code
- name
- surname
```

Steps given for an action replace its default implementation:

```yaml
name:   person_redirect
table:  person
api:    get, upsert, update+
key:    code
fields:
- code
- name
- surname
upsert:
- upsert this
- redirect this
update+:
- update this
- redirect this
```

In `api` a role name applies to the action names following it, until the next role name.
`api: count, USER get, list, MANAGER new, save, MANAGER, BIG_BROTHER delete` allows
`count` for the default role — `ADMIN` unless overridden, `get` and `list` for `USER`,
`new` and `save` for `MANAGER`, and `delete` for `MANAGER` and `BIG_BROTHER`. Listing an
action twice is an error.

### Action names

Only the names below can be used, both as a view definition key and in `api`. An action
without steps in the view definition falls back to its default implementation — the built in
querease operation, equivalent of a single [view call](#view-call) step on the view itself.
Actions with no default implementation must be defined in the view definition.

| Name | Default implementation | Expected key size |
| --- | --- | --- |
| `get` | Reads one row by key. | full key |
| `list` | Reads rows, honours `offset`, `limit` and `sort` parameters. | collection |
| `count` | Counts rows matching filter. | collection |
| `new` | Builds new instance from field `initial` expressions. | 0 |
| `insert` | Saves data as insert. | collection |
| `update` | Saves data as update. | full key |
| `update+` | Saves data as update, key may be changed — old key in uri, new key in body. | full key |
| `upsert` | Saves data, insert or update decided while saving. | full key |
| `save` | Saves data, insert if all key field values are missing, otherwise update. | 0 to full key |
| `delete` | Deletes row by key. | full key |
| `head` | None. | 0 to full key |
| `options` | None. | 0 to full key |
| `post` | None. | collection |
| `put` | None. | full key |
| `job` | None. Cannot be used in `api`, see [job](#job). | — |

Full key size is the number of `key` fields exposed over the api — those not marked
`field api: excluded`. The collection range starts at `min search key field count` and ends
at the number of key fields, less one if the view declares any of `get`, `update`, `update+`,
`upsert`, `save`, `delete` or `put` in `api`. If such an action is declared and
`min search key field count` equals the number of key fields, collection actions accept an
empty key only. A request with key size outside the expected range is rejected with
`400 Bad Request`.

`insert`, `update` and `upsert` fall back to the `save` action of the view if it is defined —
the executing action name is still the requested one, so `save this` in such a shared action
performs insert, update or upsert accordingly.

The action names are also the [view call](#view-call) step keywords, `job` being spelled
`call` there.

### Action resolution

The action named by the request is not necessarily the action executed. It is resolved
against the actions declared in `api` of the view, by the first matching rule:

| Requested | Resolved to |
| --- | --- |
| `get` | `get` if declared and key is not shorter than full key, else `list` if declared, else `get`. |
| declared in `api` | Itself. |
| `put` | `upsert` if declared, else `update` if declared or view has auto generated key, else `upsert`. |
| `upsert` | `update` if declared or view has auto generated key, else `upsert`. |
| `post` | `insert` if key is empty or `update+` is not declared, else `update+`. |
| any other | Itself. |

The rules are ordered, so `put`, `upsert` and `post` are resolved to another action only when
the view does not declare them — a view declaring `put` in `api` executes its own `put`
action. `get` is the exception, it is resolved before the declared action rule and may
therefore become `list` even when the view declares `get`.

Roles of a resolved `insert`, `update` or `upsert` action default to the roles of `save`.

### Http method mapping

Without a `:count` or `:new` suffix in the request path the action is chosen by the http
method, see [route processing](routes.md#action).

| Http method | Action |
| --- | --- |
| `GET` | `get` |
| `POST` | `app.action-for-http.post` |
| `PUT` | `app.action-for-http.put` |
| `DELETE` | `delete` |
| `HEAD` | `head` |
| `OPTIONS` | `options` |

The resulting action is then resolved as described above. Configuration defaults suit an
application defining `post`, `put` and `update+` actions:

| Setting | Default | Legacy application |
| --- | --- | --- |
| `app.action-for-http.post` | `post` | `insert` |
| `app.action-for-http.put` | `put` | `update` |
| `app.action-for-key-update` | `update+` | `update` |
| `app.action-legacy-mapping` | `false` | `true` |

`app.action-for-key-update` names the action taking the old key from the uri and the new key
from the request body. `app.action-legacy-mapping` set to `true` skips the key size check,
allowing key sizes of legacy applications.

## View action execution steps

### Variable name

```
<segment>[.<segment> …]
```

`<variable name>` is one or more segments separated by `.`, each segment being either a
plain identifier or a quoted string.

| Segment form | Notes |
| --- | --- |
| identifier | Letters, digits and underscore, not starting with a digit. Must not be one of the tresql reserved words `in`, `null`, `false`, `true`. |
| `'quoted'` or `"quoted"` | Any name, including one that is not a valid identifier. Embed the quote character by doubling it — `'it''s'`. |

A segment must not itself contain `.` — dots separate segments, they are not part of one. A
quoted segment holding a dot is rejected with `Variable name segment must not contain '.'`.

Quoting mirrors tresql variable reference, so a name assigned as `'my-key' =` is read back as
`:'my-key'`. Quoting is also how a step command keyword is used as a variable name. An
identifier that merely starts with a keyword needs no quoting.

Example:

```
- result.result = if {:result.status < 400} 'This is ok' else 'This is ere'
- "'setenv' = 'quoted setenv'"    # keyword as variable name does not shadow step command
- setenvious = 'setenvious value' # identifier starting with keyword is a variable name
```

`<variable name>` is used for the assigned variable of an evaluation step, for a block name,
and for the loop variable of `foreach <variable name> in <collection expression>`.

Remove variable step is the exception — it takes a single identifier or quoted string, so a
dotted name cannot be removed.

### Evaluation

```
[<variable name> =] [variable transformations ->] <expression>
```

### Remove variable

```
<variable name> -=
```

Removes variable from action data. If variable does not exist in action data does nothing.

Example:

```
- var1 -=   # removes variable from action data
```

### Set env

```
setenv [variable transformations ->] <expression>
addenv [variable transformations ->] <expression>
```

`setenv` replaces action data with expression value. `addenv` merges expression value into
current action data instead, keeping variables that are not overwritten.

If expression value is not a map, the step must be named, otherwise action data is left
unchanged.

Example:

```
- setenv get this
- setenv org.wabase.QuereaseActionTestManager.personSaveBizMethod
- addenv unique { 'AddedName' name, 'M' sex }   # add variables name and sex to current data
- addenv if :cond:
  - unique {'c' c}
```

### Named block

```
<variable name>:
  - <expression>
  - …
```

A bare variable name in place of a step command starts a block. Steps of the block are
executed as a nested action and its result is assigned to that variable.

Example:

```
- "'block name'":
  - "'my-key' = 'in block'"
  - this
```

### Recover

```
recover <expression>

recover:
  - <expression>
  - …
```

A `recover` step handles failure of the steps preceding it, up to the previous `recover`
step or block start — those steps form a guarded region. Steps not followed by a `recover`
step form a trailing unguarded region. A `recover` step with no steps to guard is rejected.

On failure of a guarded region, db changes are rolled back to a savepoint taken at region
start, the recover expression is executed in the scope of the failed step, and execution
continues with the steps following the recover step.

Authentication and authorization exceptions are not recoverable, so that a recover step
cannot turn them into a successful response. This includes `AuthorizationException` raised
by an [auth](#auth) step.

The failure is available to the recover expression as variable `wabase_error` with fields:

| Field | Value |
| --- | --- |
| `exception` | The `Throwable` itself, for use with [throw](#throw). |
| `errors` | List of maps with keys `error` — exception class name — and `message`, one per exception in the cause chain. |

Example:

```
- x = 'A'
- recover:
  - x = 'R'
- y = 'B'

- x = 'A'
- recover 'R'     # one step recover, equivalent of recover block with single step
```

### Auth

```
auth
```

An `auth` step checks the auth expressions of the executing action and then continues with the
same data. It fails with `org.wabase.AuthorizationException` (`Forbidden`), mapped to http
status `403`, when the check returns no row, or a single value that is `false` or null.
A value of `1` (the query projects `{1}`) is success.

Respective auth is taken from the view auth already used by persistence:

| Action | Expressions |
| --- | --- |
| `get` | `auth get` |
| `list` | `auth list` |
| `count` | `auth list` and `auth count` |
| `insert` | `auth insert` |
| `update` | `auth update` |
| `update+` | `auth update` and `auth update+` |
| `delete` | `auth delete` |
| `save` | expressions present in both insert and update auth (`auth` and `auth save`) |
| `upsert` | those shared expressions and `auth upsert` |
| `head`, `options`, `post`, `put`, `new`, `job` | unqualified `auth` and `auth` followed by that action name |

Unqualified `auth` applies to every action. It is copied into the get, list, insert, update and
delete persistence filters, so `count` sees it through list auth, `update+` sees it through
update auth, and `save` / `upsert` see it in the shared expressions. The auth step also applies
it to `head`, `options`, `post`, `put`, `new` and `job`. Specifiers `auth count`, `auth upsert`,
`auth update+`, `auth head`, `auth options`, `auth post`, `auth put`, `auth new` and `auth job`
add expressions for that action only and are not added to persistence filters. An explicit
`auth` step whose executing action has no expressions fails the action.

Expressions with no column reference — bind variables, literals, functions, and column
references only inside a subquery — are checked as `null[<filter>]{1}`. Tresql `null` is one
row, so `:role = 'admin'` and `true` do not depend on the view table containing a row.
Expressions that reference a column (`p.surname`, `upper(p.surname)`, a column passed to a
function) are checked against the view query, including the view filter, limited to one row.
For `get`, `update`, `update+` and `delete`, key equalities `<alias>.<column> = :<field>` are
added. `save`, `upsert`, `list`, `count` and `insert` do not add key equalities. The query runs
on the current connection.

The check runs only where an `auth` step is written. An action with no steps keeps its default
view call. Persistence auth on `get`, `list`, `count`, `insert`, `update` and `delete` is
unchanged and still applies when the action reads or writes through the view.

`insert`, `update` and `upsert` that fall back to `save` steps run the `auth` step written
there, and the check uses the requested action. Insert therefore checks insert auth
(`auth insert` and `auth save`), which can be stricter than the shared `save` expressions.
Upsert checks that shared auth and `auth upsert`.

Column auth on insert is evaluated as a view query over existing rows. Persistence insert auth
still applies the same expressions to the new values. A bind variable such as
`:surname != 'Readonly'` agrees in both places. Column auth on list or count succeeds when at
least one view row matches, so a filter that matches nothing fails the step. The step is an
early gate; the list or get that follows still applies its own auth filter.

`auth` is a whole step. `author`, `auth_flag` and `auth = 1` are ordinary evaluations. Quote
the name to assign a variable called auth: `'auth' = 'quoted'`.

```
auth get: :flag = true
get:
- auth
- 'ok'

auth get: p.surname = :surname
get:
- if true:
  - auth
- name
```

### Validation

```
validations [<validation name>] [ [<db name>] ]:
  - [build cursors]
  - [<cursor definitions>, ] <require condition>, <error message> [, <message parameter> …]
  - …
```

Each validation consists of a boolean require condition and an error message expression,
optionally preceded by cursor definitions and followed by message parameter expressions.
A validation fails if its require condition does not evaluate to true. If the error message
expression evaluates to null or empty string, the message defaults to
`Requirement failed: "<require condition>"`.

`build cursors` builds cursors from nested data structures of the validated data, so that
validations can query child collections. Cursor definitions can be used in the require
condition, error message and message parameter expressions.

All validations of a `validations` step are evaluated in the database given in brackets or in
the current one, and failures of the whole step are reported together, in the order the
validations are declared. The step fails the action with
`org.mojoz.querease.ValidationException` if any validation fails, otherwise execution
continues with the next step.

Example:

```
- validations beneficiary:
  - exists(^person_choice[^name = :beneficiary_name]{1}), 'Beneficiary %1$s not found', :beneficiary_name::string

- validations amount:
  - :amount > 0, 'Wrong amount %1$s. Amount must be greater than 0', :amount::decimal

- validations balance [transaction_db]:
  - balance(# s) { account[number = :originator] {balance} }, ((balance{s}) = null | (balance{s}) >= :amount),
      'Insufficient funds for account %1$s, balance %2$s', :originator::string, (balance{s})
```

#### Message parameters

Message parameters are meant for internationalization. The error message is a static template —
usable as i18n resource key — with placeholders `%1$s`, `%2$s`, … in `java.lang.String.format`
syntax, the same as in wabase i18n bundles. Expressions following the error message are
evaluated as parameters and returned together with the message, which is not translated.
Translation looks the template up in i18n bundle and replaces placeholders with parameter
values, see [I18n](routes.md#i18n) handlers.

Put values into the message through placeholders, not by concatenation — a message containing
values cannot be found in i18n bundle:

```
- validations order:
  - :qty > 0, 'Field %1$s must be positive, got %2$s', 'qty'::string, :qty::int
  - :price <= 1000, 'Field %1$s value %2$s exceeds limit %3$s', 'price'::string, :price::double, 1000
  - :code != 'forbidden', 'Code is forbidden'
```

With i18n bundle entry:

```
Field\ %1$s\ must\ be\ positive,\ got\ %2$s = Lauka %1$s vērtībai jābūt pozitīvai, saņemts %2$s
```

All messages of one `validations` step have the same parameter count — the highest number of
parameter expressions among its validations. Messages of validations with fewer parameter
expressions are padded with nulls, so `Code is forbidden` in the example above has parameters
`[null, null, null]`.

The validations of a step are evaluated in a single union query, one row per validation, so
the parameters at the same position must be of compatible types across the step — strings with
strings, numbers with numbers, dates with dates. Parameters at the same position are returned
in the type of the union column, for example integer parameter as floating point number if
another validation has floating point parameter at the same position. Put parameters of
incompatible types into separate `validations` steps. Cast bind variables and literals if the
database cannot infer their type, like `:qty::int` or `'qty'::string`.

#### Error response

`ValidationException` is mapped to http status `400 Bad Request` by default exception handlers,
with a json body listing the failures. Each entry has `location` and `messages`; each message
has `msg` and `params`. Location of `validations` step failures is the validation name, or an
empty list if the step is not named. For the example above:

```json
[ { "location": ["order"]
  , "messages":
    [ {"msg": "Field %1$s must be positive, got %2$s",    "params": ["qty", 0.0, null]}
    , {"msg": "Field %1$s value %2$s exceeds limit %3$s", "params": ["price", 1500.75, 1000]}
    , {"msg": "Code is forbidden",                        "params": [null, null, null]}
    ]
  }
]
```

The same response is produced for validations declared on the view definition itself under the
`validations` key, which are evaluated on save of the view and of its child views, and for
field checks like mandatory field or maximum length. For these, `location` is the path to the
validated object or field — empty list for the view itself, `["lines", 1]` for the second
element of child collection `lines`, `["lines", 1, "qty"]` for its field. Parameters of view
validations are padded per view, so parent and child view messages may have different
parameter counts. Field check messages are translated and have no parameters.

In Scala code, failures are available as `ValidationException.details`, a list of
`org.mojoz.querease.ValidationResult(location, messages)` with messages of type
`org.mojoz.querease.ValidationMessage(msg, params)`.

Javascript validations stored in database are described in [script validation](script-validation.md).

### Return

```
return [variable transformations ->] <expression>
```

`return` is optional keyword.

Example:

```
- return :person + (main_account = :main_account_data)
- return this
```

## View action operations

### Result type

Most operations accept an optional result type expression as a prefix. It is referred to as
`<result type>` in the operation syntax below.

```
as (any | result | [`]<view name>[`]) [*]
```

| Form | Meaning |
| --- | --- |
| `as any` | Result is not conformed to any view — no field filtering is applied. |
| `as <view name>` | Result is rendered according to that view definition, keeping only its fields. Name may be enclosed in backticks, which is needed when it would otherwise clash with parser keywords. |
| `as result` | Keeps the value as a querease result instead of converting it to a tresql bindable value. Useful for example for http entity values. |

A trailing `*` marks the result as a collection. It is meaningful for `any` and for a view
name, and is ignored after `result`.

Operations accepting a result type expression are tresql, `unique` / `unique_opt`,
invocation, view call, read file, `http` / `http_proxy`, `extract entity` and `this`.

In an evaluation step the result type belongs to the expression, so it goes after the
variable name and `=`, not before it.

Examples:

```
as any ({'r1' rn, 'v1' c} + {'r2' rn, 'v2' c})#(1,2)
as `result_render_test` unique { 'text' string_field, '2024-01-31'::date date_field, 'x' filtered_field }
as vaccine * file [main] {:vaccine.id, :vaccine.sha_256}
- extracted_entity = as result extract entity   # step result not converted to bindable values
- res = as result org.wabase.QuereaseActionTestManagerObj.httpRequest
```

### Braces

```
( <operation> )
```

Any operation can be enclosed in braces to group it, which is how an operation is passed
where a single argument is expected — as an invocation argument, a `foreach` collection, an
email subject, body or attachment, or a fold expression.

Example:

```
foreach x in ([{1} + {2} + {3}]) (:x) fold (sum, x) {:sum + :x}
email ({ 'c@c.c' 'to' }) (template body='Subject') (template body='Content')
```

### Named arguments

Operations [to file](#save-file), [template](#template-processing), [email](#email),
[http](#http), [msg read](#msg-read), [msg send](#msg-send) and [cmd](#cmd) accept arguments by name:

```
<operation> [<positional argument> …] [<argument name> = <argument value> …]
```

- Positional arguments come first, named arguments follow in any order.
- An argument can be specified only once — either by position or by name.
- Missing mandatory arguments, unknown argument names and positional arguments beyond
  the last allowed position are errors.

Argument value parsing is greedy, so a value followed by another argument may consume that
argument as part of its expression. Enclose such a value in [braces](#braces):

```
http post headers=([]) body=(unique { 'Mr. Mario' name }) uri=/person_health     # braces required
http post headers=[] body=…                  # error - body and uri are parsed as part of headers expression
```

String literals and values enclosed in braces or curly braces can be followed by other
arguments without additional braces. A value is enclosed in braces as a whole — in
`headers=(:a) + (:b)` only `(:a)` is taken as the headers value, use `headers=((:a) + (:b))`
instead.

### Tresql

```
[<result type>] <tresql expression>
```

First table in tresql expression can be prefixed with `build_cursors(view name, [bind variable])`
macro call. This will generate cursors from bind variables corresponding to view structure
name of which is provided as an argument. For current view `this` keyword can be used.

Example:

```
[build_cursors(this)] accounts{count(*)}
[build_cursors(this, :books)]books { title, year }
```

### unique, unique_opt

Returns single row from row set result, checking row count — `unique` requires exactly one
row, `unique_opt` allows also empty result. More than one row is an error, no row is picked
and no rows are dropped:

```
[<result type>] (unique | unique_opt) <operation>
```

Operation is most often a tresql expression, but any operation producing a row set is
accepted — view call, `list`, `foreach`, invocation returning an iterator.

Example:

```
unique { 'Mr. Mario' name, 'Moderna' 'vaccine', '2022-04-11' 'manipulation_date' }
unique_opt |med_db:person_health[name = :name]{id}
as `result_render_test` unique { 'text' string_field, '2024-01-31'::date date_field, 'x' filtered_field }
unique_opt list this
```

#### Result and errors

| Rows | `unique` | `unique_opt` |
| --- | --- | --- |
| 0 | `NotFoundException` | no result |
| 1 | the row | the row |
| more than 1 | `NotUniqueException` | `NotUniqueException` |

`unique_opt` differs from `unique` in the empty result case only — more than one row is an
error for both of them.

The single row is returned as a result of the same kind as the row set it was taken from —
tresql single row result for tresql expression, map or scalar value for iterator or stream
producing operations.

No result (`unique_opt` on empty row set) is not an error:

- as the result of the whole action it is marshalled as http status `404 Not Found`,
  unless status code is set explicitly by [response](#response-status) op;
- assigned to a variable (`x = unique_opt …`) it sets variable value to `null`;
- passed to the next step it is an empty result.

`org.mojoz.querease.NotFoundException` is mapped to http status `404 Not Found` by default
exception handlers, so `unique` on empty row set and `unique_opt` on empty row set differ in
response body only.

`org.wabase.NotUniqueException` is not mapped to any status code by default exception
handlers, i.e. results in http status `500 Internal Server Error`. This is deliberate — more
than one row means that uniqueness assumption of action definition or of data is broken,
which is a defect to be fixed, not a client error to be reported. Application can map it to
some other status code, for example `409 Conflict`, by adding own exception handler:

```scala
ExceptionHandler {
  case e: NotUniqueException => complete(HttpResponse(StatusCodes.Conflict, entity = e.getMessage))
}
```

If more than one row is a legitimate outcome and the first row is the wanted one, do not rely
on `unique` — limit the row set in tresql instead, for example `person[…]{…}#(1)@(1)`.

Operations not producing a row set (for example dml statements or single value results) are
not accepted by `unique` and `unique_opt`, such action definition fails at runtime.

### Invocation

```
[<result type>] <fully qualified function name or alias> [<arguments>]
```

If function is invoked with more than one arguments last argument optionally can be left
outside braces — `function_name (arg1, …, argN-1) argN`.

Function invocation with explicit and implicitly injectable parameters. Non
`QuereaseResult` type explicit parameters are attempted to convert to required function
parameter type.

#### Injectable parameter types

1. Partial function returned from function of type
   `InjectionParametersProvider = InjectionParametersContext => PartialFunction[Parameter, Any]`.
   `InjectionParametersProvider` is initialized from `InjectionParametersProviderFactory`
   configured in parameter `app.wabase-injection-parameters-provider-factory`. Default value
   returns `PartialFunction.empty`.
2. Action data as type:
   1. `scala.collection.immutable.Map[String, Any]`
   2. `java.util.Map[String, Any]`
   3. `MapResult`
   4. Subtype of `Dto`
   5. Array of subtype of `Dto`
3. `QuereaseResources`
4. `Resources`
5. `ResourcesFactory`
6. `ExecutionContext`
7. `ActorSystem`
8. `WabaseFileStreamers`
9. `HttpRequest`
10. `AppQuereaseIo[Dto]`
11. `AppQuerease`
12. `WabaseHttpClients`

Function aliases are defined under configuration parameter `app.wabase-call-alias`. Built in
functions are described in [action functions](action-functions.md).

Examples:

```
org.wabase.QuereaseActionTestManagerObj.person_dtos_list
multipleStringArguments({'a'}, {'b'}) {'c'}
multipleArguments({'2'}, '{:value}') multipleArguments({'1'}, '{:value - 1}', {'3'})
```

### View call

Calls view action. Optional expression argument must return `MapResult`, if omitted current
action data is used.

```
[<result type>] <get | list | insert | update | delete | save | count | new> <view name | this> [<expression>]
```

`this` argument means the current view name.

Examples:

```
get this
save person_health
get person_accounts { :main_acc_id id }   # calls view with parameter 'id' -> :main_acc_id
```

### response (status)

```
response|status <status code> [<set cookies>] [<delete cookies>] [<set http headers>] [<set user attributes>] [<expression>]
```

`status` is different from `response` that string data for status mode is marshalled as
`text/plain` not json.

For a redirection status code written as a number (`3xx`) the expression is a [uri](#uri)
(response `Location`). For `ok`, other codes and a code given as a variable the expression is
an ordinary expression, which for a redirection code determined at runtime must be a tresql
query returning uri components.

#### Status code

```
ok | <http status code as integer>
```

#### set cookies

```
set_cookie(name = <tresql>, value = <tresql>, secure = true|false, http_only = true|false, expires = <tresql>, max_age = <tresql>)
```

#### delete cookies

```
delete_cookie(name = <tresql>, path = <tresql>, domain = <tresql>)
```

#### set http headers

```
set_headers(<tresql with two string columns representing header name and value, can be joined with union>)
```

Example:

```
set_headers({'header1', 'value1'} + {'header2', 'value2'})
```

#### set user attributes

```
user_attrs(<tresql with two string columns representing attribute name and value, can be joined with union>)
```

Example:

```
user_attrs({'attr1', 'val1'} ++ {'attr2', 'val2'})
```

Full response examples:

```
status ok
status 303 /data?/path/:status       # redirect command is shorthand of status 303
status ok :status
status ok { :uri || 'about' }
response ok
    set_cookie(name = :name, value = :value, secure = false, http_only = :http_only,
      expires = {`date_add(timestamp '2025-02-05 09:37:40', interval 1 month)`})
response ok
   set_headers({:hn, :hv})
      as any ({'r1' rn, 'v1' c} + {'r2' rn, 'v2' c})#(1,2)
status ok
  user_attrs({'id', 10})
  user_attrs({'roles', |:'roles'})
  'ok'
```

### redirect

Shorthand of `response 303 …`

```
redirect [<set cookies>] [<delete cookies>] [<set http headers>] [<set user attributes>] <uri>
```

See [uri](#uri) for the uri syntax.

Redirects to current view get api method using key values if get api is allowed, otherwise
returns http 404 not found:

```
redirect (<view name> | this)
```

Examples:

```
redirect data/path?:id
redirect data/path?/:id                   # redirect with key
redirect { 'data/path', '?/', :id }       # uri as tresql query
redirect
      set_headers({'h1', 'v1'} + {'h2', 'v2'})
      delete_cookie(name = 'x', domain = 'abc.com')
      set_cookie(name = 'test', value = 'test_val', secure = true, http_only = true, max_age = 1000)
      set_cookie(name = 'test1', value = 'test_val1', expires = '2025-04-3 13:30:25'::timestamp)
      /redirect_path/view
```

### if else

```
if <tresql returning boolean value> <expression> [else <expression>]
```

```
if <tresql returning boolean value> :
  - <expression>
  - …
[else:
  - <expression>
  - …
]
```

### foreach

Iteration through a sequence of elements.

Collection argument can contain ops: tresql, http, file, extract entity, extract parts.

```
foreach [<variable name> in] <collection expression> <iteration expression> [<fold>]
```

```
foreach [<variable name> in] <collection expression> [<fold>] :
  - <expression>
  - …
```

Foreach on [msg read](#msg-read) processes incoming messages one by one and returns a stream of
iteration results, see [messaging](messaging.md#processing-messages---foreach).

Without a loop variable each element must be a `Map[String, Any]` and becomes the iteration
data itself, so its keys are addressed directly. With a loop variable each element is bound
to that name instead, which is what makes iteration over scalars possible.

Iteration data contains two additional keys:

- `..` — access to parent step data. An outer scope variable is reachable only through it,
  as `:'..'.<name>`
- `__idx` — iteration index starting from 0

Iteration scope is not transparent, unlike scopes of `if`, `block`, `db`, `transaction`, which start empty and
see outer variables directly. Iteration variables come from the data (row fields, message fields), so an element
field missing in one row must not silently resolve to an outer variable of the same name. Parent variables are
always reachable through `..`, also those shadowed by element fields. Per element scopes of messaging operations
(`msg send` parameters and `filter`, message bind variables) follow the same rule.

Examples:

```
foreach extract entity:
  - name = {:name || ' ' || :name}
foreach value in (from json '[1, 2, 3]')            # json array of scalars
foreach value in ([({'value3'} + {'value2'}){*}#(1)])   # union select in array [] gives scalar values
```

#### fold

```
fold (<accumulator variable name>, <element variable name>) <expression>
```

Folds iteration results into a single value, which becomes the result of the `foreach`
operation instead of the sequence of iteration results.

The accumulator variable must already exist in action data — its value is the initial
accumulator value. For each iteration the expression is evaluated with the accumulator
variable bound to the value so far and the element variable bound to that iteration result,
and its value becomes the new accumulator. No other action data is visible to the fold
expression.

Example:

```
- sum = 0   # accumulator must be defined to create initial fold op value
- foreach x in ([{1} + {2} + {3}]) (:x) fold (sum, x) {:sum + :x}

- sum = 0
- foreach x in ([{1} + {2} + {3}]) fold (sum, x) {:sum + :x} :
  - x = :x + 1
  - :x
```

### Variable transformations

Transforms action data. Select or rename variable(s).

```
<variable tresql> | (<variable name> = <variable tresql>) [ + …]
```

Example:

```
(count = :c) + (data = :d) + :var.a
```

### resource

```
resource <resource name tresql> [<content type tresql>]
```

Returns a classpath resource. If content type is omitted it is resolved from resource name,
with `UTF-8` as default charset. An invalid content type is an error.

Example:

```
- resource '/resource.txt'
```

### file (read, write)

#### Read file

```
[<result type>] file [<[client name]>] <id-sha-tresql>
```

Returns context dependent value. When assigned to variable returns `InputStream`. Can be
used as an argument in extract parts, http, to file, email operations.

Example:

```
as vaccine * file [main] {:vaccine.id, :vaccine.sha_256}
```

#### Save file

```
to file [<[client name]>] <content op> [[ filename = ] <file name tresql>] [[content_type = ] <content type tresql>]
```

Returns saved file info object with following fields: `id`, `filename`, `upload_time`,
`content_type`, `sha_256`, `size`. File name and content type can be passed as
[named arguments](#named-arguments).

Example:

```
to file [main] (list this) 'persons' 'application/json'
to file ({ 'a@a.a' 'to', 'Hannah' name }) content_type = 'text/csv; charset=UTF-8'
```

### Template processing

```
template (body | name) = <expression> [[data = ] <expression>] [[converter = ] <converter name>] [[target_name = ] <tresql>]
```

Exactly one of `body` (template body) or `name` (template name resolved by the template
loader, see `template` section in `reference.conf`) must be specified. Since it cannot be
told by position which one is meant, the first argument must always be named. `data`,
`converter` and `target_name` can be passed by position or by name, see [named arguments](#named-arguments).
`target_name` is the file name of the result, for example the email attachment file name.
It is applied to the result after conversion.

`converter` is optional. It is an operation evaluated to a converter name. A quoted string
(`'pdf'`, `"pdf"`), an unquoted identifier (`pdf`) and a hyphenated word (`to-pdf`) are
that name. A bind variable (`:format`), a function call (`coalesce(:format, 'pdf')`) or
any other operation evaluates to the name. Parentheses hold an operation that would
otherwise end at the next argument, for example `(conf string app.export.format)`.

The name selects `app.template.converters.<name>`. The value is a function (`class.method`).
The function receives the rendered template as a `String`, a `byte[]`, an `InputStream`,
a `StringResult`, or an `HttpResult`, and may take an `ExecutionContext`. A `String` is the
template text. A `byte[]` and an `InputStream` are the UTF-8 text of a string result, or the
bytes of a file result. Each of these values is built only when the function declares that
parameter. It returns a `String`, a `byte[]`, a `StringResult`, an `HttpResult`, or a `Future`
of one of those. A rendered template is a `StringResult`. A `target_name`, and a `byte[]`
returned by a converter, produce an `HttpResult` whose `Content-Disposition` carries the file
name. A following step receives the string, or an `InputStream` of the file. A `byte[]`
result's content type comes from the converter name
(`pdf` is `application/pdf`, `docx` is
`application/vnd.openxmlformats-officedocument.wordprocessingml.document`).

`pdf`, `docx` and `identity` are built in. `pdf` needs the optional dependency `flying-saucer-pdf`.
`docx` (`org.wabase.ToDocxConverter.convert`) turns the rendered HTML, XHTML, or other text
into a Word document. It needs the optional dependencies `docx4j-ImportXHTML-core`,
`docx4j-JAXB-ReferenceImpl`, and `jsoup`. A `data:` image is included. A stylesheet, image,
or font referenced by an `http` or `file` URL is not fetched.
`identity` (`org.wabase.IdentityConverter.convert`) returns the rendered template unchanged.
[`templateConverter`](action-functions.md#templateconverter) returns the converter name for a
file name and the request `Accept` header, so one template step can follow either. The file name
and the request may be null.

Example:

```
template body='Hello {{name}} in {{action}}!' target_name='file name' data={:name name, 'update' action}
template body='Subject for {{name}}!'
template name='hello.txt' target_name='file name'
template body=(file {:template_file.id, :template_file.sha_256}) {:name name, 'delete' action}
template body='<html><body><p>{{name}}</p></body></html>' converter=pdf target_name='out.pdf'
template body='<html><body><p>{{name}}</p></body></html>' converter=docx target_name='out.docx'
template body='Hello {{name}}!' converter=upper
template body='Hello {{name}}!' converter='pdf' data={:name name}
template body='Hello {{name}}!' data={:name name} 'pdf' 'out.pdf'
template body='Hello {{name}}!' converter=coalesce(:format, 'pdf')
template name='hello.txt' converter=:format
template body='Hello {{name}}!' converter=(conf string app.export.format)
template body=:template converter=(templateConverter(:filename)) target_name=:filename
```

### email

```
email [batch] [html] [recipients = ] <data tresql> [subject = ] <subject expr> [body = ] <body expr>
    [[attachments = ] ([embedded] <attachment expr> […])]
```

Arguments can be passed by position or by name, see [named arguments](#named-arguments).
`recipients`, `subject` and `body` are mandatory. `attachments` takes all following attachment
expressions up to the next named argument or the end of the operation.

If the `batch` option is used, email is sent for each row returned by the recipient's
operation. Otherwise the recipient's operation must return no more than one row. Currently
tresql or extract entity with decoder statement is supported for recipients.

If the `html` option is used, body expression result is sent as html, otherwise as plain text.
Note that no plain text alternative part is added to html message.

If the `embedded` option is used, attachment is embedded into html body as image instead of being
added as a regular attachment. Content id of embedded image is attachment file name, so it can be
referenced from html body as `<img src="cid:attachment file name">`. Attachment file name is set by
`to file` operation `filename` parameter, `template` operation target name parameter or comes from
file metadata in the case of `file` operation. The `embedded` option can be placed either inside or
outside attachment braces.

Following data tresql columns will be used in corresponding email fields: `to`, `cc`, `bcc`,
`from`, `replyTo`.

Subject and body expressions typically are template operations.

Example:

```
recipients = to file ({ 'a@a.a' 'to', 'Hannah' name } + { 'b@b.b' 'to', 'Baiba' name })
    content_type = 'text/csv; charset=UTF-8'
email batch
    extract entity from (file {:recipients.id, :recipients.sha_256}) using default_csv_decoder
    (template body='Subject for {{name}}!')
    (template body='Content for {{recipient}}.' {trim(:name) recipient})
    (http /email_test1?:name)
    (file {:file.id, :file.sha_256})
    (template body='Template attachment for {{name}}' {trim(:name) name} target_name='attachment name')

email
    ({ 'c@c.c' 'to', 'Minna' name, 'c1@.c1.c1' cc, 'f@f.f' 'from', 'r@r.r' replyTo })
    (template body='Subject for {{name}}!')
    (template body='Content for {{recipient}}.' {trim(:name) recipient})

email html
    ({ 'c@c.c' 'to', 'Minna' name })
    (template body='Subject for {{name}}!')
    (template body='<p>Hi {{name}}!</p><img src="cid:logo.png">' {trim(:name) name})
    (embedded file {:logo.id, :logo.sha_256})

email null[false]{'n@n.n' 'to'} 'no mail' 'no content'
```

Named arguments example:

```
email batch
    recipients=(extract entity from (file {:recipients.id, :recipients.sha_256}) using default_csv_decoder)
    subject=(template body='Subject for {{name}}!')
    body=(template body='Content for {{recipient}}.' {trim(:name) recipient})
    attachments=
      (http /email_test1?:name)
      (embedded template body='Embedded image for {{name}}' {trim(:name) name} target_name='logo.png')

# positional arguments followed by named arguments, attachments end at the next named argument
email html
    ({ 'c@c.c' 'to', 'Minna' name })
    (template body='Subject for {{name}}!')
    attachments=(embedded file {:logo.id, :logo.sha_256})
    body=(template body='<p>Hi {{name}}!</p><img src="cid:logo.png">' {trim(:name) name})

email recipients=(null[false]{'n@n.n' 'to'}) subject='no mail' body='no content'
```

### uri

Uri argument of [http](#http), [redirect](#redirect) and [status 3xx](#response-status) operations
is written in url like syntax:

```
[/]<path segment>[/<path segment>…][?/<key segment>[/<key segment>…]][?[<query parameter>[&<query parameter>…]]]
```

Query parameter:

```
<name>=<value>          # name is identifier, hyphenated word or quoted string: page-size=10, 'a b'=1
<variable>              # name is inferred from variable name: :id is the same as id=:id
```

Path segment and query parameter value:

- identifier or hyphenated word is a string: `data/order-items`, `sort=created-at`,
- number is a string of its value: `v2/1`, `area=12.4` (leading zeros are lost, quote as `'007'`),
- string, variable or any other tresql expression is evaluated: `'Nr 1'`, `:id`, `:path?`,
  `'prefix-' || :x`, `(:id + 1)`,
- hyphenated word must consist of identifiers and integers only, `:id-1` is minus operation,
  use braces for minus of identifiers: `(a - b)`,
- subquery must be enclosed in braces: `(person[id = :id]{name})`,
- words which are not identifiers must be quoted: `'2fa'`, `'null'`, `'in'`,
- absolute url start must be quoted since `//` starts a comment: `'https://host'/api/:id`.

Optional variable (`:x?`) is omitted from the uri if the variable is not defined.

Leading `/` makes the path absolute: `/forest/:nr`.

Resource key section is started with `?/`. Key segments follow it, depending on
`app.key-in-query` configuration key is encoded in the query string (`data/person?/42`) or
in the path (`data/person/42`). Quoted `'?/'` path segment is also supported:

```
data/person?/:id
data/person/'?/'/:id                  # the same
data/person?/:id?page-size=10         # key followed by query parameters
?/:id?par1=:id + 1                    # key only
```

Key only uri is relative to current path when key is encoded in the query string (`?/42?par1=43`).
If `app.key-in-query` is `false`, key is appended to the empty path, making the uri absolute
(`/42?par1=43`).

Question mark following the last path segment variable is parsed as part of the variable, making
it optional, but if query parameters follow it, it only separates them and the variable is
mandatory: `/forest/:nr?:owner` means mandatory `:nr` followed by the query parameter `owner`.
Use two question marks to keep the variable optional when query parameters follow:
`/forest/:nr??:owner`. Without query parameters the variable stays optional: `/forest/:nr/:xx?`.
Question mark without query parameters is allowed: `data/path?`.

The same applies to key separator: `/forest/:nr?/:id` means mandatory `:nr` followed by key
`:id`, `/forest/:nr??/:id` keeps `:nr` optional. Therefore optional variable in the middle of the
path must be enclosed in braces, otherwise it is parsed as key separator: `/forest/(:nr?)/trees`.

Uri followed by other operation arguments must be enclosed in braces, otherwise the following
arguments can be parsed as part of the uri. Named argument, `{…}` or `[…]` following uri
causes a parse error, but argument in braces following identifier is parsed as function call
(`a/b ({ 'Cookie', :c })` is `b({ 'Cookie', :c })`) and is not detected:

```
http post (/form_urlencoded_test) { :name name }   # body follows uri
http (a/b) headers = { 'Accept', 'text/csv' }       # named argument follows uri
http (a/b) ({ 'Cookie', :cookie })                  # headers in braces follow uri
http a/b headers = …                                 # error - uri must be enclosed in braces
```

Uri can also be written as tresql query returning uri components as columns. Path segments come
first, `'?/'` starts key segments, `'?'` starts query parameters, query parameter name is column
alias. This form allows, for example, to take uri components from the database:

```
{<path segment> [, <path segment>, … ] [, '?/', <key segment>, …] [, '?', (<query parameter value> <query parameter name>), …]}
config[name = 'svc']{base_url, 'items', :id, '?', api_key key}
```

Url like syntax is translated to this form. Mapping examples:

| Url like syntax | Tresql query |
| --- | --- |
| `/forest` or `'/forest'` | `'/forest'` |
| `/download/:id/:sha_256` | `{'/download', :id, :sha_256}` |
| `/forest/:nr/:xx?` | `{ '/forest', :nr, :xx? }` |
| `/tree?:nr` | `{ '/tree', '?', :nr nr }` |
| `/tree?tree_nr=:nr` | `{ '/tree', '?', :nr tree_nr }` |
| `/http_forest/Nr1?owner=Owner5&area=12.4` | `{ '/http_forest', 'Nr1', '?', 'Owner5' owner, 12.4 area }` |
| `/http_forest/:nr?:owner` | `{ '/http_forest', :nr, '?', :owner owner }` |
| `/http_forest/:nr??:owner` | `{ '/http_forest', :nr?, '?', :owner owner }` |
| `/result?:id?&:value?` | `{ '/result', '?', :id? id, :value? value }` |
| `data/path?/:id` or `data/path/'?/'/:id` | `{ 'data', 'path', '?/', :id }` |
| `/forest/:nr?/:id` | `{ '/forest', :nr, '?/', :id }` |
| `/forest/:nr??/:id` | `{ '/forest', :nr?, '?/', :id }` |
| `?/:id?par1=:id + 1` | `{ '?/', :id, '?', :id + 1 par1 }` |
| `data/path/:id` | `{ 'data', 'path', :id }` |
| `/test?page-size=value` | `{ '/test', '?', 'value' 'page-size' }` |

### http

```
[<result type>] (http | http_proxy) [get|delete|head|options|trace|connect] [<[client name]>] [uri = ] <uri> [[headers = ] <header tresql>]
[<result type>] (http | http_proxy) (post|put|patch) [<[client name]>] [uri = ] <uri> [[body = ] <body expression>] [[headers = ] <header tresql>]
```

If the method is omitted, `get` is used. Arguments can be passed by position or by name, see
[named arguments](#named-arguments). `uri` is mandatory, see [uri](#uri) for its syntax.

Client name parameter comes from configuration `http-client` parameter section, see
`reference.conf`.

Header tresql is statement with two string type columns representing header name and value,
can be joined with union.

Examples:

```
http /email_test1?:name                               # get method is implied
http post (/not_decode_request_insert_test)           # uri in braces since body follows
      http get /not_decode_request_insert_test?name=value   # post body is http get result
http post
        (/form_urlencoded_test)                       # uri
        { :name name, :surname surname }              # body
        { 'Content-Type', 'application/x-www-form-urlencoded' }   # headers
http [default-wabase-http-client] /download_test/:id/:sha_256   # http with client name
http get { '/http_forest', :nr, '?', 'Owner5' owner }   # uri as tresql query
cookie = buildCookieHeaderValue ({ 'current_lang', 'lv' } + { 'current_user', 'dzidzis' })   # sets cookie value
http get /extract_http_cookie_test/1 ({ 'Cookie', :cookie })   # uses cookie header value
http get uri=/invocation_test_1                      # named uri
http get uri=(/extract_http_header_test/1)
    headers={ 'Test-Header1', 'header1_value'} + { 'Test-Header2', 'header2_value'}
http post [default-wabase-http-client]               # named arguments in any order
    headers=([])                                      # braces required since other arguments follow
    body=(unique { 'Mr. Mario' name, 'Moderna' 'vaccine' })
    uri=/person_health
```

#### http_proxy

`http_proxy` accepts exactly the same syntax as `http` and issues the same request. It
differs in how the response is treated — `http` is for consuming a service, `http_proxy` is
for passing a response through.

| | `http` | `http_proxy` |
| --- | --- | --- |
| Non success status | Fails with `ClientException`, response body included in the message. | Returned as is, no error is raised. |
| `301` / `302` / `303` with `Location` | Redirect is followed, up to `maxRedirects`. | Not followed, the redirect response is returned as is. |
| Result value | Response entity. For a redirection status the `Location` header value is returned instead. | Map with keys `status`, `headers`, `content_type` and `content`. |

Explicit `throwHttpErrors` and `followRedirects` settings on the http client take precedence
— the proxy behaviour applies only where those are left unset.

With `http_proxy` the result type expression applies to `content` of the resulting map, and
only when the response status is a success. Content of an unsuccessful response is decoded
without a view filter.

Example:

```
# command does not terminate action execution on http error
- result = as any http_proxy get /http_proxy_test1?:status
- result.result = if {:result.status < 400} 'This is ok' else 'This is ere'
- :result
```

### Http request processing (headers, cookie, entity, parts)

#### extract header

Extracts header from http request or response.

```
extract header <header name> [<http expression>]
```

Example:

```
extract header Test-Header1
extract header Last-Modified http head {'/head'}
```

#### extract cookie

Extracts cookie from http request.

```
extract cookie <cookie name>
```

Example:

```
extract cookie current_lang
```

#### extract entity

Extracts entity from http request, response or file optionally using decoder.

```
[<result type>] extract entity [from <expression>] [using <decoder name>]
```

Supported expressions are the ones returning file, http, http entity or string result. If
`from <expression>` is omitted, the http request entity is used.

##### Decoder configuration

```
request-decoders.factory-class = org.wabase.RequestDecodersFactory
```

Default configuration factory `org.wabase.RequestDecodersFactory` loads csv and xml decoders
from respective configurations — `data-parsers-csv` and `data-parsers-xml`. See
`reference.conf`.

Example:

```
http post '/extract_http_entity_test1' extract entity   # entity is extracted from incoming request
foreach extract entity:
  - name = {:name || ' ' || :name}
as extract_http_entity_test4 * extract entity from (file [main] {:data_file.id, :data_file.sha_256}) using default_csv_decoder
foreach (extract entity using test_xml_decoder) this
```

#### extract parts

Extracts multipart form data from http request as a `Source[RequestPart, _]` or in the case
of simple request as a source with one part — `Source.single(RequestPart(...))`.

If `from <expression>` is specified, parts are extracted from expression result entity
instead of http request entity. Supported expressions are the same as for extract entity op.

When assigned to variable returns map of file or single value references, where key is file
or field name and value is file info (see to file operation) or field value.

```
extract parts [<[file streamer for part data]>] [from <expression>]
```

Example:

```
extract parts
extract parts [main]
result = extract parts
extract parts [main] from (http get '/parts_test1')
result = extract parts from (file {:data_file.id, :data_file.sha_256})
```

### cmd

Runs external command or pipeline of commands. Commands are executed directly, without shell.

`cmd` is a keyword – tresql query of table named `cmd` must be written with `[]` prefix – `[]cmd {name}`.

```
cmd <command> [env = <env tresql>] [wd = <working directory>] [timeout = <duration>]
  [|> cmd <command> [env = …] [wd = …] [timeout = …] …]
  [content_type = <content type>]
  [from <expression>]
```

Arguments are tresql expressions, see [named arguments](#named-arguments):

- `command` – program and its arguments, one value per column (`{'ls', '-l', :dir}`), or a single
  value – program without arguments (`'ls'`). Values are passed to the program as they are, they
  are not interpreted by shell, so bind variables cannot inject commands. Shell must be called
  explicitly – `{'sh', '-c', 'ls | wc -l'}`.
- `env` – environment variables as name, value pairs in columns –
  `{'NAME_1', :value_1, 'NAME_2', 'value_2'}`, or a bound map. Variables are added to the server
  process environment. Variable with `null` value is removed. Odd number of columns is an error –
  for a literal query at parse time, otherwise when the command is run.
- `wd` – working directory, by default the server process working directory.
- `timeout` – process is killed after this time – duration string (`'10s'`, `'5 minutes'`) or number
  of milliseconds.
- `|>` – stdout of the command is piped to stdin of the next command (OS pipe).
- `content_type` – content type of the pipeline output, default `application/octet-stream`.
  It is an argument of the whole pipeline and follows the last command.
- `from <expression>` – result of the expression is written to stdin of the first command, rendered
  as for [http](#http) body or [to file](#save-file) – data as json, file, http and string results
  as they are. Without `from` stdin is closed.

All arguments are evaluated before any process is started. Result is http entity – stdout of the last
command streamed with `content_type`, same as [extract entity](#extract-entity) result:

- returned by action – streamed as http response.
- assigned to a variable – read into memory and decoded – `application/json` to data, other content
  types to string. Reading must complete within the request timeout or, if there is no request or its
  timeout is infinite, within `app.strict-entity-timeout`.
- step without variable – output is read and discarded, the next step starts after the commands
  have exited.
- used by other operation – e.g. [to file](#save-file), [http](#http) body, [from json](#from-json),
  `cmd … from`.

Commands fail when any of them exits with non zero code or is killed on timeout (like shell
`pipefail`). Error message contains program name – not its arguments, which may contain secrets –,
pipeline stage and stderr tail (8 KB) of failed command, arguments are logged at debug level. Failure is reported when
output has been read – step or action fails, response streamed to http client is aborted (connection
is reset). Command which exits without reading all of its input (e.g. `head`) is not an error. When
output stream is cancelled (e.g. client disconnects), or is not consumed within the request timeout or
`app.strict-entity-timeout`, commands are killed together with their child processes (e.g. started by
`sh -c`), as on timeout. Killing sends SIGTERM, so commands can clean up (temp files, locks, own child
processes), and SIGKILL to those still running after `app.cmd.kill-grace-period` (default `2s`, `0` – SIGKILL
at once). Killed command fails even if it handles SIGTERM and exits with code 0 – its output may be incomplete.

stderr of each command is buffered in a temp file, deleted after the command has exited, and its last
8 KB is included in the error message. Its size is not limited – for commands with large diagnostic
output use the tool's quiet option or redirect stderr explicitly, e.g. `{'sh', '-c', 'tool … 2>/dev/null'}`.

stdin and stdout are streamed on `app.cmd.io-dispatcher`, each running command pipeline uses up to two
of its threads, see `reference.conf`.

Examples:

```
cmd 'date'
cmd {'ls', '-l', :dir} content_type = 'text/plain; charset=UTF-8'
cmd {'sort', '-u'} |> cmd {'head', '-n', '10'} from :lines
cmd {'tr', 'a-z', 'A-Z'} from extract entity                         # request entity to response
cmd {'gzip'} content_type = 'application/gzip' from file {:id, :sha_256}
cmd {'convert', '-', 'png:-'} wd = '/tmp' timeout = '30s' content_type = 'image/png' from extract entity
cmd {'sh', '-c', 'echo $GREETING $0', :name} env = {'GREETING', 'Hello', 'HOME', null}
data = cmd {'jq', '.items'} content_type = 'application/json' from http get /items
to file (cmd {'pg_dump', :db} timeout = '10 minutes') 'dump.sql' 'application/sql'   # braces - arguments follow
```

### db use, transaction, commit, rollback

Creates new connection on view or specified database and executes statements. On `db use` at
the end rollback is performed, on `transaction` — commit.

```
db use [<db name>] <expression>
db use [<db name>] :
  - <expression>
  - …

transaction [<db name>] <expression>
transaction [<db name>] :
  - <expression>
  - …

commit
rollback
```

`commit` explicitly commits current db connection, `rollback` explicitly rolls it back. Both
apply to the current connection and to every extra resource connection.

Example:

```
db use [shop_db] purchase[customer ~~ :name]{purchase_time, item, amount}#(1)
vaccines = db use [med_db]:
  - person_health[name ~~ :name] {manipulation_date, vaccine}#(1)

transaction save this

- +simple_table{id = nextval('seq'), value = :value}
- rollback
```

Messages are processed after the action has completed, without action's connection - message processing
opens its own `db use` / `transaction`, see [messaging database resources](messaging.md#database-resources).

### msg read

Reads messages from messaging provider, see [messaging](messaging.md) for configuration and semantics.

```
msg read [<[provider name]>]
  [group = <group name>]
  [from = ] <subscription rows>                        # {topic} | {pattern} | {topic, partition[, offset | timestamp]}
  [to = {<boolean expression>}]                        # last message, inclusive, evaluated for each message
  [timeout = {<duration> within, <duration> idle}]
  [committer = true | {delivery, max_batch, max_interval, parallelism, commit_when}]
  [commit_metadata = <string expression>]              # evaluated for each message
  [using = <value codec> | {<key codec> key, <value codec> value}]
  [restart = true | {min_backoff, max_backoff, random_factor, max_restarts, max_restarts_within}]
  [at_most_once = true | false]
  [decode_error = 'fail' | 'skip']                     # message which cannot be decoded
```

`from` is mandatory, it can be specified by position as the first argument. Arguments are tresql expressions,
see [named arguments](#named-arguments) and [parameter evaluation](messaging.md#parameter-evaluation):

- `{...}` arguments are tresql with column aliases as names, e.g. `{'orders' topic, 0 partition}`.
- comparison must be enclosed in curly braces - `to={:value = 'end'}`, top level `:value = 'end'` is tresql
  assignment.
- `to`, `commit_metadata` and foreach body are evaluated for each message with [message bind
  variables](messaging.md#message-bind-variables) - value fields or `value`, `__metadata` (message key -
  `:__metadata.key`).
- provider name - default provider (`main`) if omitted.
- `committer` and `at_most_once = true` are mutually exclusive.
- `restart` restarts the reader on failure, with `committer` - reading, processing and committing after reader and
  commit failures (processing failures are not restarted), see [restart](messaging.md#restart-on-failure).
- `decode_error = 'skip'` skips (and commits) a message which cannot be decoded, by default the stream fails -
  decoding failure is not restarted, see [decoding errors](messaging.md#decoding-errors).

Result is a stream of messages, consumed by [msg send](#msg-send), [foreach](#foreach), a following step
(collected into a list of maps `{topic, partition, offset, timestamp, key, headers, value}`) or http response
(server sent events). Without `to` or `timeout` the stream is infinite - it can be streamed, but not collected.

Examples:

```
msg read from='orders' group='g' timeout={'5s' idle}               # collected - read until 5s without messages
msg read from={'orders' topic, 0 partition, 10 offset} to={:__metadata.offset = 20}
msg read [other] group=:group from=:topic committer=true            # server sent events, committed
foreach msg read from={'orders' topic, 0 partition} timeout={'1s' idle}:
  - :id || ' ' || :status
msgs = msg read from=msg_topic[active]{name topic} group='g' using='avro' timeout={'10s' within}
```

### msg send

Sends result of the operation (or block) as messages, see [messaging](messaging.md#sending-messages).

```
msg send [<[provider name]>]
  [to = ] <topic | {topic, partition, timestamp}>
  [key = {<field name> name | <key value> value, <true | false> should_remove}]
  [headers = {<name> name, <value> value} ++ …]
  [using = <value codec> | {<key codec> key, <value codec> value}]
  [restart = true | {min_backoff, max_backoff, random_factor, max_restarts, max_restarts_within}]
  [filter = {<boolean expression>}]
  <operation>

msg send … :
  - <expression>
  - …
```

`to` is mandatory, it can be specified by position as the first argument. An operation following the arguments
must be enclosed in braces if it starts with `<identifier> =`.

`restart` is evaluated once, before the operation, other parameters - for each element with element bind
variables, operation variables are accessible with `..` prefix (e.g. `to=:'..'.topic`), see
[parameter evaluation](messaging.md#parameter-evaluation).

- each element of stream, rows or collection is sent as a message, single value - one message, `null` - nothing,
- incoming message (msg read without foreach) is forwarded - value and key,
- `filter` is evaluated for each element with element bind variables, element is sent only if true, filtered
  incoming message is committed, see [send filter](messaging.md#send-filter),
- committing reads are committed after sending,
- `restart` restarts reading, processing, sending and committing on failure, the operation must return a messaging
  result, see [restart](messaging.md#restart-on-failure).

Result is sent message count.

Examples:

```
msg send to='notifications' (unique {:id id, 'created' event})     # one message
msg send to={'audit' topic, 0 partition} key={'id' name} audit_log[time > :since]{id, action}   # rows
msg send to='orders_copy' msg read group='copy' from='orders' committer=true to={:id = 100}       # forward
msg send to='orders_eu' filter={:region = 'eu'} msg read group='eu' from='orders' committer=true  # filtered forward
msg send to=('orders-' || :region) key={:id value} msg read group='router' from='orders'         # route
res = msg send to=:'..'.dst restart=true:
  - foreach msg read group='g' from=:src committer=true:
    - if {:status != 'draft'} (unique {:id id, :status status})
```

### msg multi send

Sends each element of the source operation result to several destinations, see
[multi send](messaging.md#multi-send---fan-out).

```
msg multi send [restart = true | {min_backoff, max_backoff, random_factor, max_restarts, max_restarts_within}]:
  - <source operation step>
  - …
  - to:
    - msg send … [<operation>]
    - …
```

- block only - source steps followed by `to` block (the last step), `to` block contains [msg send](#msg-send)
  destinations without `restart`,
- destination operation is optional, it is executed for each source element with element bind variables -
  `null` or no result is not sent, rows - message per row; without operation the element is sent as is,
- destination parameters, `filter` and operation are evaluated for each element,
- incoming message is committed after it is sent to all destinations,
- `restart` - as of msg send, the source must return messaging result.

Result is rows `{provider, topic, count}` - sent message count per destination and topic, in destination order,
destination without sent messages - `null` topic, 0 count.

Example:

```
msg multi send:
  - msg read group='router' from='orders' committer=true
  - to:
    - msg send to='orders-eu' filter={:region = 'eu'}
    - msg send to='orders-us' key={'id' name} (if {:region = 'us'} (unique {:id id, :amount amount}))
    - msg send [other] to='audit'
```

### msg admin calls

Messaging provider metadata, result is rows, see [messaging](messaging.md#admin-calls).

```
msg topics [<[provider name]>]
msg topic partitions [<[provider name]>] <topic rows>
msg beginning offsets [<[provider name]>] {<topic> topic, <partition> partition} ++ …
msg end offsets [<[provider name]>] {<topic> topic, <partition> partition} ++ …
msg committed offsets [<[provider name]>] {<group> group_id, <topic> topic, <partition> partition} ++ …
```

Examples:

```
msg topics
msg topic partitions 'orders'
msg end offsets {'orders' topic, 0 partition} ++ {'orders' topic, 1 partition}
msg committed offsets [other] {:group group_id, 'orders' topic, 0 partition}
```

### conf

```
conf [number|string|boolean] <parameter name>
```

If parameter type is omitted `config.getValue(<parameter name>).unwrapped()` is used.

Returns typesafe conf configuration parameter.

Example:

```
uri = conf string conf.test.uri
conf conf.test
```

### Json processing

Encodes decodes expression to and from json data.

#### from json

```
from json <expression>
```

Example:

```
from json http get { '/http_forest', '?', 'Nr1' nr, 'Owner5' owner, 12.4 area, 'Fig' trees }
```

#### to json

```
to json <expression>
```

Example:

```
to json unique { :forest.nr nr, :forest.owner owner, :forest.trees trees, :forest.area::decimal area }
```

### job

#### Job definition

Job is an action in view definition.

```yaml
name: <job name>
…
job:
  - <expression>
  - …
```

Example:

```yaml
name: test_job_insert
job:
  - +simple_table {id = nextval('seq'), value = 'ABC'}
```

#### Job invocation

```
call <job name>
```

Example:

```
job_res = call test_job1
```

#### Job queue

Scheduled ticks and `startJob` / `startJobAction` are handled by `WabaseJobActor`, which runs
one instance of a job name at a time. Further requests for that job name are kept in a queue
of at most `app.job.queue-size` waiting runs (default `0`, which disables the queue). The run
in progress does not take a slot. A waiting run with the same parameters is kept once — a
duplicate request is not added again. When a run finishes, the oldest waiting run of that job
name is started. Different job names are queued separately.

`app.job.queue` chooses where waiting runs are kept:

| Queue | Class | Waiting runs |
| --- | --- | --- |
| Database (default) | `org.wabase.WabaseDbJobQueueFactory` | In `cron_job_queue`, shared by every node that uses `app.job.job-status-cp`. A running lock held on another node is queued. Any node can start the oldest waiting run once the lock is free. |
| In memory | `org.wabase.InMemoryWabaseJobQueueFactory` | On this node only. A request is queued only while this actor is already running that job name. A running lock held on another node is rejected. |

The database queue needs tables `cron_job_queue` (`id` long, primary key; `job_name` string 60;
`params` bytes; `enqueued_time` dateTime) and `cron_job_queue_seq` (one row, `id` int primary
key, `next_id` long). `next_id` allocates queue ids. Updating that row locks queue changes so
two nodes do not take the same run. Use `DefaultWabaseJobStatusController` with the database
queue so the same job name does not run on two nodes at once. Parameters are written with
`ObjectOutputStream` and read with `ObjectInputStream`, the same way a deferred request is
stored. Object keys are sorted, so map key order does not matter. Values must be
`Serializable`. The started run receives the deserialized value.

Each node looks for database-queued runs every `app.job.queue-poll-interval` (default 5 seconds).
`0` or null disables polling. The node that finishes a job starts the next waiting run without
waiting for the poll. `app.job.clean-jobs-on-start` does not delete queued runs, so a restart
does not drop work queued for another node.

A request that is not queued (the queue is disabled or full, or the in-memory queue and another
node holds the running lock) is rejected. `call` runs a job in the current action and does not
use this queue.

### rethrow

```
rethrow
```

Fails the action with the `Throwable` handled by the enclosing [recover](#recover) step,
i.e. the one held in `wabase_error.exception`. Takes no arguments — use [throw](#throw)
to fail the action with another `Throwable` or with a message.

Used in recover steps, to handle some failures and let the rest propagate. An exception
rethrown from a recover step action is not handled again by that step.

`rethrow` outside of a recover step action has nothing to rethrow and is rejected when
view metadata is loaded.

Example:

```
- businessError 'rethrown failure'
- recover:
  - rethrow
```

### throw

```
throw <expression>
```

Evaluates the expression and fails the action with the result:

| Result | Action failure |
| --- | --- |
| `Throwable` | The `Throwable` itself, i.e. `throw :my_error`. |
| Any other value | `BusinessException` with the value as message, i.e. `throw 'not allowed'`. Mapped to a 400 response with the message as body. |

The expression is deliberately not parsed as a tresql operation, so that a `Throwable` value
is not passed to query result processing. It is evaluated on the current db connection.

Examples:

```
- throw 'not allowed for ' || :name
```

```
- recover:
  - failure = :wabase_error.exception
  - log_failure :failure
  - throw :failure
```

### this

References current action data. Can be used as an argument in view call,
`build_cursors(...)` macro, return statement.

```
[<result type>] this
```

Example:

```
insert this
list this
[build_cursors(this, :books)] books { title, year }
foreach (extract entity using test_xml_decoder) this
```
