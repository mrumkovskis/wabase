# Action functions

Built in functions callable from view action definitions. They are aliased in the
miscellaneous block of `reference.conf` parameter section `app.wabase-call-alias`, so that
they can be referenced by short name. They are called as an
[invocation](view-actions.md#invocation) step or operation, arguments are passed as described
there.

| Alias | Function |
| --- | --- |
| [`buildCookieHeaderValue`](#buildcookieheadervalue) | `org.wabase.AppQuerease.buildCookieHeaderValue` |
| [`sleep`](#sleep) | `org.wabase.AppQuerease.sleep` |
| [`startJobAction`](#startjobaction) | `org.wabase.AppQuerease.startJob` |
| [`toHierarchy`](#tohierarchy) | `org.wabase.AppQuerease.toHierarchy` |
| [`publishEvent`](#publishevent) | `org.wabase.ServerNotifications.publishEvent` |
| [`error`](#error) | `org.wabase.AppQuerease.error` |
| [`columnPairsToMap`](#columnpairstomap) | `org.wabase.AppQuerease.columnPairsToMap` |
| [`randomUUID`](#randomuuid) | `org.wabase.AppQuerease.randomUUID` |
| [`templateConverter`](#templateconverter) | `org.wabase.TemplateConverters.resolve` |

## buildCookieHeaderValue

```
buildCookieHeaderValue <tresql expression>
```

Builds a `Cookie` header value from cookie name, value pairs. The tresql result must have two
columns — cookie name and cookie value, one row per cookie. Names and values are trimmed.
Returns string.

Example:

```
- cookie = buildCookieHeaderValue ({ 'current_lang', 'lv' } + { 'current_user', 'dzidzis' })
- lang_user = as any http get { '/extract_http_cookie_test', '1' } ({ 'Cookie', :cookie })
```

## sleep

```
sleep <millis>
```

Blocks the current thread for given number of milliseconds, produces no result. Exists because
`Thread.sleep` cannot be invoked directly from an action due to method overload.

Example:

```
- sleep 100
```

## startJobAction

```
startJobAction (<job name>) [<parameters expression>]
```

Asks the scheduler actor (configuration parameter `app.job.actor-name`) to start the named
[job](view-actions.md#job) and returns without waiting for the job to finish. Job parameters are
taken from the parameters expression, which must return a map. If it is omitted, the current
action data is passed.

While that job name is running, further requests can be queued up to
`app.job.queue-size` waiting runs (default `0` disables the queue). The run in progress
does not take a slot. A waiting run with the same parameters is kept once — a duplicate
is not added. Different job names are queued separately. The default queue is
`org.wabase.WabaseDbJobQueueFactory`: waiting runs are stored in the database so
another node can start them. `app.job.queue = org.wabase.InMemoryWabaseJobQueueFactory`
keeps the queue in memory on this node and rejects a request when another node holds
the running lock. See [job queue](view-actions.md#job-queue).

Returns http status code as int:

| Status | Meaning |
| --- | --- |
| `200` | Job started. |
| `202` | Job queued. It will run after the current run. Same parameters already waiting are not added again; the response is still `202`. |
| `409` | Job is already running and this request was not queued (queue disabled or full, or, with the in-memory queue, the running lock is held on another node). |
| `404` | Job not found. |

Scheduler must respond within 5 seconds, otherwise the action fails.

Example:

```
- result = startJobAction ('test_job2') unique{:value value}
- status :result
```

## toHierarchy

```
toHierarchy (<level column name>, <nested field name>) <tresql expression>
```

Builds nested maps from a flat tresql result. Each row becomes a map. A row with a greater level
than the previous row is nested under the previous row in a list named by nested field name.
The level column value must be a non negative integer. The result must be ordered by hierarchy
path (depth first), so that each row comes right after its parent or after the subtree of its
preceding sibling. Rows without children do not have the nested field.

Returns a list of top level maps. Use `as any` if the view fields do not describe the result.

Example:

```yaml
name: hierarchy_test
api: list
list:
- as any toHierarchy('level', 'children') data(# id, parent_id, value) {
    {1, null, 'v1'} + {2, null, 'v2'} + {3, null, 'v3'} +
    {6, 2, 'v21'} + {7, 2, 'v22'} + {4, 1, 'v11'} + {5, 4, 'v111'}
  }, hierarchy(id, value, level, path) {
    data[parent_id = null] {id, value, 1, `array[1, id]` /* path ordering by level and id */} +
    data d[d.parent_id = h.id]hierarchy h {
      d.id, d.value, level + 1,
      path || `array[level + 1, d.id]` /* path ordering by level and id */
    }
  } hierarchy {trim(value) value, level}#(path)
```

Result:

```json
[
  {"value": "v1", "level": 1, "children": [
    {"value": "v11", "level": 2, "children": [{"value": "v111", "level": 3}]}
  ]},
  {"value": "v2", "level": 1, "children": [
    {"value": "v21", "level": 2},
    {"value": "v22", "level": 2}
  ]},
  {"value": "v3", "level": 1}
]
```

## publishEvent

```
publishEvent (<topic>) <value>
```

Publishes string value to a server notification topic. Subscribers receive it via
`subscribeToServerSentEvents` or `subscribeToWebSocketMessages`
[route handlers](routes.md#event-notifications). Produces no result.

Example:

```yaml
name: server_events
api: post
decoder: none
key: topic
fields:
- topic
- value
post:
- publishEvent(:topic, :value)
- status 202
```

## error

```
error <message>
```

Fails the action with `RuntimeException` with given message. To fail the action with a client
error (`BusinessException`, mapped to a 400 response) use [throw](view-actions.md#throw)
operation instead.

Example:

```
- error 'unexpected state'
```

## columnPairsToMap

```
columnPairsToMap <tresql expression>
```

Converts a single row tresql result into a map, taking odd columns as keys and even columns as
values — `{k1, v1, k2, v2, …}` becomes `{k1: v1, k2: v2, …}`. Keys are converted to strings, key
order is preserved.

Values are converted as follows:

| Value | Result |
| --- | --- |
| Nested query result | List of maps, one per row, each row converted by the same column pairs rule. Empty list for no rows. |
| Array query (`\|[…]`) result | List of values for a single column query, otherwise list of maps converted by the same column pairs rule. |
| sql array | Array. |
| Any other value | The value itself. |

Result shape checks:

| Result | Outcome |
| --- | --- |
| No rows | Empty map. |
| More than one row | Action fails, message contains row count and the beginning of the first row. |
| Odd column count, in top level or nested row | Action fails. |

Use `as any` if the view fields do not describe the result.

Examples:

```
- as any columnPairsToMap {
    'name' k1, 'John' v1,
    'accounts' k2, |({'number' k, 'X64' v} + {'number', 'X94'})#(2) 'accounts',
    'roles' k3, |[({'guest'} + {'admin'})#(1)] 'roles',
    'contacts' k4, |[({'type' k, 'email' v} + {'type', 'phone'})#(2)] 'contacts'
  }
```

Result:

```json
{
  "name": "John",
  "accounts": [{"number": "X64"}, {"number": "X94"}],
  "roles": ["admin", "guest"],
  "contacts": [{"type": "email"}, {"type": "phone"}]
}
```

## randomUUID

```
randomUUID
```

Returns a random (version 4) UUID as a string, e.g. `3f2b8c1e-9a4d-4e7b-8c2f-1d5e6a7b8c9d`.
Each call returns a new value.

Example:

```
- request_id = randomUUID
- +request_log {id = nextval('seq'), request_id = :request_id}
```

## templateConverter

```
templateConverter <file name>
```

Returns the template converter name for a file name and the current request's `Accept` header.
The file name may be null. The request is supplied by the action runtime and may be null, for
example in a job. A concrete accepted type selects the converter whose extension has that media
type, using the highest q value. `application/pdf` selects `pdf`. A wildcard (`*/*`,
`application/*`), a missing header, a null request, or a type with no configured converter keeps
the file-name rule. That rule uses the extension, in lower case, when
`app.template.converters.<extension>` is configured. A directory prefix is ignored. With no
`Accept` match, `report.pdf` selects `pdf` and `report.html` selects `identity` unless an `html`
converter is configured. No file name and no matching `Accept` type select `identity`.

Example:

```
template body=:template converter=(templateConverter(:filename)) target_name=:filename
```

Put the call in parentheses when another template argument follows. An invocation can take one
argument after its parenthesized list, and that argument would otherwise be read as part of the call.
