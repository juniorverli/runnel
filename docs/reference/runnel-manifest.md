# Runnel Manifest Reference (`api_version: runnel/v1`, `kind: manifest`)

`kind: manifest` is Runnel's manifest: the declarative description of one HTTP API. It shares the `runnel/v1` envelope with `pipeline` documents and their `transform` and `enrich` stages, inherits top-level HTTP defaults (`base_url`, `auth`, `headers`, `retry`, `api_budget`) across streams, and supports MiniJinja expressions (`{{ config.page_size }}`).

JSON Schema: [`schemas/runnel-manifest.schema.json`](../../schemas/runnel-manifest.schema.json)

[Native manifest coverage](native-manifest-coverage.md) lists which capabilities of the engine a native manifest expresses today, which need a raw component, and which it cannot express yet.

The schema declares only what `runnel validate` accepts. A test (`runnel/core/tests/manifest_schema_coverage.rs`) loads a manifest for every enum value and every optional field of it, so a native key the runtime refuses cannot be declared there. Authentication types are `none`, `bearer`, `api_key`, `basic`, `oauth2_client_credentials`, `oauth2_refresh_token`, `oauth2_password`, `jwt`, `selective`, `session_token`, `sigv4` and `hmac` ([signed requests](#signed-requests)), `token_pool` ([example 17](#17-several-credentials-for-one-api-token_pool-experimental)) and `custom`; only `custom` carries a raw auth object of the engine's component model in `raw`; its `type` is a Runnel component name (`NoAuth`, `BearerAuth`, `ApiKeyAuth`, `BasicAuth`, `OAuth2Auth`, `JwtAuth`, `SessionTokenAuth`, `SelectiveAuth` or `CustomAuth`), and it runs when the engine implements that component. Pagination types are `none`, `offset`, `page_number`, `cursor`, `next_url` and `link_header`. Request methods are `GET` and `POST`. `basic` auth accepts `password: null`, which changes the stream definition and with it the stored checkpoints; leave `password` out otherwise. A `retry` block takes `max_attempts`, `max_total_wait_seconds`, `backoff` strategies and `rules` (response filters with an action), or `handlers`, a list of such blocks tried in order.

The `schema` of a stream is the schema the stream is written with. A Pipeline document declares a schema (`output.schema`, or `schema` in an item of `streams`) only when what it writes differs from the manifest, and `runnel validate` refuses a declared column whose type no value of the manifest's schema can have (`RNL-DESTINATION-SCHEMA-INCOMPATIBLE`).

---

## Golden Examples

### 1. PokeAPI Full-Refresh (`offset` pagination)
```yaml
api_version: runnel/v1
kind: manifest
id: pokeapi
version: 0.1.0
config_schema:
  type: object
  additionalProperties: false
  properties:
    page_size: { type: integer, minimum: 1, maximum: 1000, default: 200 }
base_url: https://pokeapi.co/api/v2/
auth:
  type: none
streams:
  - name: pokemon
    path: pokemon
    method: GET
    records_path: [results]
    pagination:
      type: offset
      page_size: "{{ config.page_size }}"
      offset_param: offset
      limit_param: limit
    schema:
      type: object
      properties:
        name: { type: string }
        url: { type: string, format: uri }
      required: [name, url]
```

### 2. Fixed-Window Incremental (Date Cursor)
```yaml
api_version: runnel/v1
kind: manifest
id: nasa-apod
version: 0.1.0
config_schema:
  type: object
  additionalProperties: false
  properties:
    start_date: { type: string, format: date }
    end_date: { type: string, format: date }
  required: [start_date, end_date]
base_url: https://api.nasa.gov/
auth:
  type: none
streams:
  - name: nasa_apod
    path: planetary/apod
    method: GET
    primary_key: [date]
    records_path: []
    incremental:
      cursor_field: date
      format: "%Y-%m-%d"
      start: "{{ config.start_date }}"
      end: "{{ config.end_date }}"
      step: P10D
      granularity: P1D
      start_param: start_date
      end_param: end_date
      inject_into: request_parameter
    schema:
      type: object
      properties:
        date: { type: string, format: date }
        title: { type: string }
        url: { type: string }
      required: [date, title]
```

A datetime cursor ends its window at the run clock. To end it earlier, so records the API has not indexed yet are read by the next run, set `end` to the clock minus a span: `end: "{{ now_utc() - duration('PT10M') }}"`.

### 3. OAuth2 + Parent-Child `resolve`
```yaml
api_version: runnel/v1
kind: manifest
id: surveys-api
version: 0.1.0
base_url: https://api.example.com/v2/
auth:
  type: oauth2_client_credentials
  token_url: https://auth.example.com/oauth/token
  client_id: "{{ config.client_id }}"
  client_secret: "{{ config.client_secret }}"
  # client_auth: basic          # send the client as an HTTP Basic header, not in the form
  # token_headers:              # extra non-secret headers on the token request
  #   X-Tenant: "{{ config.tenant }}"
streams:
  - name: surveys
    path: surveys
    method: GET
    primary_key: [id]
    records_path: [items]
  - name: messages
    path: "surveys/{{ stream_partition.survey_id }}/messages"
    method: GET
    primary_key: [id]
    records_path: [messages]
    partitions:
      resolve:
        parent_stream: surveys
        parent_key: id
        param: survey_id
        inject_into: path
```

`oauth2_client_credentials`, `oauth2_refresh_token` and `oauth2_password` send the client ID and secret in the token request's form by default (`client_auth: body`). `client_auth: basic` sends them instead as an HTTP Basic `Authorization` header (RFC 6749 section 2.3.1), for token endpoints that accept the client only that way; `client_id` and `client_secret` must then each be one `config` reference. The client ID may be a plain config value; the secret stays a secret reference. `token_headers` adds non-secret headers (names and string values; `config` templates allowed) to the token request. An `Authorization` header in `token_headers` together with `client_auth: basic` is refused with `RNL-AUTH-OPTION-COLLISION`. Both keys are refused on any other `auth.type`.

### 4. Asynchronous Jobs

`job.create` starts the job. `job.poll` names the request, the path to the status in the
response, and the API's status values for each outcome. Status values are case-insensitive
and each value belongs to one outcome. Use empty lists for outcomes the API never reports.
`statuses` may also list `skipped`, an optional outcome. The engine polls every five seconds. `timeout_minutes` defaults to 60 and accepts values
from 1 to 1440. `failed_retry_wait_seconds` sets the delay before recreating a failed job.

`job.target_path` reads a result URL or ID from the completed poll response. When the API
supplies the target through a separate endpoint, use `job.resolve_target` for that request
and read `target_path` from its response. A fixed download base URL and a path containing
the ID from `creation_response` can also address results directly.

`job.download` takes its own `request`, `records_path`, `decoder` and `pagination`. The
records of a job are read only through `job.download.records_path`; a `records_path` on
the stream is refused. Paginated downloads use JSON and a records path composed of object keys. A
job download has no recovery policy, so its `pagination` refuses `reduce_page_size` and `reset`. Set
`job.response_decoder` to `xml` or `gzip_json` for non-JSON job management responses.
Optional `job.abort` and `job.delete` requests give the engine endpoints for timeout
cleanup and cleanup after successful extraction or publication. Create, poll, abort and
delete inherit manifest HTTP defaults. Specify the full request, including any needed
credentials, for download and target resolution. Credentialed result downloads follow the
[async download origin guard](../operations/async-source-jobs.md).

```yaml
api_version: runnel/v1
kind: manifest
id: snapshot-api
version: 0.1.0
base_url: https://api.example.invalid/
streams:
  - name: snapshots
    job:
      create: {path: snapshots, method: POST}
      poll:
        request: {path: "snapshots/{{ creation_response.id }}"}
        status_path: [status]
        statuses: {running: [QUEUED], completed: [READY], failed: [ERROR], timeout: [EXPIRED]}
        timeout_minutes: 15
      target_path: [result_id]
      download:
        request:
          base_url: https://api.example.invalid/
          path: "results/{{ download_target }}"
        records_path: [items]
        decoder: json
        pagination: {type: cursor, cursor_path: [next], param: cursor}
      abort: {path: "snapshots/{{ creation_response.id }}/abort", method: POST}
      delete: {path: "snapshots/{{ creation_response.id }}/delete", method: POST}
```

### 5. File Landing

`files.url_path` is the path to one complete download URL in each record.
`files.filename` renders the stored filename from `record` and optional non-secret
`config` fields. The file is the body of a GET to that URL. Use a public or presigned
URL. The pipeline's selected stream must also set `files.allowed_origins`,
`content_types`, `max_file_bytes`, `max_run_bytes` and `max_files_per_run`. The
origin list covers the initial URL and every redirect.

```yaml
api_version: runnel/v1
kind: manifest
id: artifact-api
version: 0.1.0
base_url: https://api.example.invalid/
streams:
  - name: artifacts
    path: artifacts
    records_path: [items]
    files:
      url_path: [file, url]
      filename: "{{ record.id }}.bin"
```

Write exactly one of `url_path` and `request`. `files.request.url` builds the URL from the
record instead; [example 14](#14-file-url-built-from-the-record) shows it with `params` and `headers`.

A file is always fetched with GET. `files.method: GET` is allowed with `url_path` only, and writes
the method into the file's request. Set it when the manifest you replace names GET there: the method
is part of the request, so set it when the request must not change. With `request`, `request.method`
says the same.

`files.list_path` lists several files in one record. Each element of the list at that path is one
file: `url_path` reads its URL from the element, and `filename` reads the element. It takes
`url_path`, not `request`. The record's row holds the outcome of every file in one `_runnel_files`
column, a JSON array as text. A reader parses it and reads one element per file, in list order.
[Raw file landing](delivery-guarantees.md#raw-file-landing) gives the element keys and the limits.
A file URL template starts with a literal `https://` (or `http://` for a loopback host), has a
literal host, and reads `record`, so a record can change the path and query of a file but never its
origin. The file is the body of that GET.

### 6. Decoders and Typed Bodies
```yaml
api_version: runnel/v1
kind: manifest
id: reports-api
version: 0.1.0
base_url: https://api.example.com/v1/
streams:
  - name: csv_export
    path: export.csv
    method: GET
    decoder:
      type: csv
      delimiter: ";"
      encoding: utf-8
  - name: item_feed
    path: items
    method: POST
    decoder:
      type: json_items
      items_path: data.items
    body:
      graphql:
        query: "{ items { id name } }"
  - name: form_submit
    path: submit
    method: POST
    decoder: iterable
    body:
      form:
        format: json
```

### 7. Requester Cache, Selector Options, and Shared Schemas
```yaml
api_version: runnel/v1
kind: manifest
id: catalog-api
version: 0.1.0
base_url: https://api.example.com/v1/
schemas:
  Item:
    type: object
    properties:
      id: { type: string }
streams:
  - name: items
    path: items
    method: GET
    use_cache: true
    transform_before_filtering: true
    schema_normalization: default
    schema:
      $ref: "#/schemas/Item"
```

`schema_normalization: default` (the default is `none`) converts each value to the type the stream's schema declares before the record is validated and mapped: a number or a boolean to text, text to an integer, text to a `number`, text such as `yes` or `1` to a boolean. The raw payload column `_runnel_record_json` keeps the record as the source sent it, so a converted value stays recoverable there; only the typed column holds the converted value. Text becomes a `number` only when a binary64 holds it without rounding (up to 15 significant digits): `0.1234567890123456789` stays text, and the mapper then nulls it visibly (`field_changes`) or refuses the record, instead of writing another number. Each run counts the converted values per stream: the `runnel_schema_coerced` event and the `runnel.schema.field_changes` counter with `change_type=coerced` ([Observability](../operations/observability.md)).

### 8. Nested Field Transforms, Typed Values, and Cursor Options
```yaml
api_version: runnel/v1
kind: manifest
id: events-api
version: 0.1.0
base_url: https://api.example.com/v1/
streams:
  - name: events
    path: events
    method: GET
    incremental:
      cursor_field: updated_at
      format: "%Y-%m-%dT%H:%M:%SZ"
      start: "2026-01-01T00:00:00Z"
      is_data_feed: true
    partitions:
      values: [us, eu]
      param: region
      inject_into: header
    transformations:
      add_fields:
        meta.source:
          value: api
          value_type: string
      add_fields_condition: "{{ record.active }}"
      remove_fields:
        - secret.token
```

`partitions.values` is a list written in the manifest, or a template over the config that renders to a list of strings or numbers, for example `values: "{{ config.queue_ids }}"` with `queue_ids` declared as an array in `config_schema`. The list then stays in the Pipeline and the manifest stays reusable. A list with no value is refused, as is a value that is neither a string nor a number: a stream never reads zero partitions in silence. A list has at most 10,000 values. `group_size` and `deduplicate` work with either form.

### 9. Retry Rules and Backoff Strategies
`retry` describes one handler: `max_attempts`, an ordered `backoff` list (the first strategy that yields a wait decides), and `rules`, which are matched in order against each response. An optional `max_total_wait_seconds` (1 to 3600) sets the run's budget for waiting between retries when the Pipeline's `limits.max_retry_delay_seconds` does not: the budget is the larger of that value and the engine's 30 seconds, and the run deadline still bounds every wait. Leave it out and the 30 seconds stand. Each backoff item has one key: `constant`, `exponential`, `from_header`, `until_header` or `from_response`. A rule `action` is `success`, `fail`, `retry`, `ignore`, `rate_limited`, `refresh_token_then_retry`, `reset_pagination`, `reduce_page_size` or `split_request_window`. `retry.handlers` replaces the four keys with a list of such handlers, tried in order; with several handlers the largest `max_total_wait_seconds` serves all of them.

`timeout_seconds` (1 to 300) bounds one attempt of a request, from the first byte sent to the last byte read; `timeout` bounds it in three parts: `connect_seconds` (the connection, 10 by default), `read_seconds` (the wait for the server's next bytes, none by default, so only the total applies) and `total_seconds` (one whole attempt; 300 is the default and the ceiling, and an attempt never outlasts what remains of the run). Give one of the two keys, never both. Both are defaults at the top of the document, inherited by every stream and by the `create` and `poll` requests of a job, and a stream (or job request) that gives either key replaces the top-level one. A timed-out attempt counts as no response and is retried like any other. `timeout` does not apply to the download of a file a `files` block names, which has its own limits.
```yaml
api_version: runnel/v1
kind: manifest
id: resilient-api
version: 0.1.0
base_url: https://api.example.com/v1/
timeout:
  connect_seconds: 5
  read_seconds: 30
  total_seconds: 120
retry:
  max_attempts: 4
  max_total_wait_seconds: 180
  backoff:
    - from_header:
        header: Retry-After
        max_wait_seconds: 120
    - exponential:
        factor: 2
  rules:
    - action: retry
      http_codes: [429, 503]
    - action: ignore
      http_codes: [404]
streams:
  - name: records
    path: records
    method: GET
    timeout_seconds: 30
```

Five details of the retry block that a reader tends to get wrong:

- `max_attempts` counts the first request, so it is `1` to `6`: the engine never retries one request more than five times (`runnel validate` refuses a larger number, which would promise retries that never happen).
- `exponential.factor` is not the first wait. The wait before retry *n* is `factor × 2^n` seconds, so `factor: 2` waits 4, 8, 16, 32 seconds. The default backoff, used when no strategy is declared, waits 1, 2, 4, 8, 16 seconds. A declared `jitter_seconds` is added to the wait: a draw between `0` and `2 × jitter_seconds`; the default backoff adds up to 20 percent. There is no full or decorrelated jitter.
- A `200` response whose body is an error envelope is a normal page. Only a `rules` entry with a `predicate` over the body or the headers turns it into a failure, for example `{action: fail, predicate: "{{ 'error' in response }}"}`. Without such a rule the records of that page are read as they are.
- A 2xx status may be retried, e.g. `202` while a resource is being prepared. A rule that names the status wins over the default, which reads every `2xx` as a good page:

  ```yaml
  retry:
    max_attempts: 5
    backoff:
      - constant:
          delay_seconds: 10
    rules:
      - action: retry
        http_codes: [202]
  ```

  The rule applies to every request that reads the retry block: a stream, a child stream's partition, a parent read for its children, and the `poll` and download requests of a job. A file a `files` block names has its own policy, which already waits and asks again on a `202`. The body of a retried `2xx` is never read as a page. When the attempts or the retry budget run out, the request fails as a transient error (`transient_error`, status `202`, `retry_exhausted`), the same as a `503` that never recovered, so the next attempt may continue the saved pages. Only `ignore` is not honoured on a `2xx`: an ignored `2xx` is still read as a page.
- A status the default table does not map, such as `402`, `409`, `422` or `501`, is retried like a server error until the attempts or the retry budget run out. A validation error that cannot succeed on a second try wastes the wait and the provider's quota: declare `rules: [{action: fail, http_codes: [409, 422]}]` to fail it at once.

### 10. JWT and Selective Authenticators
```yaml
api_version: runnel/v1
kind: manifest
id: multi-auth-api
version: 0.1.0
base_url: https://api.example.com/v1/
auth:
  type: selective
  selection_path: [auth_mode]
  authenticators:
    jwt:
      type: jwt
      secret_key: "{{ config.jwt_secret }}"
      algorithm: HS256
    password:
      type: oauth2_password
      token_url: https://auth.example.com/token
      username: "{{ config.username }}"
      password: "{{ config.password }}"
streams:
  - name: records
    path: records
    method: GET
```

### 11. Query Properties and Chunking
```yaml
api_version: runnel/v1
kind: manifest
id: properties-api
version: 0.1.0
base_url: https://api.example.com/v1/
streams:
  - name: contacts
    path: contacts
    method: GET
    query_properties:
      properties: [id, name, email]
      always_include: [id]
      chunking:
        limit_type: property_count
        limit: 2
        merge_key: id
```

### 12. Dynamic Schema, Stream Groups, and Conditional Streams
```yaml
api_version: runnel/v1
kind: manifest
id: dynamic-api
version: 0.1.0
base_url: https://api.example.com/v1/
stream_groups:
  - name: exclusive
    streams: [users]
streams:
  - name: users
    when: "{{ config.enable_users }}"
    path: users
    method: GET
    schema:
      from_endpoint:
        path: schema/users
        method: GET
        key_path: [name]
        type_path: [type]
        types_map:
          varchar: string
```

### 13. Session Token, Concurrency and Rate Policies
`auth.type: session_token` logs in with the `login` request, reads the token at `session_token_path` and sends it as `inject` says (`bearer`, or a `header`, `param`, `body_json` or `body_data` name, with an optional `token` template). `concurrency` sets the request level; do not combine it with `api_budget.max_concurrency`. Rate `policies` take `matchers` that narrow the requests a policy counts. `rate_limit_statuses` lists the statuses that empty the window (default `[429]`); an empty list `[]` means no status does, and only the `Retry-After` of a response paces the next call. `max_requests` and each rate's `limit` are whole numbers, not templates.
```yaml
api_version: runnel/v1
kind: manifest
id: session-api
version: 0.1.0
base_url: https://api.example.com/v1/
auth:
  type: session_token
  login:
    base_url: https://api.example.com/v1/
    path: login
    method: POST
    body:
      user: "{{ config.user }}"
  session_token_path: [token]
  expiration_duration: PT1H
  inject:
    header: X-Session
concurrency:
  default: 2
  max: 8
api_budget:
  policies:
    - type: fixed_window
      max_requests: 100
      window: PT1M
      matchers:
        - method: GET
          path_pattern: "/records.*"
    - type: unlimited
  rate_limit_statuses: []
streams:
  - name: records
    path: records
    method: GET
```

---

### 14. File URL Built From the Record

`files.request.url` is a template over `record` and `config`. `params` and `headers` are
optional templates over the same names. A header is sent only to the origin of the URL, and
that origin must be in the pipeline's `allowed_origins`.

```yaml
api_version: runnel/v1
kind: manifest
id: artifact-api
version: 0.1.0
base_url: https://api.example.invalid/
streams:
  - name: artifacts
    path: artifacts
    records_path: [items]
    files:
      request:
        url: "https://media.example.invalid/files/{{ record.id }}"
        params:
          format: "{{ record.format }}"
        headers:
          X-Client: runnel
      filename: "{{ record.id }}.bin"
```

For a record `a1` with format `opus`, the download is
`https://media.example.invalid/files/a1?format=opus`. A parameter value is encoded into the
query, so a value cannot add a parameter or change the origin.

### 15. Authenticated File Download

`files.auth` is `inherit`, which uses the stream's own `auth`, or an auth of the file itself.
`inherit` takes the stream's own requester token, OAuth included: the download and the requests
share one token. A `401` on a download refreshes that token once for the page, and the file is
retried once on the new token; a second `401` is `auth_failed`. An auth of the file itself accepts
an API key in a header, basic and bearer. A token that needs a refresh in `files.auth`, such as
OAuth, a session or a signed JWT, is refused by name.

The credential goes only to an origin in `allowed_origins`, checked on the URL after the
template is rendered. It goes over plain `http` only to a loopback host. A redirect to another
origin is followed without it, and only to an origin the file rules allow. A redirect from
`https` to `http` is refused. A `401` answer ends the file as `auth_failed` with no retry, since a
static credential has no refresh. The credential never reaches a log, a diagnostic, a run record
or a `_runnel_file_*` column.

```yaml
api_version: runnel/v1
kind: manifest
id: artifact-api
version: 0.1.0
base_url: https://api.example.invalid/
streams:
  - name: artifacts
    path: artifacts
    records_path: [items]
    auth:
      type: bearer
      token: "{{ config.api_token }}"
    files:
      url_path: [file, url]
      filename: "{{ record.id }}.bin"
      auth: inherit
```

The pipeline names `api_token` as a secret, and lists the file's origin in `allowed_origins`.
With `url_path`, the origin is the one the record's URL names. Give `files.auth` its own auth
when the file lives on another API than the stream.

---

### 16. Dynamic Streams (experimental)

`dynamic_streams` makes one stream for each item of a list. A group has a `template` (a stream, written once) and `instances` (the list). The template reads the item as `{{ instance.<field> }}` in any text of the stream: its name, path, parameters, headers and the rest. The name of the template must read the item, so that each item has a stream of its own.

The list is one of:

- `values`: objects written in the manifest.
- `config_path`: the path of a list of objects in the Pipeline's config, such as `[boards]`.
- `request`: a request (`path`, `params`, `headers`, `records_path`, `decoder`, `auth`, `retry`, `pagination`, as a stream has) whose records are the items. Runnel sends it when the Pipeline loads, before streams are selected, and a stream that cannot be listed stops the load.

Discovery lists the generated streams beside the declared ones. Selection, cursors and state belong to each generated stream, as they do for a declared one. Nothing is generated beyond the engine's bounds: 256 streams in all, 256 texts of one template that read the item, 1 MiB of items and 16 MiB of definitions; a manifest declares at most 16 groups. `check.stream_count` is the number of generated streams `runnel check` reads (all of them when it is empty).

A selected stream whose item is no longer in the list is reported, never dropped without a word: the load stops with `RNL-STREAM-UNDECLARED` and `RNL-STREAM-DYNAMIC-INSTANCE-MISSING` at the place of the stream in the Pipeline's `streams`. A value of an item is data: a value that holds template syntax is refused (`RNL-MANIFEST-COMPONENT-UNSUPPORTED`) and never run. A key of the template cannot read the item; only the texts under a key can.

```yaml
api_version: runnel/v1
kind: manifest
id: boards
version: 0.1.0
base_url: https://api.example.test/v1/
dynamic_streams:
  - name: boards
    check:
      stream_count: 2
    instances:
      request:
        path: boards
        records_path: [boards]
    template:
      name: "cards_{{ instance.slug }}"
      path: "boards/{{ instance.id }}/cards"
      records_path: [cards]
      primary_key: [id]
      schema:
        type: object
        properties:
          id: {type: integer}
          title: {type: string}
streams:
  - name: boards
    path: boards
    records_path: [boards]
    schema: {type: object, properties: {id: {type: string}, slug: {type: string}}}
```

The manifest above is `runnel/cli/tests/fixtures/http-manifest-features/dynamic-streams.yaml`; `runnel/cli/tests/http_manifest_features.rs` runs it against a local server. A manifest with `dynamic_streams` may have no `streams`.

---

### 17. Several Credentials for One API (`token_pool`, experimental)

`auth.type: token_pool` names two to sixteen credentials for one API. Each credential is a `credentials` entry that is one `config` reference, and the Pipeline maps that config key to a secret reference: a pool holds the names of keys and never a value. `header` (default `Authorization`) and `prefix` (default `Bearer `) say where the credential goes and what text goes before it.

- Requests rotate across the credentials: each request takes the next credential that is neither resting nor removed.
- Each credential has its own rate budget: `api_budget` applies to each credential separately, for the run.
- A credential that gets a rate-limit response (429, or a status a `RATE_LIMITED` rule names) rests until its reset: the `Retry-After` seconds, or the reset of the `api_budget`'s `reset_header`, or `default_rest_seconds` (1 to 86400, default 60). The request goes again with another credential. When every credential rests, the run waits for the first reset, within its deadline.
- A credential that gets an authentication failure (401) is out for the run. The request goes again with another credential, and the run log says `runnel_credential_removed` with the config key of the credential. When none is left the run fails with `RNL-EXECUTION-TOKEN-POOL-EXHAUSTED`. A rest says `runnel_credential_rested` in the same way.
- No credential value reaches a log, an error, an event, a report or the output of `inspect`.

A pool cannot run an asynchronous job or download a file, and the same key twice is refused (`RNL-AUTH-TOKEN-POOL-UNSUPPORTED`). The reset and the removal live for one run: the next run starts with every credential.

```yaml
api_version: runnel/v1
kind: manifest
id: pooled-api
version: 0.1.0
base_url: https://api.example.test/v1/
config_schema:
  type: object
  additionalProperties: false
  properties:
    token_a: {type: string, secret: true}
    token_b: {type: string, secret: true}
    token_c: {type: string, secret: true}
auth:
  type: token_pool
  credentials:
    - "{{ config['token_a'] }}"
    - "{{ config['token_b'] }}"
    - "{{ config['token_c'] }}"
  default_rest_seconds: 30
api_budget:
  max_requests: 3
  window_seconds: 1
streams:
  - name: items
    path: items
    records_path: [data]
    pagination: {type: cursor, cursor_path: [next], param: cursor}
    schema: {type: object, properties: {id: {type: integer}}}
```

The Pipeline maps each key: `secrets: {token_a: env:POOL_A, token_b: env:POOL_B, token_c: env:POOL_C}`. The manifest is `token-pool.yaml` in the fixtures directory named above.

---

### 18. Config Normalization (experimental)

`config_normalization` is a list of rules over the user's config. They run once, when the Pipeline loads, before the config is checked against `config_schema`; the check and every later use read the normalized config. A manifest with `config_normalization` must have a `config_schema`. Three rules exist, and each may have a `when` (a template over the config alone):

- `add_fields`: a map of dotted paths to values. A value is text (a template over the config), a number, a boolean or `{value, value_type}` with `value_type` one of `string`, `integer`, `number`, `boolean`. This is how a default is derived from another key.
- `remap`: `field` and `values`, a map from the old value to the new one, or a template that yields such a map. A value the map does not name stays as it is.
- `remove_fields`: dotted paths to take out.

A key renamed for compatibility is an `add_fields` that reads the old key when the new one is missing, and a `remove_fields` of the old one; a default is an `add_fields` that runs when the key is missing. A rule never reads a secret, and a secret reference is not part of the normalized config. `runnel inspect --file <pipeline>` prints the normalized config (every value its schema marks secret as `[redacted]`) and the names of the Pipeline's secret references.

```yaml
config_normalization:
  - add_fields:
      organization: "{{ config.get('org') }}"
    when: "{{ config.get('organization') is none and config.get('org') is not none }}"
  - remove_fields: [org]
  - remap:
      field: region
      values: {europe: eu, america: us}
  - add_fields:
      page_size: {value: "{{ 50 }}", value_type: integer}
    when: "{{ config.get('page_size') is none }}"
```

The complete manifest is `config-normalization.yaml` in the fixtures directory named above; its test shows an old Pipeline (`org`, `region_name`) loading, and `inspect` printing `{"organization": "acme", "region": "eu", "page_size": 50}`.

---

### 19. Streaming Sources (Experimental)

A stream with a `streaming` block reads from a connection the server keeps open instead of request, response, paginate: server-sent events (`event_stream`), long-lived newline-delimited JSON (`ndjson`), or WebSocket messages (`websocket`). Runnel commits records in micro-batches (`batch.max_records`, `batch.window_seconds`, `batch.max_bytes`) and advances the resumption position (`position.event_id` or `position.field`, sent back via `position.send_as` and `position.name`) only after durable publication. Delivery is at-least-once across reconnects. Streaming streams support `sync_mode: incremental` only and cannot combine with `pagination`, `partitions`, `incremental`, `job`, `files`, `decoder`, or `records_path`. See [Streaming HTTP Sources](../streaming-sources.md) and [`docs/examples/streaming-source/manifest.yaml`](../examples/streaming-source/manifest.yaml).

```yaml
api_version: runnel/v1
kind: manifest
id: event-feed
version: 0.1.0
base_url: https://events.example.com/v1/
auth:
  type: none
streams:
  - name: readings
    path: readings/stream
    method: GET
    streaming:
      form: event_stream
      records_path: [readings]
      position:
        event_id: true
        send_as: header
        name: Last-Event-ID
      batch:
        max_records: 500
        window_seconds: 5
      max_event_bytes: 262144
      idle_timeout_seconds: 60
      max_duration_seconds: 3600
      reconnect:
        initial_delay_ms: 1000
        max_delay_seconds: 60
        max_attempts: 5
    schema:
      type: object
      properties:
        sensor: { type: string }
        value: { type: number }
      required: [sensor, value]
```

## Parent streams and further keys

A parent stream is normally a stream of the manifest. When a stream names a parent that no
pipeline selects, declare it under the top-level `parent_streams`, a list that takes the keys of
a stream. The loader writes each parent into the streams that read it.

The native schema also accepts `decoder: default` to use the implicit JSON decoder,
`pagination.expression` for a cursor expression, and `incremental.read_formats` for
additional cursor read formats. An incremental bound can be a string using the cursor format,
a `{datetime, format}` mapping with its own optional format, or a `{template}` mapping for a
bare date expression.

### Integer cursors and one cursor for all partitions

An `incrementing_count` cursor sends the committed value as `start_param`. `start_offset` says
what the API does with it. `0` (the default) sends the value as committed, for a filter that
includes it (`id >= N`); the rows at that value that an earlier run published come back and are
skipped, by the digest of the record, so an `append` stream does not write them again. `1` sends
the committed value plus one, for a filter that excludes the value sent (`id > N`). The configured
`start` is sent as written either way. Changing `start_offset` changes what the stored value means:
the run goes on from the stored value, because a number still reads, and says so with a warning
(`RNL-STATE-IDENTITY-MISMATCH`); nothing already written is removed. See
[cursor identity](schema-drift.md#cursor-identity), which also says what happens when a stored
value no longer reads.

```yaml
incremental:
  type: incrementing_count
  cursor_field: id
  start: 0
  start_param: since_id
  start_offset: 1
```

`partitions.resolve.scope` sets how many cursor values a child stream keeps. `partition` (the
default) keeps one for each partition. `stream` keeps one for all of them: each partition starts
from that value and it moves to the newest record of any partition. The state stays one value
however many parent records there are, where one value for each partition is bounded by the size of
the cursor state (older partitions are dropped and read again). `scope: stream` needs a datetime
`incremental`. Changing `scope` changes what the stored cursor means, which is refused as a change of
`start_offset` is.

```yaml
partitions:
  resolve:
    parent_stream: queues
    parent_key: id
    param: queue_id
    scope: stream
```

### The cursor ceiling (`incremental.beyond`)

A datetime cursor does not move past its ceiling, the earlier of `incremental.end` (the run's clock
when it is not set) and the run's clock, so a record dated far in the future cannot make later runs
skip real data. `beyond` says what a record dated after the ceiling does:

| Value | What happens |
| --- | --- |
| `clamp` (default) | The record is delivered and the cursor stops at the ceiling. |
| `drop` | The record is discarded and counted. |
| `fail` | The run fails with `RNL-EXECUTION-CURSOR-BEYOND-CEILING`. |
| `allow` | The cursor follows the record, as before the ceiling existed. |

```yaml
incremental:
  cursor_field: end_time
  format: "%Y-%m-%dT%H:%M:%SZ"
  start: "{{ config.since }}"
  end: "{{ now_utc() - duration('PT10M') }}"
  beyond: drop
```

`beyond` applies to a `datetime` cursor only. The counts reach the event `runnel_cursor_beyond_ceiling`
and the counter `runnel.cursor.beyond_ceiling.records` (see
[Cursor ceiling](../operations/observability.md#cursor-ceiling)).

### Grouped and concurrent partitions

`partitions.group_size` sends that many parent values together as one partition, so an API that
takes `ids=a,b,c` is asked once for each group of a hundred parents instead of once for each
parent. It works on `partitions.values` and on `partitions.resolve`; the last group may be shorter,
and `deduplicate` drops repeated values inside each group. With `resolve`, the values of a group
reach the API as the engine sends any grouped partition (a repeated query parameter, or one header
value for each), and `extra_fields` read as the list of their values over the group. A grouped
`resolve` is read in full on every run, so it is refused with `incremental`, with
`resolve.incremental_dependency` and with `inject_into: path`, with `RNL-MANIFEST-INVALID` and the
path of the key.

```yaml
partitions:
  resolve: { parent_stream: items, parent_key: id, param: ids, inject_into: request_parameter }
  group_size: 100
  deduplicate: true
```

`partitions.concurrency` (1 to 32, default 1) reads that many partitions at once. The records still
reach the destination in partition order, and the stream's cursor ends up as it does when the
partitions are read in turn, so a run's output and state do not depend on the number; a failed
partition ends the run after the partitions before it. `api_budget`, `limits` and the memory budget
count all the workers together, so concurrency shortens the run without raising the request rate
past the budget. A stream reads its partitions one after the other, whatever `concurrency` says,
when it is read as another stream's parent, or retries its partitions (`partition_retry`), or has
an `is_data_feed` or `is_client_side_incremental` cursor, or a `sync_token` cursor, or runs a
`job`, uses `streaming`, a session login, a dynamic schema or `query_properties` fetched from an
endpoint, or a destination date partition. A run that rotates a secret, a sample, a check, and a
stream that runs as one of several independent streams read in parallel (`concurrency` above 1
with several of them selected) read their partitions in turn too. Only the partitions are read at
once; the pages of one partition stay in order.

An incremental `step` and landed `files` do not make a stream read its partitions in turn. A
worker reads the step windows of its partition one after the other, as a serial read does, and a
child of an incremental parent still reads one parent window after the other: inside a window,
up to `concurrency` partitions are read at once, and the window's checkpoint is published only
when all of them are done. A stream that lands `files` has each worker land the files of its own
pages before the run takes them, with the file stage's own pool: up to `files.concurrency`
downloads of a page at once, each on its own forked connection, so a run downloads up to
`concurrency` x `files.concurrency` files at once. The files go under the same paths as a serial
read (a file already stored under its path is reused, see `files.reuse_existing`, so a window read
again after a failed run repeats no file). A stream read in turn (`concurrency` 1, or any stream
the list above keeps serial) lands the files of a page with the same pool, as before. A run whose
cancellation port cannot be forked for threads keeps the files of a page on the worker's thread, and
the reservation below is then larger than it needs. The files hold their memory together: `concurrency` x `files.concurrency` x
(`files.upload_chunk_bytes` plus 1 MiB of read buffers) is reserved before the first request, and a
memory limit that cannot hold it is refused with `RNL-FILES-POOL-MEMORY`; lower `concurrency` or
`files.concurrency`, or raise the limit. The run's `api_budget`, rate policies, `limits` and
response capacity count all the workers together. File downloads go to the file host, not to the
API: as in a serial read they are bounded by `files.max_files_per_run` and `files.max_run_bytes`,
which every worker shares, and not charged to the `api_budget`.

A child of an incremental parent that must stop before the parent window closes (the run used
its `limits.soft_stop` share of the deadline, or its requests, pages or records or its deadline
are spent) stops between two partitions and commits the partitions it read in full: the child's
state keeps the parent's cursor where it was and records how far the window got, in one small
reserved entry that older state does not have and that a state without it reads as no progress.
The next run reads the same window and skips the partitions already committed, so none is read
twice; if the window is not the same (a parent row came or went), it is read in full again and
nothing is skipped. The run succeeds with `windows_remaining: true` and says so with the event
`runnel_child_window_partial` (see [observability](../operations/observability.md#partial-parent-windows)).

Limits of the partial commit in 0.1.8:

- A run stops between two partitions (or two batches of a pool), never inside one. A limit crossed
  inside one partition ends the run as before, and that partition is read again from its own
  cursor.
- A stream that retries its partitions (`partition_retry`) stops between windows, never inside
  one: it never commits a window in part.
- The progress is kept only while the parent window is the same one: a parent row that came or went
  before the committed partitions reads the window in full again.

```yaml
partitions:
  resolve: { parent_stream: items, parent_key: id, param: item_id, inject_into: path }
  concurrency: 4
```

A run stops when the partitions it has to read pass `limits.max_partitions` (at most 10000, 1000
without a `limits` block), or its requests, pages or records pass theirs. It ends with
`runnel_run_budget_refused` naming the limit, including when the partitions are counted before
the first is read, and nothing of that run is committed: a full refresh over more parents than the
ceiling does not finish by being repeated, so read it incrementally, narrow the parent list, or
raise the limit.

### Where a secret may be read

A config key marked `secret: true` can be read in four kinds of place, and each is checked
differently:

- `auth`: every credential field of every authentication type, and `auth.token_pool.credentials`.
  This is the place for a credential.
- The `url` or the `path`: only as one plain `{{ config.key }}` read after a literal
  `https://host/`, and the value must be one safe URL component (no delimiter, escape or space).
  A `conditional_get` stream refuses it.
- A `sync_token` or a backoff expression: refused when the manifest loads.
- `headers`, `params` and `body` of a stream: **not checked for secrets by the loader.** A secret
  read there is sent as written. Nothing prints its value (a run never does, and `--record`
  removes it in four spellings), and the download request of an asynchronous job that reads one counts as
  credentialed, so a download target outside its own origin and the pipeline's `allowed_origins`
  is refused. Runnel does not
  refuse the read, because an API that wants two credentials in two headers has no other place
  for the second one.

When one header is enough, prefer `auth`: `api_key` takes a composite token such as
`Token token={{ config.key }}` in one header.

### The `protobuf` decoder

A stream whose response body is one protobuf message sets `decoder` to `protobuf`:

```yaml
streams:
  - name: snapshots
    path: feed
    decoder:
      type: protobuf
      descriptor: feed.pb
      message: feed.v1.Feed
      carry:
        - {from: [header, taken_at], into: [entity], as: snapshot_time}
    records_path: [entity]
```

- `descriptor` is the path, beside the manifest, of a serialized `FileDescriptorSet`, as
  `protoc --include_imports --descriptor_set_out=feed.pb feed.proto` writes it. The file stays inside
  the manifest's folder (`RNL-PROTOBUF-DESCRIPTOR-OUTSIDE-BUNDLE`), is read when the Pipeline
  loads (`RNL-PROTOBUF-DESCRIPTOR-READ`) and is at most 4 MiB (`RNL-PROTOBUF-DESCRIPTOR-TOO-LARGE`).
- `message` is the full name of the message the body holds, `package.Name`. A name the descriptor
  does not define is refused when the Pipeline loads (`RNL-EXECUTION-PROTOBUF-MESSAGE`), and a
  file that is not a descriptor set with `RNL-EXECUTION-PROTOBUF-DESCRIPTOR`.
- The message becomes one JSON document with the proto field names, 64-bit integers as numbers,
  enums by name and bytes as base64; `records_path` then selects the records from it, as for any
  JSON body. It is the same conversion the [gRPC streaming source](streaming-grpc.md) applies, so a
  record has the same shape in both. No code is generated for the API.
- `carry` (optional, up to 8 entries) copies a value of the message into every element of one of its
  repeated fields: `from` and `into` are field names from the root of the message, and `as` is the
  field each element gets. It is for a value a record needs and its own part of the message does
  not hold, such as the time a snapshot was taken. A path that is not in the message copies
  nothing; an element that already has a field of that name stops the read with
  `RNL-EXECUTION-COLLISION`.
- The body is read whole, like an XML body, and may not be larger than the response limit
  (`RNL-EXECUTION-PROTOBUF-BODY-TOO-LARGE`); bytes that are not the message fail with
  `RNL-EXECUTION-PROTOBUF-BODY`. The decoded JSON is charged to the run's memory budget.
- A `transformations.filter` condition may read `stream_state`, the committed cursor of the stream,
  next to `record`. With an `incrementing_count` cursor on a carried value, a filter such as
  `{{ record.snapshot_time > stream_state.get('snapshot_time', 0) }}` keeps a feed that the
  publisher replaces from writing the same snapshot twice.
- The decoder is in the `protobuf` Cargo feature, which the `grpc` feature includes. A build
  without it loads and validates the manifest, and a read fails with `RNL-EXECUTION-UNSUPPORTED`.
  See [build features](../operations/build-features.md). The shipped
  [`gtfs-realtime` source](sources/gtfs-realtime.md) is one use.

### The `xml` decoder, namespaces and SOAP responses

`decoder: xml` reads a response body as one XML document and turns it into the JSON that
`records_path` selects from. An element becomes an object key; an attribute becomes `@name`; the
text of an element that also has attributes or children becomes `#text`; an element with only text
is that text, as a string, and an empty element is `null`; an element that repeats under one parent
becomes an array (one occurrence is not an array). Every value is a string: the stream's `schema`
gives the column types.

`namespaces` says what to do with a namespace prefix or declaration. Write the object form to set
it; the string `decoder: xml` is `{type: xml, namespaces: refuse}`.

| `namespaces` | A prefixed name (`s:Body`) or an `xmlns` attribute | The record `<t:Item t:id="1" xmlns:t="urn:x"/>` |
|---|---|---|
| `refuse` (the default) | Refuses the body: `RNL-EXECUTION-RESPONSE` for a prefixed name or an `xmlns:prefix` attribute, `RNL-EXECUTION-UNSUPPORTED` for a default `xmlns` attribute. | not read |
| `strip` | Drops the prefix from every element and attribute name, and does not read `xmlns` and `xmlns:prefix` attributes. It does not check that a prefix is declared. | `Item` with `{"@id": "1"}` |
| `keep` | Keeps every name as written, and reads the declarations as the attributes `@xmlns` and `@xmlns:prefix`. | `t:Item` with `{"@xmlns:t": "urn:x", "@t:id": "1"}` |

A manifest without `namespaces` behaves as it did before the field existed.

**A collision after `strip` is refused, never merged.** When dropping prefixes makes two names
equal, the body fails with `RNL-EXECUTION-XML-NAME-COLLISION` (the hint names `namespaces: keep`).
Two cases: two attributes of one element (`a:id` and `b:id`, or `a:id` and `id`), and two child
elements of one parent that are written differently (`a:item` beside `b:item`, or beside `item`).
Names are compared as written, so two prefixes bound to the same namespace still collide. The same
element written the same way again and again (`a:item`, `a:item`) is a repeated element, an array,
not a collision. Under `keep` the names differ and nothing collides.

Whatever the mode, a document type declaration (`<!DOCTYPE ...>`) is refused with
`RNL-EXECUTION-UNSUPPORTED`, and so is an entity other than `&amp;`, `&lt;`, `&gt;`, `&quot;`,
`&apos;` and numeric character references. The body is read whole (it is not streamed), nested at
most 256 elements deep, and charged to the run's memory budget.

**Recipe: read a SOAP response.** A SOAP call is a `POST` with an XML envelope as the body. A string
`body` is sent as written, so the manifest names the `Content-Type` and the action header itself.
The response envelope wraps the records in a body element; `namespaces: strip` removes the
prefixes, and `records_path` walks into the body:

```yaml
api_version: runnel/v1
kind: manifest
id: envelope-example
version: 0.1.0
base_url: https://api.example.com/service/
auth:
  type: none
streams:
  - name: items
    path: items
    method: POST
    headers:
      Content-Type: text/xml; charset=utf-8
      SOAPAction: '"urn:example:ListItems"'
    body: |
      <?xml version="1.0" encoding="utf-8"?>
      <s:Envelope xmlns:s="http://schemas.xmlsoap.org/soap/envelope/">
        <s:Body>
          <ListItems xmlns="urn:example:items"/>
        </s:Body>
      </s:Envelope>
    decoder:
      type: xml
      namespaces: strip
    records_path: [Envelope, Body, ListItemsResponse, Item]
    transformations:
      keys:
        replace: {old: "@", new: ""}
    primary_key: [id]
    schema:
      type: object
      properties:
        id: { type: string }
        Name: { type: string }
```

For this response, `records_path` selects the two `Item` elements, `{"@id": "1", "Name": "first"}`
and `{"@id": "2", "Name": "second"}`, and `keys.replace` turns `@id` into `id`:

```xml
<s:Envelope xmlns:s="http://schemas.xmlsoap.org/soap/envelope/">
  <s:Body>
    <ListItemsResponse xmlns="urn:example:items">
      <Item id="1"><Name>first</Name></Item>
      <Item id="2"><Name>second</Name></Item>
    </ListItemsResponse>
  </s:Body>
</s:Envelope>
```

- One `Item` is one record, and none is an empty page. A step of `records_path` into a repeated
  element must be an index (`[..., Item, 0]`), because a repeated element is an array.
- An element that has an attribute `id` and a child `id` meet after `keys.replace` removes the `@`;
  that transformation refuses the record (`RNL-EXECUTION-CONFIGURATION`). Replace `@` with a text
  such as `attr_` instead, so the attribute becomes `attr_id`.
- A SOAP fault answered with an HTTP error status is an HTTP error like any other (retry rules
  apply). A fault in a `200` answer is not looked for: `records_path` finds nothing and the page is
  empty.
- The request is the manifest's own text: Runnel does not read a WSDL or build envelopes.
- `job.response_decoder: xml` and `job.download.decoder: xml` take the string form only, so they
  read `refuse`; `xml` inside `gzip` is not offered, and `zip` refuses an XML body.

### JSON-RPC 2.0

A stream whose `body` is a JSON object with `jsonrpc: "2.0"` is a JSON-RPC 2.0 call. There is no
other switch. Runnel reads the body this way:

```yaml
api_version: runnel/v1
kind: manifest
id: rpc-example
version: 0.1.0
base_url: https://api.example.com/
auth:
  type: none
streams:
  - name: items
    path: rpc
    method: POST
    body:
      jsonrpc: "2.0"
      method: listItems
      params:
        limit: 100
      id: 1
    records_path: [result, items]
    primary_key: [id]
    schema:
      type: object
      properties:
        id: { type: string }
```

- The body needs `method` (a string) and `id` (a string or a number). One without them, a body that
  is not a JSON object, or a decoder other than the default JSON one is refused when the Pipeline
  loads. The id is fixed in the manifest; a retry sends the same body and the same id.
- The answer must be a JSON object with `jsonrpc: "2.0"`, the same `id`, a `result`, and no `error`
  (or `error: null`). Anything else stops the run with `RNL-EXECUTION-RESPONSE` and no record is
  written; the `error` object of the answer is not copied into the diagnostic. `records_path` then
  selects the records from the whole answer, so it starts with `result`.
- Not supported: batch calls (an array of calls), notifications (a call without an `id`),
  JSON-RPC over a WebSocket or another transport, `query_properties` chunking, and a Pipeline's
  `resume_full_refresh` for the stream.
- Tested: the envelope and `result` selection, an error answer, an `id` that does not match, and a
  retry that keeps the id (`runnel/core/tests/unit/execution/tests.rs`), and that `runnel validate`
  accepts the manifest (`runnel/cli/tests/validate.rs`). Pagination of a JSON-RPC stream has no test.

### Protocol limits

- **HTTP/1.1.** Requests to a source go over HTTP/1.1. The HTTP client is built without its HTTP/2
  feature, so a server that offers HTTP/2 is still spoken to in HTTP/1.1. HTTP/2 is used only by the
  [gRPC streaming source](streaming-grpc.md). A server that accepts only HTTP/2 is not supported.
- **Methods.** `GET` and `POST`. There is no `PUT`, `PATCH`, `DELETE` or `HEAD` request.
- **XML.** The rules above: one document read whole, no document type declaration, no entity beyond
  the five predefined ones, nesting at most 256 deep, and no XML Schema or WSDL import. XML-RPC
  answers decode (they have no namespaces), but the `value/struct/member` shape is not flattened
  into fields.

### Conditional requests

A stream that pulls a snapshot the publisher replaces can ask the server for the response only when
it changed. Set `conditional_get: true` on a stream that is one `GET` with an `incrementing_count`
cursor (no `pagination`, `partitions`, `body`, `job`, `files` or `streaming`, no secret in the
`url` or the `path`, and no credential sent in the query; send a key in a header, and keep a secret
out of `params`: the loader does not check `params` for one; see [Where a secret may be read](#where-a-secret-may-be-read)). The first request of a run sends the
`ETag` of the response the last run committed as `If-None-Match` and its `Last-Modified` as
`If-Modified-Since`, whichever the response carried. A `304 Not Modified` ends the read with no
record and changes nothing: the checkpoint stays as it was, and `runnel run --json` lists the
stream under `not_modified`. A `200` brings its own validators, which are stored with the stream's
cursor in the same commit, together with a digest of the URL they answered, so a changed
configuration value never sends them to another URL. A server that sends no validator, or answers
`200` whatever it is sent, costs the download and nothing else. The flag is `true` or absent.
Status: written without a compiler and not run; whether a publisher sends validators and answers
`304` is unverified. The [design note](../architecture/conditional-get-note.md) has the details.

### Counting pages: items, `expand` and `stop_condition`

`offset` and `page_number` pagination counts the items the response holds, before an `expand` fans
each one out into its children. A page of `page_size` items is a full page and asks for the next one,
and an `offset` advances by the items read, whatever number of records `expand` made of them (a parent
with no children counts as an item and yields no record). A page shorter than `page_size`, or empty,
is the last.

`stop_condition` takes the page expression of a cursor (`response`, `headers`, `last_record`,
`last_page_size`, `page_size`) and ends the pagination after the page it holds for, so an API that
reports its total, or that repeats its last page past the end, stops without a short page. It does not
replace the empty and short page rules.

```yaml
pagination:
  type: page_number
  page_param: page
  start_page: 1
  page_size: 100
  limit_param: per_page
  stop_condition: "{{ response.page >= response.page_count }}"
```

### Pagination defaults and limits

- `start_page` of a `page_number` pagination is `0` when it is left out. An API whose first page is
  `1` needs `start_page: 1`; without it the first request asks for page `0`, and no warning says so.
  An `offset` pagination always starts at `0`.
- A cursor token read from a response is a string or a number. An object or an array is refused as
  a bad response; build the token with an `expression` that writes the composite value as text.
  A token longer than 16 KiB stops the run with `RNL-RUN-BUDGET`, and a token seen twice in one
  read stops it with `RNL-EXECUTION-PAGE-TOKEN-REPEATED`.
- A response header that appears more than once reaches `headers` joined with `, `, in the order it
  arrived. A header whose own values hold a comma (a date, a quoted string) cannot be told from
  two values; `Link` is parsed as a list and keeps each `rel`.
- `runnel manifest detect-pagination` suggests a pagination from a sample of the API's responses.
  It is a heuristic: read what it proposes and run a `dry-run` before relying on it.

### Rotating refresh tokens

Some providers answer each refresh with a new refresh token and refuse the old one afterwards (RFC 9700 recommends it). `rotate` on an `oauth2_refresh_token` auth says so: the token response carries the new refresh token, and Runnel stores it in place of the one the grant read. `rotate: true` reads the response field `refresh_token`; `rotate: {response_field: <name>}` names another field; `rotate: false` is the same as no `rotate`. The `refresh_token` must be one `config` reference to a secret, and that key is the one rotated.

Rotation needs a secret backend Runnel can write and a coordination guard; today that is Google Secret Manager with a coordination bucket (see the [rotation guide](../operations/oauth-rotation.md)). The run makes one exchange (it never repeats a refresh whose outcome is unknown), records the new refresh token before it uses the access token, and a run on a backend that cannot write secrets stops before any effect with `RNL-SECRET-WRITER-UNAVAILABLE`. A malformed rotation, or one whose key is not the grant's `refresh_token`, is refused with `RNL-AUTH-OAUTH-REFRESH-TOKEN-UPDATER`. The guide describes the claim, the new version and the manual recovery.

```yaml
api_version: runnel/v1
kind: manifest
id: rotating-refresh-api
version: 0.1.0
base_url: https://api.example.test/v1/
config_schema:
  type: object
  additionalProperties: false
  properties:
    client_id: {type: string}
    client_secret: {type: string, secret: true}
    refresh_token: {type: string, secret: true}
auth:
  type: oauth2_refresh_token
  token_url: https://auth.example.test/oauth/token
  client_id: "{{ config.client_id }}"
  client_secret: "{{ config.client_secret }}"
  refresh_token: "{{ config.refresh_token }}"
  rotate: true
streams:
  - name: items
    path: items
    records_path: [data]
    schema: {type: object, properties: {id: {type: integer}}}
```

### Signed requests

Two auth types sign each request instead of sending a stored credential. The signature is computed for every attempt, just before the send, from the request as it goes out (its final URL and body), so a retry or a next page is signed again with the clock of that attempt. Neither type can run an asynchronous `job`, and the secret is read from the Pipeline's secret reference at each send: it never reaches a log, an error or the output of `inspect`.

`auth.type: sigv4` signs with AWS Signature Version 4, header form, for APIs behind AWS IAM (API gateways, search domains, internal services). It takes `access_key_id` (a config read; the key ID is not secret), `secret_access_key` (one `config` reference to a secret), `region` (text, or a config read of a plain value), `service` (such as `execute-api`; the object-storage service `s3` is refused), and optionally `session_token` (one `config` reference to a secret, for temporary credentials) and `content_type` (sent and signed when the request sets none). The signer sets `Authorization`, `x-amz-date` and, with a session token, `x-amz-security-token`. It signs the host, the content type and every `x-amz-` header the request carries.

`auth.type: hmac` signs a text you declare with HMAC and sends the result in a header. It takes `secret` (one `config` reference to a secret; its UTF-8 bytes are the key), `signature_header`, `string_to_sign`, and optionally `algorithm` (`sha256` by default, `sha384`, `sha512`), `encoding` (`hex` by default, `base64`) and `timestamp_header` (a header that carries the signing time in Unix seconds, of another name than `signature_header`). `string_to_sign` is literal text and placeholders written `{{ name }}`, and at least one placeholder:

| Placeholder | Value |
|---|---|
| `request.method` | `GET` or `POST` |
| `request.path` | The path of the final URL, as sent |
| `request.query` | The query of the final URL, as sent, without the `?` (empty when there is none) |
| `request.path_and_query` | The path, and `?` and the query when there is one |
| `request.host` | The host in lower case, with the port when it is not the scheme's default |
| `request.body_sha256` | Lower-case hex SHA-256 of the body (of nothing when there is no body) |
| `timestamp` | The signing time, Unix seconds |

Any other placeholder, or an unclosed `{{`, is refused with `RNL-AUTH-HMAC-UNSUPPORTED`, as is any other field, algorithm or encoding. A header the request already carries under the name of `signature_header` or `timestamp_header` is replaced. Pagination that writes into the request body is signed after the page is built, so `request.body_sha256` is the digest of the body that is sent.

```yaml
api_version: runnel/v1
kind: manifest
id: signed-api
version: 0.1.0
base_url: https://api.example.test/v1/
config_schema:
  type: object
  additionalProperties: false
  properties:
    signing_secret: {type: string, secret: true}
auth:
  type: hmac
  secret: "{{ config.signing_secret }}"
  algorithm: sha256
  encoding: hex
  signature_header: X-Signature
  timestamp_header: X-Timestamp
  string_to_sign: "{{ request.method }}\n{{ request.path_and_query }}\n{{ timestamp }}\n{{ request.body_sha256 }}"
streams:
  - name: items
    path: items
    records_path: [data]
    schema: {type: object, properties: {id: {type: integer}}}
```

```yaml
api_version: runnel/v1
kind: manifest
id: iam-signed-api
version: 0.1.0
base_url: https://abc123.execute-api.eu-west-1.amazonaws.com/prod/
config_schema:
  type: object
  additionalProperties: false
  properties:
    access_key_id: {type: string}
    secret_access_key: {type: string, secret: true}
    session_token: {type: string, secret: true}
auth:
  type: sigv4
  access_key_id: "{{ config.access_key_id }}"
  secret_access_key: "{{ config.secret_access_key }}"
  session_token: "{{ config.session_token }}"
  region: eu-west-1
  service: execute-api
streams:
  - name: items
    path: items
    records_path: [data]
    schema: {type: object, properties: {id: {type: integer}}}
```

### Pagination in the request body

`offset_param`, `page_param`, `limit_param` and the cursor's `param` name the request option that
carries the position or the page size. Each is one name, or a list of names: a path of keys into
the JSON body (`[paging, pageNumber]` sets `pageNumber` inside the object `paging`). A path
needs the option to be injected into the JSON body: `inject_into: body_json` for `offset_param`,
`page_param` and `param`, `limit_inject_into: body_json` for `limit_param`; and it needs a body
that is a JSON object, or none (a form, a GraphQL document or a text body has no keys to nest
into). A path holds one to eight non-empty names. Anything else is refused with
`RNL-MANIFEST-INVALID` and the path of the field.

The engine sets each key of the path inside the body: an object the stream's `body` already holds
keeps its other keys (`sortOrder` below is sent with every page). A page number, offset or page
size at a key that the body already sets is a collision; a cursor `param` path assigns the token
over what the body holds at that key.

`limit_inject_into` says where the page size goes: `request_parameter` (the default), `header` or
`body_json`. It is independent of `inject_into`, so the page number can be sent in the body while the
page size is a parameter, or the other way round. It needs `limit_param` and `page_size`.

```yaml
api_version: runnel/v1
kind: manifest
id: body-paging-example
version: 0.1.0
base_url: https://api.example.com/v2/
auth:
  type: none
streams:
  - name: items
    path: items/query
    method: POST
    primary_key: [id]
    records_path: [entities]
    body:
      paging:
        sortOrder: asc
      filter:
        status: open
    pagination:
      type: page_number
      page_param: [paging, pageNumber]
      start_page: 1
      page_size: 100
      limit_param: [paging, pageSize]
      inject_into: body_json
      limit_inject_into: body_json
    schema:
      type: object
      properties:
        id: { type: string }
      required: [id]
```

### Quality checks on a stream

A stream can declare `quality` checks as the default of every pipeline that selects it (a check the
pipeline declares replaces the default of the same name). `valid_records` judges the stream's records
against its declared `schema`: a record is invalid when it does not match the schema, or when the
mapper wrote one of its values as null because its JSON type is not the column's. The short form
`valid_records: {}` allows no invalid record (`max_invalid_ratio` 0, `on_fail: fail`); the extended
form sets a ratio from 0 to 1 and what a failure does. Without the key the run still succeeds, and the
counts of the run's `schema_validation`, the `runnel_schema_validation` event and the metrics show the
invalid records. See [Data-quality checks](quality-checks.md#valid-records).

```yaml
api_version: runnel/v1
kind: manifest
id: quality-example
version: 0.1.0
base_url: https://api.example.com/v2/
auth:
  type: none
streams:
  - name: orders
    path: orders
    primary_key: [id]
    quality:
      valid_records: {}
    schema:
      type: object
      properties:
        id: { type: string }
        amount: { type: number }
  - name: events
    path: events
    primary_key: [id]
    quality:
      valid_records:
        max_invalid_ratio: 0.01
        on_fail: warn
    schema:
      type: object
      properties:
        id: { type: string }
        count: { type: integer }
```
