# Native manifest coverage

This page lists what Runnel's native manifest (`api_version: runnel/v1`, `kind: manifest`) can express today, capability by capability. The [native schema](../../schemas/runnel-manifest.schema.json) defines the accepted fields.

## How the engine reads a manifest

Runnel's HTTP engine executes a component model. Before a run, Runnel translates each native manifest into that model. The engine implements a stated subset of each component. A capability on this page runs within that subset. The engine reads native manifests only.

A stream is one named collection of records that a manifest reads from the API. Top-level `base_url`, `auth`, `headers` and `retry` apply to every stream that does not set its own; a stream header replaces a top-level header of the same name.

## Expressed natively

Each capability below has a native key, and the key is part of Runnel's contract.

| Capability | Native key | Example |
|---|---|---|
| Streams, namespaces and primary keys (one field, several fields, or a nested field) | `streams[]`: `name`, `namespace`, `primary_key` | [Golden examples](runnel-manifest.md#golden-examples) |
| Configuration parameters as JSON Schema, with secrets marked `secret: true` | `config_schema` | [Example 1](runnel-manifest.md#1-pokeapi-full-refresh-offset-pagination) |
| The streams `runnel check` reads | `check.stream_names` | none |
| Authentication: none, bearer token, API key (in a header, a query parameter or a JSON body field), HTTP basic | `auth.type`: `none`, `bearer`, `api_key`, `basic` | [Example 1](runnel-manifest.md#1-pokeapi-full-refresh-offset-pagination) |
| OAuth 2.0 client credentials, refresh token and password grants, with the token response field names, the client sent in the form or as HTTP Basic, and extra token request headers | `auth.type`: `oauth2_client_credentials`, `oauth2_refresh_token`, `oauth2_password`; `client_auth` (`body` or `basic`), `token_headers` | [Example 3](runnel-manifest.md#3-oauth2--parent-child-resolve) |
| Signed JWT authentication | `auth.type: jwt` with `secret_key`, `algorithm`, `header_prefix`, `token_duration`, `base64_encode_secret_key`, `jwt_headers`, `jwt_payload` | [Example 10](runnel-manifest.md#10-jwt-and-selective-authenticators) |
| Refresh-token rotation: a refresh-token grant whose token response carries a new refresh token that replaces the one in use | `auth.rotate` on `oauth2_refresh_token`: `true`, or `{response_field}` | [Rotating refresh tokens](runnel-manifest.md#rotating-refresh-tokens) |
| Request signing: AWS Signature Version 4 (header form, any service but object storage), and a generic HMAC over a declared text (method, path, query, host, body digest, time) | `auth.type: sigv4` with `access_key_id`, `secret_access_key`, `session_token`, `region`, `service`, `content_type`; `auth.type: hmac` with `secret`, `algorithm`, `encoding`, `signature_header`, `timestamp_header`, `string_to_sign` | [Signed requests](runnel-manifest.md#signed-requests) |
| Choosing the authenticator from a configuration value | `auth.type: selective` with `selection_path` and `authenticators` | [Example 10](runnel-manifest.md#10-jwt-and-selective-authenticators) |
| Login with a session token | `auth.type: session_token` with `login`, `session_token_path`, `expiration_duration`, `inject` | [Example 13](runnel-manifest.md#13-session-token-concurrency-and-rate-policies) |
| Pagination: offset, page number, a cursor token read from the response, a next-page URL read from the response, the `Link` header, or none | `pagination.type`: `offset`, `page_number`, `cursor`, `next_url`, `link_header`, `none`; with `page_size`, `limit_param`, `expression`, `stop_condition` (also on `offset` and `page_number`), `stop_on_empty` | [Example 1](runnel-manifest.md#1-pokeapi-full-refresh-offset-pagination) |
| Where a page token goes: a query parameter, a header or a JSON body field; a cursor token can also replace the request path | `pagination.inject_into` | none |
| Pagination recovery: smaller pages (offset and cursor pagination only), with the divisor, minimum, attempts, backoff, retries at the minimum, failure message and reset policy; pagination reset after a number of records | `pagination.reduce_page_size`, `pagination.reset`, triggered by a `retry.rules` action `reduce_page_size` or `reset_pagination` | none |
| Request window splitting | `incremental.split_window`, triggered by a `retry.rules` action `split_request_window` | none |
| Response decoding: JSON, JSON Lines, XML, CSV (with `delimiter`, `encoding` and `set_values_to_none`), iterable, JSON items, and gzip or zip around a parser | `decoder`; `{type: gzip, decoder: ...}` and `{type: zip, decoder: ...}` | [Example 6](runnel-manifest.md#6-decoders-and-typed-bodies) |
| XML responses with namespaces, such as a SOAP response: prefixes and `xmlns` declarations refused (the default), stripped, or kept as written | `decoder: {type: xml, namespaces: refuse\|strip\|keep}` | [The `xml` decoder, namespaces and SOAP responses](runnel-manifest.md#the-xml-decoder-namespaces-and-soap-responses) |
| JSON-RPC 2.0 over `POST`: one call per request, the `id` checked in the answer, an `error` answer stopping the run | `body` with `jsonrpc: "2.0"`, `method`, `params`, `id`; `records_path` starting with `result` | [JSON-RPC 2.0](runnel-manifest.md#json-rpc-20) |
| Request bodies: JSON object, plain text, URL-encoded form, GraphQL | `body`: object, string, `{form: ...}`, `{graphql: {query, variables}}` | [Example 6](runnel-manifest.md#6-decoders-and-typed-bodies) |
| Shared stream schemas | `schemas` (top-level) | [Example 7](runnel-manifest.md#7-requester-cache-selector-options-and-shared-schemas) |
| Retries: attempts, an ordered list of backoff strategies, response rules, and several handlers tried in order | `retry.max_attempts`, `retry.max_total_wait_seconds`, `retry.backoff` (`constant`, `exponential`, `from_header`, `until_header`, `from_response`), `retry.rules`, `retry.handlers` | [Example 9](runnel-manifest.md#9-retry-rules-and-backoff-strategies) |
| Rate policies: fixed window, moving window, unlimited, each narrowed by request matchers; the response header and status codes that signal a limit | `api_budget.policies`; the shorthand `api_budget.max_requests` with `window_seconds`; `reset_header`, `remaining_header`, `rate_limit_statuses` | [Example 13](runnel-manifest.md#13-session-token-concurrency-and-rate-policies) |
| Request concurrency | `concurrency` (`default`, `max`) | [Example 13](runnel-manifest.md#13-session-token-concurrency-and-rate-policies) |
| Static partitions, from a list or from a config template, optionally grouped into batches | `partitions.values` (a list, or a template such as `"{{ config.ids }}"`), `param`, `partition_field`, `inject_into`, `group_size`, `deduplicate` | [Example 8](runnel-manifest.md#8-nested-field-transforms-typed-values-and-cursor-options) |
| Parent-child partitions grouped into batches, and partitions read several at once, in order | `partitions.resolve` with `group_size`, `deduplicate`; `partitions.concurrency` | [Grouped and concurrent partitions](runnel-manifest.md#grouped-and-concurrent-partitions) |
| Parent-child streams: one parent stream, with an incremental dependency and extra parent fields; the parent is a stream of the manifest or one declared only as a parent | `partitions.resolve` (with `scope`: one cursor for each partition, or one for all), `parent_streams` | [Example 3](runnel-manifest.md#3-oauth2--parent-child-resolve) |
| Flattening records, renaming keys (lower case, snake case, replacing text), expanding a nested list into one record per item, with the parent fields copied onto each item | `transformations.flatten`, `transformations.keys`, `transformations.expand` | none |
| Incrementing-count cursors, with the start value sent as a request option; sync-token cursors, with the token path, where the token goes, a completion condition and an initial token | `incremental.type`: `incrementing_count`, `sync_token`; `start`, `start_param`, `start_offset`, `token_path`, `token_param`, `completion_condition`, `initial_token`, `inject_into` | none |
| Promoting the fields of a nested object, with optional key prefix and suffix | `transformations.flatten_object` with `path`, `remove_original`, `replace_record`, `prefix`, `suffix` | none |
| Request properties, chunked, or fetched from an endpoint | `query_properties` | [Example 11](runnel-manifest.md#11-query-properties-and-chunking) |
| A schema read from an endpoint, stream groups, and streams enabled by a configuration value | `schema.from_endpoint`, `stream_groups`, `streams[].when` | [Example 12](runnel-manifest.md#12-dynamic-schema-stream-groups-and-conditional-streams) |
| Asynchronous jobs with a status map, a download target, result pagination and optional cleanup | `job` | [Example 4](runnel-manifest.md#4-asynchronous-jobs) |
| One stream for each item of a list written in the manifest, read from the config or read from a request (experimental) | `dynamic_streams` with `instances`, `template`, `check.stream_count` | [Example 16](runnel-manifest.md#16-dynamic-streams-experimental) |
| Several secret credentials for one API, rotated per request, each with its own rate budget, a rate-limited one resting until its reset and a refused one taken out of the run (experimental) | `auth.type: token_pool` with `credentials`, `header`, `prefix`, `default_rest_seconds` | [Example 17](runnel-manifest.md#17-several-credentials-for-one-api-token_pool-experimental) |
| Rules over the Pipeline's config, run once at load and shown by `inspect`: derived defaults, renamed keys, value mappings (experimental) | `config_normalization` with `add_fields`, `remap`, `remove_fields`, `when` | [Example 18](runnel-manifest.md#18-config-normalization-experimental) |
| Experimental HTTP streaming sources: server-sent events, long-lived NDJSON, and WebSocket messages committed in micro-batches | `streaming` (`form`: `event_stream`, `ndjson`, `websocket`; `position`, `records_path`, `event_types`, `on_close`, `batch`, `max_duration_seconds`, `idle_timeout_seconds`, `max_event_bytes`, `reconnect`) | [Example 19](runnel-manifest.md#19-streaming-sources-experimental) |

## Expressed only in part

| Capability | What works | What does not |
|---|---|---|
| HTTP requests | `base_url` and `path`, or a complete `url`; `GET` and `POST`; `params`, `headers`, `use_cache`; `body`; per-attempt time limits `timeout_seconds` or `timeout` (`connect_seconds`, `read_seconds`, `total_seconds`) | Other methods; HTTP/2 (requests go over HTTP/1.1; only the gRPC streaming source speaks HTTP/2) |
| OAuth 2.0 | The three grants above, and rotation of the refresh token (`rotate`) | A signed JWT assertion for a token request, custom token-error classification |
| JWT | The keys above | `additional_jwt_headers`, `additional_jwt_payload`, `passphrase` and `request_option` |
| Incremental reads by a datetime cursor ([example 2](runnel-manifest.md#2-fixed-window-incremental-date-cursor)) | `incremental`: `cursor_field`, `format`, `start`, `end`, `read_formats`, `step`, `lookback`, `granularity`, `beyond`, `start_param`, `end_param`, `inject_into`, `is_data_feed`, `is_client_side_incremental` | `partition_field_start` and `partition_field_end` (the engine accepts only the default names), `clamping`, `is_compare_strictly`, `allow_catalog_defined_cursor_field` |
| Parent-child streams | One parent stream per child, declared in `streams` or in `parent_streams` | Several parents for one child, `lazy_read_pointer` |
| Several partition routers at once, or a custom one | Not expressed | Several routers on one stream; a custom router |
| Conditional requests for a snapshot that is pulled at short intervals | `conditional_get: true` on a GET stream of one request with an `incrementing_count` cursor (the validators of the last committed response go back as `If-None-Match` and `If-Modified-Since`; a `304` ends the read with no record) | Pagination, partitions, a body, `job`, `files` and `streaming` on the same stream; a secret in the url or the path, a credential sent in the query; any cursor but `incrementing_count`. Unbuilt as of this revision: written without a compiler, not run |
| Record selection and filtering | `records_path`; `transformations.filter`; `transform_before_filtering`; `schema_normalization` | none |
| Adding and removing fields | `transformations.add_fields` (nested dot-paths, `value_type`), `add_fields_condition`, `remove_fields` (nested dot-paths) | A condition on `remove_fields` (the engine does not implement it) |
| Retry backoff | Five strategies | Custom backoff classes (never offered) |
| XML responses ([the `xml` decoder](runnel-manifest.md#the-xml-decoder-namespaces-and-soap-responses)) | One document read whole, into JSON: attributes as `@name`, text as `#text`, repeated elements as an array, every value a string; `namespaces` `refuse`, `strip` or `keep`; a SOAP call written as a `POST` with an XML `body` and a `strip` decoder | A document type declaration and entities beyond the five predefined ones (refused in every mode); nesting past 256 levels; `namespaces` on `job.response_decoder`, `job.download.decoder` and inside `gzip` (they read `refuse`); WSDL import; flattening of XML-RPC `value/struct/member`; a SOAP fault in a `200` answer is not detected |
| JSON-RPC 2.0 ([JSON-RPC 2.0](runnel-manifest.md#json-rpc-20)) | A call in the `body` of a `POST` stream, answered with `result`; the `id` fixed in the manifest and checked in the answer | Batch calls, notifications, other transports, `query_properties` chunking; pagination of such a stream has no test |
| Session token | A login request of `GET` or `POST` with `url` or `base_url` and `path`, headers, parameters, a JSON or form body, and basic or API-key authentication | A custom decoder for the login response, a session token sent in a request body (the engine accepts bearer, header and query parameter) |
| Request properties | Fixed lists, lists fetched from an endpoint, chunking by characters or property count, a merge key (one field or several) | `property_selector`; chunking cannot be combined with page size reduction |
| File downloads alongside records | `files.url_path`, or `files.request` with a URL template over the record and its `params` and `headers`, and `files.filename`: one GET per record, with origins and limits in the pipeline. `files.list_path` with `url_path` downloads each element of a list in the record, its outcomes in one `_runnel_files` column. `files.auth` is `inherit`, the stream's own authenticator (OAuth included, refreshed once on a `401`), or an API key in a header, basic or bearer, and its credential goes only to an allowed origin. [Examples 5, 14 and 15](runnel-manifest.md#5-file-landing) | A session or JWT credential on a file, which needs a token refresh that a file download does not run |
| Asynchronous jobs ([example 4](runnel-manifest.md#4-asynchronous-jobs)) | The `job` block: create, poll with status values, timeout, a download target from the status answer or a second request, a paged JSON download or an unpaginated CSV result with `job.download.csv_result.preserve_na_values`, optional abort and delete | The polling interval, fixed at five seconds; a job result that is a binary file, which is not tested; page-size reduction and pagination reset on a job download (`pagination` refuses `reduce_page_size` and `reset`) |
| Stream schemas | `schema`: an inline JSON Schema or a relative file path | none |
| Concurrency | `concurrency`, or `api_budget.max_concurrency` (1 to 64; do not set both) | none |

## Not offered

The native manifest has no field for these components of the engine's model.

| Component | Native manifest boundary |
|---|---|
| `CombineMode` | Record selection cannot combine several extractors with a union or first-match policy. |
| `CombinedRecords` | Record selection cannot combine several extractors with a union or first-match policy. |
| `ConfigMigration` | Stored configuration migrations are outside the manifest contract. |
| `PathValidator` | Declare configuration constraints in config_schema. |
| `DynamicStreamCheck` | Checks cannot select generated streams. |
| `JsonSchemaPropertySelector` | Query properties cannot be selected by catalog columns. |
| `PredicateValidator` | Configuration validation does not evaluate arbitrary values before applying constraints. |
| `QuotaStatusSource` | A native `token_pool` rests a credential on its rate-limit response; it does not query a quota endpoint. |
| `RateLimitedMultipleTokenAuth` | A native `token_pool` rotates secret references and rests a rate-limited one; it does not read quota from an endpoint. |
| `StateSwitchStream` | A stream cannot switch request definitions based on committed state. |
| `TokenQuota` | Authentication cannot track per-token quota pools. |
| `UnionPartitions` | A stream cannot combine partitions from several routers. |
| `ValidateAdheresToSchema` | Configuration validation cannot take its schema from an expression or apply a schema as a normalization step. |

## Never offered

| Capability | Reason |
|---|---|
| Custom code classes (the `Custom*` components) | Runnel never executes code that a manifest names. |
| OAuth consent-flow descriptions (`AuthFlow`, `OAuthConfigSpecification`) | They describe another product's user interface, and the engine treats them as inert metadata. |

## Direction

The native manifest is Runnel's contract. It has one raw component: `auth.type: custom` with `raw`, which carries an auth object of the engine's component model that the engine implements; its `type` is a Runnel component name (`BearerAuth`, `OAuth2Auth`, `JwtAuth` and the others listed in the manifest reference). This page states the present only and makes no promise of dates.

## Authoring tools

`runnel manifest import --from openapi`, `runnel manifest infer-schema` and `runnel manifest detect-pagination` write and edit `kind: manifest` documents.
