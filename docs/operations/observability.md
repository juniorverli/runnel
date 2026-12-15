# Observability with OpenTelemetry

## Status

- The default builds of `runnel`, `runnel-transform`, `runnel-enrich`, `runnel-ops` and `runnel-mcp` include the
  `otel-otlp` feature, including the release archives and default container images.
- A non-blank endpoint enables each configured signal unless `OTEL_SDK_DISABLED=true`. With
  no endpoint the binaries start no export workers, open no export sockets and print no telemetry
  warning. Builds with `--no-default-features` can omit both `otel` and `otel-otlp`.
  See [build features](build-features.md).
- Export uses OTLP over HTTP with protobuf bodies. HTTPS uses the shared TLS stack.
- D-01: the exporter stays vendor-neutral OTLP/HTTP with protobuf bodies. Endpoint and
  authentication configuration use standard `OTEL_EXPORTER_OTLP_*` variables. No vendor SDK or
  vendor-specific code is compiled in. Headers are credentials: inject them through the platform's
  secret mechanism, never a pipeline document or a log. Exporter failures emit fixed warnings
  without the endpoint, headers or SDK error text. An exporter boundary also suppresses SDK
  internal diagnostic text during export and returns fixed errors, so a collector that echoes
  authentication headers cannot leak them through debug logs.
- Structured JSON events on stderr include `trace_id` and `span_id` when an active OpenTelemetry
  context has valid IDs. During a run these identify the run span; phase spans do not replace the
  current context. See [run status and logs](run-status-and-logs.md).
- Partition retries also emit an INFO `runnel_partition_retries` event per reported stream at the
  end of a run, even without OTel or when `OTEL_SDK_DISABLED=true`. It contains `run_id`, `pipeline_id`,
  `stream_sha256` and a `partition_retries` object with `retried`, `landed_late`, `owed`, `postponed`,
  `pending` and drops by reason. Replaying a stored outcome emits no new retry summary. The stream
  digest matches lifecycle logs; no conversation ID or media URL enters this event. The optional
  OTel counter below exports increments, while `pending` is a set size available in logs/results.

## Configuration

| Variable | Effect |
| --- | --- |
| `OTEL_SDK_DISABLED` | `true`, in any letter case, keeps telemetry off. |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | Base URL, such as `http://localhost:4318`; `/v1/traces`, `/v1/metrics` and `/v1/logs` are appended. Telemetry requires a non-blank base or signal endpoint. With `otel` alone this emits `runnel_telemetry_unavailable`. An invalid endpoint emits only `runnel_telemetry_exporter_failed`. |
| `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT`, `OTEL_EXPORTER_OTLP_METRICS_ENDPOINT`, `OTEL_EXPORTER_OTLP_LOGS_ENDPOINT` | Full signal URLs, including the signal path; override the base URL for that signal. With no base endpoint, export is enabled only for signals with their own endpoint. |
| `OTEL_EXPORTER_OTLP_PROTOCOL`, `OTEL_EXPORTER_OTLP_TRACES_PROTOCOL`, `OTEL_EXPORTER_OTLP_METRICS_PROTOCOL`, `OTEL_EXPORTER_OTLP_LOGS_PROTOCOL` | Ignored: the transport is fixed to HTTP/protobuf. |
| `OTEL_EXPORTER_OTLP_TIMEOUT`, `OTEL_EXPORTER_OTLP_TRACES_TIMEOUT`, `OTEL_EXPORTER_OTLP_METRICS_TIMEOUT`, `OTEL_EXPORTER_OTLP_LOGS_TIMEOUT` | Ignored: requests have a fixed five-second bound. |
| `OTEL_EXPORTER_OTLP_HEADERS` | Comma-separated `name=value` authentication headers, read by the SDK. Never logged by Runnel. |
| `OTEL_EXPORTER_OTLP_TRACES_HEADERS`, `OTEL_EXPORTER_OTLP_METRICS_HEADERS`, `OTEL_EXPORTER_OTLP_LOGS_HEADERS` | Override the general headers for that signal, including when empty. |
| `OTEL_RESOURCE_ATTRIBUTES` | Comma-separated `key=value` resource attributes. Override all detected/default attributes. Do not put secrets here: these values are exported. |
| `OTEL_SERVICE_NAME` | Non-empty value overrides `service.name`, including a name in `OTEL_RESOURCE_ATTRIBUTES`. |
| `DEPLOYMENT_ENVIRONMENT` | Optional fallback for `deployment.environment.name`. No environment is invented when absent. |
| `K_SERVICE`, `K_REVISION`, `K_CONFIGURATION` | Non-blank Cloud Run markers enable `cloud.provider=gcp` and `cloud.platform=gcp_cloud_run`. `K_SERVICE` supplies `faas.name`; `K_REVISION` supplies `faas.version`. No metadata/network lookup. |
| `OTEL_EXPORTER_OTLP_METRICS_TEMPORALITY_PREFERENCE` | `delta` (default), `cumulative`, or `lowmemory`, case-insensitive. Invalid/empty values fall back to delta. |
| `OTEL_METRIC_EXPORT_INTERVAL` | SDK periodic metric export interval in milliseconds; default 60000. Shutdown also flushes. |
| `OTEL_BSP_SCHEDULE_DELAY` | SDK span batch interval in milliseconds; default 5000. |
| `OTEL_BSP_MAX_QUEUE_SIZE`, `OTEL_BSP_MAX_EXPORT_BATCH_SIZE` | SDK span queue/batch limits; defaults 2048/512. |
| `OTEL_SPAN_ATTRIBUTE_COUNT_LIMIT`, `OTEL_SPAN_EVENT_COUNT_LIMIT`, `OTEL_SPAN_LINK_COUNT_LIMIT` | SDK span limits; each defaults to 128. Very low attribute limits can drop run attribution. |
| `RUNNEL_TRACEPARENT`, `RUNNEL_TRACESTATE` | Internal service or tool-call context for a child command. Set per child command, never shared across concurrent requests. Direct `run` also validates these if set. |
| `OTEL_TRACES_SAMPLER`, `OTEL_TRACES_SAMPLER_ARG` | SDK sampler and argument; default parent-based always-on. Remote sampling flags are respected. |
| `OTEL_EXPORTER_OTLP_COMPRESSION`, `OTEL_EXPORTER_OTLP_TRACES_COMPRESSION`, `OTEL_EXPORTER_OTLP_METRICS_COMPRESSION`, `OTEL_EXPORTER_OTLP_LOGS_COMPRESSION` | SDK compression settings (signal overrides general). This build enables no compression codec; requesting one disables export with a fixed warning. |

Transport is fixed to `http/protobuf`; `OTEL_EXPORTER_OTLP_PROTOCOL` and its signal variants
cannot select another transport. Export timeouts are fixed to five seconds; the corresponding
standard timeout variables do not override that bound.
The exporter builds without contacting its endpoint.

Counters and histograms default to **delta** temporality so each export describes only its interval.
Some OTLP metrics intakes require delta; it also avoids requiring a collector to retain the
previous cumulative value across short-lived run processes. The SDK applies its instrument rules:
up-down counters remain cumulative, gauges report their current value, and `lowmemory` uses delta
for synchronous counters/histograms and cumulative for observable counters and up-down counters.

### Collector examples

These are deployment examples for a build with `otel-otlp`.

Through a collector or agent that runs as a sidecar with its OTLP HTTP receiver enabled, set the
base endpoint in Runnel's environment:

```sh
export OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:4318
```

The collector holds the credentials of the backend it forwards to. Use the receiver's reachable
address when it is not a sidecar.

For direct intake, set the full signal endpoints of your collector:

```sh
export OTEL_EXPORTER_OTLP_TRACES_ENDPOINT=https://collector.example.com/v1/traces
export OTEL_EXPORTER_OTLP_METRICS_ENDPOINT=https://collector.example.com/v1/metrics
export OTEL_EXPORTER_OTLP_LOGS_ENDPOINT=https://collector.example.com/v1/logs
```

Supply `OTEL_EXPORTER_OTLP_HEADERS` through the platform's secret injection, as
`<header-name>=<injected value>`. The placeholder is not a credential; never paste one into this
document, a pipeline file, a shell transcript or logs. Take the endpoints and the header names
from the documentation of your collector or backend, including the metric aggregation it
requires (see the temporality note above).

## Bounds

- One export request is cut off after 5 seconds.
- `Telemetry::shutdown` (the end of every `runnel run`, on every exit path) flushes traces, metrics and logs side by side.
  Each signal is bounded by 5 seconds, so a dead collector holds the process
  open for at most about 5 seconds. A closed port returns at once; a silent one costs the 5
  seconds. Telemetry that does not arrive within the bound is dropped, and the run's result,
  its manifest and its exit code do not change.
- `runnel-mcp` flushes within the same bound when it receives SIGTERM, SIGINT or SIGHUP: it ends
  the child of the request being served, flushes what it has queued and exits with status 0.
- Resource defaults are `service.name` (the executable name), `service.version` (the binary crate version), and
  `service.instance.id` (one random UUID per process, reused by all providers/runs in that process).
  Environment and Cloud Run attributes are added only when present. Precedence, lowest to highest:
  defaults/detection, `OTEL_RESOURCE_ATTRIBUTES`, then `OTEL_SERVICE_NAME` for the service name.
  Resource tags are operator-supplied public metadata. Keep credentials and record data out of them.

## Logs

The shared stderr event emitter passes its formatted, level-filtered JSON events to the
OTLP logger. The log body preserves the field names and structure, with numeric, boolean,
string, list and map values. JSON null uses the text `null`, and unsigned integers beyond
the signed 64-bit range use decimal text. Log records carry the event severity and the active
trace and span identifiers. The exporter adds no output to stderr for normal events.

What leaves the process is narrower than the stderr line. The `runnel_quality_checks` event keeps
the record counts, the null counts, the age and the unreadable count of each check, and drops the
newest timestamp a freshness check read: that is a value from a record, and the local report keeps
it. An `http_error` object keeps its classification (`status`, `category`, `action`, `attempts`,
`retry_exhausted`, `stop_reason`) and drops the provider's request ID, which a source can set to
any text. Under `runnel serve` with a `run` child per request, the child exports its own lifecycle
events with its trace context; the service writes the line it relays to its stderr and does not
export it a second time.

Instrumented companion commands and tool calls also send an INFO completion record named
`runnel_command_finished` to OTLP when INFO passes the process level. It holds the bounded
`operation` and `outcome` fields, alongside the envelope fields `event`, `message`,
`level`, `severity`, `trace_id` and `span_id`. Human-readable stderr and command results
remain on their existing channels.

## Runnel signals

The root starts before runtime execution and ends after the final lifecycle event. Its start time
includes configuration loading. The summary supplies the load/execute intervals and final metrics.
In a `--max-runs` chain later runs reuse the configuration, so their `runnel.load` span is empty.

### Traces

| Name | Parent | Interval | Attributes |
| --- | --- | --- | --- |
| `runnel.run` | accepted incoming context, otherwise none | started to finished | `runnel.run_id`, `runnel.pipeline_id`, `runnel.destination`, `runnel.outcome`, `runnel.idempotency_key` (first 16 lowercase hex characters of SHA-256, never the raw key), `runnel.error_code` (only when present). Status is Error when the outcome is `failed` or `cancelled`. |
| `runnel.load` | `runnel.run` | started to loaded | none |
| `runnel.execute` | `runnel.run` | loaded to finished | none |
| `runnel.claim`, `runnel.extract`, `runnel.commit` | `runnel.run` | existing object-run claim, source execution, and final commit boundaries | none |
| `runnel.request` | `runnel.run` | one declarative HTTP transport attempt, through response headers for streaming bodies | `runnel.stream`, `http.request.method`, `http.response.status_code` when available. Status is Error for failed sends and HTTP responses of 400 or higher. |
| `runnel.sink.write` | `runnel.run` | one stream record batch delivered to the sink | `runnel.stream`, `runnel.record_count`. Status is Error when the sink rejects the batch. |
| `runnel.sink.finish` | `runnel.run` | object-run sink finalization, including deduplication when selected | Status is Error when finalization fails. |
| `runnel.file.land` | `runnel.run` | one file, from the lookup of its object to its outcome | `reason` when the file failed (the closed `FileReason` label, or the sink's `reason` for a refusal that stops the run). Status is Error when the file ends `failed` or the run stops. |
| `runnel.file.upload` | `runnel.run` | the streaming upload of one file's body | `reason` (the sink's closed label) on failure. Status is Error when the sink refuses the upload. |
| `runnel.file.seal` | `runnel.run` | recording the digest of an uploaded file | `reason` on failure. Status is Error when the seal fails. |
| `runnel.publish` | `runnel.run` | post-commit publication when selected | none |
| `runnel.streaming.batch` | `runnel.run` | collect one streaming batch | none |
| `runnel.repair.plan`, `runnel.repair.run` | none | one repair command | `outcome` |
| `runnel.repair.window` | `runnel.repair.run` | read a repair window and commit its progress when due | none |
| `runnel.quality.check` | `runnel.run` | collect the quality decisions for a commit unit | none |
| `runnel.schema.drift` | `runnel.run` | record the drift policy decision | none |
| `runnel.cdc.read` | `runnel.run` | read a change position range or initial snapshot | none |

`runnel.outcome` is `succeeded`, `failed`, `cancelled`, `reused` or `idle`.

### W3C context at service boundaries

With `otel` enabled, `POST /run` and `POST /pubsub` read `traceparent` and `tracestate`.
Only version `00` with exactly 32 lowercase hex trace-ID digits, 16 lowercase hex parent-span-ID
digits and two lowercase hex flag digits is accepted. Both IDs must be nonzero. Whitespace,
extra fields, duplicate parents, wrong lengths and malformed hex are ignored without changing the
HTTP answer. An invalid parent starts a fresh trace. Invalid `tracestate` is discarded while a valid
parent remains usable; state is limited to 512 bytes and 32 unique members. Sampling flags are
passed to the SDK's sampler.

On `/pubsub`, when the HTTP `traceparent` header is **absent**, the push envelope's
`message.attributes.traceparent` and `message.attributes.tracestate` supply the context instead.
A present HTTP parent wins, including when malformed; it never falls back to a message attribute.
The push `messageId` still determines invocation identity. Publisher HTTP headers do not survive
Pub/Sub delivery, which is why the binary CloudEvents message attributes are read.

Validated context is passed to each `runnel run` child through its command environment, including
interval-loop children, without mutating the service environment. The run root keeps the incoming
trace ID and uses the incoming span ID as its parent. Each chained run has its own root. MCP also sets these variables on the child command, which
makes its `runnel.run` span a child of `runnel-mcp.tool.call`. Pass collector settings to the
child with the server's existing environment options. Use `--secret-env` for header values.

When domain events publish through `common/pubsub`, the binary CloudEvents message carries
`traceparent` built from the **current run root**, plus `tracestate` when present. This also applies
to pending events retried by a later run: the attribute names the run doing the publication.
The payload and CloudEvents identity stay unchanged. `traceparent` and `tracestate` are reserved
case-insensitively in `events.attributes`, alongside `ce-*` and `content-type`; at most 93 configured
attributes leave room for the five CloudEvents attributes and two trace attributes.

**Nothing is sent to source APIs.** No trace headers are added to third-party source HTTP requests,
because the Pipeline has no propagation opt-in and trace identifiers must not be disclosed there.
There is no new Pipeline property or schema change for source propagation. Without `otel`,
request context, phase spans and publisher trace propagation are not compiled, and the logger adds no trace or span IDs.

### Metrics

Meter `runnel`.

| Name | Type | Unit | Attributes |
| --- | --- | --- | --- |
| `runnel.runs` | counter | none | `outcome`, `destination`, `pipeline_id` |
| `runnel.records` | counter | none | `destination`, `pipeline_id` |
| `runnel.output.objects` | counter | none | `destination`, `pipeline_id` |
| `runnel.run.duration` | histogram | `s` | `outcome`, `destination`, `pipeline_id` |
| `runnel.memory.estimate.peak` | histogram | `By` | `destination`, `pipeline_id` |
| `runnel.process.rss.peak` | histogram | `By` | `destination`, `pipeline_id` |
| `runnel.destination.buffer.peak` | histogram | `By` | `destination`, `pipeline_id` |
| `runnel.http.requests` | counter | `{request}` | `stream`, `status_class` |
| `runnel.http.retries` | counter | `{request}` | `stream`, `reason` |
| `runnel.http.backoff.seconds` | histogram | `s` | `stream` |
| `runnel.http.request.duration` | histogram | `s` | `stream`, `status_class` |
| `runnel.files` | counter | `{file}` | `stream`, `status`; `reason` on the series of a file that stopped the run (`status` `failed`) |
| `runnel.file.bytes` | counter | `By` | `stream` |
| `runnel.file.attempts` | counter | `{attempt}` | `pipeline_id`, `stage` (`lookup`, `upload`, `seal`, `adopt`), `result` (`ok`, `retried`, `failed`) |
| `runnel.file.retries` | counter | `{retry}` | `pipeline_id`, `stage`, `storage_class` (`unauthenticated`, `forbidden`, `not_found`, `precondition`, `rate_limited`, `server`, `timeout`, `transport`, `other`) |
| `runnel.partition_retries` | counter | `{partition}` | `stream`, `outcome` (`retried`, `landed_late`, `owed`, `postponed`, `dropped_retention`, `dropped_overflow`, `dropped_attempts`, `dropped_gone`, `dropped_disabled`; see [`partition_retry`](../architecture/survey-memos-retry-2026-11-21.md)) |
| `runnel.budget_group.requests` | counter | `{request}` | `budget_group` (see [shared request budgets](shared-request-budgets.md)) |
| `runnel.budget_group.waits` | counter | `{wait}` | `budget_group` |
| `runnel.budget_group.wait.duration` | counter | `s` | `budget_group` |
| `runnel.stream.freshness.lag` | gauge | `s` | `pipeline_id`, `stream` |
| `runnel.serve.starts` | counter | `{start}` | `pipeline_id`, `class`, `outcome` (`started`, `skipped_running`, `skipped_busy`, `skipped_backoff`, `coalesced`) |
| `runnel.serve.runs` | counter | `{run}` | `pipeline_id`, `outcome` (`succeeded`, `failed`) |
| `runnel.maintenance.passes` | counter | `{pass}` | `outcome` (`completed`, `stopped`, `skipped`), `pipeline_id` |
| `runnel.maintenance.objects.listed` | counter | `{object}` | `pipeline_id` |
| `runnel.maintenance.objects.deleted` | counter | `{object}` | `pipeline_id` |
| `runnel.maintenance.deleted.bytes` | counter | `By` | `pipeline_id` |
| `runnel.maintenance.errors` | counter | `{error}` | `pipeline_id` |
| `runnel.maintenance.duration` | histogram | `s` | `outcome`, `pipeline_id` |
| `runnel.streaming.batches` | counter | `{batch}` | none |
| `runnel.streaming.batch.records` | histogram | `{record}` | none |
| `runnel.streaming.batch.window.duration` | histogram | `s` | none |
| `runnel.streaming.batch.commit.lag` | histogram | `s` | none |
| `runnel.streaming.reconnects` | counter | `{reconnect}` | none |
| `runnel.commands` | counter | `{command}` | `operation` (`runnel.repair.plan`, `runnel.repair.run`), `outcome` |
| `runnel.repair.windows` | counter | `{window}` | none |
| `runnel.repair.rows` | counter | `{row}` | none |
| `runnel.quality.checks` | counter | `{check}` | `check` (`min_records`, `not_null`, `freshness`), `result` (`passed`, `warned`, `failed`) |
| `runnel.schema.drift` | counter | `{change}` | `classification` (`additive`, `removal`, `widening`, `breaking`), `decision` (`applied`, `refused`) |
| `runnel.cdc.records` | counter | `{record}` | `operation` (`read`, `insert`, `update`, `delete`, `truncate`) |
| `runnel.cdc.lag` | histogram | `s` | `operation` (`insert`, `update`, `delete`, `truncate` when a position timestamp is available) |

Streaming batch samples are recorded when the session confirms the commit. Window duration
runs from the first record to batch closure, and commit lag runs from the first record to
confirmation. Reconnects count attempts after the initial connection attempt. Repair counters
count committed windows and rows added, including progress committed for empty windows. Change
capture counts admitted source changes. Lag uses the source position time when present, clamped
at zero for future timestamps. Initial snapshots have no position-lag sample.

- `runnel.files` counts raw file landing results by status. `runnel.file.bytes` counts bytes
  written to the destination for those files. A file whose landing stops the run is counted under
  `status="failed"` with its closed `reason` before the run ends; the files of a page that never
  finished are not counted otherwise. `runnel.file.attempts` and `runnel.file.retries` are described
  under [File landing signals](#file-landing-signals).
- `runnel.serve.starts` counts admission outcomes for hosted pipeline ticks, requests, and
  follow-ups. `runnel.serve.runs` counts completed hosted runs by terminal outcome.
- The `runnel.maintenance.*` instruments come from the maintenance tick of `runnel serve`, not from a run;
  see [automatic maintenance](automatic-maintenance.md).
- A run that fails records no records or objects and no memory estimate or buffer peak, because
  its manifest carries none. It records its duration and, where the kernel reports it, the
  process peak RSS (Linux only).
- A `reused` run returned a stored outcome and did no work in this process. It counts in
  `runnel.runs` and `runnel.run.duration` and adds no records, objects or memory figures.
- An `idle` run found nothing new: it released its lease and stored no record (see
  [run status](run-status-and-logs.md#runs-with-nothing-new)). It counts in `runnel.runs` and
  `runnel.run.duration` and adds no records or objects.
- `runnel.memory.estimate.peak` is the run's retained-memory estimate, never RSS.
  `runnel.process.rss.peak` is what the kernel counted for the process (`VmHWM`).

HTTP status classes are `2xx`, `3xx`, `4xx`, `5xx` and `transport_error`. Retry reasons are
`status`, `transport` and `retry_after`; attempt numbers are bounded by the executor's five-retry
ceiling and are never metric attributes. A retry is counted only after budget admission.
Backoff reports actual elapsed wait, including a partial wait stopped by cancellation. Its explicit
histogram boundaries in seconds are 0.1, 0.5, 1, 2, 4, 8, 16, 32 and 60.
Request duration measures the transport send call; for a streamed response this ends at the headers.

Freshness is the injected run clock minus the newest committed datetime cursor, measured after
successful publication for each incremental stream. An idle run uses its stored cursor, so lag
continues increasing without new records. Full-refresh streams, non-datetime cursors and streams
without committed cursor state produce no sample. Partitioned streams use the newest partition
cursor; future cursor timestamps clamp to zero. Native datetime states use RFC3339; declarative
HTTP streams use their cursor's declared input formats. Cursor values stay inside core.

D-09: stream names are included with a process-wide bound. The first 32 distinct names seen keep
their name; every later name is exported as `other`. The overflow bucket is additional to the 32
retained names. Repeated observations of a retained name keep it. The same registry is shared by
all stream instruments, pipelines, runs and telemetry providers in a process. No URLs, hosts,
headers, query strings, error text or record data enter the request observer port.

For a collector that maps dots to underscores, example PromQL queries are
`sum by (stream, status_class) (rate(runnel_http_requests_total[5m]))` for attempt rates and
`sum by (stream, reason) (rate(runnel_http_retries_total[5m]))` for retry rates. Use the names
and temporality conversion supplied by the collector's metric mapping. The query
`max by (pipeline_id, stream) (runnel_stream_freshness_lag)` shows the most recent freshness lag
under that mapping.

## File landing signals

A pipeline that lands raw files (a stream with a `files` block) says each call to the object store,
each repeat of a call and the class of an answer that failed. Nothing in this section holds a file
name, a URL or provider text; `file_key` is the one free value, only in logs, and only when it is
1 to 256 bytes of printable ASCII.

| Label | Values |
| --- | --- |
| `stage` | `lookup` (the check for an object at the file's name), `upload` (the streaming upload; `create` and `replace_empty`), `seal` (recording the digest on the uploaded object), `adopt` (reusing an object that exists: marking it young again, or hashing it by a bounded read) |
| `result` of `runnel.file.attempts` | `ok` (the call succeeded), `retried` (the call failed and the sink repeated it; one per repeat), `failed` (the call ended in an error; the stage may still be tried again, as a seal is) |
| `storage_class` | `unauthenticated` (401, or no credential), `forbidden` (403), `not_found` (404), `precondition` (409 or 412, such as an object that already exists), `rate_limited` (429), `server` (5xx), `timeout` (client timeout, 408, gRPC deadline), `transport` (a connection, read or write failed), `other` |

The class comes from the HTTP or gRPC status of the store's answer. It does not change the `reason`
tokens of a failed run (`sink_storage`, `sink_deadline`, ...): it names what stood behind them.

- **`runnel_file_retry`** (WARNING), one for each call that is tried again. Fields: `run_id`,
  `pipeline_id`, `stream`, `stage`, `storage_class`, `reason` (`sink_deadline` for the class
  `timeout`, otherwise `sink_storage`), `attempt` (the attempt that failed, from 1),
  `max_attempts` (the most attempts, the first included) and `file_key` when it is forwardable.
  A call repeated inside the Cloud Storage sink has `max_attempts` 4 (three repeats); a seal that the
  stage tries again has the file's attempts (the first and the policy's two retries, so 3).
- The failed `runnel_run_terminal` and `runnel_run_lifecycle` events carry `storage_class` and
  `worker_errors` beside `reason` and `file_key` (see
  [File landing failures](run-status-and-logs.md#file-landing-failures)).
- The upload is one attempt. A `create` that fails is `runnel.file.attempts{stage="upload",
  result="failed"}` once, and no `runnel_file_retry`. An upload refused because the object already
  exists counts as `failed` with the class `precondition`; the file is then adopted.
- Every field of the event is a top-level key of the stderr JSON line, with the name it has here.
  `runnel serve` in single-pipeline mode relays only the events and fields on its allow-list, which
  does not yet include `runnel_file_retry`, `storage_class` or `worker_errors`; hosted mode, which
  runs in process, writes them.

Reading the log directly:

```sh
# Every repeat of a call to the object store, by stage and class
jq -c 'select(.event == "runnel_file_retry") | {stage, storage_class, attempt, file_key}' run.log

# Failed runs by the class of the store's answer
jq -r 'select(.event == "runnel_run_terminal" and .storage_class != null) | .storage_class' run.log | sort | uniq -c

# The files a landing failure named, with how many workers failed
jq -c 'select(.worker_errors != null) | {reason, storage_class, file_key, worker_errors}' run.log
```

## Companion signals

| Binary | Span | Attributes |
| --- | --- | --- |
| `runnel-transform` | `transform.run`, `transform.serve` | `outcome` |
| `runnel-enrich` | `enrich.run`, `enrich.plan` | `outcome` |
| `runnel-ops` | `runnel-ops.gc`, `runnel-ops.repartition`, `runnel-ops.export`, `runnel-ops.history` | `outcome` |
| `runnel-mcp` | `runnel-mcp.tool.call` | `tool.name` (registered name or `unknown`), `tool.effect` (registered effect or `unknown`), `outcome` |

| Meter | Name | Type | Unit | Attributes |
| --- | --- | --- | --- | --- |
| `runnel-transform` | `transform.commands` | counter | `{command}` | `operation`, `outcome` |
| `runnel-enrich` | `enrich.commands` | counter | `{command}` | `operation`, `outcome` |
| `runnel-enrich` | `enrich.model.calls` | counter | `{call}` | `mode` (`plan`, `run`) |
| `runnel-enrich` | `enrich.model.tokens` | counter | `{token}` | `mode`, `direction` (`input`, `output`) |
| `runnel-enrich` | `enrich.model.cost` | counter | `{USD}` | `mode` |
| `runnel-ops` | `runnel-ops.commands` | counter | `{command}` | `operation`, `outcome` |
| `runnel-mcp` | `runnel-mcp.commands` | counter | `{command}` | `operation`, `outcome` |

`operation` is the span name in the corresponding row. `outcome` is `succeeded`, `failed` or `cancelled`.
Each run admitted by `runnel-transform serve` creates a `transform.run` child of the service span.
Runnel Enrich plans contribute estimates, and runs contribute their
reported usage. Prompt and row content stay out of telemetry. MCP spans and counters use
the compiled tool catalog and carry neither tool arguments nor tool results.

## Attribution

The run root carries `runnel.run_id` and `runnel.pipeline_id`. Events log the same identifier as
`pipeline_id`, so a span, a metric and a log line of one run join on it.
Run and freshness metrics carry `pipeline_id`; HTTP metrics carry their bounded stream labels.
Metrics omit `run_id`: a run ID is new for every run, and an attribute that never repeats grows
without bound at the collector. Join a run metric to its run through the span, which has both IDs.

Run attributes contain identifiers, destination type, outcome codes and the idempotency-key hash.
Runnel never exports the raw idempotency key, record values or pipeline documents. Operator-set
resource attributes and incoming vendor tracestate are exported as supplied; keep secrets out of them.

## Not measured

- Page counters and streaming response body read duration.

## Collector verification

On 2026-11-27, a Runnel build with `http,localfs,otel-otlp` extracted the
public PokeAPI Pokémon catalog to a temporary local Parquet destination.
[OpenTelemetry Collector 0.166.0](https://github.com/open-telemetry/opentelemetry-collector-releases/releases/tag/v0.166.0)
received traces and metrics over OTLP/HTTP on loopback. The `runnel.run` span
identified run `8f8937e4-a48f-5cfc-9fb8-c316f0aedddd` with outcome `succeeded`.
The Collector reported delta values of 1 for `runnel.runs`, 1,351 for
`runnel.records`, and 1 for `runnel.output.objects`. These counts matched the
CLI result. The Collector used its debug exporter.
