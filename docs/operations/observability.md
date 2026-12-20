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
- A stream whose records carry top-level fields its schema does not declare emits a
  `runnel_schema_undeclared` event for each commit unit when `schema_drift.undeclared` is `warn`
  (`WARNING`) or `refuse` (`ERROR`, and the run ends). It holds `run_id`, `pipeline_id` and a
  `schema_undeclared` object with `code`, `stream`, `field` (at most 64 names, each cut to 128 bytes,
  joined by `, `), `outcome` (`reported` or `refused`) and `message`. It never holds a value. The
  counter `runnel.schema.drift` counts it with `classification=undeclared`. See
  [Schema drift](../reference/schema-drift.md#undeclared-fields).
- A stream with `schema_normalization: default` whose normalization converted values to their
  declared type emits an INFO `runnel_schema_coerced` event at the end of the run, with `run_id`,
  `pipeline_id`, `stream` and `coerced_values` (a count, never a value), and the counter
  `runnel.schema.field_changes` counts them with `change_type=coerced` (the values the mapper
  could not convert and wrote as null count under `change_type=nulled`). The raw payload column
  keeps the record as the source sent it, so a converted value is recoverable there.
- A stream that goes on from state written under another definition of it emits an INFO
  `runnel_stream_definition_changed` event, with `run_id`, `pipeline_id`, `stream`,
  `previous_manifest_version` and `current_manifest_version`, `previous_manifest_sha256` and
  `current_manifest_sha256` (the first twelve hex digits of each digest), `cursor` and
  `changed_parts`. `cursor` is `unchanged` when the stored cursor means what it did, `compatible`
  when only its value format changed and the new format still reads the stored value,
  `changed_continued` when the meaning of the cursor changed and the stored value still reads (the
  stream continued from it), and `changed_restarted` when it changed and the stored value does not
  read (the stream started again from its configured start; rows already written may be written
  again). `changed_parts` names what of the meaning changed (`cursor field`, `cursor kind`,
  `cursor value format`, `cursor scope`, `start_offset`, `partitions`), joined with `, `, and is
  empty otherwise. Authentication, requests, pagination, retries, the manifest version and the
  cursor itself never stop a run; this event is how the change shows. It never holds a definition
  or a cursor value. The counter `runnel.stream.definition_changes{cursor}` counts each of these
  streams under the same `cursor` word, and counts the refusal of a stored cursor of another
  `source_identity` under `cursor=refused` (it emits no event); the span
  `runnel.stream.definition_change` marks each. See
  [cursor identity](../reference/schema-drift.md#cursor-identity).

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

The `runnel_schema_validation` event is written once per stream for each run that examined a
record of the stream or wrote a value of it as null. It holds `examined`, `matching` and
`mismatching` (the records judged against the stream's declared schema, see
[Source schema observations](run-status-and-logs.md#source-schema-observations)),
`rows_with_nulled_values`, `nulled_values` (the values the mapper wrote as null because their JSON
type is not the column's), `nulled_by_field` (the declared field names, at most 20, with the
values nulled in each) and `nulled_in_other_fields` (the values nulled in the fields beyond those
20). Its severity is `WARNING` when a record did not match or a value was written as null, and
`INFO` otherwise. It never holds a value of a record. The numbers are those of the whole run; a
run with several commit units writes one event for the stream, not one per unit. They are not
persisted in the run record, so a run reused from a stored outcome writes none.

What leaves the process is narrower than the stderr line. The `runnel_quality_checks` event keeps
the record counts, the null counts, the age and the unreadable count of each check, and drops the
newest timestamp a freshness check read: that is a value from a record, and the local report keeps
it. An `http_error` object keeps its classification (`status`, `category`, `action`, `attempts`,
`retry_exhausted`, `stop_reason`) and drops the provider's request ID, which a source can set to
any text. Under `runnel serve` with a `run` child per request, the child exports its own lifecycle
events with its trace context; the service writes the line it relays to its stderr and does not
export it a second time.

### Log record attributes

The body of an OTLP log record is the whole event. So that a collector can filter without
reading the body, the record also carries these fields as attributes. The attribute key is the
field name as it is, with no prefix, and the stderr JSON line carries the same name as a top-level
key. The record's event name is the `event` field.

| Attribute | Source field | Absent when |
| --- | --- | --- |
| `event` | `event`, or the `runnel_` name the line's `message` starts with | the event has no name (the record then has no event name either) |
| `reason` | `reason` | the event names no reason (a failed raw-file landing does, and so does a failed PostgreSQL, MySQL or SQL Server run with the database-failed diagnostic: see [Destination failure steps](#destination-failure-steps), and a failed stream or sheet destination step), or the value is `null` |
| `error_code` | `error_code` | the event has none, or it is `null`: a run that did not fail |
| `pipeline_id` | `pipeline_id` | the event is not scoped to a pipeline |
| `run_id` | `run_id` | the event is not scoped to a run |
| `stream` | `stream` | the event is not per stream |
| `file_key` | `file_key` | the run did not stop in a raw-file landing, the key is not 1 to 256 bytes of printable ASCII (the event keeps no key then), or the key reaching the exporter is longer than 256 bytes (the attribute is dropped, the event is exported whole) |
| `step` | `step` | the event is not a failed run event |
| `component` | `component` | the event is not a failed run event |
| `trace_id`, `span_id` | `trace_id`, `span_id` | no valid span is active when the event is emitted |

A field that is `null`, a list or an object produces no attribute; the body keeps it as it is.
These values come from closed sets or are limited by the producer, and the redaction above
applies before any attribute is built: a quality result's newest timestamp and an `http_error`
header never become an attribute.

### Reading the log directly

Until a collector is in use, the stderr line is the place to read. Every field in the table above
is a top-level key, so `jq` is enough. A process also prints a few lines that are not JSON, so read
with `-R` and `fromjson?`:

```sh
# Failed runs, by reason and error code.
runnel run ... 2>&1 | jq -R -c 'fromjson? | select(.event == "runnel_run_terminal" and .state == "failed") | {run_id, pipeline_id, error_code, reason, component, step}'

# File landing failures, with the file that stopped them.
jq -R -c 'fromjson? | select(.reason != null and .file_key != null) | {run_id, stream, reason, file_key}' service.log

# Maintenance passes that failed or stopped early.
jq -R -c 'fromjson? | select(.event == "runnel_maintenance_pass" and (.errors > 0 or .stopped))' service.log
```

The pass event names each collector in `collectors`, so the collector that failed and why is one more
filter:

```sh
# The collector that failed in each maintenance pass, with its reason.
jq -R -c 'fromjson? | select(.event == "runnel_maintenance_pass") | {pipeline_id, stopped_by, failed: [.collectors[]? | select(.outcome != "completed") | {collector, outcome, reason}]} | select(.failed | length > 0)' service.log
```

Instrumented `runnel` and companion commands and tool calls also send an INFO completion record named
`runnel_command_finished` to OTLP when INFO passes the process level. It holds the bounded
`operation` and `outcome` fields (and `code` for a failed `runnel` command; for `runnel-mcp`, `tool.name` and `refusal.code`), alongside the envelope fields `event`, `message`,
`level`, `severity`, `trace_id` and `span_id`. Human-readable stderr and command results
remain on their existing channels.

## `runnel serve`: the child, the relay and the events of the service

`runnel serve` with one pipeline runs a `runnel run` child for each request and relays a closed set
of the child's stderr events to its own stderr. Hosted pipelines of a serve project run in the
service process and write their events themselves.

**What the child exports.** The child inherits the whole environment of the service. The service
removes only its own serve token variables (`RUNNEL_SERVE_AUTH_*` and `RUNNEL_TRANSFORM_SERVE_*`)
and sets `RUNNEL_LOG_LEVEL`, `RUNNEL_TRACEPARENT` and `RUNNEL_TRACESTATE` for that child. Every
`OTEL_EXPORTER_OTLP_*` variable and `OTEL_RESOURCE_ATTRIBUTES` therefore reaches the child, which
exports its own spans, metrics and logs; the service does not export the lines it relays a second
time. This was read in the code (`run_command` in `serve.rs` and `remove_serve_variables`); it was
not run against a collector.

**Known gap.** In single-pipeline mode the service starts its own metrics and traces only when a
maintenance block is configured; without one its `Telemetry` is disabled, so `runnel.serve.requests`
is not exported. The events the service writes itself reach the log export whenever the log
endpoint is set. `runnel.serve.requests` is not counted by the hosted pipelines of a serve project
yet: its routes answer through the same code, but the project's own telemetry is not passed to it.

**Relayed events.** The service forwards these events of a child: `runnel_run_lifecycle`,
`runnel_run_terminal`, `runnel_serve_backoff_skipped`, `runnel_insecure_transport`,
`runnel_run_progress`, `runnel_partition_retries`, `runnel_quality_checks`,
`runnel_schema_validation`, `runnel_schema_undeclared`, `runnel_schema_coerced`,
`runnel_stream_definition_changed`,
`runnel_run_budget_refused`, `runnel_run_dedup_refused`, `runnel_run_soft_stop`,
`runnel_run_no_progress`,
`runnel_child_window_partial`,
`runnel_iceberg_full_listing`,
`runnel_iceberg_publication_pending`, `runnel_events_publication`, `runnel_panic`,
`runnel_webhook_listening`, `runnel_webhook_counters`, `runnel_run_index_collection`,
`runnel_raw_folder_refused`, `runnel_flat_parts_publication_pending`,
`runnel_store_etag_unreadable`, `runnel_partition_states_evicted`,
`runnel_partition_state_budget_exceeded`, `runnel_cursor_beyond_ceiling`, `runnel_response_ignored`,
`runnel_file_retry`,
`runnel_secret_rotation_failed`, `runnel_telemetry_exporter_failed`,
`runnel_destination_retry`, `runnel_destination_cleanup_failed`, `runnel_step_failed`,
`runnel_enrich_stopped`, `runnel_enrich_warning`, `runnel_enrich_ledger_entry`,
`runnel_transform_serve_unauthorized`, `runnel_transform_serve_rejected` and
`runnel_transform_serve_receive_failed`. Any other event, and any line that is not JSON, is dropped.
The three enrich events and the three transform service events are on the list for a deployment that
writes them into a service's log; a `runnel run` child does not write them, because `runnel-enrich` and
`runnel-transform` are separate processes.

**Relayed fields.** A forwarded event keeps only fields on the closed list, and each value must have
its closed shape or the field is dropped (the event stays):

| Field | Kept when |
| --- | --- |
| `stream` | printable ASCII, 1 to 256 bytes; on every forwarded event |
| `history_error` | an object; keeps `failure` (a closed token) and the counts `segment_sequence`, `segments_verified`, `elapsed_ms` |
| `code`, `provider`, `operation`, `storage_class`, `stage`, `signal` | a closed token (`A-Z a-z 0-9 _ -`, up to 128 bytes) |
| `limit` | a closed token (as above) or an unsigned whole number: the budget events name the limit, the enrich stop counts it |
| `remedy`, `operator_action`, `warning` | printable ASCII, up to 512 bytes |
| `dedup_buffer_limit_bytes`, `deleted`, `failed`, `attempt`, `max_attempts`, `worker_errors`, `unresolved`, `oldest`, `state_bytes`, `limit_bytes`, `failures`, `items_lost`, `dropped`, `suppressed` | an unsigned whole number |
| `spill_configured` | a flag |
| `object` | printable ASCII, 1 to 256 bytes (an object path, never a URL) |
| `pointer` | a JSON pointer: starts with `/`, printable ASCII with no space, 1 to 256 bytes; only on `runnel_enrich_stopped` |
| `column` | printable ASCII with no space, 1 to 128 bytes; only on `runnel_enrich_stopped` |
| `count`, `needed` | an unsigned whole number; only on `runnel_enrich_stopped` |
| `field` | a JSON pointer, as `pointer` above; on the failed `runnel_run_terminal` and `runnel_run_lifecycle` events of a refused record |
| `record_ordinal` | an unsigned whole number; on the same events |

`unresolved`, `oldest`, `state_bytes`, `limit_bytes` and `warning` are kept only on the two
partition-state events; `signal`, `failures`, `items_lost`, `dropped` and `suppressed` only on
`runnel_telemetry_exporter_failed`; `pointer`, `column`, `count` and `needed` only on
`runnel_enrich_stopped` (`limit` is shared with the other events). On `runnel_store_etag_unreadable` the `reason` is kept when it is one of
`missing`, `weak` or `unknown form`. On every other event `reason` stays a closed token. A free-text
`reason`, such as the one of `runnel_raw_folder_refused`, is dropped. The fields of the existing
list (`run_id`, `pipeline_id`, `error_code`, `component`, `step`, `file_key` and the others) are
unchanged.

**Events through the shared emitter.** These events now pass the level filter and the log export
like every other event. Before, each was written straight to stderr and never exported.

| Event | Severity | Fields | When |
| --- | --- | --- | --- |
| `runnel_serve_listening` | `NOTICE` | `address`, `port` | `runnel serve` bound its listener, once per process; with `--port 0` it holds the port the system chose |
| `runnel_serve_unauthorized` | `WARNING` | `method`, `route`, `reason` (`token_rejected`), `suppressed` | a request failed the token check |
| `runnel_store_etag_unreadable` | `ERROR` | `provider`, `operation`, `object`, `reason` | an object store client refused an ETag; the line goes to the process's event sink, the one the run index warnings use |
| `runnel_panic` | `ERROR` | `event`, `level`, `message`, `panic_message`, `panic_payload`, `location`, `run_id`, `pipeline_id` | a panic; the stderr line is written first and always, then the event is exported when the log export is on |
| `runnel_serve_runtime_unavailable` | `ERROR` | `reason`, `pipeline_id`, `suppressed` | the service answered `500 runtime_unavailable` |
| `runnel_serve_busy` | `WARNING` | `reason`, `pipeline_id`, `suppressed` | the service answered `503 service_busy` |
| `runnel_serve_started` | `NOTICE` | `transform_version`, `pipelines`, `max_concurrent_runs` | `runnel serve` of a project (several pipelines) started its pipelines, once per process, before its listener takes requests |
| `runnel_serve_webhook_stopped` | `ERROR` | `reason` (`not_started`, `failing_in_a_row`), `error_code` (the diagnostic code the child gave, when it names one), `exit_code`, `failures_in_a_row` | the service of a webhook pipeline stopped restarting its listener child and ends: the child could not start (exit code 2 for the service) or failed 10 times in a row, each within a minute of its start (exit code 3). See [streaming webhooks](../reference/streaming-webhooks.md) |
| `runnel_serve_webhook_restart` | `NOTICE` | `exited_cleanly` (flag), `failures_in_a_row` | the service of a webhook pipeline started the `runnel run` child that holds the listener again after it ended (a session reached its maximum duration, or a run failed). The wait before the restart is 100 ms when `failures_in_a_row` is 0, and otherwise 2 seconds, doubling with each failure up to 30 seconds. While no child runs, the port refuses connections. The event that ends the restarts is `runnel_serve_webhook_stopped` ([streaming webhooks](../reference/streaming-webhooks.md)) |

`reason` of `runnel_serve_runtime_unavailable` is `handler_panicked` (a handler panicked or was
cancelled), `run_unavailable` (the child could not be started or its answer could not be read) or
`status_unavailable` (the `runnel status` child failed). `reason` of `runnel_serve_busy` is
`probe_pool_full`, `connection_limit`, `request_pool_full`, `status_pool_full` or `run_slots_full`;
`unspecified` appears for an answer a hosted pipeline built. `pipeline_id` is absent on a serve
project. The service assigns no request ID, so these events carry none. At most 5 events of each
kind are written per second; the next one carries `suppressed`, the number held back. The counter
counts every answer.

`runnel_serve_unauthorized` follows the level filter now: at `--log-level error` it is not written.

**Reading the service log.** With `jq` on the service's stderr:

```sh
# Every refused or unavailable answer, by reason.
jq -R -r 'fromjson? | select(.event=="runnel_serve_busy" or .event=="runnel_serve_runtime_unavailable") | [.event, .reason] | @tsv'

# A child's failed history read, with how far it got.
jq -R 'fromjson? | select(.event=="runnel_run_lifecycle" and .state=="failed" and .history_error) | {run_id, stream, error_code, history_error}'
```

### Terminal outcomes and start failures

The `state` of a `runnel_run_lifecycle` and a `runnel_run_terminal` event, and the `outcome` of
`runnel.runs`, `runnel.run.duration` and the `runnel.run` span, is one of:

| State | Severity | What it means |
| --- | --- | --- |
| `succeeded` | `INFO` | the run committed |
| `reused` | `INFO` | the idempotency key already had a stored outcome; the run did no work in this process |
| `idle` | `INFO` | the run found nothing new, released its lease and stored no record (see [run status](run-status-and-logs.md#runs-with-nothing-new)) |
| `failed` | `ERROR` | the run ended in a failure |
| `cancelled` | `ERROR` | a signal or the deadline stopped the run; the event carries no error object |
| `unknown` | `ERROR` | the commit pointer write may or may not have applied (`commit_outcome_unknown`); run again with the same idempotency key to converge |

`failed` and `unknown` events carry `component`, `step` and `diagnostic`, and the terminal event
carries `error` and `transport_kind`. An `unknown` outcome whose step no component noted reads
`component` `run` and `step` `unrecorded`, as a failed run does. `unknown` used to log at `INFO`
without these fields. The outcome of a hosted run counted by `runnel.serve.runs` is `succeeded`,
`failed` or `panicked`: `panicked` is a hosted run whose thread panicked, answered as `500
runtime_unavailable`; the panic itself is the `runnel_panic` event.

A command that cannot start ends with exit code `2` before any run exists, so no lifecycle or
terminal event describes it. It now writes one ERROR event, `runnel_run_start_failed`, and counts one
`runnel.start_failures` (`runnel-transform` and `runnel-enrich` count `runnel-transform.start_failures` and
`runnel-enrich.start_failures`) by a closed class:

| Event field | Value |
| --- | --- |
| `reason` | the class: `validation` (the document has diagnostics), `configuration`, `arguments` (idempotency key, deadline or `--max-runs`), `secrets`, `webhook`, `resources`, `environment` (no signal handler), `other` |
| `error_code` | the stable code printed on stderr (`deadline_invalid`, `RNL-RUN-MAX-RUNS-INVALID`, and so on); left out when it is not a safe token |
| `component`, `step` | `run`, `start` |
| `exit_code` | `2` |
| `run_id` | only when a run ID was already assigned |

No path, URL or document text is in the event or on the label. `pipeline_id` is present when the
pipeline document had loaded before the start failed (`runnel-transform` and `runnel-enrich` name it as soon as it
has), and absent when the failure came before that. A failed run is found by `runnel_run_terminal`, a refused start by
`runnel_run_start_failed`:

```sh
# Commands that could not start, by class and code.
jq -R -c 'fromjson? | select(.event == "runnel_run_start_failed") | {reason, error_code}' service.log

# Runs whose outcome is unknown, with the step that was noted.
jq -R -c 'fromjson? | select(.event == "runnel_run_terminal" and .state == "unknown") | {run_id, pipeline_id, error_code, component, step}' service.log
```

## Runnel signals

The root starts before runtime execution and ends after the final lifecycle event. Its start time
includes configuration loading. The summary supplies the load/execute intervals and final metrics.
In a `--max-runs` chain later runs reuse the configuration, so their `runnel.load` span is empty.

### Traces

| Name | Parent | Interval | Attributes |
| --- | --- | --- | --- |
| `runnel.run` | accepted incoming context, otherwise none | started to finished | `runnel.run_id`, `runnel.pipeline_id`, `runnel.destination`, `runnel.outcome`, `runnel.idempotency_key` (first 16 lowercase hex characters of SHA-256, never the raw key), `runnel.error_code` (only when present), `runnel.run.progress` (`false`) and `runnel.run.no_progress_streams` (how many streams) on a succeeded run that moved nothing though it could have. Status is Error when the outcome is `failed`, `cancelled` or `unknown`. |
| `runnel.load` | `runnel.run` | started to loaded | none |
| `runnel.execute` | `runnel.run` | loaded to finished | none |
| `runnel.claim`, `runnel.extract`, `runnel.commit` | `runnel.run` | existing object-run claim, source execution, and final commit boundaries | `reason` on `runnel.commit` when it fails: the closed code of the commit error, the same one the terminal event reports (for example `commit_concurrent_modification`, `lease_lost`, `storage_failed`). Status is Error when the claim is refused or lost, when the source execution fails or is cancelled, or when the final commit fails. |
| `runnel.commit.publish` | `runnel.run` | a registered destination's publication under its lease: the destination's own commit protocol, the control-pointer update included. An object-run commit has no such span: its pointer update is inside `runnel.commit`. | `reason` on failure: the closed outcome code of the failed publication. Status is Error when the publication fails. |
| `runnel.commit.finish_failed` | `runnel.run` | the write of the control pointer that records a failed or cancelled run, each attempt of it (a store failure is retried up to 3 times); `commit_failed` checkpoint fencing writes through the same path | `reason` on failure: the closed code of the failed write (`commit_concurrent_modification`, `lease_lost`, `storage_failed`, and so on). Status is Error when the write fails. |
| `runnel.maintenance.pass` | none (a tick is not a run) | one maintenance pass of `runnel serve`, from its start to its end. A skipped tick has no span. | `pipeline_id`, `outcome` (`completed`, `stopped`), `stopped_by` (`none`, `time_budget`, `object_limit`, `cancelled`, `error`). Status is Error when a collector failed. |
| `runnel.maintenance.collector` | `runnel.maintenance.pass` | one collector inside the pass, from when it began to when it ended; a collector the pass never started is an empty span at the moment it would have begun | `pipeline_id`, `collector` (`staging`, `run_index`, `flat_parts`, `files`), `outcome` (`completed`, `failed`, `not_attempted`), `listed`, `deleted`, and `reason` when it failed, stopped early or did not start (`history_deadline_exceeded`, `storage_failed`, `gc_object_limit_exceeded`, `budget_exhausted`, `cancelled`, `other`). Status is Error when the collector failed. |
| `runnel.request` | `runnel.run` | one HTTP transport attempt, through response headers for streaming bodies: a source request, one hop of a raw-file download, or one call to a token endpoint | `runnel.stream` (absent for a token call), `runnel.request.cause` (`dns`, `connect`, `tls`, `timeout`, `reset` or `other`, only on an attempt that got no answer), `runnel.request.purpose` (`file_download` or `token_endpoint`; absent on a source request), `http.request.method`, `http.response.status_code` when available. Status is Error for failed sends and HTTP responses of 400 or higher. |
| `runnel.sink.write` | `runnel.run` | one stream record batch delivered to the sink | `runnel.stream`, `runnel.record_count`. Status is Error when the sink rejects the batch. |
| `runnel.sink.finish` | `runnel.run` | object-run sink finalization, including deduplication when selected | Status is Error when finalization fails. |
| `runnel.file.land` | `runnel.run` | one file, from the lookup of its object to its outcome | `reason` when the file failed (the closed `FileReason` label, or the sink's `reason` for a refusal that stops the run). Status is Error when the file ends `failed` or the run stops. |
| `runnel.file.upload` | `runnel.run` | the streaming upload of one file's body | `reason` (the sink's closed label) on failure. Status is Error when the sink refuses the upload. |
| `runnel.file.seal` | `runnel.run` | recording the digest of an uploaded file | `reason` on failure. Status is Error when the seal fails. |
| `runnel.publish` | `runnel.run` | post-commit publication when selected | none |
| `runnel.streaming.batch` | `runnel.run` | collect one streaming batch | none |
| `runnel.<command path>` (the [command table](#runnel-commands) lists each name) | none | one `runnel` command that has no span of its own | `outcome` (`succeeded`, `failed`, `cancelled`), and `code` when it failed |
| `runnel.source.pull` | none | one `runnel source pull` command | `outcome` (`succeeded`, `failed`) |
| `runnel.repair.window` | `runnel.repair.run` | read a repair window and commit its progress when due | none |
| `runnel.repair.partition` | `runnel.repair.run` | read one partition of one window of a repair of a stream with partitions (Status is Error when the read fails) | none |
| `runnel.repair.merge` | `runnel.repair.run` | merge one window of an `append_deduped` repair into the committed view on an object store (Status is Error when the read or the merge fails) | none |
| `runnel.repair.replace` | `runnel.repair.run` | replace the period of one window of a `--dedup replace` repair on an object store: read the objects that hold its rows, rewrite the mixed ones, record, commit, and delete what the commit superseded (Status is Error when a step before the delete fails; a failed delete is deferred and does not fail the span) | none |
| `runnel.quality.check` | `runnel.run` | collect the quality decisions for a commit unit | none |
| `runnel.schema.drift` | `runnel.run` | record the drift policy decision, or the report of undeclared fields (`schema_drift.undeclared`) | none |
| `runnel.stream.definition_change` | `runnel.run` | record one stream that went on from state written under another definition of it, or whose stored cursor the run did not use (Status is Error for `refused`) | none |
| `runnel.schema.validate` | `runnel.run` | count what the run validated of its streams' records so far, at each commit unit and at the end of the run | none |
| `runnel.cdc.read` | `runnel.run` | read a change position range or initial snapshot | none |

`runnel.outcome` is `succeeded`, `failed`, `cancelled`, `reused`, `idle` or `unknown` (see
[Terminal outcomes and start failures](#terminal-outcomes-and-start-failures)).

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
| `runnel.runs` | counter | none | `outcome`, `destination`, `pipeline_id`, `error_class` |
| `runnel.records` | counter | none | `destination`, `pipeline_id` |
| `runnel.output.objects` | counter | none | `destination`, `pipeline_id` |
| `runnel.run.duration` | histogram | `s` | `outcome`, `destination`, `pipeline_id` |
| `runnel.memory.estimate.peak` | histogram | `By` | `destination`, `pipeline_id` |
| `runnel.process.rss.peak` | histogram | `By` | `destination`, `pipeline_id` |
| `runnel.destination.buffer.peak` | histogram | `By` | `destination`, `pipeline_id` |
| `runnel.http.requests` | counter | `{request}` | `pipeline_id`, `stream`, `status_class`; `cause` on a source attempt that got no answer; `purpose` on a file download or token call (see below) |
| `runnel.pages` | counter | `{page}` | `pipeline_id`, `stream`; one for each page a stream's windows and partitions read, whatever its records became (a parent stream's pages count under the parent's name) |
| `runnel.http.retries` | counter | `{request}` | `pipeline_id`, `stream`, `reason` |
| `runnel.http.backoff.seconds` | histogram | `s` | `pipeline_id`, `stream` |
| `runnel.http.request.duration` | histogram | `s` | `pipeline_id`, `stream`, `status_class`; `cause` on a source attempt that got no answer; `purpose` on a file download or token call |
| `runnel.files` | counter | `{file}` | `pipeline_id`, `stream`, `status`; `reason` on the series of a file that stopped the run (`status` `failed`) |
| `runnel.file.bytes` | counter | `By` | `pipeline_id`, `stream` |
| `runnel.file.attempts` | counter | `{attempt}` | `pipeline_id`, `stage` (`lookup`, `upload`, `seal`, `adopt`), `result` (`ok`, `retried`, `failed`) |
| `runnel.file.retries` | counter | `{retry}` | `pipeline_id`, `stage`, `storage_class` (`unauthenticated`, `forbidden`, `not_found`, `precondition`, `rate_limited`, `server`, `timeout`, `transport`, `other`) |
| `runnel.destination.retries` | counter | `{retry}` | `component` (the destination that repeats: `bigquery`, `iceberg`), `step` (`read`, `delete`, `insert_rows`, `request` for BigQuery; `catalog_request` for the Iceberg catalog's one repeat after a refused token), `reason` (see [Warehouse destinations](#warehouse-destinations)) |
| `runnel.destination.swallowed` | counter | `{failure}` | `component` (`snowflake`, `databricks`, `bigquery`), `step` (`finish_failed`, `drop_stage`, `pending_wait`, `tracking_write`, `cancel_statement`, `cleanup_staging`, `record_output_schema`), `reason` |
| `runnel.partition_retries` | counter | `{partition}` | `pipeline_id`, `stream`, `outcome` (`retried`, `landed_late`, `owed`, `postponed`, `dropped_retention`, `dropped_overflow`, `dropped_attempts`, `dropped_gone`, `dropped_disabled`; see [`partition_retry`](../architecture/survey-memos-retry-2026-11-21.md)) |
| `runnel.budget_group.requests` | counter | `{request}` | `budget_group` (see [shared request budgets](shared-request-budgets.md)) |
| `runnel.budget_group.waits` | counter | `{wait}` | `budget_group` |
| `runnel.budget_group.wait.duration` | counter | `s` | `budget_group` |
| `runnel.stream.freshness.lag` | gauge | `s` | `pipeline_id`, `stream` |
| `runnel.serve.starts` | counter | `{start}` | `pipeline_id`, `class`, `outcome` (`started`, `skipped_running`, `skipped_busy`, `skipped_backoff`, `coalesced`) |
| `runnel.serve.runs` | counter | `{run}` | `pipeline_id`, `outcome` (`succeeded`, `failed`, `panicked`) |
| `runnel.commit.conflicts` | counter | `{conflict}` | `pipeline_id`, `stage` (`claim`, `reserve`, `publish_rebase`) |
| `runnel.serve.requests` | counter | `{request}` | `outcome` (`ok`, `unauthorized`, `service_busy`, `shutting_down`, `runtime_unavailable`, `not_found`, `invalid_request`, `timeout`, `run_failed`, `other`) |
| `runnel.maintenance.passes` | counter | `{pass}` | `outcome` (`completed`, `stopped`, `skipped`), `pipeline_id` |
| `runnel.maintenance.skipped` | counter | `{tick}` | `pipeline_id` (one per tick skipped because a run held a slot) |
| `runnel.maintenance.objects.listed` | counter | `{object}` | `pipeline_id` |
| `runnel.maintenance.objects.deleted` | counter | `{object}` | `pipeline_id` |
| `runnel.maintenance.deleted.bytes` | counter | `By` | `pipeline_id` |
| `runnel.maintenance.errors` | counter | `{error}` | `pipeline_id` |
| `runnel.maintenance.duration` | histogram | `s` | `outcome`, `pipeline_id` |
| `runnel.maintenance.collector.failures` | counter | `{failure}` | `pipeline_id`, `collector` (`staging`, `run_index`, `flat_parts`, `files`), `reason` (`history_deadline_exceeded`, `storage_failed`, `gc_object_limit_exceeded`, `budget_exhausted`, `cancelled`, `other`) |
| `runnel.maintenance.collector.not_attempted` | counter | `{collector}` | `pipeline_id`, `collector` |
| `runnel.maintenance.last_success` | gauge | `s` | `pipeline_id` (unix time of the last pass that ran to its end with no failure) |
| `runnel.maintenance.ended` | counter | `{thread}` | `pipeline_id`, `reason` (`shutdown`, `panic`) |
| `runnel.streaming.batches` | counter | `{batch}` | `pipeline_id` |
| `runnel.streaming.batch.records` | histogram | `{record}` | `pipeline_id` |
| `runnel.streaming.batch.window.duration` | histogram | `s` | `pipeline_id` |
| `runnel.streaming.batch.commit.lag` | histogram | `s` | `pipeline_id` |
| `runnel.streaming.reconnects` | counter | `{reconnect}` | `pipeline_id` |
| `runnel.telemetry.export.failures` | counter | `{export}` | `signal` (`traces`, `metrics`, `logs`), `reason` (`timeout`, `already_shutdown`, `other`) |
| `runnel.telemetry.export.items_lost` | counter | `{item}` | `signal` (spans or log records in the batches of failed exports; a metrics export has no count) |
| `runnel.telemetry.queue.dropped` | counter | `{item}` | `signal` (`logs` or `traces`; log records or spans the export queue dropped, a lower bound until the queue drains) |
| `runnel.commands` | counter | `{command}` | `operation` (every name of the [command table](#runnel-commands), and `runnel.source.pull`), `outcome`, and for a failed command also `code`: the `RNL-SOURCE-PULL-*` code (a closed set) for `runnel.source.pull`, the exit code by name for every other command (`exit_failure` for 1, `not_started` for 2, `run_failed` for 3, `usage` for 64, `retry_later` for 75, `exit_other`); a cancelled command (exit code 4) has no `code` |
| `runnel.repair.windows` | counter | `{window}` | `pipeline_id` |
| `runnel.repair.rows` | counter | `{row}` | `pipeline_id` |
| `runnel.repair.rows_removed` | counter | `{row}` | `pipeline_id` (the rows of the period that a `--dedup replace` commit removed from the view) |
| `runnel.repair.objects_deleted` | counter | `{object}` | `pipeline_id` (the objects deleted after the commit that removed them from the view) |
| `runnel.repair.replace.failures` | counter | `{failure}` | `pipeline_id`, `step` (`read`, `rewrite`, `record`, `commit`, `delete`) |
| `runnel.repair.replace.kept` | counter | `{window}` | `pipeline_id` (the windows of a `--dedup replace` repair whose source read returned no rows, so their period was kept) |
| `runnel.repair.partitions` | counter | `{partition}` | `pipeline_id`, `outcome` (`read`, `stopped`, `no_live_cursor`, `before_range`): the partitions a repair run passed, by what it did with each: read in every window it took, stopped before the windows that were left, or skipped. No partition key or value is a label. |
| `runnel.quality.checks` | counter | `{check}` | `pipeline_id`, `check` (`min_records`, `not_null`, `freshness`, `valid_records`), `result` (`passed`, `warned`, `failed`) |
| `runnel.schema.drift` | counter | `{change}` | `pipeline_id`, `classification` (`additive`, `removal`, `widening`, `breaking`, `undeclared`), `decision` (`applied`, `refused`, `reported`) |
| `runnel.stream.definition_changes` | counter | `{stream}` | `pipeline_id`, `cursor` (`unchanged`, `compatible`, `changed_continued`, `changed_restarted`, `refused`): the streams that went on from state written under another definition of them, by what the run did about the stored cursor; `refused` is a stored cursor of another `source_identity`, which the run does not use. No stream name, field name or value is a label. |
| `runnel.schema.records` | counter | `{record}` | `pipeline_id`, `outcome` (`valid`, `mismatch`): the records judged against the stream's declared schema. No stream or field name is a label. |
| `runnel.schema.field_changes` | counter | `{field}` | `pipeline_id`, `change_type` (`nulled`, `coerced`), `reason_type` (`type_mismatch`): the values the mapper wrote as null because their JSON type is not the column's (`nulled`), and the values `schema_normalization: default` converted to the column's type (`coerced`). |
| `runnel.cdc.records` | counter | `{record}` | `pipeline_id`, `operation` (`read`, `insert`, `update`, `delete`, `truncate`) |
| `runnel.cdc.lag` | histogram | `s` | `pipeline_id`, `operation` (`insert`, `update`, `delete`, `truncate` when a position timestamp is available) |
| `runnel.start_failures` | counter | `{failure}` | `class` (`validation`, `configuration`, `arguments`, `secrets`, `webhook`, `resources`, `environment`, `other`); a refused `source pull` counts here too, as `arguments`, `environment` (network, answer, hash or a manifest this binary cannot load), `resources` (write) or `other` |
| `runnel.partition_states.evicted` | counter | `{state}` | `pipeline_id`, `reason` (`unresolved`, `oldest`) |
| `runnel.cursor.beyond_ceiling.records` | counter | `{record}` | `pipeline_id`, `action` (`clamp`, `drop`, `fail`) |
| `runnel.run.soft_stop` | counter | `{stream}` | `pipeline_id` (one per stream that stopped opening request windows at the run's soft stop; see [Soft stop](#soft-stop)) |
| `runnel.run.no_progress` | counter | `{stream}` | `pipeline_id`, `reason` (`stepped_window`, `parent_window`) (one per stream of a succeeded run that advanced no cursor and wrote no record though it could have; see [A run that moved nothing](#a-run-that-moved-nothing)) |
| `runnel.child.window.partial` | counter | `{window}` | `pipeline_id` (one per parent window a child stream committed only in part; see [Partial parent windows](#partial-parent-windows)) |
| `runnel.responses.ignored` | counter | `{response}` | `pipeline_id`, `status_class` (`1xx`, `2xx`, `3xx`, `4xx`, `5xx`, `other`), `position` (`first_page`, `later_page`) |
| `runnel.secret.fetches` | counter | `{fetch}` | `class` (`ok`, `denied`, `not_found`, `deadline`, `unavailable`, `invalid`) |

Streaming batch samples are recorded when the session confirms the commit. Window duration
runs from the first record to batch closure, and commit lag runs from the first record to
confirmation. Reconnects count attempts after the initial connection attempt. Repair counters
count committed windows and rows added, including progress committed for empty windows. Change
capture counts admitted source changes. Lag uses the source position time when present, clamped
at zero for future timestamps. Initial snapshots have no position-lag sample.

- `error_class` of `runnel.runs` is the outcome code the run reported, when it is one of the closed list
  below, `other` for any other code (a registered diagnostic code of a destination, for one), and `none`
  for a run that reported no code. It is the same value as `error_code` of the terminal event, so a
  failed run found in the counter is found in the log by that value. `runnel.run.duration` does not carry it.
- `runnel.commit.conflicts` counts control-pointer writes that lost to another writer, by the stage that
  lost them: `claim` (the run's claim of the pipeline lease, including a claim that then found the
  pipeline held by another run), `reserve` (the reservation of record metadata) and `publish_rebase`
  (the final publication found the pointer moved and rebased onto it). A conflict is not a failure by
  itself: a `publish_rebase` usually ends in a successful commit. A steady rate points at two processes
  writing the same pipeline. Only `pipeline_id` and `stage` are labels; nothing from a source is.
- `runnel.files` counts raw file landing results by status. `runnel.file.bytes` counts bytes
  written to the destination for those files. A file whose landing stops the run is counted under
  `status="failed"` with its closed `reason` before the run ends; the files of a page that never
  finished are not counted otherwise. `runnel.file.attempts` and `runnel.file.retries` are described
  under [File landing signals](#file-landing-signals).
- `runnel.partition_states.evicted` counts the per-partition cursor entries a run evicted to keep a
  stream's state within its 64 KiB bound (see [Cursor state evictions](#cursor-state-evictions)).
  No stream, partition key or cursor value is a label.
- `runnel.cursor.beyond_ceiling.records` counts the records of a datetime cursor dated after its
  ceiling, by what the stream did with them (see [Cursor ceiling](#cursor-ceiling)). No date, stream
  or value of the source is a label.
- `runnel.responses.ignored` counts the responses an `ignore` rule dropped, by the class of their
  status and by whether the read had started paginating (see [Ignored responses](#ignored-responses)).
  No stream, partition key or response value is a label.
- `runnel.secret.fetches` counts each read of a secret by `class`: `ok` or why it failed (see
  [Secret and credential signals](#secret-and-credential-signals)). No reference, secret name, path,
  version or value is a label, and the counter has no `pipeline_id`.
- `runnel.serve.starts` counts admission outcomes for hosted pipeline ticks, requests, and
  follow-ups. `runnel.serve.runs` counts completed hosted runs by terminal outcome.
  `runnel.serve.requests` counts every request a service of one pipeline answered, by the closed
  outcome of its status and code; nothing a request carried is a label. See
  [the serve relay](#runnel-serve-the-child-the-relay-and-the-events-of-the-service).
- The `runnel.maintenance.*` instruments come from the maintenance tick of `runnel serve`, not from a run;
  see [automatic maintenance](automatic-maintenance.md).
- `runnel.maintenance.collector.failures` counts a collector that failed, once per pass, by the closed
  `reason` of its failure. `runnel.maintenance.collector.not_attempted` counts a collector the pass never
  started because the budget or a shutdown ended it first. `runnel.maintenance.last_success` is the unix
  time of the last pass that finished every collector with no failure: alert when `time() - last_success`
  is larger than a few intervals. `runnel.maintenance.ended` counts the end of the tick thread; a `panic`
  means the service no longer collects until it restarts. `runnel.maintenance.skipped` counts each tick
  skipped because a run held a slot; `runnel.maintenance.passes{outcome="skipped"}` counts the same ticks.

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

D-09: stream names are included with a bound per pipeline and a hard maximum. Each pipeline keeps
the first 64 distinct stream names it reports; every later name of that pipeline is exported as
`other`, and a name seen before keeps its label. A pipeline counts its own streams only, so one
wide pipeline does not push the streams of another into `other`. The hard maximum is 512 stream
labels over all pipelines of the process: once they are used, a name not yet seen reports as `other`
whatever its pipeline. The overflow bucket is additional to the retained names. The same registry
is shared by all stream instruments, runs and telemetry providers in a process. No URLs, hosts,
headers, query strings, error text or record data enter the request observer port.

`pipeline_id` is the pipeline's own identifier from its configuration. It is on `runnel.http.*`,
`runnel.files`, `runnel.file.bytes`, `runnel.partition_retries`, `runnel.stream.freshness.lag` and
on the streaming, repair, quality, schema drift and CDC instruments above. A run that reports
through a context that names no pipeline (a command that is not a run of one pipeline) exports
those series without the label.

#### Downloads and token calls in the request series

Two kinds of request that are not source requests count in the same two series, `runnel.http.requests` and `runnel.http.request.duration`, and are told apart by the closed label `purpose`. A series without `purpose` is a source request, as before, so existing queries keep their meaning.

| `purpose` | What it counts | `stream` |
| --- | --- | --- |
| `file_download` | One request of a raw-file download: the first request and each redirect hop of one attempt, so a file that is retried or redirected counts more than once. | the stream the file belongs to (same cap and `other` as above) |
| `token_endpoint` | One attempt at a token endpoint: an OAuth grant or refresh, or a session login. A retried call counts for each attempt. | absent (a token belongs to the run, not to a stream) |

`status_class` is `2xx`, `3xx`, `4xx`, `5xx` or `transport_error`; a call that got no answer (a timeout, a refused connection) is `transport_error`. The duration is the time to the response headers, the same as for a streaming source request; the body of a download is not in it. The span of each request is `runnel.request` with the `runnel.request.purpose` attribute. A source attempt that got no answer carries one more closed value, `cause` on both series (`status_class` stays `transport_error`) and `runnel.request.cause` on the span: `dns` (the name did not resolve), `connect` (the connection was refused or could not open), `tls` (the TLS handshake or session failed, a certificate refusal aside), `timeout`, `reset` (an open connection was reset or cut off) or `other`. The cause comes from the type of the client's error and never from its text; a file download or token call carries it on its span only. No URL, host, header, query, body, file name or token is in any of these values. These requests add no log event and no log field: a download that fails ends the file with its closed `reason` (event `runnel_file_retry` for the sink's repeats, `runnel.files{status="failed", reason}`) and a token call that fails ends the run with its `http_error` fields, both as before, so the log line is still the place to read why. The series and spans say how often and how slowly, and which class of answer came back.

```promql
# Download answers by class, and the error rate of the token endpoint.
sum by (stream, status_class) (rate(runnel_http_requests_total{purpose="file_download"}[5m]))
sum(rate(runnel_http_requests_total{purpose="token_endpoint", status_class!="2xx"}[5m]))
```

For a collector that maps dots to underscores, example PromQL queries are
`sum by (pipeline_id, stream, status_class) (rate(runnel_http_requests_total[5m]))` for attempt rates and
`sum by (stream, reason) (rate(runnel_http_retries_total[5m]))` for retry rates. Use the names
and temporality conversion supplied by the collector's metric mapping. The query
`max by (pipeline_id, stream) (runnel_stream_freshness_lag)` shows the most recent freshness lag
under that mapping.

### Maintenance events

The maintenance tick writes these lines to stderr (the log is the reading path, see
[automatic maintenance](automatic-maintenance.md#logs-and-metrics)). Every field below is a top-level key of the
line.

| Event | Severity | Fields |
| --- | --- | --- |
| `runnel_maintenance_pass` | `INFO`; `WARNING` when `errors` is above zero, a collector failed or `stopped` is true | `pipeline_id`, `objects_listed`, `objects_deleted`, `bytes_deleted`, `errors`, `stopped`, `stopped_by` (`none`, `time_budget`, `object_limit`, `cancelled`, `error`), `collectors`, `skipped_since_last_pass`, `duration_ms` |
| `runnel_maintenance_skipped` | `INFO` for the first and second skip in a row, `WARNING` from the third | `pipeline_id`, `reason` (`run_active`), `consecutive_skips`, `interval_seconds` |
| `runnel_maintenance_ended` | `ERROR` | `pipeline_id`, `reason` (`panic`) |
| `runnel_maintenance_unavailable` | `WARNING` | none (the tick thread could not start) |

`collectors` has one entry per collector that applies to the pipeline, in the order they run, each with
`collector`, `outcome` (`completed`, `failed`, `not_attempted`), `listed`, `deleted` and, when the collector
failed, stopped early or did not start, `reason`. A collector that failed as a whole (staging, run index, flat
parts or files) reports the objects its listing held before the failure as `listed` (so `objects_listed` of
the pass is no longer `0` for a listing that ran out its time part way), and `0` when it failed before the
first object. The staging collection of the Amazon S3 and Azure Blob Storage destinations counts the same way.

A tick is skipped while a run of the service holds a run slot. One skip is normal; a run that outlasts
several intervals, or a service that has no free time between runs, skips every tick and nothing is
collected. `consecutive_skips` counts the ticks skipped in a row, including the one the event reports, and
`interval_seconds` is the configured tick interval, so `consecutive_skips * interval_seconds` is how long
the pass has been missing. The count resets when a pass runs, and the next `runnel_maintenance_pass` carries
`skipped_since_last_pass` with the number of ticks skipped since the previous pass (0 when none), so a gap
shows even when the skip events were not kept. To list the skips that reached `WARNING`:

```sh
jq -R -c 'fromjson? | select(.event == "runnel_maintenance_skipped" and .severity == "WARNING") | {pipeline_id, consecutive_skips, interval_seconds}' service.log
```

On Cloud Run an instance whose CPU is throttled outside requests also misses ticks; the setting that
prevents it (always-on CPU or a minimum instance) is in
[automatic maintenance](automatic-maintenance.md#what-a-tick-does).

### Cursor state evictions

A stream that tracks its cursor per partition keeps one entry per partition in its state, and the
state is held to 64 KiB (`MAX_CURSOR_STATE_BYTES`). Past the bound a run evicts entries, and two
events and one counter say what happened. The events are printed on stderr like the others, with
every field below as a top-level key of the JSON line (read them with `jq`), and are exported to
OTLP at the levels the process passes.

| Event | Severity | Fields |
| --- | --- | --- |
| `runnel_partition_states_evicted` | WARNING | `run_id`, `pipeline_id`, `stream` (the stream's name, when known), `stream_index`, `stream_sha256`, `unresolved`, `oldest`, `state_bytes`, `limit_bytes`, `warning` |
| `runnel_partition_state_budget_exceeded` | ERROR | `run_id`, `pipeline_id`, `stream`, `stream_index`, `stream_sha256`, `state_bytes`, `limit_bytes`, `warning` |

- `runnel_partition_states_evicted` is one event per stream that evicted something, after a
  successful extraction. `unresolved` counts entries of partitions the run did not resolve (gone from
  the parent); `oldest` counts entries of resolved partitions with the oldest cursor, dropped when
  the unresolved ones were not enough. `state_bytes` is the size of the state that was kept, and
  `limit_bytes` the bound. The counter `runnel.partition_states.evicted` adds the same two counts
  under `reason` `unresolved` and `oldest`. The older WARNING `runnel_run_progress` with
  `partition_states_evicted` is unchanged.
- `runnel_partition_state_budget_exceeded` is emitted when the run fails because the state cannot
  fit: a single cursor value is larger than the bound, or what must be kept (the partition being
  read and a parent's cursor) is. `state_bytes` is the size that did not fit. The run's outcome
  stays `execution_failed`; a `runnel_run_budget_refused` event with `limit` `unknown` may follow it.

**What to do.** An evicted partition is read again from the start date when it returns, so plain
`append` can hold repeated rows (see [delivery guarantees](../reference/delivery-guarantees.md)).
Evicting `unresolved` entries can drop a cursor the run still needs; `oldest` entries are the ones
least likely to come back soon. In both cases fewer partitions must be tracked at once: narrow
`incremental.step`, or split the stream. Use `append_deduped` with stable primary keys when repeats
must collapse. Runnel does not change what it evicts or in which order.

No partition identifier or cursor value is in an event or on a label.

### Cursor ceiling

A datetime cursor does not move past its ceiling: the earlier of the window end (`incremental.end`,
the run's clock when it is not set) and the run's clock. A record dated after it, such as one dated in
2099 or one carrying a sentinel such as `9999-12-31`, would otherwise move the committed cursor, and
every later run would ask for data from that date and skip the real data in between. The key
`incremental.beyond` says what the stream does with such a record: `clamp` (the default) delivers
it and stops the cursor at the ceiling, `drop` discards it, `fail` fails the run with
`RNL-EXECUTION-CURSOR-BEYOND-CEILING`, and `allow` keeps the cursor following the record, as before
the ceiling existed. Only a datetime cursor has a ceiling.

| Event | Severity | Fields |
| --- | --- | --- |
| `runnel_cursor_beyond_ceiling` | WARNING (`clamp`, `drop`), ERROR (`fail`) | `run_id`, `pipeline_id`, `stream` (the stream's name, when known), `stream_index`, `stream_sha256`, `action`, `records`, `ceiling`, `observed_max`, `warning`, and `code` for `fail` |

- The event is one per stream after a successful extraction (`clamp`, `drop`), and one before the
  failure (`fail`). `records` counts the records dated after the ceiling, `ceiling` is the ceiling and
  `observed_max` the latest date any of them carried, both as UTC RFC 3339 times. The counter
  `runnel.cursor.beyond_ceiling.records` adds `records` under the same `action`.
- With `clamp` and `write_mode: append`, a record dated after the ceiling is delivered again by
  each run until the ceiling reaches its date. Use `drop` to discard it, or `append_deduped` with
  stable primary keys to collapse the repeats.

**What to do.** If the dates are real, set `incremental.end` to the real end of the data or choose
`clamp`. If the source puts sentinel or wrong dates in the cursor field, `drop` discards them, and
`fail` stops the run so the source is fixed first.

### Repair replace

A repair with `--dedup replace` on an object store writes the window, commits one swap of the view
and only then deletes the objects the swap removed from it (see
[Repair](../reference/repair.md#replacing-the-period)). Its four events are written to the process
log, and carry no row, no key and no object name.

| Event | Severity | Fields |
| --- | --- | --- |
| `runnel_repair_replace_failed` | ERROR | `pipeline_id`, `repair_id`, `step` (`read`, `rewrite`, `record`, `commit`), `code` |
| `runnel_repair_replace_deferred` | WARNING | `pipeline_id`, `repair_id`, `reason` (`storage_failed`, `no_time`), `operator_action` |
| `runnel_repair_replace_kept` | WARNING | `pipeline_id`, `repair_id`, `reason` (`source_returned_no_rows`) |
| `runnel_repair_replace_settled` | INFO | `pipeline_id`, `repair_id`, `deleted`, `already_gone`, `still_in_view` |

- A failed event means the window committed nothing and deleted nothing. The counter
  `runnel.repair.replace.failures` adds one under the same `step`, and the span
  `runnel.repair.replace` ends with Status Error.
- A deferred event means the swap landed and the delete did not: the superseded objects stay in the
  repair's record (`pipelines/<id>/repair-superseded.json`) until the next `repair run` of the
  pipeline or `repair abandon` deletes them. The counter adds one under `step` `delete`.
- A kept event means the source read of the window succeeded and returned no rows: the period was kept as it is, nothing was deleted, and the counter `runnel.repair.replace.kept` adds one. The span `runnel.repair.replace` ends with Status Ok. A repair never empties a period because the source answered with nothing.
- A settled event is the completion of that delete, after the commit or at the start of a later run.
  `runnel.repair.objects_deleted` adds `deleted`, and `runnel.repair.rows_removed` adds the rows of the
  period that each commit removed.

### Soft stop

A run that has used the share of its deadline `limits.soft_stop` names (0.8 by default) opens no new
request window of a stream that reads datetime windows. The run keeps the windows it read in full, ends the
stream at the end of the last of them and succeeds with `windows_remaining: true`; the next run
continues from there. One event and one counter say that it happened, once per stream that stopped.

| Event | Severity | Fields |
| --- | --- | --- |
| `runnel_run_soft_stop` | INFO | `run_id`, `pipeline_id`, `stream` (the stream's name, when known), `stream_index`, `stream_sha256`, `elapsed_seconds`, `windows_left`, `windows_remaining` (always `true`) |

- `windows_left` counts the windows the stream had queued and did not open, at least: a stream that also
  holds back windows beyond `limits.max_partitions` leaves those too. The counter
  `runnel.run.soft_stop` adds one per stream, under `pipeline_id`.
- It is not a failure. The run's terminal event is `succeeded` and `windows_remaining` is in its record.
  A pipeline that soft stops on every run does not catch up in one run per interval: raise
  `limits.deadline_seconds`, widen `incremental.step` so a window carries more, or run with
  `--max-runs` so one process chains the runs.
- To read to the deadline as before, set `limits.soft_stop` to `1`.

### A run that moved nothing

A run ends `succeeded` when its source answered and its destination committed, even when it advanced no cursor
and wrote no record. For a stream that has caught up that is the normal idle run. For a stream whose window the
run cannot finish, or whose parent never closes its window, it repeats on every run and used to say nothing.
A run now says so in its result (`progress: false`, see [Run output](../reference/cli.md#run-output)) and,
when a stream could have moved, in one event and one counter. The run still exits 0.

| Event | Severity | Fields |
| --- | --- | --- |
| `runnel_run_no_progress` | WARNING | `run_id`, `pipeline_id`, `stream`, `reason` (`stepped_window` or `parent_window`), `code` (`RNL-RUN-NO-PROGRESS`) |

- One event for each such stream. A stream that is `caught_up` (its stepped cursor is within one step of the
  run's clock, or it has no step and no stepped parent) writes none: a pipeline that runs every 30 seconds
  against a quiet source would otherwise warn 2,880 times a day.
- The counter `runnel.run.no_progress` adds one for each stream, under `pipeline_id` and `reason`. The span
  `runnel.run` carries `runnel.run.progress=false` and `runnel.run.no_progress_streams`.
- `stepped_window` means the stream's cursor lags the clock by more than its `incremental.step` and the run
  moved it nowhere: its window may be larger than the run can finish. Shorten `step` or raise
  `limits.deadline_seconds`. `parent_window` means a stream reads a parent whose cursor is stepped: do the same
  for the parent. The estimate of a calendar-month step is 31 days a month, so a monthly cursor within 31 days
  of the clock counts as caught up.
- `runnel status` lists, for each stream, the run that last committed it and when that run finished
  (`streams[].last_progress_at`). A stream whose time stays old while runs succeed moves nothing.
- A run that commits stores its assessment in its run record as `run_progress`; `runnel inspect --file`,
  `runnel status --run` and a stored outcome returned for the same key show it. An idle run stores no
  record, and a record written before the field has none: that is unknown, never `progress: false`. The
  event, the counter and the span attributes above are written by the run itself, so they cover the runs
  that store nothing. Only the object-store destinations store it so far; a destination that keeps a record of its own (a table, a topic or a sheet) does not.

No cursor value, window bound or record is in the event or on a label.

### Partial parent windows

A child stream read once per record of an incremental parent reads one parent window after the
other and commits each when all its partitions are read. A run that must stop before the window
closes (it used the share of its deadline `limits.soft_stop` names, or its deadline, requests, pages
or records are spent) stops between two partitions and commits the ones it read in full: the child's
cursor keeps the parent's cursor where it was and records how far the window got. The next run reads
the rest of the window and never reads a committed partition again. The run succeeds with
`windows_remaining: true`. A child that stops between two windows is a soft stop (event
`runnel_run_soft_stop`).

| Event | Severity | Fields |
| --- | --- | --- |
| `runnel_child_window_partial` | WARNING | `run_id`, `pipeline_id`, `stream` (the stream's name, when known), `stream_index`, `stream_sha256`, `elapsed_seconds`, `partitions_committed` (the window's partitions done, this run's and earlier runs'), `partitions_remaining`, `windows_remaining` (always `true`) |

- The counter `runnel.child.window.partial` adds one per window committed in part, under `pipeline_id`.
- A window too long for one run is read to its end over several runs, each committing what it read.
  If every run commits only a few partitions, raise `limits.deadline_seconds` or `partitions.concurrency`,
  or narrow the parent's `incremental.step`.
- A limit crossed inside one partition is a failure, not a partial window: the run ends as before and
  the partition is read again.

No cursor value, window bound or partition key is in the event or on a label.

### Ignored responses

A `retry.rules` entry with the action `ignore` drops a response that is not a page: the read of
that partition or window gives no record and the stream moves on. When the response is the first of the read, the partition or window is skipped with no
sign in the data. A parent that answers 404 for good stays missing, and without a signal that is
invisible. One event and one counter now say it. A `304 Not Modified` answered to a conditional
request is not counted: it is `not_modified` in the report.

| Event | Severity | Fields |
| --- | --- | --- |
| `runnel_response_ignored` | WARNING | `run_id`, `pipeline_id`, `stream` (the stream's name, when known), `stream_index`, `stream_sha256`, `status_class` (`1xx` to `5xx`, or `other`), `position` (`first_page`, `later_page`), `count`, `warning` |

- With `position` `first_page` it is one event for each stream and status class, after a successful
  extraction, and `count` is how many partitions or windows of the stream that class skipped. The
  report of the run (`--json`) carries the total as `ignored_responses`, left out when it is zero.
- With `position` `later_page` the read had started paginating, so it is incomplete and the run
  fails with `RNL-EXECUTION-INCOMPLETE-PAGINATION`. The event is written at once, with `count` 1, so
  it is there for a run that fails. A read done by a parallel worker has no sink of its own to
  write it, so that event is not written; the failing run still reports the code
  `RNL-EXECUTION-INCOMPLETE-PAGINATION`.
- The counter `runnel.responses.ignored` (`{response}`) carries the labels `pipeline_id`,
  `status_class` and `position`, and adds the same counts. No stream, partition key or response
  value is a label.

**What to do.** A `first_page` event with a class of `4xx` on a stream that fans out over a parent
means some parents answered an error the manifest chose to ignore. Check whether those parents are
gone for good (then drop them from the parent) or the manifest hides a real failure (then stop
ignoring that status). The data of the skipped partitions is not read until the source answers.

### Commit failure classes

A run that fails in the commit protocol reports one closed outcome code as `error_code` in the
`runnel_run_terminal` and `runnel_run_lifecycle` events, in the `--json` result and in the
`runnel.error_code` attribute of the `runnel.run` span. Three causes that all read `commit_failed`
before now have their own code:

| Cause | Code before | Code now | What to do |
| --- | --- | --- | --- |
| The control pointer changed under the write: another writer committed first and the run could not rebase | `commit_failed` | `commit_concurrent_modification` | Run again. If it repeats, look for a second process that writes the same pipeline (`runnel.commit.conflicts` by `stage` shows where it loses). |
| The stored cursor state of the pipeline would exceed its size limit | `commit_failed` | `commit_cursor_state_too_large` | Narrow `incremental.step` or split the stream so fewer partitions are tracked; see [`runnel_run_progress`](run-status-and-logs.md). |
| The control pointer would exceed its size limit | `commit_failed` | `commit_pointer_too_large` | Reduce the streams or retained history of the pipeline; see the [commit pointer archive](commit-pointer-archive.md). A run whose cursor states cannot fit is refused at the `preflight` step, before its first request, and standard error names the largest states. |

`commit_failed` stays the code of every other commit failure (an invalid prepared output, for one).
The terminal record the run stores keeps `commit_failed` for these three causes, so a later `runnel
status` or a replay of the same idempotency key reports `commit_failed`; the new codes are what the
run itself reports. A failure to reserve record metadata still ends the run as a lost lease, and it
names its class in the `diagnostic` field of the failed event (`component: commit`, `step:
reserve`) instead of dropping it.

The values `error_class` of `runnel.runs` takes are `none`, `other` and these codes:
`cancelled`, `execution_failed`, `commit_failed`, `commit_concurrent_modification`,
`commit_cursor_state_too_large`, `commit_pointer_too_large`, `commit_outcome_unknown`, `lease_lost`,
`pipeline_active`, `control_state_invalid`, `storage_failed`, `lease_policy_invalid`,
`history_deadline_exceeded`, `gc_object_limit_exceeded`,
`adapter_not_compiled`, `run_index_unavailable`,
`view_materialization_limit_exceeded`, `source_adapter_unavailable`,
`destination_adapter_unavailable`, `destination_invalid`, `empty_overwrite_rejected` and
`terminal_outcome_mismatch`.

A run that stops on a record the mapper refuses ends with that refusal's own code, one of the
`RNL-MAPPING-*` codes of the [diagnostics reference](../reference/diagnostics.md), instead of
`execution_failed`: its `runnel_run_terminal` event carries it as `error_code`, the run record stores
it, and `runnel.runs` counts it under `error_class` `other` with the span attribute
`runnel.error_code`. The failed `runnel_run_terminal` and `runnel_run_lifecycle` events of that run
also say where it stopped: `stream` (the stream's name), `field` (the JSON pointer of the column
the refusal names, made of schema property names and array indices, at most 256 bytes; absent when
the whole record is refused) and `record_ordinal` (the record's zero-based position in its stream).
Never the value: a pointer that is not printable ASCII is left out. The same three are on the
`Failure:` line of the text output.

### File landing signals

A pipeline that lands raw files (a stream with a `files` block) says each call to the object store,
each repeat of a call and the class of an answer that failed. Nothing in this section holds a file
name, a URL or provider text; `file_key` is the one free value, only in logs, and only when it is
1 to 256 bytes of printable ASCII.

| Label | Values |
| --- | --- |
| `stage` | `lookup` (the check for an object at the file's name), `upload` (the streaming upload; `create` and `replace_empty`; repeated for four classes), `seal` (recording the digest on the uploaded object), `adopt` (reusing an object that exists: marking it young again, or hashing it by a bounded read) |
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
- The upload (`create` and `replace_empty`) is repeated by the Cloud Storage sink, on top of the
  storage client's own retries, only when the store's answer has the class `rate_limited`,
  `server`, `timeout` or `transport`. `unauthenticated`, `forbidden`, `not_found`, `precondition`
  and `other` end the upload at once, and so does an error of the source body. It is repeated up to
  three times, after pauses of 100, 200 and 400 ms (the same as every other call of the sink), so
  `max_attempts` is 4. Every repeat is one `runnel_file_retry` with `stage="upload"`, one
  `runnel.file.retries{stage="upload", storage_class}` and one
  `runnel.file.attempts{stage="upload", result="retried"}`; the call's end is `ok` or `failed` as
  before. All the tries together share the time left for the file (`files.timeout`): a repeat that
  would not fit is not made, and each repeat gets only what is left.
- The body of a file is a stream and cannot be read twice, so the sink keeps the first 768 KiB it
  reads (three blocks of 256 KiB) and sends them again. A repeat is made only while every byte
  read is still held: a failure before the first byte is sent, or a body that fits in 768 KiB. When
  more was read, the failure is final and ends the file as it did before 0.1.2. If the store had
  created the object before its answer was lost, the repeat is refused as an existing object
  (`precondition`), and the file is adopted, not uploaded twice.
- An upload refused because the object already exists counts as `failed` with the class
  `precondition`; the file is then adopted.
- Every field of the event is a top-level key of the stderr JSON line, with the name it has here.
  `runnel serve` in single-pipeline mode relays `runnel_file_retry` and the fields `stage`,
  `storage_class`, `attempt`, `max_attempts` and `worker_errors` of its child (see
  [the serve relay](#runnel-serve-the-child-the-relay-and-the-events-of-the-service)); hosted mode,
  which runs in process, writes them itself.

Reading the log directly:

```sh
# Every repeat of a call to the object store, by stage and class
jq -R -c 'fromjson? | select(.event == "runnel_file_retry") | {stage, storage_class, attempt, file_key}' run.log

# Failed runs by the class of the store's answer
jq -R -r 'fromjson? | select(.event == "runnel_run_terminal" and .storage_class != null) | .storage_class' run.log | sort | uniq -c

# The files a landing failure named, with how many workers failed
jq -R -c 'fromjson? | select(.worker_errors != null) | {reason, storage_class, file_key, worker_errors}' run.log
```

### Secret and credential signals

A run reads each secret it names (a token, a password, a client secret) through one port, and a
source that rotates its refresh token writes a new version of the secret it came from. Both say
what happened in a closed class. Nothing in this section holds a secret's reference, name, path,
version or value, or the text of the store's answer.

| Class | Meaning |
| --- | --- |
| `ok` | The read returned a value (only on the counter). |
| `denied` | The credentials were refused (401, 403, `UNAUTHENTICATED`, `PERMISSION_DENIED`), or the identity may not read or write the secret. |
| `not_found` | The secret, its version or its source has no usable value: a 404, a version that is disabled or destroyed, an environment variable that is unset, a reference the local file does not hold. |
| `deadline` | The read did not finish within its time, or its time was already spent. |
| `unavailable` | The store could not be reached or answered with a failure of its own (a 5xx, a transport error), or no backend could be built. |
| `invalid` | A value came back but is not acceptable: the pin names another version, the payload is empty or too large, the checksum does not match, or a rotation write was acknowledged with a name that is not a version of the secret. |

- **`runnel.secret.fetches{class}`** counts every read a run makes, whichever backend answered
  (cloud, local file or environment), once each. A cached read inside the cloud backend is not a
  second fetch of the store, but it is a read of the run and is counted `ok`. The class is told from
  the HTTP or RPC status of the store alone.
- **`runnel_secret_rotation_failed`** says a step of a refresh-token rotation failed. Fields:
  `run_id`, `pipeline_id`, `stage` and `reason` (the class above, never `ok`). `stage` is `claim`
  (taking the credential's claim and reading its newest version, before the provider is asked;
  ERROR, the run fails and nothing was spent), `persist` (writing the new refresh token as a new
  version, after the provider spent the old one; ERROR, the run fails and the new token may be
  lost) or `release` (releasing the claim after a handled exchange; WARNING, the claim stays held and
  the next run finds it claimed). A release that fails after the run failed early, which the run did
  not report before, is now said too. The event is run-scoped and has no `stream`. A release that the
  secret store's own clean-up makes after a failed claim is not said separately: the `claim` event
  of that run stands for it.
- What to do: `persist` with `denied` means the runtime identity may not add a version to the
  secret; grant it. The provider already spent the old token, so the credential may have to be
  issued again.
  `claim` with `deadline` or `unavailable` is the store being slow or down, and a rerun is safe.
  A claim held after a `release` failure blocks the next run of every pipeline that shares the
  credential until it is released by hand.
- `runnel serve` in single-pipeline mode forwards the event of its child with the fields `stage`
  and `reason`.

Reading the log directly (written without running `jq`):

```sh
# Rotation failures, by step and class
jq -R -c 'fromjson? | select(.event == "runnel_secret_rotation_failed") | {run_id, pipeline_id, stage, reason}' run.log
```

### Destination failure steps

A run that fails in a destination says where. The failed `runnel_run_terminal` and
`runnel_run_lifecycle` events carry `component` (the destination: `clickhouse`, `duckdb`,
`postgres`, `mysql`, `mssql`), `step` (a closed label of that destination, such as
`clickhouse_http_error` or `database_write_failed`) and `diagnostic` (its registered `RNL-*` code),
the same pair the command prints as `Failure: <component> step=<step> code=<diagnostic>`. Without
a noted step the event says `component=run`, `step=unrecorded`. The first failure of a run is the
one kept. The lists of steps are in the page of each destination
([ClickHouse](../reference/destinations/clickhouse.md#when-a-run-fails),
[DuckDB](../reference/destinations/duckdb.md#when-a-run-fails)).

**The class of a database refusal.** PostgreSQL, MySQL and SQL Server share the diagnostic
`RNL-<DESTINATION>-DESTINATION-DATABASE-FAILED` for a statement or a connection the server refused
or lost. When a run fails with that diagnostic the event also carries `reason`, a closed class of
the server's answer, so a failed run can be grouped without the server's message:

| `reason` | What stood behind it |
| --- | --- |
| `connection` | SQLSTATE class `08`, a closed or refused connection, or a TLS or I/O failure |
| `authorization` | class `28` (SQL Server: a login or permission refusal) |
| `integrity` | class `23` (SQL Server: a key or constraint violation) |
| `data` | class `22` (SQL Server: a value that does not fit) |
| `transaction` | classes `25`, `2D`, `40` (SQL Server: a deadlock or lock timeout) |
| `resource` | classes `53`, `54` (SQL Server: a full log or file, or no memory) |
| `operator` | class `57`, such as a cancelled statement |
| `statement` | classes `42`, `0A`, `26`, `34`, `3D`, `3F` (SQL Server: a statement that does not parse or name an object) |
| `server_internal` | classes `XX`, `58`, `F0`, `HV` |
| `timeout` | the call ended at its own deadline, so there was no answer to read |
| `other` | an answer of another class, or a SQL Server number not in the table |
| `unknown` | no answer was seen, or the SQLSTATE was not five characters |

PostgreSQL and MySQL read the first two characters of the SQLSTATE of the server's error. SQL
Server sends an error number, so its class is read from the numbers it documents. Nothing else of
the answer is kept: no message, statement, table, column, value or path.

**The release of a claim that failed.** A destination that has to undo or release something after
its work cannot fail a finished run for it, and the failure is not silent either. ClickHouse
releases the claim of the run in its control table; if that statement fails, the run keeps its
outcome and the log gets one warning:

- **`runnel_destination_cleanup_failed`** (WARNING), the event defined under
  [Warehouse destinations](#warehouse-destinations), with `component` `clickhouse` and `step`
  `release_lease`. Its `reason` is `transport` (the call was lost or timed out), `rejected` (the
  server answered an error), `response_invalid`, `precondition` (the claim to release was no
  longer this run's) or `other`. The claim then ends at its own deadline, which is the run's
  deadline plus 60 s. The event is written by the destination through the process event sink, so it
  passes the level filter, carries `trace_id` and `span_id`, and reaches the log export; `runnel
  serve` relays it. DuckDB swallows no error after its work, so it never writes this event.

**Retries.** ClickHouse and DuckDB have no retry loop inside a run. A ClickHouse statement that
fails fails the run, and the next run reconciles what an unconfirmed attempt left (it finds it by
the query ID of the statement). DuckDB releases a run whose publication failed with a database
error so that the next run publishes the staged rows again; that is a new run, not a retry, and no
retry counter moves for it. `runnel.file.retries` and `runnel_file_retry` stay what they are:
the retries of a raw-file landing.

Reading the log directly (written without running `jq`):

```sh
# Failed runs by destination step and diagnostic
jq -R -r 'fromjson? | select(.event == "runnel_run_terminal" and .state == "failed") | [.component, .step, .diagnostic] | @tsv' run.log | sort | uniq -c

# Failed runs of the SQL destinations by the class of the server's answer
jq -R -r 'fromjson? | select(.event == "runnel_run_terminal" and (.diagnostic // "" | endswith("-DATABASE-FAILED"))) | .reason' run.log | sort | uniq -c

# Claims a destination could not release
jq -R -c 'fromjson? | select(.event == "runnel_destination_cleanup_failed" and .step == "release_lease") | {component, step, reason}' run.log
```

Not covered by this section: the swallowed errors of the other destinations (Redshift, MySQL's
rollback and `finish_failed`), which are listed in the telemetry audit and not changed here. The
swallowed errors of the warehouses are in [Warehouse destinations](#warehouse-destinations).

### Exporter self-metrics

A collector that is down, slow or refusing used to cost telemetry without a trace: an export that
failed produced the text `telemetry export failed` that nothing read, and a log record that did not
fit the 2048-record queue was dropped by the SDK without a count. The exporters now count both.
The stderr line comes first; the counters say the same in numbers.

`runnel_telemetry_exporter_failed` (`WARNING`) is written to stderr, never exported (the exporter
that failed would only fail again). Fields, all top-level keys of the line:

| Field | Meaning |
| --- | --- |
| `signal` | `traces`, `metrics` or `logs`: the exporter that failed |
| `reason` | what made this line: `timeout`, `already_shutdown` or `other` for a failed export, `queue_dropped` for log records or spans a queue dropped |
| `failures` | failed exports of this signal since the process started |
| `items_lost` | spans or log records in the batches of those failed exports (0 for `metrics`) |
| `dropped` | log records (`logs`) or spans (`traces`) the queue dropped (0 for `metrics`; see below) |
| `suppressed` | lines of this signal and kind held back since the last one |

The line is rate limited: the first one is written at once, then at most one a minute for each
signal and kind (failed export, queue drop). The failures between are not lost: `failures`,
`items_lost` and `dropped` are totals, and `suppressed` says how many lines were held back. The
event that `runnel` writes when an exporter cannot be built (an invalid endpoint) has the same name
and none of these fields.

The error text, the endpoint and the headers of a failed export are never read: the exporter's
error is reduced to `timeout`, `already_shutdown` or `other` before it is counted. A `shutdown`
that fails is not counted.

The counters `runnel.telemetry.export.failures{signal, reason}`, `runnel.telemetry.export.items_lost{signal}`
and `runnel.telemetry.queue.dropped{signal}` read the same totals when the metric reader collects.
Metrics travel on the metric exporter: a collector that refuses everything refuses these too, so
the line is the signal that always arrives. The counters are the way to see a partial failure (logs
failing while metrics pass) in a dashboard. A series with nothing to report is not observed.

**Queue drops.** The SDK's log queue holds 2048 records (`OTEL_BLRP_MAX_QUEUE_SIZE`) and the batch
the worker is filling holds up to 512 (`OTEL_BLRP_MAX_EXPORT_BATCH_SIZE`); a record offered when it
is full is dropped without notice. Runnel counts the records it hands to the logger and the records
that reach the exporter. Records beyond what the queue can hold, offered and never delivered, were
dropped: that count is a lower bound while the process runs, and exact when the process shuts down
and the queue drains (a shutdown that times out reports nothing). The span queue is the same
(`OTEL_BSP_MAX_QUEUE_SIZE`, `OTEL_BSP_MAX_EXPORT_BATCH_SIZE`, 2048 and 512 by default): the SDK's
batch processor exposes neither its drops nor the spans offered, so Runnel wraps it, counts each span
that ends and each span that reaches the exporter, and reports the spans beyond what the queue can
hold the same way, with `signal` `traces`. A metrics export has no queue.

```sh
# Exports that failed, and records the queue dropped, by signal
jq -R -c 'fromjson? | select(.event == "runnel_telemetry_exporter_failed") | {signal, reason, failures, items_lost, dropped, suppressed}' service.log
```

Under `runnel serve` the child process exports and counts for itself; the service forwards the
child's line like any other relayed event.

### Warehouse destinations

A run that stops inside Snowflake, Databricks or BigQuery says where. The failed `runnel_run_terminal`
and `runnel_run_lifecycle` events carry `component` (`snowflake`, `databricks` or `bigquery`) and
`step`, and `error_code` is the run's own closed code, as before. Until 0.1.2 these three showed
`component: run` and `step: unrecorded`. The step is the last one the run entered; where the core
already noted a failure of its own (a source or a sink write), that note stays.

| Step | What the run was doing |
| --- | --- |
| `stores_open` | Opening the control and staging stores (Databricks, BigQuery) |
| `session_open` | Resolving the credential and opening the session (Snowflake) |
| `control_open` | Opening the control table (Snowflake) |
| `prior_run` | Looking for a terminal record of this run and for a live run of the pipeline |
| `pending_publication` | Finishing the publication an expired earlier attempt had begun (Databricks) |
| `register`, `recovery` | Registering the destination; recovering an expired earlier run (BigQuery recovers a pending query intent here) |
| `connect` | Opening the SQL client (Databricks) |
| `plan_streams`, `record_contract` | Planning the selected streams (Databricks); recording the output schema and contract version |
| `intent_read`, `stage_open`, `sink_open` | Reading the durable query intent (BigQuery); opening the staging writer (BigQuery); opening the sink (Snowflake, Databricks) |
| `execute` | Reading the source and staging the rows |
| `lease_check`, `pointer_check`, `identity_check`, `outputs` | Checking the lease, the commit pointer and the identity of each stream before publishing (Snowflake, Databricks) |
| `empty_overwrite_check` | The refusal of an empty overwrite |
| `table_check`, `prepare_tables`, `staged_verify` | Checking the tables and the staged rows (Snowflake: `table_check`, `staged_verify`; Databricks: `prepare_tables`) |
| `receipt`, `intent` | Recording the receipt (Snowflake) or the publication intent (Databricks) |
| `publication` | The publication itself: the transaction, the job or the statements |
| `finish`, `manifest` | Closing the run record; reading the terminal manifest back |
| `outcome_lookup`, `finish_failed` | After a publication with no answer: reading the receipt on a new session (Snowflake); stamping the run failed |

**The reason classes of the destination events.** `reason` of `runnel_destination_retry` and
`runnel_destination_cleanup_failed`, of every destination in this document (warehouses, ClickHouse,
object stores, catalogs), and of the failed terminal event of a stream or sheet destination, is one
closed class of the answer that failed, never its text. There is one set of fifteen:

| `reason` | What stood behind it |
| --- | --- |
| `unauthenticated` | 401, or a credential the client could not obtain or the service refused |
| `forbidden` | 403: the credential lacks a grant |
| `not_found` | 404 |
| `precondition` | 409 or 412, or the control row or the pointer belongs to another writer |
| `rate_limited` | 429, or the service said to slow down |
| `server` | 5xx |
| `timeout` | a deadline, or 408 |
| `transport` | a connection, a read or a write failed, or the outcome is unknown |
| `rejected` | the service refused the request itself: a statement that failed, a plan it will not run |
| `cancelled` | the run was stopped |
| `storage` | the control store failed and has no finer class |
| `unconfirmed` | the service answered but did not confirm every message of the request |
| `response_invalid` | the answer could not be read |
| `secret_unavailable` | the credential could not be obtained |
| `other` | anything else |

The first nine are the `storage_class` labels of [File landing signals](#file-landing-signals), so
a landing and a destination say the same word for the same answer. The `reason` of a failed
`runnel_step_failed` event is not one of these: it names the cause class of an Iceberg
publication, see [Object-store destination failures](#object-store-destination-failures). The
`reason` of a failed SQL destination run is the class of the server's answer, see
[Destination failure steps](#destination-failure-steps).

- **`runnel_destination_retry`** (WARNING), one for each repeat of a call. Fields: `component`,
  `step`, `reason`, `attempt` (the attempt that failed, from 1) and `max_attempts`. BigQuery
  repeats a request itself, a read (`read`), a delete (`delete`) or the insert of staged rows
  (`insert_rows`), up to 3 attempts with a wait of 250 ms that doubles. A job or a table creation is
  not repeated. MySQL repeats a statement that the server rolled back because of a deadlock
  (`reason` `precondition`) or a lock wait that ran out (`reason` `timeout`) when no transaction is
  open (`step` `statement`), up to 4 attempts with a wait of 50 ms that grows with each repeat; a
  statement of the publication transaction is never repeated alone. Snowflake and Databricks send each statement once; their statement polling is not a
  retry. The Iceberg catalog request is repeated once after a new token (see
  [Object-store destination failures](#object-store-destination-failures)). The event has no
  `run_id`: the client that repeats the call does not know the run, so a reader joins by the trace
  (`trace_id`) or the time.
- **`runnel_destination_cleanup_failed`** (WARNING), one for each error a destination swallowed
  because the run goes on, or has already failed for its own reason, without the answer. Fields:
  `component`, `step` and `reason`. The steps are `finish_failed` (stamping a failed run, Snowflake
  and BigQuery), `drop_stage` (dropping a staging table, Snowflake and Databricks),
  `cleanup_staging` (deleting BigQuery staging tables), `pending_wait` and `tracking_write`
  (Databricks, waiting for a statement an earlier attempt submitted and recording its id),
  `cancel_statement` (Databricks, cancelling a statement at the deadline) and `record_output_schema`
  (BigQuery, a schema document that does not hash to the identity). A staging table left behind is
  disposable; the warning is how an operator learns that tables accumulate. ClickHouse says
  `release_lease` (the claim of a finished run could not be released, see
  [Destination failure steps](#destination-failure-steps)), and the object-store destinations say
  `multipart_abort`, `copy_abort` and the `local` clean-ups (see
  [Object-store destination failures](#object-store-destination-failures)).
- `runnel.destination.retries{component, step, reason}` and
  `runnel.destination.swallowed{component, step, reason}` count the two events, for every
  destination that says them (the warehouses, ClickHouse, the object stores, the Iceberg catalog
  and the local directory), once each. They carry `pipeline_id` when the call runs where the run's
  telemetry context is current, and none otherwise; the events carry no `run_id`, because the code
  that repeats or swallows does not know the run. No statement, table, project, dataset, path,
  token or error text is an event field or a label; `component` and `step` are literals of the
  destination's code and `reason` is the closed list above.
- `runnel serve` in single-pipeline mode relays both events (see
  [the serve relay](#runnel-serve-the-child-the-relay-and-the-events-of-the-service)); a field of
  another shape, or a step that is not a safe token, is dropped and the event stays.

```sh
# Every repeated call of a warehouse destination, by step and class
jq -R -c 'fromjson? | select(.event == "runnel_destination_retry") | {component, step, reason, attempt}' run.log

# Where failed runs of the warehouse destinations stopped
jq -R -r 'fromjson? | select(.event == "runnel_run_terminal" and (.component == "snowflake" or .component == "databricks" or .component == "bigquery")) | "\(.component) \(.step) \(.error_code)"' run.log | sort | uniq -c

# Clean-ups that failed, by step and class
jq -R -c 'fromjson? | select(.event == "runnel_destination_cleanup_failed") | {component, step, reason}' run.log
```

### Stream and sheet destination failures

A run that fails while it writes to a topic, a message service or a spreadsheet used to end with
one closed outcome code (`destination_write_failed`) that named neither the step nor the cause.
The failed `runnel_run_terminal` and `runnel_run_lifecycle` events now carry the step and a closed
`reason` class beside it. They are top-level keys of the stderr line and attributes of the OTLP
record, like the other failed-run fields, so `jq` is enough.

| `component` | Destination | `step` values |
| --- | --- | --- |
| `kafka` | A topic on a broker that speaks the Kafka protocol | `secret_resolve` (the password of the login could not be read), `producer_connect` (the brokers could not be reached), `topic_partitions` (the partitions could not be listed, or the topic is not there), `batch_send` (a batch was not acknowledged, or the time for the write ran out) |
| `pubsub` | A topic of a message service reached over HTTP | `secret_resolve` (the token the document names could not be read), `credential_obtain` (no token could be obtained from the environment's credentials), `batch_publish` (a batch was not sent, was refused, or was not confirmed message by message) |
| `sheets` | The tabs of a spreadsheet | `secret_resolve`, `credential_obtain`, `tabs_read` (the tabs could not be listed), `header_read` (the first row of an existing tab could not be read), `tab_read` (a tab with no header could not be read to see whether it is empty), `tab_replace` (the one request of an overwrite), `tab_create` (the request that creates a tab or gives an empty one its header and first rows), `rows_append` (a request that appends rows), `tab_collision` (two streams resolve to one tab), `layout_mismatch` (an existing tab does not start with the expected header) |

`reason` takes one of these closed values, all of them members of the one set of
[reason classes](#warehouse-destinations). No other text can reach it: a value outside the set is
reported as `other`.

| `reason` | Meaning |
| --- | --- |
| `unauthenticated`, `forbidden`, `not_found`, `precondition`, `rate_limited`, `server` | The class of the service's answer (401, 403, 404, 409 or 412, 429, 5xx). For a topic that is not there, Kafka says `not_found` |
| `timeout` | The call ran out of its time (a 408, the call's own timeout, or the time for the write) |
| `transport` | No answer came: the connection failed, or the brokers refused the login or the request |
| `unconfirmed` | The service answered, but did not confirm every message of the request |
| `response_invalid` | The answer of a spreadsheet call could not be read |
| `secret_unavailable` | The credential could not be read or obtained |
| `other` | Any other answer |

`tab_collision` and `layout_mismatch` are refusals that need no answer from the service, so they
carry no `reason`; their `diagnostic` is a registered execution code. `diagnostic` is the
registered code of the class: `RNL-EXECUTION-RESPONSE` for `response_invalid`,
`RNL-EXECUTION-SECRET` for `secret_unavailable`, and `RNL-EXECUTION-SINK` for the rest. A
cancelled run notes no step; it reports its own code. The first failure of a run is the one kept.

Nothing in these fields is a topic, a broker address, a project, a spreadsheet or tab name, a
header, a message, a token or the service's text.

**What to do.** `rate_limited` and `server` are worth running again; the run is at-least-once, so
read [delivery guarantees](../reference/delivery-guarantees.md) first (the batches before the
failed one stay in the topic or the tab, and the run that follows sends them again). `forbidden`
and `unauthenticated` need the credential or its permission fixed. `not_found` at `topic_partitions`
means the topic does not exist. `layout_mismatch` means a person or another tool changed the first
row of the tab.

```sh
# Failed runs of a stream or sheet destination, by step and reason class
jq -R -c 'fromjson? | select(.event == "runnel_run_terminal" and .state == "failed" and (.component == "kafka" or .component == "pubsub" or .component == "sheets")) | {pipeline_id, component, step, reason}' run.log
```

These three destinations have no retry loop of their own on the write path, so there is no retry
counter for them: one batch is one request, and a failed batch ends the run. The retry loops that
exist in the Pub/Sub crate (the events publisher) and in the Sheets reader (the source) are not on
this path and are not counted yet.


### Object-store destination failures

The Amazon S3, Azure Blob Storage, Iceberg and local directory destinations name where a failure
happened, count a repeat of a call and say a cleanup that failed on its own. Every value below is a
closed token of the code. No path, bucket, container, table name, URL, secret reference, token or
error text is in any field.

- **Where a run stopped.** The failed `runnel_run_terminal` and `runnel_run_lifecycle` events carry
  `component` and `step` instead of `unrecorded`. The first step a run notes wins: a step the core
  already noted (the sink's write, the commit) is not replaced.

  | `component` | `step` |
  | --- | --- |
  | `s3`, `azure_blob`, `local` | `config`, `secret`, `client_data`, `client_publication`, `client_control`, `store_open`, `events_prepare`, `lease_policy`, `run`; for `open_store`: `open_config`, `open_secret`, `open_client`; for `check`: `check_config`, `check_secret`, `check_client`, `check_write` |
  | `iceberg` | `catalog_open`, `pre_run`, `field_ids`, `publish` |
  | `files` (the source) | `plan`, `cursor_read`, `secret`, `store_open`, `lease`, `list`, `object_read`, `object_decode`, `rows_emit`, `cursor_write` |

- **`runnel_destination_retry`** (WARNING), the event defined under
  [Warehouse destinations](#warehouse-destinations), one for each call that is tried again. Today
  the Iceberg catalog request (`step: catalog_request`, `reason: unauthenticated`, 1 of 2) repeats
  once after a new token.
- **`runnel_destination_cleanup_failed`** (WARNING), the same event, one for each cleanup that
  failed and was swallowed because the run's own result matters more. The `reason` is one of the
  first nine classes (the `storage_class` labels). The steps are `multipart_abort` (`s3`),
  `copy_abort` (`azure_blob`) and `file_temp_remove`, `replace_temp_remove`, `leftover_remove`,
  `marker_remove` (`local`). The object store's `storage_class` of the last cleanup also feeds
  `runnel.file.attempts` and `runnel.file.retries` of
  [File landing signals](#file-landing-signals).
- **`runnel_step_failed`** (ERROR), one for a failure the destination ends the run with, or the
  files source refuses, when no other event names it. Fields: `component`, `step` and `reason`
  (a closed class: for `iceberg`, `credential`, `catalog`, `storage`, `conflict`, `schema`,
  `config`, `budget`, `setup` or `other`; for `files`, `limit`, `unreadable`, `schema` or `other`,
  and a store that cannot be opened (an `s3://` or `az://` path whose settings its destination
  would refuse) is `step: store_open`, `reason: other`).
- **`runnel_iceberg_publication_pending`** keeps its fields and gains `step` (`publish`); its
  `reason` is now the closed class above, not the sentence the publication gave. The `table` field
  and the line `runnel` prints on stdout are unchanged.
- The three events are written through the process's event sink
  (`runnel_core::commit::emit_process_event_line`), so they follow the level filter and the log
  export. They are forwarded by `runnel serve`; the relay keeps `component`, `step` and `reason` of
  an event only when each is a closed token.
- No new metric instrument. A repeat of a call or a swallowed cleanup is counted by
  `runnel.destination.retries` and `runnel.destination.swallowed` (the same two counters as the
  warehouses); a repeat of a call to the object store while a file lands is counted by
  `runnel.file.retries` as before.

```sh
# Where destination runs stop, and why
jq -R -c 'fromjson? | select(.event == "runnel_step_failed") | {component, step, reason}' run.log

# Cleanups that failed and were swallowed
jq -R -c 'fromjson? | select(.event == "runnel_destination_cleanup_failed") | {component, step, reason}' run.log
```

### `runnel` commands

One wrapper at the dispatch of `runnel` (`runnel/cli/src/main.rs`, table `COMMAND_TELEMETRY`) observes every command that has no span of its own. It starts the shared OpenTelemetry providers once (the same `ProcessTelemetry` as `runnel source pull`; with no OTLP endpoint nothing starts and the command costs nothing), and for the command:

- the span `runnel.<command path>`, with the path as Clap resolves it, `.` between the words and `_` for `-` (`runnel dry-run` is `runnel.dry_run`); its Status is Error when the command fails, and `outcome` (and `code` for a failure) are attributes;
- one `runnel.commands` count with `operation`, `outcome` and, for a failure, `code` (see the metrics table below);
- the `runnel_command_finished` event with the same `operation`, `outcome` and `code`;
- for a command that ends with exit code 2 (refused before it started), one `runnel.start_failures` count by class: `validation` for `runnel validate`, `other` for the rest. A command that already counts its own refusal by a more exact class (for example `repair run`) is not counted a second time.

The commands that reach a network or a destination run inside the span, so the structured events they write carry its `trace_id` and `span_id`.

| Span (`operation`) | Command |
|---|---|
| `runnel.destination.list`, `runnel.destination.describe`, `runnel.destination.check` | `runnel destination list`, `describe`, `check` |
| `runnel.source.list`, `runnel.source.describe` | `runnel source list`, `describe` |
| `runnel.pipeline.list`, `runnel.pipeline.create`, `runnel.pipeline.add` | `runnel pipeline list`, `create`, `add` |
| `runnel.manifest.create`, `runnel.manifest.import`, `runnel.manifest.infer_schema`, `runnel.manifest.detect_pagination` | `runnel manifest create`, `import`, `infer-schema`, `detect-pagination` |
| `runnel.inspect`, `runnel.discover`, `runnel.dry_run`, `runnel.check`, `runnel.read`, `runnel.status`, `runnel.validate` | the command of that name (`dry-run` is `dry_run`) |
| `runnel.repair.plan`, `runnel.repair.run`, `runnel.repair.list`, `runnel.repair.abandon` | `runnel repair plan`, `run`, `list`, `abandon` |
| `runnel.state.show`, `runnel.state.reset` | `runnel state show`, `reset` |
| `runnel.iceberg.maintain` | `runnel iceberg maintain` |
| `runnel.serve_token_digest` | `runnel serve-token-digest` |

Not in the wrapper, so never counted twice: `runnel run` (its own run telemetry, above), `runnel serve` (its own telemetry with a maintenance block), `runnel source pull` (its own span, count and `runnel_source_pull_failed` event, below), and `help`, `completions` and `explain`, which only print. The hidden stubs of commands that moved (`history`, `gc`, `repartition`, `attachments`, `transform`, `enrich`) only refuse and are not spans. `read`, `dry-run`, `check` and `discover` also export the request series of the [metrics table](#metrics) (`runnel.http.requests`, `runnel.http.request.duration`, `runnel.http.retries`, `runnel.http.backoff.seconds`, `runnel.pages` and the budget-group series, with `pipeline_id` and `stream`) for the source requests they send, on the meter of the wrapper's providers; no new name. As for a run, the requests a pipeline's resolvers send while it loads are not counted. `run` records its own.

### Source pull events

`runnel source pull` writes one `runnel_source_pull_failed` event (severity `ERROR`) when it fails, to the log and to the log export when one is set. Its fields are `code` (one of the `RNL-SOURCE-PULL-*` codes of the [diagnostics](../reference/diagnostics.md#source)), `source_id` and `source_version` (what was asked for; `null` when the argument did not parse). It carries no address, path or text of the server. A pull that works writes no event.

The command starts the OpenTelemetry providers like `run`, `check`, `read` and `serve` (the same `ProcessTelemetry`), so a pull is also one span `runnel.source.pull` with its `outcome`, one `runnel.commands` count and, when it fails, one `runnel.start_failures` count by class. The `code` label of the `runnel.commands` count and the event carry the same code, so a dashboard can join the two.

## Companion signals

| Binary | Span | Attributes |
| --- | --- | --- |
| `runnel-transform` | `transform.run`, `transform.serve`, `transform.develop`, `transform.validate`, `transform.describe` | `outcome`, and `code` for a failure of `develop`, `validate` or `describe` |
| `runnel-enrich` | `enrich.run`, `enrich.plan`, `enrich.eval`, `enrich.status`, `enrich.validate`, `enrich.describe`, `enrich.cache.prune`, `enrich.ledger.release`, `enrich.taxonomy.propose`, `enrich.taxonomy.approve`, `enrich.taxonomy.drift` | `outcome`, and `code` for a failure of every command but `run`, `plan` and `eval` |
| `runnel-ops` | `runnel-ops.gc`, `runnel-ops.repartition`, `runnel-ops.export`, `runnel-ops.history`, `runnel-ops.migrate`, `runnel-ops.attachments.inventory`, `runnel-ops.attachments.sync`, `runnel-ops.flat_parts`, and the child span `runnel.migrate` | `outcome`, and `code` for a failure of `attachments` and `flat-parts`; `runnel.migrate` is a child span of `runnel-ops.migrate` (see below) |
| `runnel-mcp` | `runnel-mcp.tool.call` | `tool.name` (registered name or `unknown`), `tool.effect` (registered effect or `unknown`), `outcome`, `refusal.code` (see below) |

| Meter | Name | Type | Unit | Attributes |
| --- | --- | --- | --- | --- |
| `runnel-transform` | `runnel-transform.commands` | counter | `{command}` | `operation`, `outcome`, and `code` for a failed command that the [command table](#companion-commands) lists as observed |
| `runnel-transform` | `runnel-transform.start_failures` | counter | `{failure}` | `class` (the same closed set as `runnel.start_failures`) |
| `runnel-transform` | `transform.run.records` | counter | `{record}` | `pipeline_id`, `outcome` |
| `runnel-transform` | `transform.run.duration` | histogram | `s` | `pipeline_id`, `outcome` |
| `runnel-transform` | `transform.serve.rejections` | counter | `{request}` | `reason` |
| `runnel-transform` | `transform.serve.receive_failures` | counter | `{failure}` | none |
| `runnel-enrich` | `runnel-enrich.commands` | counter | `{command}` | `operation`, `outcome`, and `code` for a failed command that the [command table](#companion-commands) lists as observed |
| `runnel-enrich` | `runnel-enrich.start_failures` | counter | `{failure}` | `class` (the same closed set as `runnel.start_failures`) |
| `runnel-enrich` | `enrich.model.calls` | counter | `{call}` | `mode` (`plan`, `run`), `pipeline_id`, `outcome` |
| `runnel-enrich` | `enrich.model.tokens` | counter | `{token}` | `mode`, `pipeline_id`, `outcome`, `direction` (`input`, `output`) |
| `runnel-enrich` | `enrich.model.cost` | counter | `{USD}` | `mode`, `pipeline_id`, `outcome` |
| `runnel-enrich` | `enrich.model.retries` | counter | `{retry}` | `mode`, `pipeline_id`, `reason` |
| `runnel-enrich` | `enrich.run.stops` | counter | `{stop}` | `mode`, `pipeline_id`, `stop_reason` |
| `runnel-ops` | `runnel-ops.commands` | counter | `{command}` | `operation`, `outcome`, and `code` for a failed command that the [command table](#companion-commands) lists as observed |
| `runnel-ops` | `runnel-ops.start_failures` | counter | `{failure}` | `class` (the same closed set as `runnel.start_failures`) |
| `runnel-ops` | `runnel.migrate.parts_rewritten` | counter | `{part}` | `mode` (`objects`) |
| `runnel-ops` | `runnel.migrate.tables_renamed` | counter | `{table}` | `mode` (`tables`) |
| `runnel-ops` | `runnel.migrate.failures` | counter | `{failure}` | `stage` (`open`, `recover`, `version`, `identity`, `rewrite`, `objects`, `tables`, `external`, `record`) |
| `runnel-mcp` | `runnel-mcp.commands` | counter | `{command}` | `operation`, `outcome`, `tool.name`, `refusal.code` |
| `runnel-mcp` | `runnel-mcp.start_failures` | counter | `{failure}` | `class` (the same closed set as `runnel.start_failures`): one count when `runnel-mcp` refuses to start (exit code 2) because of its own options or environment: `arguments` for a working directory that is not a directory, an allow list that names a path outside the working directory or is empty, or `--allow-effects` without `--audit-log`; `configuration` for an audit log inside the working directory; `secrets` for a secret that cannot be masked; `environment` for an audit log that cannot be written or an executable that is not found; `other` for any other refusal. A refused tool call is not counted here: it is `runnel-mcp.commands` with the outcome `failed` |

`operation` is the span name in the corresponding row. `outcome` is `succeeded`, `failed` or `cancelled`.
Each run admitted by `runnel-transform serve` creates a `transform.run` child of the service span.
Runnel Enrich plans contribute estimates, and runs contribute their
reported usage. Prompt, model output and row content stay out of telemetry. MCP spans and counters use
the compiled tool catalog and carry neither tool arguments nor tool results.

**Migration.** `runnel-ops migrate` records the span `runnel-ops.migrate` with a child span `runnel.migrate`
that ends with `outcome` and `mode` (`objects`, `tables`, `version_only` or `none`). The child span is not a second command: only `runnel-ops.migrate` is counted in `runnel-ops.commands` and written as a `runnel_command_finished` event, once for each migration. Each refusal or failure is an
event `runnel_migrate_failed` at ERROR level with `stage` and `code`, and a count of `runnel.migrate.failures`
with the same `stage`. A dry run counts nothing but its failures.
A migration of a document that declares stages is one operation: the one span and the same counters and event
cover the Pipeline's own destination, each stage's pipeline and each output pipeline `<stage>--<table>`, and the
`mode` of the span is the Pipeline's own. A failure names the pipeline that stopped it only in the command's output
(`pipeline_id`), not in the event, whose fields stay closed.

```sh
# Where migrations stopped, and why
jq -R -c 'fromjson? | select(.event == "runnel_migrate_failed") | {stage, code}' run.log
```

**MCP tool calls.** The `runnel-mcp.tool.call` span starts before the audit log is written, so a call that
the audit log refuses (`RNL-MCP-AUDIT-LOG-FAILED`) is a span, a count and an event as well. Every call ends
with `tool.name` and `refusal.code` on the span, as labels of `runnel-mcp.commands`, and as top-level keys
of the `runnel_command_finished` event that goes to OTLP (INFO level):

- `tool.name` is a name of the compiled tool catalog, or `unknown` for a name no tool has and for a
  `tools/call` that carries no name. A `tools/call` whose `arguments` is not an object is also `unknown`.
- `refusal.code` is `none` when no guard refused the call (the call succeeded, failed in `runnel`, or
  was cancelled). Otherwise it is the code of the refusal, from a closed list: `RNL-MCP-PATH-OUTSIDE-WORKDIR`,
  `RNL-MCP-ARGUMENT-INVALID`, `RNL-MCP-SOURCE-TYPE-REFUSED`, `RNL-MCP-DESTINATION-TYPE-REFUSED`,
  `RNL-MCP-NOT-ALLOWED`, `RNL-MCP-CONFIRM-REQUIRED`, `RNL-MCP-DESTRUCTIVE-LIMIT`, `RNL-MCP-DOCUMENT-CHANGED`,
  `RNL-MCP-AUDIT-LOG-EXPOSED`, `RNL-MCP-AUDIT-LOG-FAILED`, `RNL-MCP-EFFECTS-DISABLED`,
  `RNL-MCP-RUNNEL-UNAVAILABLE`, `RNL-MCP-COMPANION-UNAVAILABLE`, `RNL-MCP-ENDPOINT-REFUSED`,
  `RNL-MCP-AUDIO-REFUSED`, `RNL-PIPELINE-WRITE-REFUSED` and `RNL-COMMAND-NOT-COMPILED`; `unknown_tool` for
  a call to a name no tool has; `other` for a refusal code outside the list. A `tools/call` with no name, or
  with `arguments` that is not an object, is answered as invalid params and ends with `RNL-MCP-ARGUMENT-INVALID`
  and outcome `failed`; it runs nothing and has no audit line. The path, the argument and the
  message of a refusal are never exported.

The label sets are bounded by the tool catalog and this list. A refused call has outcome `failed`.

### Other events of the companions

Two events are written outside the sections above. Both are top-level keys of one JSON line on stderr.

| Event | Severity | Fields | When |
| --- | --- | --- | --- |
| `runnel_domain_event` | `INFO`; `WARNING` when the publication failed | `pipeline_id`, `event_type` (`taxonomy.proposed`), `published` (flag), `error_code` (the closed code of the failed publication, `null` when `published`) | One announcement of a domain event to the topic of the pipeline's `events` block: `runnel-enrich taxonomy drift` writes it when it proposes a taxonomy version. A pipeline with no `events` block writes nothing. The announcement of a run's rows is `runnel_events_publication`. |
| `attachments_attempt_started` | none (written straight to stderr: no level filter, not exported) | `attempt` (a random UUID of this attempt) | `runnel-ops attachments sync` started one attempt. The `attempt` is the one its attachment-run records carry, so the lines of one attempt join. |

### Companion commands

Each companion binary starts the shared OpenTelemetry providers once (`ProcessTelemetry`; with no OTLP endpoint nothing starts) and keeps one table beside its help annotations (`COMMAND_TELEMETRY` in `transform/cli/src/main.rs`, `enrich/cli/src/main.rs` and `runnel/ops/src/main.rs`). A test of each binary checks that every visible command has exactly one entry, so a command added without telemetry fails it. A command is one of three kinds:

- **Observed**: the dispatch wraps the command in one span, one `{binary}.commands` count with `operation`, `outcome` and, for a failure, `code` (the exit code by name, as for [`runnel` commands](#runnel-commands)), the `runnel_command_finished` event, and, for exit code 2, one `{binary}.start_failures` count by class (`validation` for `validate`, `other` for the rest; a command that already counted its refusal is not counted again). The span is `<binary prefix>.<command path>` with `.` between the words and `_` for `-`.
- **Own**: the command keeps the span and count it had before, under the same name; the dispatch leaves it out, so it is counted once.
- **Skipped**: `completions` and `help` only print.

| Binary | Observed span | Command | Own span (unchanged) | Skipped |
|---|---|---|---|---|
| `runnel-transform` (prefix `transform`) | `transform.develop`, `transform.validate`, `transform.describe` | `develop`, `validate`, `describe` | `transform.run` (`run`), `transform.serve` (`serve`) | `completions`, `help` |
| `runnel-enrich` (prefix `enrich`) | `enrich.status`, `enrich.validate`, `enrich.describe`, `enrich.cache.prune`, `enrich.ledger.release`, `enrich.taxonomy.propose`, `enrich.taxonomy.approve`, `enrich.taxonomy.drift` | `status`, `validate`, `describe`, `cache prune`, `ledger release`, `taxonomy propose`, `taxonomy approve`, `taxonomy drift` | `enrich.run` (`run`), `enrich.plan` (`plan`), `enrich.eval` (`eval`) | `completions`, `help` |
| `runnel-ops` (prefix `runnel-ops`) | `runnel-ops.attachments.inventory`, `runnel-ops.attachments.sync`, `runnel-ops.flat_parts` | `attachments inventory`, `attachments sync`, `flat-parts` | `runnel-ops.export` (`export`), `runnel-ops.gc` (`gc`), `runnel-ops.history` (`history audit` and `history index`), `runnel-ops.migrate` (`migrate`), `runnel-ops.repartition` (`repartition plan` and `repartition apply`) | `completions`, `help` |

`runnel-enrich eval` (`enrich.eval`) is a command with its own span and count, like `run` and `plan`. The span of a command that reaches a store or a model is the parent of the structured events it writes, so they carry its `trace_id` and `span_id`.

### Runnel Enrich log events

`runnel-enrich` writes what it used to print as `enrich: ...` text as structured events through the same
emitter as `runnel`, so the level filter (`--log-level`) and the log export apply, and every field is a
top-level key of the stderr line with the name it has as an OTLP attribute. No line holds a prompt, a model
answer, a path, a key, a bucket or the text of an error: a field is a closed token, a registered `ENR-*` code, a
name the pipeline declares (a pointer or a column) or a number. The sentence of a refusal is not in the line; the code
names it in the [diagnostics reference](../reference/diagnostics.md).

| Event | Severity | Fields | When |
| --- | --- | --- | --- |
| `runnel_enrich_stopped` | `ERROR`; `WARNING` for `token_limit` and `cancelled` | `component` (`enrich`), `reason`, `code` when the stop has a registered code, `step` when it names where, `pipeline_id` and `run_id` when the command has them, and what the stop concerns when it has it: `pointer`, `column`, `count`, `limit`, `needed` (see below) | A command or a stage stopped, or refused. |
| `runnel_enrich_warning` | `WARNING` | `component`, `reason`, `step` when it names where, `pipeline_id`, `run_id` | The work went on, with something that needs a look. |
| `runnel_enrich_ledger_entry` | `INFO` | `component`, `ledger_entry`, `pipeline_id`, `run_id` | The run opened its token ledger entry, the name `runnel-enrich ledger release --entry` takes. |
| `enrich.limit_reached` | `WARNING` (was unset, read as `INFO`) | `pipeline_id`, `run_id`, `limit` | The run stopped at a token total. It is not a failure: exit code 0. |

`reason` of `runnel_enrich_stopped` is one of: `cancelled`, `calls_exhausted`, `token_limit`,
`ledger_unreachable`, `circuit_open` (the model failed too many calls in a row), `auth_failed`,
`cache_failed`, `spend_failed`, `checkpoint_failed`, `worker_panic`, `refused` (a refusal; `code` says which),
`input_failed` (the input could not be read or estimated), `batch_failed` and `not_started` (a command that could not
start). `step` is a closed token such as `validate`, `plan`, `estimate`, `backfill`, `output_schema`,
`model_workers`, `checkpoint`, `batch_records`, `batch_job`, `taxonomy_lock`, `candidates`, `pipeline`,
`destination`, `list_cache`, `delete_cache` or `count_tokens`; a warning's `step` is `stats`, `create`, `search`,
`status` (the batch call that failed), `batch_job`, `drift_check` or `taxonomy_event`.

What a stop concerns is in fields of the same line, each only when the stop has it: `pointer` is the JSON pointer
of the pipeline value (`/enrich/<stage>/limits/max_items_per_run`), `column` a column the pipeline or the input names,
`count` what was counted and `limit` the limit it passed (`ENR-ITEM-LIMIT`: the rows of the window and the item limit;
`token_limit`: the tokens used and the total; `calls_exhausted`: `limit` alone, the calls one run may make) and `needed`
the tokens the refused call would have taken. A pointer or a column that is not 1 to 256 (128 for a column)
printable characters without a space is left out. No row value is in any of them.

`reason` of `runnel_enrich_warning` is one of: `stats_not_recorded` (the run committed, but its stats are
missing from the drift window), `batch_call_retried` (a batch call failed in a way waiting can fix; the next run asks
again), `batch_job_resubmitted`, `hold_not_released` (the hold stays counted against the token total, the safe
side), `drift_check_failed`, `taxonomy_drifted` (a draft exists; `runnel-enrich taxonomy drift` shows the share and
the version) and `proposed_event_not_sent`.

Instruments, all with the closed labels below. `pipeline_id` is the one pipeline of the process.

| Label | Values |
| --- | --- |
| `outcome` of `enrich.model.*` | `completed` (a `plan`, or a run that published or was idle), `limit_reached`, `waiting_for_batch`, `failed` |
| `reason` of `enrich.model.retries` | `rate_limited` (429), `unavailable` (500, 502, 503, 504), `transport` (timeout or connection), `invalid_output` (the answer did not fit the schema), `recitation` |
| `stop_reason` of `enrich.run.stops` | the `reason` values of `runnel_enrich_stopped` above |

`enrich.model.retries` counts the repeats of a model call, not the failures that ended an item. It adds up to the
`retries` of the run's stats and has no series for a reason that did not happen. `enrich.run.stops` counts the first
stop of a run once: a refusal that follows the cause of a stop is not counted again. A `plan` records no stop.

Reading the log directly:

```sh
# Why runnel-enrich stopped, by reason and code
jq -R -r 'fromjson? | select(.event == "runnel_enrich_stopped") | [.reason, .code // "-"] | @tsv' enrich.log | sort | uniq -c

# Work that went on with something to look at
jq -R -c 'fromjson? | select(.event == "runnel_enrich_warning") | {reason, step, pipeline_id, run_id}' enrich.log

# The ledger entry of each run, to release it after a crash
jq -R -r 'fromjson? | select(.event == "runnel_enrich_ledger_entry") | [.run_id // "-", .ledger_entry] | @tsv' enrich.log
```

The `jq` examples were written without running `jq`.


### Transform run and service signals

`runnel-transform run` and the runs `runnel-transform serve` admits count what each run committed and
how long it took, and `serve` says why it refused a request. Nothing here holds a request body, a
row value, a file path, a token or error text.

| Instrument | What it counts | Labels |
| --- | --- | --- |
| `transform.run.records` | the records a run committed, once when the run ends | `pipeline_id`, `outcome` |
| `transform.run.duration` | the wall time of a run, from its start to its terminal state, in seconds | `pipeline_id`, `outcome` |
| `transform.serve.rejections` | each request `serve` refused with a `401` or a `400` | `reason` |
| `transform.serve.receive_failures` | each failure of the listener's receive, which stops the service | none |

| Label | Values |
| --- | --- |
| `outcome` | `succeeded`, `failed`, `cancelled`, `reused` (a stored outcome returned for the same idempotency key; no records are counted, the run did no work), `idle`, `unknown` (the commit outcome could not be read back). A value outside this set is counted as `unknown`. |
| `reason` | `token_rejected` (`401`), `invalid_body` (`400`: the body could not be read), `invalid_commit_event` (`400`: a malformed commit event, an unsupported event version, or empty identifiers), `invalid_trigger` (`400`: the trigger the event makes is not valid) |
| `pipeline_id` | the pipeline the run executes; one series for each pipeline of the process |

A run that stops before it has a pipeline (an invalid configuration, a missing secret backend: exit
code 2) is counted by `runnel-transform.commands` with the outcome `failed`, and has no `transform.run.*`
point. `serve` counts every refusal; it logs at most 5 events of each kind a second (the `401`s and
the `400`s are limited apart), and the next event of a kind carries `suppressed`, the number held
back.

| Event | Severity | Fields | When |
| --- | --- | --- | --- |
| `runnel_transform_serve_unauthorized` | `WARNING` | `pipeline_id`, `component` (`serve`), `step` (`authenticate`), `reason` (`token_rejected`), `method`, `route` (`/commit` or `other`), `suppressed` | a request failed the token check and was answered `401` |
| `runnel_transform_serve_rejected` | `WARNING` | `pipeline_id`, `component` (`serve`), `step`, `reason`, `method`, `route`, `suppressed` | a request was answered `400`. `step` and `reason`: `read_body` and `invalid_body`, `decode_event` and `invalid_commit_event`, `build_trigger` and `invalid_trigger` |
| `runnel_transform_serve_receive_failed` | `ERROR` | `pipeline_id`, `component` (`serve`), `step` (`receive`), `reason` (`receive_failed`) | the listener failed to receive; the service stops with exit code 2 and the line `serve_receive_failed` |

`runnel_transform_serve_unauthorized` replaces the line `transform_serve_unauthorized`, which was
written straight to stderr: it now passes the level filter (`--log-level error` hides it), the log
export and the `component`, `step` and `reason` fields. The `route` is one of two fixed labels, never
the request's own path or query, and no header or body is logged. Every field is a top-level key of
the stderr JSON line, with the name it has here. The three events are on the
[serve relay](#runnel-serve-the-child-the-relay-and-the-events-of-the-service) list. `runnel serve`
starts `runnel-transform run`, which writes none of them, so the entry is for a child that does; the
relay keeps `pipeline_id`, `component`, `step` and `reason` of them and drops `method`, `route` and
`suppressed`.

Reading the log directly (not run against a sample line yet):

```sh
# Refused requests of the transform service, by reason
jq -R -r 'fromjson? | select((.event // "") | startswith("runnel_transform_serve_")) | [.event, .reason, .step] | @tsv' serve.log | sort | uniq -c

# The service stopping
jq -R -c 'fromjson? | select(.event == "runnel_transform_serve_receive_failed") | {pipeline_id, step, reason}' serve.log
```

## Keeping this page true

The test `runnel/core/tests/telemetry_docs.rs` reads the source of every crate and this page, and fails when they disagree. It checks three kinds of name, each in both directions (a name in the code that the page lacks, and a name on the page that no code emits):

- **Events**: the `runnel_*` event names the code writes (`"message"` or `"event"` of an event line, an `*_EVENT` constant) and `enrich.limit_reached`. They are found in backticks on this page; an event table has the name in its first column. An event that another page documents, and the events of the test hooks, are listed in the test with the page and the reason.
- **Metrics**: every instrument the code builds, including the ones built through a helper (the test lists each helper and the names it builds) and the `{binary}.commands` and `{binary}.start_failures` pair of each binary. They are found in the first-name column of the tables that have a `Type` and a `Unit` column.
- **Spans**: every span the code starts (`Phase::start`, `Operation::start`, the command wrappers and their tables). They are found in the tables with a `Parent` column or a `Span` column.

A new event, instrument or span therefore needs a row in the matching table of this page in the same change. A name the test cannot place (a `runnel_` string that is not an event, an instrument built from a name it cannot read) fails with the list to add it to.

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

- Streaming response body read duration.

## Collector verification

On 2026-11-27, a Runnel build with `http,localfs,otel-otlp` extracted the
public PokeAPI Pokémon catalog to a temporary local Parquet destination.
[OpenTelemetry Collector 0.166.0](https://github.com/open-telemetry/opentelemetry-collector-releases/releases/tag/v0.166.0)
received traces and metrics over OTLP/HTTP on loopback. The `runnel.run` span
identified run `8f8937e4-a48f-5cfc-9fb8-c316f0aedddd` with outcome `succeeded`.
The Collector reported delta values of 1 for `runnel.runs`, 1,351 for
`runnel.records`, and 1 for `runnel.output.objects`. These counts matched the
CLI result. The Collector used its debug exporter.
