# Run status and Cloud Run logs

`runnel status` is a read-only lookup scoped to the pipeline's commit pointer. It
requires the Pipeline document (`--pipeline`) and, to look up one run, its logical Run ID (`--run-id`).
Without `--run-id` it lists the newest runs instead (see [the list](#listing-the-newest-runs)).
The pipeline ID and control location (GCS bucket and prefix, BigQuery control bucket,
or local DuckDB database path) are read from the Pipeline document. A pipeline with no commit
pointer there is refused with `pipeline_not_found` (exit 2), never reported as an unknown run:

```sh
cargo run --locked -p runnel -- status \
  --pipeline PIPELINE_FILE \
  --run-id 00000000-0000-5000-8000-000000000000 \
  --json
```

DuckDB permits either one process to read and write a database file, or multiple
processes to read it in read-only mode. A separate `status` process therefore
cannot inspect the file while `runnel run` still holds its writer connection;
run status after the extraction process exits.

The result reports `pending` while that Run ID is the pointer's active owner, with
its lease deadline, or the pointer-reachable terminal state and deterministic
run record URI after completion. If the deadline is in the past, the run is pending
recovery; status still does not perform that recovery. Recovery ends such a run
`failed` with `execution_failed`: its instance was killed (SIGKILL, out of memory)
before the run ended. On GCS and DuckDB that outcome also records
`ended_by_expiry`, and a later invocation of the same Run ID (the same
idempotency key, or a scheduler retry) runs it again as a new attempt instead of
returning the failure; its outcome then replaces that run record. After three
attempts ended this way the outcome is final. A run that ended on its own
(including one stopped by SIGTERM, which records `cancelled`, or one past its
own deadline) keeps its outcome, and BigQuery runs keep their own intent
recovery. An attempt that checkpointed windows before it was killed keeps them
published; the retried attempt's manifest lists only its own objects.
A missing Run ID returns `RNL-STATUS-RUN-NOT-FOUND` (`404 run_not_found` over HTTP); malformed or inconsistent pointer state
returns a safe error. Status never starts a run, recovers an expired lease, writes a
manifest, or scans bucket prefixes. It does not require the source or destination
configuration and does not access Secret Manager. It reads the pipeline pointer
and its exact referenced terminal record, without reading outputs or materializing a
manifest. For GCS, the caller needs read access to the pipeline's `pipelines`,
`commits`, and `outcomes` folders; provision `roles/storage.objectViewer` on those
managed folders out of band when the operator does not already have that access. Do not grant operators Secret Manager access for status lookup.
Older terminal outcomes and reset audits move out of the pointer into immutable
segments under `pipelines/<pipeline_id>/pointer-archive/`, and status follows
them from the pointer. See [commit pointer archive](commit-pointer-archive.md) for
the format, limits, rollback impact, and retention rules.

History lookup, recovery and claim each have a shared monotonic deadline across
nested archive reads. A stopped lookup can report `history_error` with an
allowlisted failure, segment sequence, verified segment count and elapsed
milliseconds. Run errors and lifecycle logs preserve this safe context without
control-store paths or stored values. Use `runnel-ops history audit` for a read-only
pointer/archive-chain check, as described in the archive runbook. That command ships in the separate `runnel-ops` binary, which the `ops` image target builds.

Run lifecycle events are emitted as one-line JSON on stderr with fields
`run_id`, `invocation_id`, optional committed `attempt_id`, `pipeline_id`,
`source_sha256`, `stream_sha256`, `phase`, `state`,
`error_code`, and `execution_reference`. The stream field is a SHA-256 fingerprint of the selected stream key, so arbitrary
stream names never enter logs. Other values are safe identifiers or allowlisted
enums. Events never include source URLs, HTTP headers or bodies, secret values, or
cursor values. A failed terminal event (`phase: run`, `state: failed`) also carries
`error`, an object whose only field is `kind`, `component`, `step`, and `diagnostic`
(the closed component, step, and diagnostic code where the run stopped, with no values), `http_error` when the failure has HTTP
evidence, and, when a raw-file landing stopped it, `reason` and `file_key` (see
[File landing failures](#file-landing-failures)). `error.kind` is one of the values in [Source HTTP failures](#source-http-failures).
`error_code` stays `execution_failed` for every source HTTP failure. On Linux the terminal event (`phase: run`) also carries
`process_peak_rss_kib`, the kernel's peak resident set of the run process: a
measured number, distinct from the estimated `destination_buffer_peak_bytes` (see
[Memory sizing](memory-sizing.md)). Filter Cloud Logging by the JSON payload's run ID:

```text
jsonPayload.run_id="00000000-0000-5000-8000-000000000000"
```

While a GCS run extracts, a `runnel_run_progress` event per stream reports how far
it got: `run_id`, `pipeline_id`, `stream_sha256`, `records` and `pages` handed to
the destination so far, `checkpoints` committed (`commit_granularity:
window`), and `elapsed_seconds`. It is emitted at each checkpoint, at most
once a minute otherwise, and when the stream's output is finished. A stream that
read the windows its run could hold and left the rest for the next run emits one
with `windows_remaining: true`; that run still succeeds, and its run record and
`runnel run --json` result carry `windows_remaining: true` on every destination. A backfill
that stops making progress shows as events whose counts stop growing. `runnel
serve` forwards these events with the lifecycle events.

A run stopped by a budget (its outcome code is `execution_failed`, as for any failure of the
extraction) emits one `runnel_run_budget_refused` event at `ERROR` severity before it ends. It carries
`code: RNL-RUN-BUDGET`, `run_id`, `pipeline_id`, `stream_sha256` and `stream_index`, and the `limit`
that stopped the run: `memory` (the run's retained-memory budget refused an admission), `record` (one
record is larger than `resources.record_bytes`, or a page passed the record or response limit while it was read),
`records`, `pages`, `requests` or `partitions` (a quota at its ceiling). `remedy` names the setting that
raises it. The event also carries `page_size` (the provider page size the manifest sets, or `null`),
`memory_limit_bytes`, `memory_held_bytes`, `memory_peak_bytes`, `batch_bytes`, `record_bytes` and what the run had read
(`records`, `pages`, `requests`). The figures are estimates of retained heap, not process memory. Only a
stream read one window at a time reports it, and so does a fan-out refused at `limits.max_partitions` before its first partition is read; a stream read by parallel windows or by a pool of partitions fails with the generic outcome.
A run whose budget cannot hold the destination's writer buffer and the 2 x (`resources.batch_bytes` + `resources.record_bytes`)
kept free for the reader stops before its first request with the same event and `limit: "destination_buffer"`:
it has no `stream_sha256` or `stream_index`, and carries `destination_buffer_bytes`, `head_reserve_bytes` and
`required_memory_bytes` (the budget that admits it) beside `memory_limit_bytes`.
Filter with `jsonPayload.message="runnel_run_budget_refused"`.

A pipeline with no `limits` block runs with `max_requests` 100, `max_pages` 100, `max_records` 100,000
and `max_partitions` 1,000; the ceilings the loader accepts are 10,000, 10,000, 1,000,000 and 10,000.
A fan-out over more than 1,000 parents (or more requests than the limit) therefore reads what the
budget allows and then stops with this event, `limit: partitions` or `requests`, and `remedy` naming
the setting. It is not a quiet end of the run: set `limits.max_partitions` and `limits.max_requests`
for a stream that has a large parent. A parent state larger than the 64 KiB a stream keeps for its
partitions is trimmed (first the partitions the parent no longer lists, then those with the oldest cursor), and `runnel_partition_states_evicted` says so; the
partition read again after that starts from its first page, so its records can repeat, not vanish.
A parent whose kept rows exceed `resources.parent_cache_bytes` (64 MiB by default) is refused, not
read in a stream; see [memory sizing](memory-sizing.md#parent-stream-rows).

A deduplicating run (`append_deduped`, `overwrite_deduped`) its destination refuses emits one
`runnel_run_dedup_refused` event at `ERROR` severity: `code` is the registered code of the refusal,
`RNL-EXECUTION-DEDUP-BUFFER-EXCEEDED` (the in-memory buffer is full and no spill directory is set),
`RNL-EXECUTION-DEDUP-SPILL-CAP-EXCEEDED` or `RNL-EXECUTION-DEDUP-SPILL-UNUSABLE`, with `dedup_buffer_limit_bytes`
(an eighth of the instance memory by default), `spill_configured`, the `remedy` and the records read so far.
The outcome code is `execution_failed`, as for any failure of the run.

When a successful extraction evicts per-partition cursor entries to respect the
64 KiB state bound, its report records `partition_states_evicted` and safe
per-stream counts. GCS, BigQuery and DuckDB persist the total in the successful
run record, so recovery and reused invocation results retain it. Zero is omitted
from durable records for compatibility with earlier readers and golden records.
`runnel run --json` includes the count and `partition_state_warning`; source `read`
prints a safe warning.
GCS progress emits a warning event after extraction. `runnel serve` preserves the
count and fixed warning in progress logs and successful run responses. No partition identifier or
cursor value is included. These counts describe eviction operations, not unique
partitions over the pipeline's lifetime.

An evicted partition starts again from the configured start date when it returns.
Plain `append` can therefore contain repeated records; use `append_deduped` and
stable primary keys when repeats must collapse. This preserves the replay-safe
policy: Runnel does not automatically switch to a global cursor, which could skip
older records in newly discovered partitions. Partitioned streams do not use
window checkpoints; a failed run does not publish their candidate eviction state.

```text
jsonPayload.message="runnel_run_progress" jsonPayload.run_id="00000000-0000-5000-8000-000000000000"
```

A Job execution reference uses Cloud Run's `CLOUD_RUN_JOB` and
`CLOUD_RUN_EXECUTION` environment values. A Service reference uses its service name
and revision. The reference helps locate the relevant Cloud Run resource; logs are
diagnostic evidence only. Confirm a successful extraction through `runnel status`
and its pointer-reachable outcome, not from a log line alone.

Numeric partition identifiers used for incremental state that would change value
under legacy identity canonicalization fail with a configuration error before child source access or
candidate-state publication. Supply identifiers as JSON strings when needed;
safe historical hashes remain unchanged. The guard does not repair previously
collided state or reset it automatically. See
[numeric partition and job identifiers](async-source-jobs.md#numeric-partition-and-job-identifiers)
for the compatibility and replay guidance.

## Listing the newest runs

```sh
runnel status --pipeline PIPELINE_FILE --limit 20 --json
```

The list holds up to `--limit` runs (1 to 100, default 10), newest first, each with `run_id`,
`attempt_id`, `state`, `started_at`, `finished_at`, `rows`, `error_code` and `exit_code`; `more` says
older runs exist and `active_run` names the run that holds the lease. It reads the pointer, then the
terminal record of each listed run, and the archive segments only when the pointer's own history
holds fewer runs than asked for. A run that found nothing new stores no record, so it is not listed.
`exit_code` is derived from the stored outcome (`succeeded` 0, `failed` 3, `cancelled` 4) and is not
a stored field. For the committed state of each stream (the last run, the output schema and the
cursor) use `runnel state show --pipeline PIPELINE_FILE`; see [the CLI reference](../reference/cli.md#status-and-state-read-only).

## Runs with nothing new

On an object destination (GCS, S3), a run that finds nothing new is idle: every selected stream
staged no object, every cursor is unchanged, and the commit would have changed nothing in the commit
pointer but the entries that record the run itself. Such a run claims the lease and releases it, and
writes nothing else: no commit record, no run record, no history entry, no terminal outcome. After
it the pointer is the pointer before it, except for its fencing epoch, which every claim advances. A
run that only advances a cursor, the first run of a stream, a run that published a checkpoint and a
run that reserved record metadata still commit. A run reserves record metadata when it maps its
first record, so a run that reads no record reserves none. A failed or cancelled run is never idle.
The design and the invariants are in [the idle run note](../architecture/idle-run-note.md).

An incremental `append` stream asks its source again for the committed cursor value. The records at
that value were published, so the run does not write them again
(see [source execution](../source-execution.md)): a scheduled run of such a stream with no new
record is idle.

What an idle run reports:

- `runnel run --json`: `status: "succeeded"`, `idle: true`, `reused: false`, `manifest: null`,
  `outputs: []`, exit code `0`. `runnel serve` answers `POST /run` and `POST /pubsub` with `200` and
  keeps `idle: true`.
- The terminal lifecycle event (`phase: run`) has `state: "idle"` and no committed `attempt_id`, one
  event per selected stream with its `stream_sha256`.
- `runnel status` and `GET /status` report `pending` while it runs and `RNL-STATUS-RUN-NOT-FOUND` (`404 run_not_found` over HTTP) after, because
  it stored no record. Its answer and its lifecycle event are the evidence that it ran.
- The same idempotency key runs again: there is no stored outcome to return. It is idle again, or it
  commits what arrived since.
- It publishes no Iceberg snapshot and no events of its own. It does retry what an earlier run left
  pending (a snapshot not in the catalog, events not yet published), deciding from the reads every
  run makes before it starts, so with nothing pending it makes no extra request. When it publishes
  something, `runnel run --json`, the service answer and the terminal lifecycle event carry
  `published` with `iceberg_snapshots` and `events` counts; the run stays `idle`.

Recovery before a run reads the newest terminal record's stored run record instead of rebuilding
it, so a run no longer re-reads the previous run's output objects. A manifest that is missing, or that
belongs to another attempt, is still materialized.

## Log levels

The structured events on stderr share one process-wide level. Set it with the global
`--log-level` flag, which may come before or after the subcommand, or with `RUNNEL_LOG_LEVEL`;
the flag wins. The names are `error`, `warn`, `info` (the default) and `debug`, in any letter
case. Any other value, and an empty one, makes `runnel` exit 2 with `RNL-LOG-LEVEL-INVALID`
before any other effect.

The global `--quiet` flag (`-q`), or `RUNNEL_QUIET=1`, sets the level to `error`. Either one wins
over `RUNNEL_LOG_LEVEL`, and `--log-level` on the command line wins over both.

An event prints when its `severity` is at or above the level:

| Level | Prints |
| --- | --- |
| `error` | `ERROR` |
| `warn` | `ERROR`, `WARNING` |
| `info` | `ERROR`, `WARNING`, `NOTICE`, `INFO` |
| `debug` | every severity, including `DEBUG` |

The severity of each event maps to its level: `ERROR` to `error`, `WARNING` to `warn`,
`NOTICE` and `INFO` to `info`, `DEBUG` to `debug`. An unknown severity counts as `info`. The
field stays named `severity`, so existing filters keep working. At `error`, a successful run
prints no lifecycle line and a failed run prints its `ERROR` line.

Once per run, before its `started` lifecycle event, a `DEBUG` event named
`runnel_run_resources` states the memory envelope the run runs under: `run_id`,
`instance_memory_bytes` (`null` when no instance limit is known), `run_memory_bytes`,
`batch_bytes` and `record_bytes`. These are estimates of retained heap in bytes, not process
memory; see [Memory sizing](memory-sizing.md). `runnel serve` runs each of its `run` children at
the service's level, and it forwards only the lifecycle, progress, Iceberg full-listing, Iceberg pending and events
publication events, not this one.

When the Source lists `network.insecure_http_hosts`, each run also writes one `WARNING` event named
`runnel_insecure_transport` before its first lifecycle event: `run_id`, `pipeline_id`,
`insecure_http_hosts` (the entries as written, no URL, path, query or secret) and
`insecure_transport_warning`, the sentence that says credentials and data travel unencrypted, the
server's identity is not verified and anyone on the network path can read or change them. `runnel serve`
forwards it. The run's `--json` result then carries `insecure_transport: true`. See
[egress](egress.md#plain-http-for-named-hosts).

Run events carry `run_id`: the lifecycle events, the progress events, `runnel_run_resources`,
`runnel_insecure_transport`, `runnel_iceberg_full_listing` and `runnel_events_publication`. The Iceberg event is written once for each Iceberg
table whose publication listed every live file, with `table` and `reason`. `reason` is `view_rewritten`,
`no_view_digest`, `no_base_snapshot`, `manifest_list_unreadable` or `manifest_list_inconsistent` (all `WARNING`, to
alert on), or `carry_limit` (`INFO`, the planned regroup at 256 manifests). See
[the Iceberg destination](../compatibility/iceberg-destination.md).

While a table's Iceberg snapshot is not in the catalog, the run writes one `runnel_iceberg_publication_pending` event
(`WARNING`) for that table, with `table`, `step` (`publish`) and `reason`, and the run's events wait for it. `reason` is the closed class
of the cause (`credential`, `catalog`, `storage`, `conflict`, `schema`, `config`, `budget`, `setup` or `other`), with no value and
no sentence. A pending table without a `table` names the whole publication. The next successful run
publishes the snapshot and the events.

The events publication event (`runnel_events_publication`) is written after each publication of a destination's
`events` block. It carries the published count, `skipped` with `skip_reason` (the first skipped row's code),
`pending_runs` and `pending_rows`, `cursor_run_id` (the run the event cursor names after the publication), and
`error_code` and `error_object` (the SHA-256 digest of the committed object that stopped it) when the publication stopped.
While the snapshot is pending, the run logs the same event name with `pending` set to `true` and `reason`, and no count.
`pending` is `false` on every publication event. Its severity is `WARNING` when a row was skipped, the publication
stopped, or the snapshot is pending, to alert on, and `INFO` otherwise. See [destination events](../destination-events.md#when-events-are-published).

Events that describe the service or the process, not a run, carry no `run_id`:
`runnel_serve_shutdown` (`NOTICE`) and `runnel_serve_shutdown_incomplete` (`WARNING`), both
written by `runnel serve` when it stops, `runnel_serve_interval_skipped` (`INFO`), written with
`pipeline_id` and `start_index` each time a scheduled `interval_seconds` start is skipped because the
service's previous run still holds the run slot, `runnel_serve_backoff_skipped` (`WARNING`), written with `pipeline_id`, `start_index`, `failure_streak` and `backoff_seconds` each time a scheduled start falls inside the failure backoff that follows failed runs, and `runnel_serve_pubsub_run_failed` (`WARNING`),
written each time `POST /pubsub` answers a redelivery of a failed or cancelled run with
`run_already_failed`. The failed run's own lifecycle events carry its `run_id`. `runnel_serve_unauthorized` (`WARNING`)
is written when a request fails the token check and is answered `401`. It carries `method`, `route` (`/run`, `/pubsub`,
`/status` or `other`) and `reason` (`token_rejected`), never the request's own path, query or a header. It goes through the
level filter like every event, so `--log-level error` hides it. At most 5 are written per second, and the next
one carries `suppressed`, the count of the refused requests that were not logged. `runnel-transform serve` writes the event
`runnel_transform_serve_unauthorized` (`WARNING`) with `component`, `step`, `reason` and the route `/commit` or `other`; its `400` answers and
a receive failure have their own events, listed in [Transform run and service signals](observability.md#transform-run-and-service-signals).

Probe configuration for Cloud Run: set the startup probe on `GET /readyz` and the liveness probe on
`GET /healthz` (see [Cloud Run scheduling](cloud-run-scheduling.md#health-probes) for the values). `/readyz` answers
`200 {"ready":true,"checks":{...}}` only when the configuration loads and validates, the secret backend serves every
secret reference of the pipeline, and the control store answers a read of the pipeline's commit pointer path;
otherwise it answers `503 {"ready":false,"checks":{...}}` and each failing check is `"fail"` (`configuration`,
`secrets`, `control_store`). The check logs nothing: a failing `/readyz` is read from the probe's own status, and the
answer names no reference, path or error text. Results are cached for 5 s. `/healthz` is liveness only. A client that
holds a connection without finishing its request is answered `408` after 10 s (head) or 30 s (body); see
[server timeouts](cloud-run-scheduling.md#server-timeouts-and-limits).

When a Pipeline configures `interval_seconds`, a scheduled `POST /run` request answers after the
loop completes (and every slot is released) with `200` if every started run succeeded (idle counts
as success) or `502` if any started run failed. The JSON body lists all started runs in order and
the skipped count:

```json
{"runs":[{"run_id":"...","status":"succeeded","idle":false,"reused":false}],"skipped":0}
```

A run refused with `pipeline_active` adds to `skipped` and does not mark the response `502`.

A stored failure of a Pub/Sub run is acknowledged, and its objects reach the view on the next notification that
the service accepts. See [Cloud Run scheduling](cloud-run-scheduling.md) for the staleness bound and the dead-letter topic.

## Exit codes and panics

`runnel run` and `runnel serve`'s child runs exit with one of these codes:

| Code | Meaning |
| --- | --- |
| `0` | The run succeeded, or its stored success was returned again. |
| `2` | The run could not start from its input (configuration, idempotency key). |
| `3` | The run started and failed. A stored failure returned again also exits `3`. |
| `4` | The run was cancelled by SIGTERM or SIGINT. |
| `75` | The run was refused because another run holds the pipeline (`pipeline_active`). Nothing started; retry later with the same idempotency key. The value is `EX_TEMPFAIL` of the BSD `sysexits.h` convention. |
| `101` | A panic reached the top of the process on its main thread. |

Exit code `101` is Rust's status for an uncaught panic. The process writes no run outcome for it.
Panics on worker threads do not exit `101`: the run catches them, fails with `execution_failed`
and exits `3`. They still write the `runnel_panic` line described below.

A panic writes one line on stderr instead of Rust's default text. The line is a `runnel_panic`
event at severity `ERROR`, and it is written at every level, even `error`:

| Field | Value |
| --- | --- |
| `message` | `runnel_panic` |
| `event` | `runnel_panic`, the same name, so a filter on `event` finds every event |
| `level` | `ERROR` |
| `panic_message` | The panic text, at most 512 bytes. Only a panic written with a plain string literal carries it; a panic whose text is formatted at run time, such as `expect` or `unwrap` on a `Result`, carries `null`, because the formatted text can hold data. |
| `panic_payload` | `static` for a string literal, `formatted` for run-time text, `other` for a payload that is not text |
| `location` | The `file:line` of the panic |
| `run_id` | The run ID, when the panic happened inside a run after the run ID was chosen |
| `pipeline_id` | The pipeline ID, when the panic happened inside a run |

`runnel serve` forwards `runnel_panic` with those fields, so a child's panic appears in the
service log. A stack overflow, an abort or a signal writes no such line; expiry recovers those
runs in the same way.

A panic does not advance the run. It writes no outcome and no pointer, so the pipeline's
lease stays held until it expires. Nothing releases a lease on a panic: the only releases are a
commit, the release of an idle run and expiry, and a release that runs while the stack unwinds would write to the control
store from a failing process and would skip the expiry count. Expiry is the recovery path.
On GCS the lease lasts 90 seconds, and on DuckDB the run deadline plus 60 seconds, each
with 2 seconds of tolerated clock skew. After that, recovery records the run `failed` with
`execution_failed`. On those three destinations it also records `ended_by_expiry`, so the same
Run ID runs again, up to three attempts (see [Run status](#run-status-and-cloud-run-logs)).
A commit that completed before the panic keeps its committed outcome, and `runnel status` shows it.

## Considered and deferred

### Re-run a stored failure on redelivery

Option considered: answer `502` on a redelivery of a stored `failed` or `cancelled` run, and run it again as a new attempt,
so a transient failure heals without a later raw commit. It was deferred, because the existing rule does not cover it.
The facts, from the code:

- The only re-run rule is for an attempt that ended by an expired lease, recorded by recovery:
  `runnel/core/src/commit/recovery.rs` writes `ended_by_expiry` only for destinations whose
  `retries_expired_runs` flag is set (GCS and DuckDB; BigQuery is not).
- A stored `failed` or `cancelled` run is reused: `runnel/core/src/commit/run.rs:294` returns it unless
  `ended_by_expiry` is set.
- The claim refuses a stored terminal run unless it is expiry-retriable:
  `runnel/core/src/commit/lease.rs:205-215`.
- A new attempt replaces the stored manifest only when that manifest ended by expiry:
  `runnel/core/src/commit/run_manifest.rs:631-640`.
- Expiry re-runs stop after `MAX_EXPIRED_ATTEMPTS = 3`, counted over the run's expired outcomes:
  `runnel/core/src/commit/recovery.rs`.

Such a change would need: a rule scoped to `pubsub-` idempotency keys (the serve parent passes a flag to its run child),
BigQuery left out, a rerun gate at the claim, at the reuse decision and at the manifest replacement, the three-attempt
count over `failed` and `cancelled` outcomes, and a `run_already_failed` ack after the third attempt, with a dead-letter
topic on the subscription. A generic rule would also change scheduler retries and contradicts the `cancelled` rule above,
so it is out of scope.

## Source HTTP failures

A terminal source-response failure or exhausted source-request retry retains safe HTTP evidence in the optional `http_error`
object on native `run --json`, `status --json`, run records and terminal run
lifecycle events. Native `check --json` and `discover --json` include it in their
structured errors; dynamic HTTP resolver failures include it in their validation
diagnostics. The fields are `status` (numeric, or null when no response arrived),
`category` (`config_error`, `system_error` or `transient_error`), `action`,
`attempts`, `retry_exhausted`, and optional `stop_reason` and `request_id`. `request_id` is
the provider's request ID from the response that ended the request: the first usable of the
headers `x-request-id`, `cf-ray` and `x-amzn-requestid`, visible ASCII, at most 128 bytes. No other
header is kept, and a failure with no response, or a response without one of these headers,
omits the field. A binary that predates the field refuses a run record that carries it.
The stable run `error_code` remains
`execution_failed`. Legacy records and failures without an HTTP cause omit the
object. Authentication endpoint failures retain their authenticator error codes
and carry the endpoint's status and actual attempts. Malformed or missing tokens
retain a successful 2xx response as context without exposing token contents.

Resource-budget, retry-delay and deadline stops retain their primary error type
and the preceding HTTP context in `stop_reason` (`budget`, `deadline`,
`wait_exceeds_budget`, or `wait_exceeds_maximum`). They are distinct from exhausting
retry attempts: `retry_exhausted` remains false. Authentication reasons use
`oauth_token_endpoint`, `oauth_token_malformed`, `oauth_token_missing`, and the
corresponding `session_login_endpoint`, `session_token_malformed`, and
`session_token_missing` values. A token endpoint retry-delay budget now reports
its actual budget stop rather than the former generic endpoint failure. A token
endpoint that answers 429 or a 5xx with `Retry-After` is waited for that long; a
wait that does not fit the retry budget or the run deadline stops the run before
sleeping with `stop_reason` `wait_exceeds_budget`, and one past 300 seconds with
`wait_exceeds_maximum`, as for a source request.

The context lasts only for the request being retried and is cleared after a
successful response. If the adapter refuses an oversized response body, it keeps
the newly received status; a 503 followed by an oversized 200 reports the 200
budget stop, not the earlier 503. Until the body is accepted, the diagnostic uses
the status-derived default action and does not evaluate body predicates.
Stops before any request have no fabricated HTTP evidence.
Cancellation and lease failures keep their existing handling. Rotated OAuth
refresh tokens are stored before reporting a pending stop. Records without a
`stop_reason` remain readable, and the field is omitted for plain HTTP failures.

Provider bodies, headers, URLs and manifest-defined error messages are never
retained in these diagnostics.

### Error kind for monitors

A failed terminal lifecycle event carries `error.kind`, a stable value to group
alerts by. It is derived from `stop_reason` when there is one, and otherwise from
`status`. Its values are:

| `kind` | When |
| --- | --- |
| `auth` | HTTP 401, or an authentication stop (`oauth_*` or `session_*`) |
| `permission` | HTTP 403 |
| `not_found` | HTTP 404 |
| `rate_limited` | HTTP 429 |
| `server` | HTTP 408 or any 5xx |
| `transport` | No HTTP response: name resolution, connect, TLS, reset or timeout |
| `rejected` | Any other 4xx, such as 400, 405, 410 or 422 |
| `redirect` | Any 3xx; a redirect is never followed |
| `budget` | A resource or retry-wait budget stop (`budget`, `wait_exceeds_budget`, `wait_exceeds_maximum`) |
| `deadline` | The run deadline stopped a request |
| `other` | A failed run without HTTP evidence; its `error_code` says why |

### Can this failure be retried

The same `error` object, and the JSON a failed `runnel run --json` prints (its error object and the
stored result of a failed key), also carry two fields for a scheduler that must decide whether to run
again. They are written to the output only; nothing about them is stored in the run record.

| Field | Values |
| --- | --- |
| `retry_class` | `transient`: no response, 408, 429, a 5xx, a retry-wait or run budget, the run deadline, a token endpoint that stayed unavailable. `config`: 401, 403, a refused or missing token, a secret that failed. `input`: another 4xx, a redirect, an invalid manifest or configuration. `unknown`: anything else. |
| `retryable` | `false` for `config` and `input`, where running the same input again cannot succeed; `true` for `transient` and `unknown`. |

Exit codes do not change: a failed run still exits `3`. A failure with no `retry_class` (a build before
this field, or a stored failure that predates it) is read as `retryable`, as before. The
[result classifier](orchestrators.md#the-result-classifier) reads the field, so a `config` or `input`
failure is not retried with a new key.

`runnel serve` forwards `http_error` with only its `status`, `category`, `action`,
`attempts`, `retry_exhausted` and `stop_reason` fields, `error` with only `kind`, `retryable` and `retry_class`, and
`component`, `step`, `diagnostic`, `transport_kind` and `reason` when each is a closed identifier
or code. It forwards `file_key` only when it is 1 to 256 bytes of printable ASCII (see
[File landing failures](#file-landing-failures)). A failed Kafka, Pub/Sub or Sheets destination
names its `step` and a closed `reason` class the same way; see
[Stream and sheet destination failures](observability.md#stream-and-sheet-destination-failures).
The failing stream name and the transport cause are not in the terminal event: a failure
is written once per selected stream, and the persisted record does not keep the cause (that
needs a record change, which is deferred). The cause of each attempt that got no answer is in
the telemetry instead: the `cause` attribute of `runnel.http.requests` and
`runnel.http.request.duration` and the `runnel.request.cause` attribute of the request span,
one of `dns`, `connect`, `tls`, `timeout`, `reset` or `other` (see
[Observability](observability.md#metrics)).

## File landing failures

A pipeline that lands raw files (a stream with a `files` block) stops with
`RNL-FILES-WRITE-FAILED` when the destination cannot write or finish a new file, with
`RNL-FILES-EXISTING-UNREADABLE` when it cannot read or record an object already at a file's key,
and with `RNL-FILES-SINK-UNAVAILABLE` when it cannot open a sink at all. The failed terminal and
lifecycle events of such a run carry up to four more fields beside `component`, `step` and `diagnostic`:

- `reason`, a closed label of the answer that stopped the file (the table below). It is the
  `reason=` of the error text, and it never holds provider text, a URL or a header.
- `file_key`, the key of the file's object below its stream directory, which the pipeline's
  filename template produced. It is present only when the key is 1 to 256 bytes of printable ASCII
  with no control character; a key of any other shape is left out and the event stays whole.
- `storage_class`, the class of the object store's answer behind a `sink_storage` or `sink_deadline`
  (see [File landing signals](observability.md#file-landing-signals)): `unauthenticated`,
  `forbidden`, `not_found`, `precondition`, `rate_limited`, `server`, `timeout`, `transport` or
  `other`. It is present when the sink could tell, and it is a second field, not a new `reason`: the
  `reason` tokens of the table below are unchanged.
- `worker_errors`, how many of the file workers of the page ended in an error. The event keeps the
  first error; this says whether it was the only one.

None of the four is present on a run that failed for another reason. `runnel serve` in
single-pipeline mode forwards `storage_class`, `worker_errors` and the `runnel_file_retry` event of
its `run` child to its own log (see [the serve relay](observability.md#runnel-serve-the-child-the-relay-and-the-events-of-the-service)),
and the child's own OTLP export carries them too. In hosted multi-pipeline mode, which runs in
process, they are in the service log.

| `reason` | What happened | What to do |
| --- | --- | --- |
| `sink_deadline` | A call to the object store ran out of its time: 30 s for a metadata read or update, 300 s for reading an object to record its digest, or what is left of the file timeout for the upload. The call may have taken effect. | Look for a slow or blocked path between the run and the store (egress, proxy, store latency in that window). If the object was uploaded, the next run finds it and records its digest. |
| `sink_storage` | The object store answered a call with an error. | Check the store's status, quota and the run's permissions for that bucket and prefix, then run again. |
| `sink_client` | No storage client could be built to open the sink, so the run stopped before it landed a file (with `RNL-FILES-SINK-UNAVAILABLE`). | Check that the run can load its credentials, for example that the instance's metadata endpoint answers. |
| `sink_not_found` | The object, or the directory of its path, was gone when the sink needed it. | Look for something else that removes objects under the stream directory, such as a lifecycle rule or a cleanup job, and run again. |
| `sink_invalid` | The sink refused a request as input: a name or path outside its area, a name held by something other than a file, or an object larger than the bound of the digest read. | Check the destination path and that nothing else writes under the stream directory. |
| `sink_exists` | Another writer created or replaced the object while this run worked on it. | Run one run per pipeline at a time. |
| `sink_source` | The reader of the download that the sink was given failed, so nothing was stored. | Run again. |
| `sink_integrity` | The sink reported that a stored object does not match what it was sent. | Run again; if it repeats, remove the named object so that the next run uploads it again. |
| `sink_incomplete` | The sink returned before it had read the whole body. | Run again. |
| `object_vanished` | An object that blocked the upload was gone when it was read. | Run again; look for a cleanup job as under `sink_not_found`. |
| `sink_unavailable` | The sink could not be reached or refused the write and cannot say more. | Check the destination's storage access and availability, then run again. |

What the run retries before it stops:

- A call to the object store that ends in `sink_storage` or `sink_deadline` is repeated up to three
  times, after pauses of 100, 200 and 400 ms. Before each repeat the client is rebuilt; if it cannot
  be rebuilt, the call repeats with the client already held. The worst case of one such call is four
  attempts of its own timeout plus 0.7 s: about 121 s for a metadata read or update, and about
  1,201 s for the digest read.
- When the digest of an uploaded file cannot be recorded in time (`sink_deadline` or `sink_storage`
  on that step), the file is tried again within the file's own attempts and its file timeout, as a
  stream timeout is. The object is already there, so the retry adopts it by a bounded read and the
  file ends `reused`. Only when the attempts or the time are used up does the run stop, with the
  `reason` of the last failure.
- The upload of a new file (`create`) is repeated up to three times, after pauses of 100, 200 and
  400 ms, when the store's answer is `rate_limited`, `server`, `timeout` or `transport`, and the
  sink still holds every byte it read of the body (the first 768 KiB). The repeats share the time
  left for the file. Any other class (`unauthenticated`, `forbidden`, `not_found`, `precondition`,
  `other`), an error of the source, or a body read past 768 KiB stops the run at once;
  `storage_class` and the counter `runnel.file.attempts{stage="upload", result="failed"}` say why.
- Every repeat is said: one `runnel_file_retry` warning for each, and the counters
  `runnel.file.retries` and `runnel.file.attempts` (see [File landing signals](observability.md#file-landing-signals)).
- Any other landing failure stops the run at once. A run that stopped leaves its uploaded objects,
  and the next run adopts them without a source call.

## Records the mapper refuses

A record that cannot be written under the stream's schema (a required field it lacks, a value that
does not fit its column, a field named like a Runnel column, a record that is not an object) stops
the run. The run's outcome code is the refusal's own registered code, one of `RNL-MAPPING-REQUIRED`,
`RNL-MAPPING-INCOMPATIBLE`, `RNL-MAPPING-PAYLOAD-COLLISION`, `RNL-MAPPING-METADATA-COLLISION`,
`RNL-MAPPING-PAYLOAD-INVALID`, `RNL-MAPPING-METADATA-INVALID` or `RNL-MAPPING-RECORD-INVALID`, not
`execution_failed`; the run record stores it, so `runnel status` and a replay of the same idempotency
key report it too. The cursor does not move.

The failed `runnel_run_terminal` and `runnel_run_lifecycle` events and the `Failure:` line of the text output say where it stopped, and never the value:

- `stream`, the stream's name.
- `field`, the JSON pointer of the column the refusal names (`/id`, `/items/0/id`; a `/` in a name is
  written `~1`). It is absent when the whole record is refused. A pointer longer than 256 bytes or not
  printable ASCII is left out.
- `record_ordinal`, the record's zero-based position among the records of its stream, as the run numbers them.

```bash
jq -R -c 'fromjson? | select(.event == "runnel_run_terminal" and (.error_code // "" | startswith("RNL-MAPPING-"))) | {run_id, error_code, stream, field, record_ordinal}' run.log
```

Only the `RNL-MAPPING-*` codes become the outcome code. A record that the date partitioning or a
deduplicating write refuses keeps its own outcome (`execution_failed`, or the deduplication code a
repair reports) and names its code in `diagnostic`; the same three fields say where it stopped. A run
that ends on a mapping code counts under `error_class` `other` (see
[Observability](observability.md)).

## Reset one stream cursor

Use `runnel state reset` only when you intend to replay an incremental stream, or to let it continue under a
new identity (see [Continuing under a new identity](#continuing-under-a-new-identity)). The stored key is the
JSON tuple `[namespace-or-null, stream-name]`; the confirmation value must exactly match that serialized key.
Reset refuses any pipeline with an active run, including one whose lease deadline has passed.

For the one stream, a reset:

- clears its cursor checkpoint;
- for BigQuery, drops its committed table reference, so the next run re-syncs into the pipeline-scoped
  table;
- releases the output identity of its committed GCS view, so the next publication may continue that view
  under another identity (below).

GCS output, BigQuery table data, raw owner markers and run history stay intact. No object is deleted or
rewritten, and the committed parts, view and history are not changed. The pointer records the reset ID,
exact stream key, and timestamp in the same generation-fenced update, without recording the previous cursor
value.

```sh
cargo run --locked -p runnel -- state reset \
  --pipeline PIPELINE_FILE \
  --stream-key items \
  --confirm items
```

The command prints what the reset cleared for the stream, for the audit record:

```text
Cursor reset committed at pointer generation 42 (audit ID: 3f1c...).
Cleared cursor checkpoint: yes.
Cleared external table reference: no.
Released stream identity: schema <64 hex>, format <64 hex>. The next commit adopts a successor identity only when its columns are unchanged.
```

A stream with no committed view prints `Released stream identity: none`. A repeat of a reset that an earlier
attempt already applied under the same audit ID prints that no clearing is reported, because the pointer no
longer shows what that attempt cleared.

Source data may replay from its configured start after reset. For an append stream, rows already in the folder
replay as duplicates unless they are removed or ignored first. State remains absent until a complete
selected-stream incremental commit advances it. Run `runnel status` and inspect the pipeline pointer's
`state_reset_audits` for the durable audit history. Older audits move into the
[commit pointer archive](commit-pointer-archive.md).

### Continuing under a new identity

A committed GCS view is written under one output identity. For a date-partitioned stream with a transformation
outside the partition-composition-safe set, the identity also hashes the configuration keys the stream's
definition references, its resolved definition, and its partition composition. A pipeline whose config sets
a window bound (for example `end_date` on a backfill) and its live continuation without it therefore have
different identities, even when the rows have the same columns. Without a reset, an append under the other
identity is refused with the `AppendIdentityMismatch` commit error, and the refusal stays.

After a reset of the stream, the next publication under a new identity is accepted only when all of these
hold:

- the output format is the same;
- both schema documents are recorded, and both are partition compositions with the same `mapping_policy` and
  `base_output`, which is the same set of columns.

So the columns must be unchanged, and only the partition composition may differ.

The accepted append then goes to the same view and the same raw folder. The folder comes from `raw_path` and
`raw_name`, not from the identity, so its owner marker still names the same pipeline and stream. The parts
committed before the reset stay in the view in their order, the view takes the new identity, and the identity
it held is kept in the view's `previous_identities` list. The view does not tag each part with an identity, so
that list is the record of when the identity changed.

The first successful publication of the stream after the reset decides the release. A publication under the
old identity ends the release too, so a later append under the new identity is refused again. An overwrite
replaces the view and its `previous_identities` list.

A reset does not release a column change. An added, removed or retyped column, or a changed format, still
refuses the append. Such a stream needs an overwrite run for its folder, or a new pipeline and a new raw
folder, as described in [Binding an incremental cursor to a source](source-identity.md). A reset also does not
drop a live full-refresh continuation, which keeps refusing a different identity.

## Memory sizing

Choose the Cloud Run memory size per write mode from
[memory sizing per sync mode](memory-sizing.md). Streaming modes (`append`,
`overwrite`) keep a flat heap; dedup modes hold the whole run in memory.

## Empty overwrite protection

Object stores (GCS, local, S3 and Azure Blob), BigQuery, DuckDB, PostgreSQL,
MySQL, SQL Server and Databricks default to `reject_empty_overwrite: true`.
An `overwrite` or `overwrite_deduped` run fails if a selected stream has no
output records, including when a filter removes every row. The run preserves
the prior view or table. Set `reject_empty_overwrite: false` to allow a
zero-row replacement. Append modes accept an empty result.

GCS extraction can create attempt-scoped staging objects before the run finds
an empty stream. Those objects stay outside the published view. BigQuery
checks all fresh streams before provider writes or durable query intents. An
existing BigQuery intent resumes with its accepted record counts even if the
retry has empty input, because a provider job may already have started. The
default BigQuery guard buffers overwrite rows until extraction ends, within
the [guarded overwrite memory bound](memory-sizing.md).

For a GCS destination with `layout: flat_parts` and `format: parquet`, set
`reject_empty_overwrite: false` and `empty_part: true` to publish a zero-row
schema-only Parquet part for an empty replacement.

## Source schema observations

Source-schema observations report `examined`, `matching`, and `mismatching`
counts per stream. They observe rows after source normalization, before pipeline
filtering or destination mapping, and count only successful page handoffs.
`schemas_validated` retains its existing meaning: matching source rows. A stream
without a usable source validator has no observations; it does not accumulate
mismatches. Mismatches do not reject source rows; destination types remain strict.

Run records and run JSON output preserve these counts by stream key; the readable output names each stream by its name, or `namespace/name`.
Source exercise/check JSON reports use safe source indexes. Source reads report
counts on stderr, without record values. Checkpoints store cumulative snapshots: a failed run reports its latest
published snapshot, while a completed run reports its full extraction. DuckDB
staging and BigQuery query intents retain observations through publication retries.
Old records without observations remain readable and do not invent counts.

### Schema validation of a run

The mapper writes a value as null when its JSON type is not the one its optional column declares
(see the [output contract](../reference/output-contract.md)); the row keeps the value in
`_runnel_data_json` and lists the change in `_runnel_metadata_json`. A run counts these values
beside the observations, and `runnel run --json` reports both as `schema_validation`, by stream key:

```json
{
  "schema_validation": {
    "[null,\"orders\"]": {
      "examined": 1200,
      "matching": 1188,
      "mismatching": 12,
      "rows_with_nulled_values": 12,
      "nulled_by_field": {"amount": 12}
    }
  }
}
```

`nulled_by_field` lists at most 20 declared field names, the ones with most values;
`nulled_in_other_fields` counts the values of the rest and is left out when it is 0. A stream the
run validated nothing of is absent. The numbers are the run's own: unlike the observations they are
not stored in the run record, so a result read back later (`runnel status`) does not carry them. The
`runnel_schema_validation` event and the `runnel.schema.records` and `runnel.schema.field_changes`
metrics report the same counts (see [Observability](observability.md)), and the
[`valid_records`](../reference/quality-checks.md) check stops a commit that holds too many invalid
records. A run with a record that did not match or a value written as null prints a line naming the
stream and the counts.

## Deduplicating finish failures

A run whose deduplicating finish fails ends `execution_failed` and names the failing step in the
optional `execution_failure` object. `step` is `committed_read` (a committed object read back for
the merge) or `dedup_finish` (the merge and the writes of its winners, after every committed object
was read). `kind` is one of `deadline`, `lease`, `sink`, `budget`, `dedup_spill_unusable`,
`dedup_spill_cap_exceeded`, `configuration`, `cancelled` or `other`. The object appears in native
`run --json` results, run records and the terminal lifecycle log event, and stderr prints it as
`Execution failure: step=<step> kind=<kind>`. It carries no record, URL or provider text. Legacy
outcomes and every other failure omit it.
