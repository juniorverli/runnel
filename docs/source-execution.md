# Source execution

Runnel reads a manifest (`kind: manifest`) and executes it in its own Rust runtime: there is no
per-API code. The components the engine accepts and the
limits of each are in the [native manifest coverage](reference/native-manifest-coverage.md).
A component the runtime does not execute fails preflight, before any source or destination
effect.

## Commands and effects

`runnel source describe <id>` prints every value the manifest's `config_schema`
asks for, with the `pipeline create` flag that gives it; add `--json` for JSON.
A native manifest that declares no `config_schema` asks for no value.

`runnel discover --pipeline pipeline.yaml` returns
the source's available stream catalog, inline JSON schemas, primary keys,
cursor fields, and supported sync modes; it also indicates a configured mode
where that stream is selected. It does not require a destination. The same offline validation runs first. When the manifest defines HTTP-backed
dynamic streams or runtime schema loaders, discovery resolves them through the
injected HTTP and secret ports under the configured request and time budgets; this operation
does not read records for publication, write to a destination, or commit state.
Runtime schema loaders are fetched with a bounded sample and their resolved
schemas are included in the catalog.

`runnel read --pipeline pipeline.yaml` runs the
selected streams without requiring a destination and writes JSONL to stdout:
one `record` envelope per source-shaped record, followed by one `state` envelope
containing candidate cursor values keyed by the canonical `[namespace,name]`
stream key. Pass that `state` object's contents back with `--state` to continue
an incremental read. Read applies the manifest's source transformations and
schema checks, but skips Runnel destination mappings; it never publishes output
or commits the emitted candidate state.
The read sink independently enforces the configured record-count limit
and a 64 MiB serialized-record-output ceiling before retaining each page. A
page that would exceed either bound is rejected atomically, even if a
registered source adapter ignores its supplied limits.

Every source operation automatically loads and validates its Pipeline document (with the source manifest it names) offline before any network effect. `check`, `dry-run`, `discover`, and `read` do not write to a destination or commit state; `run` also validates destination credentials and control state before source or publication effects. A failure stops the operation before the source is contacted. `source describe` reads only the manifest. This preflight is an internal gate, not an operation of its own. `runnel validate` runs the same gate as an optional standalone diagnostic command, without contacting the source or cloud. `check` is a separate network operation that exercises the manifest's configured check stream. It does not run implicitly before other operations. Each operation passes offline preflight first, then makes only the network requests its own behavior requires, and stops on its own errors. `runnel dry-run` performs a bounded sample extraction and discards records; `runnel check` checks the first response of each configured check stream and discards records; both take `--pipeline pipeline.yaml`. `runnel run --pipeline pipeline.yaml` extracts and publishes through the selected destination adapter. `serve` exposes the configured execution service. See the [README](../README.md) for the document format and [operations guides](operations) for deployment and run controls.

Validation is offline. Dry-run, check, and run can call the configured source
and access referenced secrets. Check and dry-run do not verify destination
cloud permissions or persist output. A successful validation does not prove
that an API is reachable; `check` exercises the configured check stream
over the network. `dry-run` and `run` discover reachability while executing
their own bounded extraction. Only `run` publishes destination output
and advances committed state. Source manifests are never rewritten. Secret
values are resolved through the secret adapter and are not included in reports
or lifecycle logs. Authentication support is deliberately bounded; consult the
[native manifest coverage](reference/native-manifest-coverage.md) rather than assuming every authenticator is supported.

## Retry and resource bounds

Requests, pages, records, response bytes, partitions, retries, retry delay, and
elapsed time have explicit run limits. A retry occurs when an approved response
rule selects it or, for a status no rule matched, by the default error
mapping (408, 429, 500, 502, 503, 504, and a request that got no answer),
within the run's retry limits; any other failure, a redirect included, fails.
The fallback also retries an unmapped status such as 409, 422, 501 or
520 to 530, but Runnel fails 410, 413, 414 and 415 at once, and a certificate
error, because waiting cannot fix them.
The default run budget is twenty retries, never more than five for one request,
and 30 seconds of cumulative retry wait. A pipeline may explicitly raise the
run budgets to 1,000 retries and 3,600 seconds; the request, elapsed-time and
per-request handler limits (five retries) still apply independently. A 429 or
503 with a `Retry-After` waits that long, within these budgets. Otherwise the
default backoff waits 1, 2, 4, 8 and 16 seconds,
plus up to 20 percent of jitter; under the default 30-second budget the fifth
wait does not fit and ends the request.
A manifest that knows its API needs longer waits can say so with
`max_total_wait_seconds` (1 to 3,600) in its `retry` block or in a handler: the
run's retry-wait budget is then the larger of the 30-second default and that
value. A Pipeline that sets `limits.max_retry_delay_seconds` to anything but 30
decides alone, higher or lower than the manifest; a Pipeline value of exactly 30
reads as unset. The run deadline bounds every wait whatever the budget says.
The OAuth and session token endpoints wait like a source request: a
`Retry-After` (seconds or an HTTP date, at most 300 seconds) when the response
carries one, otherwise the same default backoff, within the same budgets.
A manifest `max_attempts` above six therefore promises retries that never
happen, and `runnel validate` refuses it.
One request waits at most 300 seconds; a manifest may set a lower limit with `timeout_seconds`, or `timeout` (`connect_seconds`, `read_seconds`, `total_seconds`), and a timed-out attempt is retried like a request that got no answer. Backoff,
request counts, response sizes, and waits are bounded by the run's configured
limits. A decoded page reaches the sink only after the full response page has
been decoded and validated.

## State, failure, and recovery

An HTTP `IGNORE` rule can treat the first response to a read as empty. If a
rule matches a later page, the read fails as incomplete. The run leaves the
affected window unpublished and retains earlier checkpoints. A plain
`RESET_PAGINATION` fails if it would replay an already read page, including a
page carried from a prior attempt. A reset with `split_using_cursor` is not
affected. See [Delivery guarantees](reference/delivery-guarantees.md).

Incremental runs start from the last committed Runnel cursor. A record without
a readable cursor value (missing, null, or not in the cursor's formats) is still
synced and does not move the cursor. Candidate cursor
values are published only with the destination commit, so a failure before
commit leaves the old checkpoint authoritative. A subsequent attempt may replay
source data since that checkpoint; Runnel does not promise to resume at the
exact failed page or record. `runnel status` and structured lifecycle events
report run state and safe error codes without URLs, headers, bodies, credentials,
or cursor values. BigQuery additionally records durable query intent and
reconciles the stable provider job before publishing table references or
cursors. See [run status and logs](operations/run-status-and-logs.md) and the
[BigQuery migration and recovery guide](operations/bigquery-migration.md).

A substream's cursor is kept per partition, in at most 64 KiB (several hundred
partitions). Past that, Runnel drops the partitions the run did not resolve
(gone from the parent), then the ones with the oldest cursor, never the one
being read; a dropped partition is read again from the start date when it
next appears. With more live partitions than fit, the quietest are dropped and
re-read in full on every run: records then repeat on every run, which an
`append_deduped` destination absorbs and a plain `append` one keeps, but none
is skipped. Every stream's state shares the commit pointer's 1 MiB, so many
such substreams on one pipeline can still fill it. Runnel keeps one cursor for each partition and does not switch to a global one.

A pipeline with `commit_granularity: window` (one incremental stream that
is not a child and has no partition routers, with a stepped datetime cursor, on
a destination that takes checkpoints: DuckDB, or GCS with `write_mode: append`;
on GCS its output may be date partitioned, and each checkpoint then publishes the
open part of every date the window touched) commits each
datetime window as it is read: its rows and its cursor together. BigQuery,
PostgreSQL, MySQL, SQL Server, Snowflake and Redshift accept the setting too, but
commit the windows a run read only with the run
(a run that fails keeps none of them, as without it); they gain the backfill over
several runs described below, and, as for the others, its cursor becomes the
last window's end rather than the greatest record's (use a lookback for sources
that index records late). On GCS a
checkpoint stages the window's buffered records, verifies the objects, and
publishes them with the cursor in one commit-pointer CAS while the run stays
active (owner, fence and lease unchanged); the run's final commit adds what
is left. A run that fails after a checkpoint keeps what it published. Its Run
Manifest lists those objects under `checkpoint_outputs` (oldest first; also in
`runnel run --json`), apart from `outputs` and `counts`, which describe the final
commit, so the manifests list every object a run made visible, a failed run's
included. When the cursor declares an
`end_time_option`, a window's checkpoint is its end, records or not;
a quiet stretch still moves the cursor, and the cursor
can reach the run's clock (use a lookback for sources that index records late).
The resume is inclusive: a run asks its source again for the committed cursor
value, so the records at that value come back. Every incremental `append`
stream with one datetime cursor value (not one per partition) commits, with its
cursor, how many times it published each record at that value, by the digest of
the record. This holds with `commit_granularity: run` and `window`, and with any
number of selected streams. The next run skips that many occurrences and writes
every other record, so a record that shares the cursor value but was not
published before is kept, and a run with nothing new writes nothing and is idle
(see [runs with nothing new](operations/run-status-and-logs.md#runs-with-nothing-new)).
A cursor value with more than 256 distinct records commits no counts, and the
next run writes those records again. Records older than the cursor value that a
lookback reads again are also written again in `append`.
Without an end option the checkpoint is the greatest cursor read. Such a stream
also reads a history with more windows than the run's `max_partitions`: the
run reads and checkpoints the windows it can hold, then ends successfully
with its cursor at the end of the last window read (a record dated past it, from
a source that ignores the end bound, never moves the cursor over the windows
left; in `append` such a record is written again by the next run). Its Run
Manifest says `windows_remaining: true` (as do `runnel run --json` and, on GCS, a
progress event); the run that reads the last windows omits it. The next run
starts there, so a backfill finishes over
several runs, each succeeding, provided the partition limit is what stops each
run: size `max_partitions` so a run's windows fit its deadline and, on
BigQuery, the run's record and byte stage limits, since a run stopped by any
other limit fails (and on BigQuery, PostgreSQL, MySQL, SQL Server, Snowflake and
Redshift keeps nothing). `runnel run --max-runs N`
chains such runs in one process: while a run succeeds with `windows_remaining`,
the next starts (its own run ID, derived from the idempotency key, and its own
deadline), up to `N` runs; `--json` prints the last run's result with `runs`.
On BigQuery, PostgreSQL, MySQL, SQL Server, Snowflake and Redshift, which commit a
checkpointed run's windows only with the run, `max_partitions` is then the number of windows published together: with `1`
(plus room for the window re-read, see above) each window is published as soon as
it is read. Each run re-reads the window its
last checkpoint ended in (the start is inclusive, minus any lookback), so give
`max_partitions` room for that window, the lookback and at least one new
window; a run that could only re-read windows it already read stops before any
request (`CheckpointNoProgress`). With `write_mode: append` the re-read window
is appended again; `append_deduped` keeps one row per key. Any other stream
whose windows exceed the limit fails before its first request, since it could
commit none of them.

Runnel's committed destination modes include full-refresh append, full-refresh
overwrite, full-refresh overwrite-deduped, incremental append, and incremental
append-deduped, subject to each destination's validation rules. Deduplication
keeps one deterministic winner per declared key and can use the source cursor
for ordering. Dedup modes buffer more data and have separate resource bounds;
they are not equivalent to a dead-letter queue or per-record error table. The
[destination contract](compatibility/destination-output-contract.md)
documents mode pairs, output layouts, dedup rules, and provider verification
gaps.

## Compatibility and verification limits

The runtime supports an explicit subset of manifest components, and it runs Runnel manifests only.
It runs no connector code of any language. Local tests cover BigQuery publication through injected
clients; successful live provider access has not been verified.

Offline fixtures and compile-checked conformance cases are not proof of live
provider behavior. GCS exact-generation reads and old-or-new publication, live
BigQuery behavior, and side-by-side output parity remain separate verification
gates. Do not describe those provider-level guarantees as proven until their
disposable-service verification is complete.
