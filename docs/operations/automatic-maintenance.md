# Automatic maintenance of a pipeline's storage

`runnel serve` can clean up after its pipeline on its own. Three collectors used to run only when
someone called them; with the `maintenance` block they run inside the service, on a tick.

| Collector | Removes | By hand |
| --- | --- | --- |
| Staging | Staged objects under `[<prefix>/]_runnel/staging/<pipeline>/` that no committed view or history references, older than `min_age_seconds` | `runnel-ops gc --delete` |
| Run index | Run index objects no commit pointer reaches, older than `min_age_seconds` | `runnel-ops history index --collect --apply` |
| Flat parts | For `layout: flat_parts`, published names under `[<prefix>/]raw/<raw_path>/<raw_name>/` outside each stream's current list, after finishing any publication a crashed run left pending | `runnel-ops flat-parts --prune` |

The block is off by default. Control records and staging live under `[<prefix>/]_runnel/`, extracted
data under `[<prefix>/]raw/` (see the [raw layout](../architecture/bigquery-readable-raw-layout-2026-11-20.md)).
The tick never deletes a file in `raw/` that a committed view references: a published name is removed only
when it lies outside the stream's current list, and a staged object is removed only when nothing
references it.

## Configuration

An optional `maintenance` block in the Pipeline document. Its shape is in
[`schemas/runnel-pipeline.schema.json`](../../schemas/runnel-pipeline.schema.json), and
`runnel validate` checks it offline (diagnostic `RNL-MAINTENANCE-INVALID`).

```yaml
maintenance:
  interval_seconds: 3600   # 300 to 86400, default 3600
  min_age_seconds: 1800    # default and floor, see below
  time_budget_seconds: 300 # 10 to 3600, shorter than interval_seconds, default 300
  enabled: true            # false keeps the block and turns the tick off
```

A block with no fields turns the tick on with the defaults. Without the block nothing runs.

`min_age_seconds` is never below the floor: twice the sum of the lease TTL (90 seconds) and the run
deadline (`limits.deadline_seconds`, 600 by default), and never below 30 minutes. With the default deadline the
floor is 30 minutes. A run's staged objects are always younger than that, so an object old enough to
delete cannot belong to a run that still holds its lease. `runnel validate` refuses a smaller value.

The service refuses to start with an enabled block when the destination is not `gcs` or the binary
was built without the `gcs` feature, so a pipeline never believes it is being collected when it is
not.

## What a tick does

- **Timing.** The first tick comes one `interval_seconds` after the service starts, plus the same
  deterministic per-pipeline jitter the run loop uses, so a fleet restarted together does not list its buckets
  together. Later ticks follow at the interval. A pass that outlasts its interval makes the next tick due one
  interval after it ended.
- **Skipped while a run is active.** If a run of this service holds a run slot when the tick is due,
  the tick is skipped and logged. The first and second skip in a row are `INFO`; from the third the event is a
  `WARNING` with `consecutive_skips` and `interval_seconds`, and `runnel.maintenance.skipped` counts every skip.
  The next pass reports `skipped_since_last_pass`. Runs on other instances are protected by the age rule and by the commit
  pointer's active attempt, which the staging collector never touches.
- **One budget.** The collectors share `time_budget_seconds`. When it runs out, or the service is
  told to stop, no further storage call starts: the collector in progress reports what it left untouched,
  and later collectors do not run. Nothing is deleted unless every reference check completed, and a
  deletion names the exact object generation listed, so an object rewritten since is kept.
- **Order.** Staging, then the run index, then flat parts, then landed files. One collector failing does not
  stop the next.
- **Landed files.** When a selected stream of the pipeline declares a `files` block, the tick also collects
  orphan raw files: objects under `raw/<raw_path>/_files/<raw_name>/` that no committed row names in
  `_runnel_file_path`. The collector reads the file column of the committed parts (by projection, one part at a
  time) before it deletes anything, and a deadline, a stop or an unreadable part ends it with nothing deleted. A
  file is collected only when it was last updated at least seven days ago, whatever `min_age_seconds` says: a
  rerun that reuses a file refreshes its update time, so a file a run in progress holds is always younger. The
  deletion names the generation listed. A pipeline without a `files` block never lists these folders.

Cloud Run throttles the CPU of an instance outside requests unless it is configured for always-on
CPU (instance-based billing) or a minimum instance. A throttled instance only ticks while it serves a
request, so use one of those settings if the tick must run on schedule.

## Logs and metrics

Each tick writes one structured line to stderr. Fields are counts and the pipeline ID only; no object
name, path or URL.

| `message` | Severity | Fields |
| --- | --- | --- |
| `runnel_maintenance_pass` | `INFO`, or `WARNING` when `errors` is above zero, a collector failed or `stopped` is true | `pipeline_id`, `objects_listed`, `objects_deleted`, `bytes_deleted`, `errors`, `stopped`, `stopped_by`, `collectors`, `skipped_since_last_pass`, `duration_ms` |
| `runnel_maintenance_skipped` | `INFO`; `WARNING` from the third skip in a row | `pipeline_id`, `reason` (`run_active`), `consecutive_skips`, `interval_seconds` |
| `runnel_maintenance_ended` | `ERROR` | `pipeline_id`, `reason` (`panic`) |

With the `otel` feature and an exporter (see [observability](observability.md)) the service exports
`runnel.maintenance.passes`, `runnel.maintenance.skipped`, `runnel.maintenance.objects.listed`, `runnel.maintenance.objects.deleted`,
`runnel.maintenance.deleted.bytes`, `runnel.maintenance.errors`, `runnel.maintenance.duration`,
`runnel.maintenance.collector.failures`, `runnel.maintenance.collector.not_attempted`,
`runnel.maintenance.last_success` and `runnel.maintenance.ended`.

### Reading a pass

`collectors` lists every collector that applies to the pipeline (`staging`, `run_index`, `flat_parts`, and
`files` when a stream lands files), each with its `outcome` (`completed`, `failed`, `not_attempted`), its
`listed` and `deleted` counts, its `duration_ms` (zero for a collector that never started) and, when it failed,
stopped early or never started, a `reason`. `stopped_by`
names what ended the pass: `time_budget`, `object_limit`, `cancelled`, `error` (a collector failed for another
reason) or `none`. Failed collectors of the last passes, from the log:

```sh
jq -c 'select(.event == "runnel_maintenance_pass") | {pipeline_id, stopped_by, failed: [.collectors[] | select(.outcome == "failed")]}'
```

| `reason` | What it means | What to do |
| --- | --- | --- |
| `history_deadline_exceeded` | A reference check or listing of the collector outlasted the pass budget. Nothing was deleted. | Raise `time_budget_seconds` (at most 3600 and below `interval_seconds`). If it keeps happening, the pipeline's history is large: run `runnel-ops gc --delete` once by hand. |
| `storage_failed` | A storage call failed (a listing, a read or a deletion), including a timeout. The next pass tries again. | Check the bucket, the service account's permissions and the status of the storage service. A single pass is not an incident; a failure on every pass is. |
| `gc_object_limit_exceeded` | A listing held more than 200000 objects, or the run index collector reached its cap of 10000 deletions in one pass. The first deletes nothing. | Run `runnel-ops gc --max-objects` by hand with a larger limit; the second continues on the next pass. |
| `budget_exhausted` | The pass budget ran out. A collector with this reason finished early and left the rest for the next pass; one that is `not_attempted` never started. | Raise `time_budget_seconds` if every pass ends this way; one pass is normal on a large pipeline. |
| `cancelled` | The service was told to stop during the pass. | Nothing: the next pass after the restart continues. |
| `other` | Any other class: control state that cannot be read, a flat parts publication still pending, a deletion that failed for a reason the store did not name. | Run `runnel-ops gc` and `runnel-ops flat-parts --prune` by hand to read the full diagnostic. |

`listed` of a collector that failed as a whole is the number of objects its listing held before the failure,
for every collector: a listing that ran out its time or failed part way reports what it had listed, and a
failure in a later step (the reference check, a pointer read, a deletion call) reports the whole listing. A
failure before the first object reports `0`. The same holds for the staging collection of the Amazon S3 and
Azure Blob Storage destinations (`runnel-ops gc`), whose clients now count the objects they listed. For flat
parts, the objects the failed or pending prune of a stream had listed are added to `listed`. Only the count
is reported, never an object name. A collector that stopped early still reports what it listed and deleted.

### Where the time went

With `otel` and an exporter, each pass that runs also exports a `runnel.maintenance.pass` span with one
`runnel.maintenance.collector` child per collector, timed inside the pass: a collector that outlasted the
budget shows as the long child, and one that never started as an empty span at the moment it would have begun.
A failed collector and a pass with a failed collector end with Error status; the child's `reason` attribute is
the table above. A skipped tick has no span. `duration_ms` of each collector in the log line carries the same
time when no exporter is set. See [observability](observability.md#traces).

### The tick thread

The tick runs on its own thread. If a pass panics, the thread ends, `runnel_maintenance_ended` is logged at
`ERROR` with `reason: panic` and `runnel.maintenance.ended{reason="panic"}` counts it. The service keeps
serving but no longer collects until it restarts, so alert on that counter and on
`runnel.maintenance.last_success` going stale. A normal drain at shutdown counts `reason="shutdown"` and logs
nothing.

## When to still run the commands by hand

The tick lists at most 200000 objects per collector; a pipeline with more fails that collector before
any deletion, reported in `errors`. Run `runnel-ops gc --max-objects` for a larger one. Compaction
(`runnel-ops flat-parts --compact`) is not part of the tick.

## Empty views with `layout: flat_parts` (`empty_part: true`)

When a stream legitimately returns zero rows (such as reference lists empty in an organization),
`layout: flat_parts` normally writes no object under `raw/<raw_path>/<raw_name>/`, causing
BigQuery external table queries over that folder to fail with `matched no files`. Setting
`empty_part: true` on a GCS destination with `layout: flat_parts` and `format: parquet` (enabled in
the Herbarium example destinations) makes `runnel run`, `runnel serve` maintenance, and
`runnel-ops flat-parts` publish one schema-only zero-row Parquet file when a stream's committed
view is empty (`part-<sequence>.parquet`, or `dt=1970-01-01/part-<sequence>.parquet` for
date-partitioned streams). `reject_empty_overwrite: true` still refuses empty overwrites before
commit; when rows arrive on a later `overwrite` or `append` run, the zero-row part is replaced or
retired after the new objects land, and `runnel-ops flat-parts --prune` / `--compact` preserve the
active zero-row part.
