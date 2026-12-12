# Automatic maintenance of a connection's storage

`runnel serve` can clean up after its connection on its own. Three collectors used to run only when
someone called them; with the `maintenance` block they run inside the service, on a tick.

| Collector | Removes | By hand |
| --- | --- | --- |
| Staging | Staged objects under `[<prefix>/]_runnel/staging/<connection>/` that no committed view or history references, older than `min_age_seconds` | `runnel-ops gc --delete` |
| Run index | Run index objects no commit pointer reaches, older than `min_age_seconds` | `runnel-ops history index --collect --apply` |
| Flat parts | For `layout: flat_parts`, published names under `[<prefix>/]raw/<raw_path>/<raw_name>/` outside each stream's current list, after finishing any publication a crashed run left pending | `runnel-ops flat-parts --prune` |

The block is off by default. Control records and staging live under `[<prefix>/]_runnel/`, extracted
data under `[<prefix>/]raw/` (see the [raw layout](../architecture/bigquery-readable-raw-layout-2026-11-20.md)).
The tick never deletes a file in `raw/` that a committed view references: a published name is removed only
when it lies outside the stream's current list, and a staged object is removed only when nothing
references it.

## Configuration

An optional `maintenance` block in the Connection document. Its shape is in
[`schemas/runnel-connection.schema.json`](../../schemas/runnel-connection.schema.json), and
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
was built without the `gcs` feature, so a connection never believes it is being collected when it is
not.

## What a tick does

- **Timing.** The first tick comes one `interval_seconds` after the service starts, plus the same
  deterministic per-connection jitter the run loop uses, so a fleet restarted together does not list its buckets
  together. Later ticks follow at the interval. A pass that outlasts its interval makes the next tick due one
  interval after it ended.
- **Skipped while a run is active.** If a run of this service holds a run slot when the tick is due,
  the tick is skipped and logged. Runs on other instances are protected by the age rule and by the commit
  pointer's active attempt, which the staging collector never touches.
- **One budget.** The collectors share `time_budget_seconds`. When it runs out, or the service is
  told to stop, no further storage call starts: the collector in progress reports what it left untouched,
  and later collectors do not run. Nothing is deleted unless every reference check completed, and a
  deletion names the exact object generation listed, so an object rewritten since is kept.
- **Order.** Staging, then the run index, then flat parts, then landed files. One collector failing does not
  stop the next.
- **Landed files.** When a selected stream of the connection declares a `files` block, the tick also collects
  orphan raw files: objects under `raw/<raw_path>/_files/<raw_name>/` that no committed row names in
  `_runnel_file_path`. The collector reads the file column of the committed parts (by projection, one part at a
  time) before it deletes anything, and a deadline, a stop or an unreadable part ends it with nothing deleted. A
  file is collected only when it was last updated at least seven days ago, whatever `min_age_seconds` says: a
  rerun that reuses a file refreshes its update time, so a file a run in progress holds is always younger. The
  deletion names the generation listed. A connection without a `files` block never lists these folders.

Cloud Run throttles the CPU of an instance outside requests unless it is configured for always-on
CPU (instance-based billing) or a minimum instance. A throttled instance only ticks while it serves a
request, so use one of those settings if the tick must run on schedule.

## Logs and metrics

Each tick writes one structured line to stderr. Fields are counts and the connection ID only; no object
name, path or URL.

| `message` | Severity | Fields |
| --- | --- | --- |
| `runnel_maintenance_pass` | `INFO`, or `WARNING` when `errors` is above zero or `stopped` is true | `connection_id`, `objects_listed`, `objects_deleted`, `bytes_deleted`, `errors`, `stopped`, `duration_ms` |
| `runnel_maintenance_skipped` | `INFO` | `connection_id`, `reason` (`run_active`) |

With the `otel` feature and an exporter (see [observability](observability.md)) the service exports
`runnel.maintenance.passes`, `runnel.maintenance.objects.listed`, `runnel.maintenance.objects.deleted`,
`runnel.maintenance.deleted.bytes`, `runnel.maintenance.errors` and `runnel.maintenance.duration`.

## When to still run the commands by hand

The tick lists at most 200000 objects per collector; a connection with more fails that collector before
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
