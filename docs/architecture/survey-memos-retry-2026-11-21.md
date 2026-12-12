# Retrying unready child partitions (`partition_retry`)

An incremental child stream driven by a parent stream (`SubstreamPartitionRouter` with `incremental_dependency`) advances the parent cursor floor once a parent window has been read. If the child endpoint answers HTTP `202` (still preparing), returns no rows for a newly created parent record, or produces a file download ending in `deferred`, `failed`, `expired`, or `skipped`/`no_url`, a narrow lookback window would never ask for that partition again.

`partition_retry` keeps those unsettled child partitions in an **owed set** inside the stream's committed cursor state so later runs re-read only the partitions that are still pending, with exponential backoff and hard bounds.

## Scope and eligibility

`partition_retry` is configured per stream on a Connection document (`schemas/runnel-connection.schema.json`, `runnel/core/src/partition_retry.rs`):

```yaml
streams:
  - name: child_items
    sync_mode: incremental
    partition_retry:
      retention: PT24H
      max_retries_per_run: 50
      max_entries: 200
      initial_backoff: PT1M
      max_backoff: PT1H
      fast_attempts: 5         # optional, 1..=100
      max_attempts: 10         # optional, 2..=1000
      accepted_reprobe: PT10S  # optional, PT1S..=PT1M
```

Validation rejects `partition_retry` with `RNL-PARTITION-RETRY-UNSUPPORTED` unless the stream is incremental, uses a single `SubstreamPartitionRouter` parent with `incremental_dependency`, declares no `extra_fields`, and uses a datetime cursor with no `step`. Invalid parameter values or ranges fail with `RNL-PARTITION-RETRY-CONFIG-INVALID`.

| Field | Default | Bounds | Meaning |
| --- | --- | --- | --- |
| `retention` | `PT24H` | `PT1M..=P7D` | Maximum age from first sighting before an unsettled partition is dropped (`dropped_retention`). |
| `max_retries_per_run` | `50` | `1..=10000` | Maximum due partitions retried in one run. |
| `max_entries` | `200` | `1..=1000` | Maximum partitions held in the owed set at once. |
| `initial_backoff` | `PT1M` | `PT1S..=P1D` | Wait before the first retry (must not exceed `max_backoff`). |
| `max_backoff` | `PT1H` | `initial_backoff..=P1D` | Upper bound for doubling backoff. |
| `fast_attempts` | none (`1`) | `1..=100` | Number of initial retry waits held at `initial_backoff` before exponential doubling begins. |
| `max_attempts` | none | `2..=1000` | Total reads (including the initial read) after which an unsettled partition is dropped (`dropped_attempts`). |
| `accepted_reprobe` | none | `PT1S..=PT1M` | Minimum wait before one in-run re-probe when a partition answers HTTP `202`. |

## State storage and commit atomicity

The owed set (`OWED_STATE_VERSION = 1`) is stored inside the child stream's per-partition `CursorCheckpoint` under the reserved 64-hex key `sha256("runnel-partition-retry:" + stream_key)`. No commit pointer schema change is required.

- Rows and the updated owed set publish in the same conditional commit pointer update under the connection's lease. A run that fails, crashes, or loses its lease publishes neither, so the next run resumes from the last committed owed set.
- A file uploaded by an interrupted run before commit is recognized as `reused` on the next attempt.
- Because the lease permits at most one active committer per connection, two runs do not retry and commit the same owed set concurrently.

## Lifecycle of an owed partition

1. **Entering the owed set.** A partition becomes owed (`owed`) when its read returns no rows and was not ignored by an error handler (for example, an ignored `404` treats the resource as absent rather than late), or when one of its rows has a landed file status of `deferred`, `failed`, `expired`, or `skipped` with reason `no_url`.
2. **Retry pass.** After reading normal parent partitions, the run processes due owed entries oldest-first up to `max_retries_per_run`. The retry pass stops early — preserving remaining due entries as `postponed` — when the run's request or time budget runs low. Retry requests count against all connection and shared request budgets.
3. **Backoff schedule.** Wait durations stay at `initial_backoff` for the first `fast_attempts` (default `1`) retries, then double on each subsequent attempt up to `max_backoff`. Because retries run on scheduled ticks, actual wait time includes up to one polling interval.
4. **Settling or dropping.**
   - A retry that produces rows whose files (if any) are all settled removes the partition as `landed_late`.
   - An ignored terminal response (such as `404`) removes it as `dropped_gone`.
   - Exceeding `retention` removes it as `dropped_retention`; reaching `max_attempts` removes it as `dropped_attempts`.
   - Removing `partition_retry` from the connection drops the stored set on the next run (`dropped_disabled`).

## State bounds and failure behavior

- The serialized owed set must fit within `max_entries` and its `32,768`-byte (`MAX_OWED_BYTES`) share of the 64 KiB per-stream cursor state. Exceeding either limit fails the run before committing state (`dropped_overflow` / configuration failure).
- Any single owed partition whose JSON representation exceeds `512` bytes (`MAX_OWED_PARTITION_BYTES`) fails the run.

## Observability

Per-stream counts are reported in the run result JSON (`partition_retries`) and emitted in the `INFO` structured log event `runnel_partition_retries` (with `run_id`, `config_id`, and `stream_sha256`): `retried`, `landed_late`, `owed`, `postponed`, `pending`, and `dropped` broken down by reason. Replaying a stored terminal outcome emits no duplicate log event.

With `otel-otlp` enabled, the `runnel.partition_retries` counter exports each outcome increment (`retried`, `landed_late`, `owed`, `postponed`, `dropped_retention`, `dropped_overflow`, `dropped_attempts`, `dropped_gone`, `dropped_disabled`), without logging or exporting partition values. See [Observability](../operations/observability.md).

## Limits

- The owed set stores the partition identifier value (not only a digest) inside the connection's control store so later runs can re-issue the request; enable `partition_retry` only when storing that parent key in control state is acceptable.
- If a single parent partition can yield multiple child records and one record is ready while another is still preparing, the partition is considered settled once at least one settled row lands; partial child-list readiness is not tracked per child item.
- Setting `max_attempts` is recommended for sources where some parent items permanently lack media or child data, so permanently unsettled partitions do not occupy owed-set capacity until `retention` expires.
