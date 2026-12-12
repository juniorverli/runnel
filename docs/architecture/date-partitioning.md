# Date partitioning

Object destinations support opt-in daily partitioning through `date_partitioning` (destination-wide or per stream under `stream_overrides`, where `null` disables a destination-wide rule). Each surviving row is routed to a `partition_date=YYYY-MM-DD/` object prefix and carries a required `_runnel_partition_date` logical `DATE` column.

## Eligibility and limits

Date partitioning applies to immutable object outputs written through Runnel's object publication path. It does not partition source requests, cursor state, database tables, or Iceberg snapshots.

- **Eligible modes:** full-refresh and incremental `append`, full-refresh `overwrite` and `overwrite_deduped`, and incremental `append_deduped` with immediate compaction (`compact_every_runs: 1`).
- **Checkpointing:** a date-partitioned `append` stream may checkpoint (`commit_granularity: window`) when it is not a child stream and has no partition routers; deduplicating outputs always commit once at the end of the run. See [checkpoint-partitioned-streams-2026-11-23.md](checkpoint-partitioned-streams-2026-11-23.md).
- **Exclusions:** `resume_full_refresh: true`, `compact_every_runs > 1`, `incremental_merge: true`, `decimal` combined with `stream_overrides`, incremental overwrite, and unsupported expressions or source-family mappings are rejected during validation before any source or destination IO.
- **Composition:** a bounded declarative composition slice is permitted — connection field rename/drop/hash, record-only boolean filters, source `RemoveFields`, record-derived and scope-bound `AddFields` (direct parent partition, slice, or window start/end), and structural inline schema normalization (`type`, `properties`, `required`, `items` with primitive JSON types). Dynamic-origin and delegated streams do not admit this composition slice. Scope-bound composition binds each stream's resolved definition and referenced `config` and `secret_references` keys into its schema identity.
- **Bounds:** at most `4,096` distinct dates per stream per run (`MAX_PARTITION_DAYS` in `runnel/core/src/date_partitioning.rs`). All open part writers share the existing aggregate memory budget.

## Date selection and errors

Configure a nonempty literal key path and an explicit `date` or `date-time` kind:

```yaml
date_partitioning:
  source_path: [modified]
  source_type: date-time
  fallback_invalid: false   # optional, default false
```

`source_path` segments are literal object keys (not JSON pointers or array indices). Empty paths, empty segments, unknown keys, and explicit `null` at the destination level are rejected. A field named `modified`, `updated_at`, or `updated_date` has no special meaning unless named in `source_path`.

Runnel evaluates `source_path` on the original record emitted by the source selector before source transformations, normalization, and connection mappings, and attaches `_runnel_partition_date` to surviving rows after filters run. Filtered-out rows do not trigger date validation. The only exceptions are the single-segment paths `_runnel_scope_interval_start` and `_runnel_scope_interval_end`, which read the window label attached by a stream transformation on the output row.

Parsing reuses `runnel_core::dedup::cursor_value`:

- `date` preserves the calendar day.
- `date-time` requires an explicit timezone offset, normalizes to UTC at microsecond precision, and takes the UTC calendar day. Naive timestamps without a timezone are rejected.
- Calendar years must fall within `0001..=9999`.

| Input at `source_path` | Strict policy (`fallback_invalid: false`) | Fallback policy (`fallback_invalid: true`) |
| --- | --- | --- |
| Key or ancestor key absent | UTC day of durable `extracted_at` | UTC day of durable `extracted_at` |
| Valid `date` or zoned `date-time` of configured kind | Source calendar day / UTC instant's day | Source calendar day / UTC instant's day |
| Explicit `null` leaf | Fail (`Null`) | UTC day of durable `extracted_at` |
| Wrong type, impossible date, naive datetime, wrong kind, or year outside `0001..=9999` | Fail (`InvalidDate`) | UTC day of durable `extracted_at` |
| Present ancestor is `null`, an array, or a scalar; record is not an object | Fail (`Container`) | Fail (`Container`) |
| Source or transformed row already contains `_runnel_partition_date` | Fail (`ColumnCollision`) | Fail (`ColumnCollision`) |
| Invalid `RecordContext` | Fail (`Context`) | Fail (`Context`) |

Row errors surface as `RNL-PARTITION-DATE-INVALID` without leaking source values and fail the run before commit publication. The previous committed view and cursor remain authoritative. `fallback_invalid: true` changes the output identity and does not relax source cursor validation.

## Ingestion clock and retry identity

When a row falls back to the ingestion day, Runnel uses `RecordContext.extracted_at` from the connection's durable, fenced record-metadata allocation reserved before source IO — never the current wall clock or attempt start time.

- Reclaiming an expired run reuses the allocated `extracted_at` and generation, so a retry across UTC midnight computes the same fallback day for unchanged source rows and extraction order. A new run key allocates a new clock.
- Once a row is committed, later compaction preserves its stored `_runnel_partition_date` rather than recomputing it from a newer run's clock. Late updates to a key can move the winning row into a different date partition.

## File paths, schema identity, and migration

Open part writers key parts by stream and date:

```text
<prefix>/_runnel/staging/<connection>/<run>/<attempt>/stream=<name>/partition_date=YYYY-MM-DD/part-00000.<format>
```

Each object contains rows for a single partition date matching its required `_runnel_partition_date` column (`date` logical type in Avro, non-null Arrow `Date32` / logical `DATE` in Parquet). Switching dates flushes the current part for that stream so object order preserves extraction order for tie-breaking; when a date reappears later in the same run, its per-stream/date part counter continues monotonically so paths are never reused. Rapidly alternating dates therefore produce smaller files.

`DatePartitionPolicy::identity_document` wraps the base mapper's identity document with `runnel-date-partition-v2:lossless-schema-identity`, the literal `source_path`, `source_type`, fallback policy, timezone, year range, column rules, directory pattern, and global deduplication rule, while keeping the base mapper's `mapping_policy` marker at the root so exact numeric canonicalization is preserved.

Enabling, disabling, or changing `date_partitioning` changes the output identity. Ordinary `append` and `append_deduped` runs refuse mismatched identities before writing. Transition an existing stream using one of:

- a new connection or destination prefix;
- an explicit full-refresh `overwrite`; or
- the [repartition maintenance command](../operations/repartition.md) for eligible committed GCS streams, subject to its provenance and memory limits.

Partitioned schema evolution is strict: even additive optional column changes produce a new identity and are not appended to an existing partitioned view.

## Visibility and write modes

The commit pointer defines the visible objects of a stream; readers must not list or glob staging prefixes directly because uncommitted attempts and superseded objects remain in storage until collected.

| Write mode | Visible behavior |
| --- | --- |
| Full-refresh or incremental `append` | Appends the run's date-routed objects to the stream view. The same key can appear in multiple dates. |
| Full-refresh `overwrite` | Replaces the stream's entire visible object set across all dates, not only dates present in the new run. |
| Full-refresh `overwrite_deduped` | Ranks the refreshed input by primary key and cursor, routes winners by date, and replaces the whole stream view. |
| Incremental `append_deduped` | Reads the entire committed stream across all dates, merges with new rows using the shared winner rule (highest typed cursor, current-run preference on ties, then later extraction position), preserves each winner's partition date, and replaces the stream view in one pointer commit. |

## Reader behavior and verification

Runnel's bounded object readers decode the pointer-visible objects and filter `_runnel_partition_date` on the decoded rows. Directory segments (`partition_date=YYYY-MM-DD`) do not by themselves establish partition pruning, predicate pushdown, or external-engine interoperability (such as Spark, DuckDB external scans, or BigQuery external tables). Any external reader must resolve visible objects from the commit pointer rather than globbing staging directories.

The core policy and execution tests live in `runnel/core/src/date_partitioning.rs`, `common/formats/tests/date_partitioning.rs`, and `common/formats/tests/date_partition_routing.rs`.
