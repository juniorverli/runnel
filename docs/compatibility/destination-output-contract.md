# Destination output contract: sync modes, typing, and formats

The row control-column contract is defined on one page: [Output contract](../reference/output-contract.md). This document covers sync-mode semantics, value typing, compression, CSV, ORC and JSON Lines details, exact decimals, deduplication rules, schema evolution, and per-stream overrides across object and BigQuery destinations.

## Scope

Runnel sources are `kind: manifest` documents. Destinations are Runnel-owned adapters configured in YAML.

Runnel's GCS destination writes Runnel-managed logical tables directly as Avro, Parquet, CSV, ORC, or JSON Lines objects without requiring a catalog; optional Iceberg catalog publication is available via `--features iceberg` (see [Iceberg destination](iceberg-destination.md)). BigQuery is a separate opt-in adapter (`--features bigquery`) implementing append, overwrite, and key-based deduplication with transactional DML.

## Sync-mode matrix

Every destination type, one row each, from the manifests under `destinations/` and the pairs each type declares. A test
(`runnel/cli/tests/type_pages.rs`) keeps the table equal to them. `Implemented` is a stable destination, `Experimental` a
destination that no test has run against a real service or an emulator, `Not accepted` a pair the type refuses. What each
write mode promises, and where a destination does less, is stated once in
[Write modes: one contract](../reference/delivery-guarantees.md#write-modes-one-contract). Iceberg is an option of `gcs`,
`s3` and `azure_blob` and takes the row of its host (experimental).

| Destination | Full Refresh - Overwrite | Full Refresh - Append | Full Refresh - Overwrite + Deduped | Incremental - Append | Incremental - Append + Deduped |
| --- | --- | --- | --- | --- | --- |
| `local` | Implemented | Implemented | Implemented (Runnel-managed compaction) | Implemented | Implemented (Runnel-managed compaction) |
| `gcs` (object view) | Implemented | Implemented | Implemented (Runnel-managed compaction) | Implemented | Implemented (Runnel-managed compaction) |
| `s3` | Implemented | Implemented | Implemented (Runnel-managed compaction) | Implemented | Implemented (Runnel-managed compaction) |
| `azure_blob` | Implemented | Implemented | Implemented (Runnel-managed compaction) | Implemented | Implemented (Runnel-managed compaction) |
| `bigquery` | Implemented | Implemented | Implemented (transactional DML) | Implemented | Implemented (transactional DML) |
| `duckdb` | Implemented | Implemented | Implemented (one transaction) | Implemented | Implemented (one transaction) |
| `postgres` | Implemented | Implemented | Implemented (one transaction) | Implemented | Implemented (one transaction) |
| `mysql` | Implemented | Implemented | Implemented (one transaction) | Implemented | Implemented (one transaction) |
| `mssql` | Implemented | Implemented | Implemented (one transaction) | Implemented | Implemented (one transaction) |
| `databricks` | Experimental | Experimental | Experimental | Experimental | Experimental |
| `clickhouse` | Experimental | Experimental | Experimental (eventual: `ReplacingMergeTree`) | Experimental | Not accepted |
| `snowflake` | Experimental | Experimental | Not accepted | Experimental | Not accepted |
| `redshift` | Experimental | Experimental | Not accepted | Experimental | Not accepted |
| `sheets` | Experimental | Experimental | Not accepted | Experimental (needs a `control` location) | Not accepted |
| `pubsub` | Not accepted | Experimental | Not accepted | Experimental (needs a `control` location) | Not accepted |
| `kafka` | Not accepted | Experimental | Not accepted | Experimental (needs a `control` location) | Not accepted |
| `devnull` | Implemented (nothing stored) | Implemented (nothing stored) | Implemented (nothing stored) | Not accepted | Not accepted |

GCS implements all five sync-mode semantics, including bounded deduplication and atomic pointer publication of the visible object set, over a Runnel-managed logical table. Offline Rust suites cover every mode, file format, corrupt prior output, bounded compaction, partial staging, output verification, cancellation, and fenced pointer publication. Plain GCS object views are not Iceberg tables; use the opt-in Iceberg destination integration when catalog table interoperability is required. See [Delivery guarantees](../reference/delivery-guarantees.md) for the exact commit boundaries and tested guarantees of every destination.

## Control columns

The columns every destination adds to a row, their order, their values, the metadata object and the promises across
releases are defined on one page: [Output contract](../reference/output-contract.md). Nothing here restates them.
This document keeps what the page does not cover: sync-mode targets, value typing, compression, decimals, deduplication
and per-stream policy.

### Value types

For GCS Avro/Parquet, Runnel now maps declared objects, arrays, and unions of
more than one kind to deterministic, lossless JSON strings in their own columns. An
optional scalar written as `{type: [null, T]}` is a nullable column of type `T` (a nullable `date-time` is a
nullable timestamp), not JSON text, and stays nullable when it is also
`required`. `{type: T, nullable: true}` means the same and gives the same column,
for GCS Avro/Parquet, Iceberg and BigQuery. A `date-time` value without an offset
(`timestamp_without_timezone`) is read as UTC. This typing began with mapping policy v6.
Mapping policy v7 and later (the current one is v10) preserve exact JSON number tokens, including
integers beyond 2^53 and beyond the signed/unsigned 64-bit ranges, in complex
columns and `_runnel_record_json`. Object keys are sorted
by UTF-16 code units; array order and number tokens are retained. Unlike RFC 8785,
this encoding does not convert numbers to IEEE 754 or normalize equivalent
number spellings. Typed scalar destination limits still apply.

Avro and Parquet `number` columns use binary64. Mathematically integral input
must be exactly representable, including decimal/exponent spellings and integers
outside the signed/unsigned 64-bit range. For example, `9007199254740993.0` and
`9.007199254740993e15` are refused instead of rounded; `18446744073709551616`
is representable but `18446744073709551617` is not. Fractional `number` values
retain the ordinary binary64 representation contract. Use a string field or
preserved JSON when an identifier or decimal requires its full original precision.
Unmapped fields remain in `_runnel_record_json`. This matches the documented GCS nested-value representation at
the field level, with deterministic key ordering. Declared JSON Schema `date`,
`time`, and RFC 3339 `date-time` formats are written as typed Avro/Parquet
logical values; explicit offsets are normalized to UTC for time/timestamp
fields. Local timestamps without offsets are not inferred from values.
BigQuery needs its own type mapper, where objects and arrays should use
BigQuery JSON rather than GCS string encoding.

### Object compression

The GCS destination takes two optional fields: `compression` and
`compression_level`. Each stored Avro, Parquet or ORC object uses the codec named
there. Absent, Avro writes `snappy` and Parquet writes `zstd` (level 1, with
dictionary encoding disabled on the per-row raw ID and JSON payload columns
`_runnel_raw_id` and `_runnel_record_json`).

| Format | `compression` values | Default when omitted | `compression_level` |
|---|---|---|---|
| Avro | `snappy`, `deflate`, `zstd`, `none` | `snappy` | `deflate`: 0, 1, 6 or 9 (default 6); `zstd`: 1 to 22 (default 3) |
| Parquet | `snappy`, `zstd`, `gzip`, `lz4`, `none` | `zstd` (level 1) | `gzip`: 1 to 9 (default 6); `zstd`: 1 to 22 (default 3 when `compression: zstd` is named) |
| CSV | `none` | `none` | not accepted |
| ORC | `snappy`, `zstd`, `lz4`, `none` | `snappy` | not accepted: the library chooses the zstd level |
| JSON Lines | `none` | `none` | not accepted |

CSV and JSON Lines accept only `none`; any other codec is refused with `RNL-DESTINATION-COMPRESSION-INVALID`. ORC accepts
`snappy`, `zstd`, `lz4` and `none`. `gzip` and `deflate` are refused with the same code, and so is any
`compression_level` with ORC.

A level is accepted only with `deflate`, `gzip` or `zstd`, and never with ORC. The Avro deflate
levels are limited to 0, 1, 6 and 9 because the Avro library names only those
miniz_oxide levels; other levels are refused with `RNL-DESTINATION-COMPRESSION-INVALID`
at `/compression_level`. A codec that the other format writes (for example
`gzip` on Avro) is refused with the same code at `/compression`. Lz4 is the Parquet
LZ4_RAW codec.

The codec is not part of the output identity. The schema and format identities
of a destination do not change when its codec changes, so a view may hold
objects of several codecs: a later run may write another codec, and compaction
and repartitioning read every codec listed above. The committed-object preflight
accepts those codecs and refuses others. Deflate and zstandard blocks are
decompressed under the same byte budget as Snappy blocks.

Verified by tests in `common/formats/tests/compression.rs`: each codec
round-trips 1,000 records through the library readers and the committed-object
reader; a view holding Snappy and Zstandard objects compacts with
`append_deduped`. Not verified: that BigQuery load jobs and DuckDB read each
codec listed above. Iceberg data files are Parquet written through the same
writer, so they follow the option; their publication tests were not extended.

### CSV output

A CSV destination writes one object per part, in the dialect that the [output contract](../reference/output-contract.md#csv-files)
defines: RFC 4180 with a header row, the columns of Avro and Parquet in the same order, and the value rules given there.
This section keeps what that page does not cover.

- The only codec is `none`.
- Compaction, repartitioning, Iceberg tables and a GCS `empty_part` refuse CSV. The [features table](#formats-by-feature)
  lists each refusal with its diagnostic code.

The unit tests in `common/formats/tests/unit/csv_format/` and `common/formats/tests/unit/csv_read/` check the exact bytes
of a small object, read hostile strings back unchanged, read every type with nulls back as the Parquet decode gives it,
read JSON text, timestamps and embedded line breaks back with the `csv` crate (a standard RFC 4180 reader), and refuse
each non-canonical form the reader must refuse. Not verified: that BigQuery, DuckDB, PostgreSQL or any other loader
reads these files. An earlier survey of the BigQuery CSV load documentation found that an empty default null marker
reads an empty field as NULL. That finding was not checked against a real load, so a quoted empty string written here
may load as NULL in BigQuery.

### JSON Lines output

A JSON Lines destination writes one object per part, in the dialect that the [output contract](../reference/output-contract.md#json-lines-files)
defines: one JSON object per line, the columns of Avro and Parquet in the same order, and the type encodings given
there. This section keeps what that page does not cover.

- `format: jsonl` is accepted by `local`, `gcs`, `s3` and `azure_blob`, which take the format where they take Avro and
  Parquet. The same four write modes, the same refusals and the same commit protocol apply as for every format.
- The only codec is `none`, and the file name ends in `.jsonl`. A `.jsonl.gz` is not written.
- Compaction, repartitioning, Iceberg tables and a GCS `empty_part` refuse JSON Lines. The
  [features table](#formats-by-feature) lists each refusal with its diagnostic code.
- A destination that never named `jsonl` writes the objects and the identity it wrote before.
- A single JSON array in one document is not an option of this format.

The unit tests in `common/formats/tests/unit/jsonl_format/` and `common/formats/tests/unit/jsonl_read/` check the exact
bytes of a small object, read hostile strings back unchanged, read every type with nulls back as the Parquet decode
gives it, read each line with a standard JSON reader, keep integers past 2^53 digit for digit, and refuse each
non-canonical form the reader must refuse. Not verified: that BigQuery, DuckDB, PostgreSQL or any other loader reads
these files.

### ORC output

An ORC destination writes Apache ORC through the `orc-rust` library, version 0.9.0, with its default features off. Each
object is one part, named like the parts of the other formats, and holds the columns of the output contract in the same
order as Parquet. An ORC file has no `runnel.output_contract_version` key; see [ORC files](../reference/output-contract.md#orc-files).

| Stream type | ORC type | Notes |
| --- | --- | --- |
| `boolean` | `boolean` | |
| `integer` | `bigint` | 64 bits |
| `number` | `double` | binary64, as in Parquet |
| `date` format | `date` | |
| `date-time` format | `timestamp` | UTC, microsecond precision; read back as UTC |
| `decimal` | `string` | the decimal text with the declared scale: the library cannot write `decimal` |
| `time` format | `string` | the `HH:MM:SS` text with an optional fraction: the library cannot write `time` |
| `string` | `string` | |
| objects, arrays and `_runnel_record_json` | `string` | JSON text, as in Parquet |

- The codec is `snappy` by default, or `zstd`, `lz4` or `none`. The library chooses the zstd level. `gzip` and any
  `compression_level` are refused, as the [compression table](#object-compression) states.
- A stripe is flushed each time about 4 MiB of buffered Arrow data is written, so an object of many stripes reads back
  in row order.
- The library refuses a timestamp from `1969-12-31T23:59:59.001000Z` up to, but not including, the Unix epoch
  (ORC-763). The page fails with `RNL-EXECUTION-SINK`, and the run fails. The instant is never stored as another
  instant. Parquet and CSV store these instants.
- Runnel's reader accepts an ORC object only when its columns are the stream's columns, with the same names, order and
  types, and refuses any other object. A decimal or time column is read back from its text.
- The unit tests in `common/formats/tests/unit/orc_format/` check every type with nulls against the Parquet decode, the
  types the mapping names, hostile strings and JSON text, several stripes, other columns, a damaged object, the row
  budget, each codec, a column type the library cannot write and the instants the library refuses. `orc_conforms_to_output_contract` checks the output
  contract. `an_orc_destination_runs_twice_through_the_binary` runs a complete destination twice.
- Not verified: that Hive, Trino, BigQuery external tables or DuckDB read ORC objects. No engine was run; the objects
  were read back with the library's own reader.

### Formats by feature

Each cell says whether the feature takes the format. A refusal is checked when the documents are validated, or by the
command before it touches storage, and it carries the diagnostic code named in the cell.

| Feature | Avro | Parquet | CSV | ORC | JSON Lines |
| --- | --- | --- | --- | --- | --- |
| Write, append and overwrite | yes | yes | yes | yes | yes |
| Deduplicating write modes | yes | yes | yes | yes | yes |
| `empty_part` with `layout: flat_parts` | refused, `RNL-DESTINATION-EMPTY-PART-INVALID` | yes | refused, `RNL-DESTINATION-EMPTY-PART-INVALID` | refused, `RNL-DESTINATION-EMPTY-PART-INVALID` | refused, `RNL-DESTINATION-EMPTY-PART-INVALID` |
| `runnel-ops flat-parts --compact` | not refused by the format check; the merge reads Parquet only, and Avro was not verified | yes | refused, `RNL-DESTINATION-FORMAT-FEATURE-UNSUPPORTED` | refused, `RNL-DESTINATION-FORMAT-FEATURE-UNSUPPORTED` | refused, `RNL-DESTINATION-FORMAT-FEATURE-UNSUPPORTED` |
| Repartition | yes | yes | refused, `repartition_target_unsupported` | refused, `repartition_target_unsupported` | refused, `repartition_target_unsupported` |
| Iceberg tables | refused, `RNL-DESTINATION-ICEBERG-FORMAT-INVALID` | yes | refused, `RNL-DESTINATION-ICEBERG-FORMAT-INVALID` | refused, `RNL-DESTINATION-ICEBERG-FORMAT-INVALID` | refused, `RNL-DESTINATION-ICEBERG-FORMAT-INVALID` |
| File landing reference reader | yes | yes | yes | yes | yes |
| `runnel-ops export` | yes | yes | yes | yes | yes |
| `runnel-ops attachments` | yes | yes | yes | yes | yes |
| Readers through `runnel-view` (the origins of Runnel, runnel-transform and runnel-enrich) | yes | yes | yes | yes | yes |
| Events | yes | yes | yes | yes | yes |

`runnel read` reads a source, not a destination, so no format applies to it. The refusal tests are in
`adapters/iceberg/tests/unit/contract/iceberg_validation_tests.rs`, `providers/gcp/gcs/tests/unit/flat_parts/tests.rs`,
`runnel/ops/tests/flat_parts_inputs.rs`, `common/formats/tests/unit/repartition_tests.rs` and
`runnel/core/tests/unit/destinations/objects/compression_tests.rs`.

### Exact decimal columns

An object destination may set `decimal: {precision, scale}` to store every JSON
Schema `number` property as an exact fixed-point decimal instead of binary64.
`precision` is from 1 to 38 and `scale` from 0 to `precision`; any other key or
value is refused with `RNL-DESTINATION-DECIMAL-INVALID` at `/decimal`. Integers
are unchanged, and a nullable union (`[number, null]`) keeps its `null`.

The value's own decimal text is converted, never rounded or truncated. A value
with more fractional digits than `scale`, or more digits than `precision`, fails
the page with a sink error and writes no part of it; the message carries no
value. `12.5` at scale 9 is stored as `12.500000000`, and a read returns that
canonical text.

| Format | Stored type | Iceberg type |
|---|---|---|
| Avro | `bytes` with logical type `decimal`, precision and scale | |
| Parquet | `DECIMAL(precision, scale)`; the Arrow writer chooses the physical type by precision | |
| Iceberg | | `decimal(p,s)`, no space after the comma |

Output identity: the setting is part of the schema identity. A destination with
`decimal` has a different identity from the same schema without it, so an
`append` or `append_deduped` view written without decimals is refused with
`AppendIdentityMismatch`; an `overwrite` replaces it. The default, with no
`decimal`, keeps its identity and bytes. An Iceberg table that holds `double` for
a column refuses the change as a schema change.

Limits: the setting applies to every `number` property, and is refused together
with `stream_schemas` or `stream_overrides`, which compile their own mappers.
BigQuery and DuckDB do not take `decimal`. A primary key or cursor of
type `number` with `decimal` is not tested and not claimed. Per-column precision,
rounding modes and reading a table back with another scale are not provided.

### Upgrading existing output

Policy v7 changes output schema identities, including when the source schema is
unchanged. Existing schema documents retain their original RFC 8785 bytes and
hash verification. Append, append-deduped, and optional-column schema evolution
cannot combine v7 rows with earlier mapping policies. Keep the old output for
audit and explicitly replay into a new pipeline/destination, or use a full
refresh with an overwrite destination mode to replace its visible view. An
incremental continuation alone cannot repair already rounded numbers: replay
from the source with the required historical range. Old objects are never
silently reinterpreted or rewritten by the upgrade.

## Deduplication contract

Dedup requires a non-empty ordered primary-key definition whose paths resolve in
the selected source schema. A row with a missing or null key component fails the
whole compaction; it is never dropped or assigned a synthetic key. The run then
fails before publication, leaving the prior view and cursor authoritative. Ties
are resolved deterministically by the winner rule below: highest typed cursor,
then current-run over committed, then later extraction position. If there is no
cursor, the last row in the current run wins; for `append_deduped`, a current-run
row wins a tie against a committed row. Thus equal key and cursor values still
have a stable winner for a fixed source response order. A dedup run must be
atomic with output publication; cursor advancement must be recoverable across
the destination and state store, and retries must not duplicate or lose records.
BigQuery can transact DML across multiple tables, but that transaction does not
include the Runnel cursor in GCS.
Full Refresh - Overwrite + Deduped deduplicates the refreshed input before
replacing the visible table. Full Refresh - Append + Deduped and Incremental -
Append + Deduped compact keys across existing rows and new input. These semantics
and crash recovery must be verified independently for GCS and BigQuery.

A GCS `append_deduped` view is rewritten by every run, since the merge reads the
whole view. `compact_every_runs: N` (1 to 1000, `append_deduped` only; 1 by
default) merges it only every `N` runs that wrote rows: a run whose view holds
objects of fewer than `N` runs appends its own deduplicated rows (written and
committed as an `append`, so in the view's history), and the run that finds `N`
merges the whole view again, the latest version of each key winning by the rule
above (later objects are later positions). A view that already holds half of
the run's record limit (`max_records`) or of its dedup byte bound merges sooner,
so a merge never outgrows the limits that bound it. A run that appended says so
in its Run Manifest (`dedup_deltas: true`, also in `runnel run --json`). Between
merges a key appears once per run since the last merge, so a reader of such a view must take one row
per key itself, for example `QUALIFY ROW_NUMBER() OVER (PARTITION BY <key> ORDER
BY <cursor> DESC, _runnel_extracted_at DESC) = 1` over a BigQuery external table
(extraction times come
from each run's clock, so the merge's commit order is the exact tie-break).
Sources compiled by a registered source family keep `compact_every_runs: 1`.

### Winner rule

GCS and BigQuery keep the same row for each primary key, chosen by one rule
owned by `runnel-core` (`runnel_core::dedup`):

1. **Highest cursor value**, when the source stream declares a cursor
   (`cursor_sync.cursor_field`, in either sync mode). A null or missing
   cursor ranks below every present value.
2. **Then current-run rows over committed rows.**
3. **Then the later extraction position**: committed rows oldest to newest,
   then current-run rows in response order.

Streams **without a cursor** start at rule 2: a current-run row replaces the
committed row, and within one run the last row extracted wins. It keeps the newest version when
an API returns records newest-first. GCS compaction calls the core rule
directly. The BigQuery planner emits the same order as SQL:
`ORDER BY <cursor> DESC NULLS LAST, _runnel_source_priority DESC,
_runnel_stage_ordinal DESC`, with a canonical row hash as a last deterministic
tie-break. Only validated, quoted identifiers reach the SQL.

A shared fixture (`runnel/core/tests/fixtures/dedup/winner-parity.json`)
covers date-time, integer, and date cursors. These tests must keep its expected
rows: the core rule, GCS compaction through real Avro and Parquet objects, and
the planned BigQuery `ORDER BY` applied to the same rows by an offline
evaluator. That evaluator checks the ordering the planner emits; it is not real
BigQuery. The SQL destinations read the same fixture as well: DuckDB runs it in
the hosted gate (`the_winner_of_each_key_follows_the_shared_parity_fixture` in
`adapters/duckdb/tests/run.rs`), PostgreSQL, MySQL and SQL Server run it against a
disposable server in their `test-*-local.sh` scripts, and Databricks applies its
emitted SQL to the rows with an offline evaluator (`adapters/databricks/tests/unit/planner.rs`).
ClickHouse does not meet it today: `open_a_clickhouse_overwrite_deduped_run_keeps_the_row_with_the_highest_cursor`
(`adapters/clickhouse/tests/winner_parity.rs`) states the rule and fails until
the ranking uses the cursor. Real-dataset proof is a release gate below.

**Cursor requirements.** In a dedup mode, every selected stream that declares a
cursor must satisfy all of these before any source request or cloud effect.
Each failure is a `source` diagnostic whose path is the manifest's
`/streams/<index>/cursor_sync/cursor_field`:

- `cursor_field` is a static name, not a template
  (`RNL-DEDUP-CURSOR-TEMPLATED`).
- The field resolves in the stream's local `schema_source` schema, as primary
  keys must (`RNL-DEDUP-CURSOR-SCHEMA-MISMATCH`).
- The destination declares it as a typed column (`RNL-DEDUP-CURSOR-UNTYPED`).
  Cursor values are never compared as raw strings:

  | Declared column | Compared as | Source cursor format |
  |---|---|---|
  | `{type: integer}` | 64-bit integer | `%s` |
  | `{type: string, format: date}` | calendar day (`YYYY-MM-DD`) | `%Y-%m-%d` |
  | `{type: string, format: date-time}` | UTC instant (RFC 3339) at microsecond precision | `%Y-%m-%dT%H:%M:%SZ` |

- Every source format (`cursor_datetime_formats`, or else `datetime_format`)
  is the one its column type stores, so the values that drive the cursor state
  can always be ranked (`RNL-DEDUP-CURSOR-FORMAT-INCOMPATIBLE`).

On GCS, typing follows local `$ref`s; `oneOf`/`anyOf`/`allOf` columns are not
typed. A nullable `{type: [null, string], format: date-time}` column is typed
like `{type: string, format: date-time}`; a union of two kinds is JSON text and
cannot rank. An omitted or null cursor is stored as null and ranks lowest. On
BigQuery, typing is decided from the projected table column the planner ranks
by: it must be `INT64`, `DATE`, or `TIMESTAMP`, nullable or not.
Validation and planning therefore cannot disagree. Append and overwrite modes do
not rank rows and are unaffected.

**Epoch cursors.** A `%s` cursor needs an `integer` column, and its values must
be JSON integers. Epoch values sent as strings (`"1717232400"`) are not integers,
so the destination mapper rejects them: `%s` epoch-string cursors cannot use a
dedup mode yet.

**Retyping a cursor column.** Declaring an existing string cursor column as
`format: date`, `format: date-time`, or `integer` changes the destination schema
identity. Append modes (including `append_deduped`) require byte-identical
identity with the committed view, so the next run is rejected. Retype through
an overwrite mode or a new destination.

**Unparseable cursors.** A present cursor value that does not parse under its
declared type fails the run before publication. GCS fails during compaction,
before it stages a replacement (incremental cursor observation skips a value it
cannot read, so compaction is where it fails). BigQuery rejects
the row while the record collector maps it, during extraction, before staging
or any query job. The prior view and the committed cursor stay authoritative.
Cursor-state semantics are unchanged; the rule only chooses which row a
destination keeps.

## Adding a column to an append view

A GCS `append` or `append_deduped` view continues when the destination schema
only adds properties that are not required: every earlier property, `required`,
and the format unchanged. `required` is
compared as a set, and annotations (`title`, `description`, `examples`,
`$comment`, `deprecated`) are ignored, so reordering `required` or editing a
description alone also continues the view. Each run records
the document its schema identity hashes under
`pipelines/<pipeline_id>/schemas/`, and a later run compares the two; the
view then takes the new identity. Any other change is refused, as before
(`commit_failed`; rebuild through an overwrite mode or a new destination).

- The new column is filled from the run that adds it on. In earlier rows (and,
  for `append_deduped`, in earlier rows the merge rewrites) it is null, and a
  value the source already sent stays in `_runnel_record_json`, where an undeclared
  field always goes.
- The view's objects then carry two schemas. A reader must match columns by
  name and merge schemas (BigQuery external tables over the view, Spark with
  `mergeSchema`); one that takes the schema from a single file, or matches by
  position, can miss or misplace the new column.
- A schema written before this change (until one run under the current schema
  records it) stays strict.
- The change is classified, and the pipeline's `schema_drift` policy decides it
  before any write. A removed field, a widening and a breaking change are covered in
  [Schema drift](../reference/schema-drift.md).

The core applies the same additive rule to external-table destinations that adopt it.
DuckDB adopts it: an `append` or `append_deduped` into a DuckDB table continues its view
when the destination schema only adds optional properties. The table stores each record
as one document, so the added property needs no DDL, and older rows read it as absent.
The core judges the destination schema itself, and the format must not change. The core
reads both schema documents from the control store and passes the proof to the
publication; the proof is never persisted. A changed type, a removed property, a new
required property, a change inside an existing property, or a changed format is refused
(`commit_failed`), and the table and its view stay as they were. BigQuery adopts the rule
in a later change, and until then its external view stays strict.

## A schema per stream

A GCS destination's `schema` applies to every stream, unless `stream_schemas`
gives one its own: `stream_schemas: {<stream name>: <JSON Schema>}`, under the
destination's format. The named stream's
objects are written with that schema, its `required` applies to it alone, and its
view carries that schema's output identity; a dedup cursor column must be
typed in it. A name no stream of the source declares is refused
(`RNL-PIPELINE-STREAM-SCHEMA-UNKNOWN`). Moving a stream between `schema` and
`stream_schemas` keeps its view only when its schema is the same or an allowed
additive change; otherwise the run
fails with `commit_failed`, as any other schema change. A stream's view is written
under the identity its run checks. Sources compiled by a registered source family
keep one schema.

## Write and date-partition policies per stream

For native GCS execution, `stream_overrides` gives named streams an effective
write mode and date-partition policy while preserving the global configuration
as the default. `stream_schemas` continues to select their output schemas:

```yaml
write_mode: overwrite
# schema: a permissive snapshot schema
# stream_schemas: typed key/cursor schemas for deduplicated streams
stream_overrides:
  orders:
    write_mode: append_deduped
    date_partitioning:
      source_path: [updated_at]
      source_type: date-time
  order_comments:
    write_mode: overwrite
    date_partitioning: null
```

An absent override field inherits its global value. An explicit null date policy
disables partitioning for that stream; an object replaces the global policy.
Override names must identify one declared stream unambiguously; duplicate names
across namespaces are rejected rather than changing multiple outputs implicitly.
Incremental source streams cannot use overwrite, and full-refresh source streams
cannot use append_deduped. Deduplicated streams alone require deduplication keys
and typed cursor columns. Partition composition restrictions apply to the streams
that are actually partitioned, so an unpartitioned scoped snapshot can coexist
with a partitioned incremental stream.

All selected streams still execute through one fenced run and the existing
publication protocol. Equivalent parent dependencies can share the execution's
bounded cache; differing filters require separate reads. This is not a persistent
ID cache or cross-pipeline reuse. Old configurations without overrides retain
their global behavior. Changing an existing pipeline's effective policies is
not an automatic state/output migration.

Destination adapters and execution surfaces must explicitly support overrides;
unsupported surfaces reject them instead of ignoring per-stream policies. This
does not change the source manifest format or require a source-specific
execution engine. Repartition maintenance and native
source-family plans do not yet admit overrides.

A date partition policy may explicitly set `fallback_invalid: true` to use the
UTC day of the durable extraction timestamp when the source value is absent,
null, or cannot be parsed. The default remains `false`, which rejects null and
invalid values. The policy is included in the output identity; switching it
requires a new compatible state/output identity. Incremental cursor validation
remains independent and does not accept invalid watermarks merely because a
partition date can fall back.

## Values a column cannot hold

A value whose JSON type an optional output column
cannot hold (a string in a `number` column) is written as null, and the record's
metadata column lists it: `{"change_type": "nulled", "field_name": <name>,
"reason_type": "type_mismatch"}` added to `field_changes`. On GCS this applies
only to a whole top-level value of the wrong JSON type; a constraint (`enum`,
`minimum`, `pattern`, `format`), a nested value or a required column
still fails the record. On BigQuery a value its column
type cannot represent is nulled the same way, and fields the destination schema
does not declare are left out of the row (a field named like a metadata column
is still refused). On both, the stream's primary-key and cursor columns, which
rank deduplicated rows, are never nulled. DuckDB stages source records
unchanged, so it nulls no value. The mapping identity is unchanged: column
shapes are the same, and appends stay compatible with history written before.
