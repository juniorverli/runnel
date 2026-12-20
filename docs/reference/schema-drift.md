# Schema drift

**Experimental.** The classes, the policy keys and the diagnostic codes below can change before 1.0. Every class is proven through the `runnel` binary against the object-store emulators and the local destination, and against real PostgreSQL and MySQL servers and a DuckDB file. For Snowflake, Redshift, ClickHouse and BigQuery the proof runs against statement-recording fakes, and for Databricks against its planner only. SQL Server is not proven (see [Proof and what is not proven](#proof-and-what-is-not-proven)). No test ran against a real cloud service.

A stream's schema can change between runs: the source adds a field, drops one or changes a type. Runnel compares the schema of the current run with the schema recorded by the last committed run, classifies each difference, and decides by policy before it writes anything.

## What is compared

- The current schema is the declared schema of the stream, or the discovered schema for a database source.
- The previous schema is the document recorded at `pipelines/<pipeline_id>/schemas/<hash>.json` by the last committed run. The commit pointer in the destination's control store names that hash. Runnel keeps no other store.
- Only top-level fields are columns. A nested object or array is one JSON column, and a change inside it is not drift.

## Classes

Each class has one diagnostic code.

| Class | What changed | Code |
| --- | --- | --- |
| additive | A new nullable field. | `RNL-SCHEMA-DRIFT-ADDITIVE` |
| removal | A field the previous schema had is gone. | `RNL-SCHEMA-DRIFT-REMOVAL` |
| widening | A type change that keeps every value (with one precision limit, below), or a required field that became optional. | `RNL-SCHEMA-DRIFT-WIDENING` |
| breaking | Any other type change, a new required field, an optional field that became required, or a change of the primary key. | `RNL-SCHEMA-DRIFT-BREAKING` |

The widening type changes are:

| From | To |
| --- | --- |
| any scalar type | `string` |
| `integer` | `number` |
| `integer` | a decimal with at least 19 digits before the point |
| a decimal | a decimal with more digits before and after the point |
| `date` | `date-time` |

`integer` to `number` has a precision limit. A `number` is binary64 in Avro and Parquet files and in every destination that stores it as a double, so an integer above 2^53 is rounded there. The diagnostic says so, and the default policy refuses the change. PostgreSQL's `numeric` is exact. Allow it with `widening: apply` only when the values stay below 2^53, or use a decimal.

Every other type change is breaking, for example `string` to `integer`, `number` to `integer`, `date-time` to `date`, a scalar to an object, or an object or an array to `string`.

A change of the primary key is breaking where the key decides what is stored: in `append_deduped` and `overwrite_deduped`, and in any destination table. The diagnostic names the old and the new definition ("the primary key changed from [id] to [id, region]").

A change of the cursor (its field, kind or format) is not schema drift and never stops a stream: see [cursor identity](#cursor-identity), where the run continues from the stored value when it still reads and starts the stream again when it does not.

An append stream can start with a full-refresh baseline and switch to incremental when it has no committed cursor. A full-refresh run on the same output, such as a re-baseline, has no cursor: it commits as it does without drift checking, and it leaves the recorded cursor in place. Adding the first declared primary key is independent of the hand-off. A plain object-store append can adopt the key, while a table or deduplicating mode treats a change from a recorded empty key as breaking.

## Cursor identity

What a stream's stored cursor value means is the only thing that changes how a stream resumes, and even a change of it never stops the stream. The commit pointer holds, per stream, a digest of a canonical description of that meaning and the description itself (`cursor_meaning`). It is built in one place (`execution::cursor_meaning`) from the compiled settings of the native manifest, never from the internal component graph:

- the stream key;
- the cursor's `kind` (`datetime`, `incrementing`, `sync_token`) and `field`;
- for a datetime cursor, the `format` the value is written in; for an incrementing cursor, `start_offset`;
- for a partitioned stream, the partition scheme that keys the per-partition states: each router's kind, `field` and `key`, the parent streams, `group_size`, `deduplicate`, `incremental_dependency`, and the cursor `scope` (`partitions.resolve.scope`).

Nothing else is in it. Authentication, headers, query and body, pagination, retries and rate limits, the schema, `start`, `end`, `step`, `lookback`, `granularity`, `start_param`, `end_param`, `inject_into`, `read_formats`, the values of a partition list and the manifest version can all be edited between runs: the stream resumes from its stored cursor. Streams are independent, so adding, removing, renaming or reordering a stream never touches another stream's state.

The digest of the stream's whole resolved definition (`manifest_sha256`) and `manifest_version` are recorded with the checkpoint and shown by `runnel state show`, and a run that goes on from a stream whose definition differs writes an INFO [`runnel_stream_definition_changed`](../operations/observability.md) event (the two versions, the first twelve digits of the two digests, and `cursor`). They never refuse a run.

A change that does alter the meaning (the cursor `field`, `kind`, value `format`, `start_offset`, the partition scheme or the `scope`) never refuses the run. Runnel warns with `RNL-STATE-IDENTITY-MISMATCH` and does one of two things, per stream:

| The stored value | What the run does | The event says |
| --- | --- | --- |
| Reads under the new cursor | Continues from it. | `cursor: compatible` when only the value `format` changed and the new format (or `read_formats`) reads it; `cursor: changed_continued` for any other change. |
| Does not read under the new cursor, or the cursor `kind` changed | Starts the stream again from its configured start, as a stream with no state. Rows already written may be written again. | `cursor: changed_restarted`. |

A partitioned stream decides each stored partition value on its own: a value that reads continues, a value that does not (or a partition that no longer exists) does not hold back the others, and a new partition starts from the start.

The warning names the part that changed with the old and new settings (field, kind and format names and `start_offset`, never a cursor value), says whether the stream continued or restarted, and says what to do. The event names the changed parts in `changed_parts`. A stream that continued after a change of its cursor field can miss the records that lay on the other side of the stored position under the old field and on this side under the new one (a record that began before the stored value and ended after it was read under neither). To cover that window, run a bounded backfill: `runnel repair plan --pipeline <pipeline.yaml> --stream <stream> --from <instant> --to <instant>` for the range just before the stored cursor, then the repair it plans, or set a `lookback` that covers it. `runnel state reset --pipeline <pipeline.yaml> --stream-key <stream> --confirm <stream>` is the explicit way to read the whole stream again; restoring the earlier setting goes back to the earlier cursor.

**Nothing already written is lost.** A continue or a restart only adds rows: no table, file, object, view, commit pointer entry, raw file or repair record is deleted, truncated, replaced, hidden or superseded, because an incremental stream only appends and a changed cursor does not change the output identity that the view is read under. The commit replaces the stream's stored checkpoint, as every commit does. A restarted stream writes rows it wrote before; read them with the key and the load time (`_runnel_loaded_at`) of the output contract, or deduplicate with a primary key. **The checkpoint a change replaced stays recoverable.** The commit that follows a continue or a restart keeps the checkpoint it replaced (its kind, identity and value) in a single `previous` slot of the stream's stored checkpoint, in the commit pointer or the destination's control row, whichever the destination keeps. The next change of the cursor replaces the slot; an ordinary run leaves it as it is. `runnel state show` prints it as the previous cursor with its kind, manifest version and definition (`--json` shows the value, `--redact-cursors` hides it), so the earlier position can be read and, when needed, set again by hand. The warning still names the setting and never the value. A value too large to share the stored checkpoint's size limit is left out of the slot (the state shows that it was not kept) while its identity remains. No command writes a cursor value, so nothing restores the slot automatically, and `runnel state reset` discards it along with the cursor. A restart on ClickHouse also keeps every earlier cursor marker in its control table.

The one change that still refuses a run is `source_identity`: a stored cursor that belongs to another source is not read, and the run ends with `RNL-STATE-IDENTITY-MISMATCH` before any request. Restore the earlier `source_identity` or run `runnel state reset`.

The schema and format of the append output are a different identity. They are governed by the `schema_drift` policy of the stream (the rest of this page), and a refusal there is `RNL-COMMIT-APPEND-IDENTITY-MISMATCH`, which says so.

State written by 0.1.5 and earlier holds a digest of the former internal form and no cursor meaning. Runnel does not read that form: the first run of each stream on 0.1.7 treats the stored cursor as one whose meaning is not recorded, so it continues when the stored value reads under the current cursor and starts again from the configured start when it does not, and says so with the warning and the `runnel_stream_definition_changed` event described above. Its commit writes the identity in the current form. Nothing is refused.

Runnel records each stream's definition (key, cursor field and cursor type) beside its committed state, at `pipelines/<pipeline_id>/definitions/<hash>.json`, and compares against it before any source request. Limits:

- A stream committed by a build that did not record its definition has no key comparison. The record is written by the first run that passes the check, so the next change is compared in full.
- In a plain `append` or `overwrite` on an object store the key decides nothing that is stored, so a key change there is not drift. A change of what the stored cursor means gives a warning (`RNL-STATE-IDENTITY-MISMATCH`), never a refusal.
- MySQL and SQL Server also refuse a key change of an existing table with their own diagnostics.

## Policy

Set `schema_drift` in the pipeline's `output`, and override it for one stream under the stream's own `schema_drift`. A stream's key wins over the pipeline's. This is the only place the policy is written.

```yaml
output:
  schema_drift:
    additive: apply     # apply (default) | refuse
    removal: keep       # keep (default) | refuse
    widening: refuse    # refuse (default) | apply
    undeclared: ignore  # ignore (default) | warn | refuse
streams:
  - name: orders
    schema_drift:
      widening: apply
      undeclared: refuse
```

| Class | Values | Default | Meaning |
| --- | --- | --- | --- |
| additive | `apply`, `refuse` | `apply` | `apply` adds the column. `refuse` stops the run. |
| removal | `keep`, `refuse` | `keep` | `keep` leaves the column in place and writes null for the missing field. `refuse` stops the run. |
| widening | `refuse`, `apply` | `refuse` | `apply` changes the column to the wider type. `refuse` stops the run. |
| breaking | none | refused | Always refused. No key allows it. |
| undeclared | `ignore`, `warn`, `refuse` | `ignore` | What the run does about a field the records carry that the schema does not declare. Not a class of change: it judges the records the source sent (see [Undeclared fields](#undeclared-fields)). |

`runnel validate` checks the values, and refuses a value the destination cannot honour with `RNL-SCHEMA-DRIFT-POLICY-UNSUPPORTED`. It checks only keys you wrote: the defaults are never a validation error. The defaults above are the engine's. For a destination whose manifest does not list a default value, the default is the nearest value it lists: SQL Server, BigQuery and Redshift list only `removal: refuse`, so an unwritten `removal` means `refuse` there, and a class a destination lists no value for (ClickHouse) is refused. A change that the destination's own layout check refuses first (Redshift, ClickHouse, SQL Server) ends with that destination's code, not a drift code. A value outside the vocabulary is `RNL-SCHEMA-DRIFT-POLICY-INVALID`. `undeclared` is decided in the core, so no destination manifest lists it: `runnel validate` accepts `ignore` everywhere and `warn` or `refuse` for a destination that writes typed columns, and refuses them for `sheets`, `pubsub`, `kafka` and `devnull` with `RNL-SCHEMA-DRIFT-POLICY-UNSUPPORTED`.

## Undeclared fields

The comparison above sees only the schema you declared. A source can start to send a field the schema does not declare. Runnel keeps that field in `_runnel_record_json`, no column holds it, and nothing else changes. `undeclared` makes that visible:

- `ignore` (default) is how Runnel behaved before the key existed.
- `warn` reports, at the end of each commit unit of the stream, the top-level field names the records of the unit carried that the schema does not declare, and goes on. The report is the `runnel_schema_undeclared` event (`WARNING`), one line `Schema warning (RNL-SCHEMA-DRIFT-UNDECLARED): ...` in the text output of `runnel run`, a `schema_undeclared` array in its JSON result, and a count on `runnel.schema.drift` with `classification=undeclared`, `decision=reported`. Nothing about the column changes.
- `refuse` ends the run before the unit is committed, with `RNL-SCHEMA-DRIFT-UNDECLARED`. The cursor does not move, so the next run reads the same records again. The same event is written at level `ERROR`, with `decision=refused` on the counter. The diagnostic names the stream, the ordinal of the first record and the first field, never a value.

A commit unit ends at each checkpoint and at the end of the run. A report lists at most 64 names, each cut to 128 bytes; further occurrences are counted, not listed. Only top-level fields count, in line with "Only top-level fields are columns". The check reads the records after the source's transformations (`remove_fields`, `add_fields`, renames) and before the mapping to the destination, and it applies to the streams a source reads: a transform or enrich stage writes its own tables and has no such check. The key `additionalProperties` of the JSON Schema stays informative (it only changes the `mismatching` count of the source schema observation); it is not read as `refuse`.

To learn the new field, run `runnel manifest infer-schema --pipeline <file> --write` and let `additive: apply` add the column on the next run.

## What a refusal does

A refused run writes nothing and does not move the cursor. The diagnostic names the stream, the field, the old type and the new type, and tells the operator what to do. For a breaking change the choices are:

- Reset the stream's state with a refresh: `runnel state reset --pipeline <file> --stream-key <key> --confirm <key>`. The stream starts a new generation under the new schema.
- Or give the stream a new name, which writes a new table or folder and leaves the old one as it was.

Neither choice reads the past again under the new type. A reset starts from the stream's initial cursor and reads what the API still returns, so for an API that keeps only a short history (a window of a few weeks) the older records stay in the old generation, as they were written. A breaking change has no `apply`, by design: the column keeps the type it was created with, and no policy key rewrites it. Runnel does not offer an automatic evolution of a breaking change.

For an additive, removal or widening refusal the operator can also change the policy to `apply` (or `keep`) and run again. After a refusal, a run under the old schema, or under an allowed policy, continues normally.

When any change in the run is refused, `runnel run` exits with a run failure. It prints the message and action on stderr, with one JSON line per refusal when `--json` is set. The failed run record stores the registered error code and the refused changes under `step_failure.schema_changes`. The JSON run result exposes those changes under `schema_changes` when it returns the stored record.

## What an applied change reports

An applied change appears in the run's status output as a `schema_changes` array (text mode prints one `Schema change applied` line for each). Each entry has `code`, `class`, `stream`, `field`, `old_type`, `new_type` and `outcome`. Nothing is added to the output contract: no new metadata column, and `_runnel_metadata_json` is unchanged.

## Typed columns

A stream with a declared schema lands in one typed column for each top-level field in every destination that has columns: the SQL destinations and the columnar file formats. A nested value (object or array) is a JSON column in a database that has a JSON type, and a JSON string elsewhere. The five control columns of the [output contract](output-contract.md) (`_runnel_raw_id`, `_runnel_extracted_at`, `_runnel_loaded_at`, `_runnel_generation_id` and `_runnel_metadata_json`) are unchanged, and `_runnel_record_json` still holds the whole record.

A value that does not fit its column follows the existing rule for `field_changes` in `_runnel_metadata_json`. There is no new quarantine.

### Type mapping

| Schema type | PostgreSQL | MySQL | SQL Server | DuckDB | BigQuery |
| --- | --- | --- | --- | --- | --- |
| `string` | `text` | `longtext` | `nvarchar(max)` | `VARCHAR` | `STRING` |
| `integer` | `bigint` | `bigint` | `bigint` | `BIGINT` | `INT64` |
| `number` | `numeric` | `decimal(65,30)` | `decimal(38,9)` | `DOUBLE` | `NUMERIC` |
| `number` with `format: decimal` | `numeric(p,s)` | `decimal(p,s)` | `decimal(p,s)` | `DECIMAL(p,s)` | `NUMERIC` |
| `boolean` | `boolean` | `tinyint(1)` | `bit` | `BOOLEAN` | `BOOL` |
| `date` | `date` | `date` | `date` | `DATE` | `DATE` |
| `date-time` | `timestamptz` | `datetime(6)`, UTC | `datetimeoffset(6)` | `TIMESTAMPTZ` | `TIMESTAMP` |
| `date-time-local` | `timestamp` | `datetime(6)` | `datetime2(6)` | `TIMESTAMP` | `DATETIME` |
| `time` | `time without time zone` | `longtext` (text) | `nvarchar(max)` (text) | `VARCHAR` (text) | `TIME` |
| object, array | `jsonb` | `json` | `nvarchar(max)` | `JSON` | `JSON` |

| Schema type | Snowflake | Redshift | Databricks | ClickHouse |
| --- | --- | --- | --- | --- |
| `string` | `VARCHAR` | `VARCHAR(65535)` | `STRING` | `String` |
| `integer` | `NUMBER(38,0)` | `BIGINT` | `DECIMAL(38,0)` | `Int64` |
| `number` | `NUMBER(38,9)` | `DOUBLE PRECISION` | `DOUBLE` | `Float64` |
| `number` with `format: decimal` | `NUMBER(p,s)` | `DECIMAL(p,s)` | `DECIMAL(38,s)`, from a `decimal: {scale}` annotation | `Decimal(p,s)`, from `precision` and `scale` keys |
| `time` | `VARCHAR` (text) | `TIME` | `STRING` (text) | `String` (text) |
| `boolean` | `BOOLEAN` | `BOOLEAN` | `BOOLEAN` | `Bool` |
| `date` | `DATE` | `DATE` | `DATE` | `Date32` |
| `date-time` | `TIMESTAMP_TZ` | `TIMESTAMPTZ` | `TIMESTAMP` | `DateTime64(6, 'UTC')` |
| `date-time-local` | `TIMESTAMP_NTZ` | `TIMESTAMP` | `STRING`; `TIMESTAMP_NTZ` only for `format: date-time-ntz` | `String` |
| object, array | `VARIANT` | `VARCHAR(65535)` (JSON text) | `STRING`, or `VARIANT` | `String`, or `JSON` with `use_json_type` |

A destination that has no column type for a kind stores the field as text: a `time` field is text in MySQL, SQL Server, DuckDB, Snowflake, Databricks and ClickHouse. For files, [Value types](../compatibility/destination-output-contract.md#value-types) gives the Avro and Parquet mapping, and this page's classification applies to them. CSV and ORC files declare no types in the file itself, so a type change is a change of the schema document only.

### Destinations that cannot

| Destination | Why it has no typed columns |
| --- | --- |
| `sheets` | A sheet is a grid of cells. The declared properties are written as cells, and the sheet has no column types to change. |
| `pubsub` | A message carries the record as JSON text. There is no table. |
| `kafka` | A message carries the record as JSON text. There is no table. |
| `devnull` | It writes no record. |

A policy key on these destinations is refused by `runnel validate`, and a run does not compare the schema of their streams at all: no drift decision stands in front of the destination's own rules. A tab of a sheet has a header rule of its own that a new column can break, with the destination's own diagnostic.

## Support by destination

`apply`, `refuse` and `keep` name the values the destination accepts. The manifest of each destination declares the same lists under `schema_drift`, and `runnel validate` reads them.

| Destination | additive | removal | widening | How a widening is applied |
| --- | --- | --- | --- | --- |
| `local`, `gcs`, `s3`, `azure_blob` | `apply`, `refuse` | `keep`, `refuse` | `refuse`, `apply` | The next file carries the wider type. Earlier files keep their type. |
| `postgres` | `apply`, `refuse` | `keep`, `refuse` | `refuse`, `apply` | `ALTER TABLE ... ALTER COLUMN ... TYPE ... USING ...`. A removed `NOT NULL` column gets `DROP NOT NULL`. |
| `mysql` | `apply`, `refuse` | `keep`, `refuse` | `refuse`, `apply` | `ALTER TABLE ... MODIFY COLUMN ... NULL`, for the pairs listed under [MySQL and DuckDB](#mysql-and-duckdb). MySQL commits the `ALTER` at once, before the run's transaction. |
| `duckdb` | `apply`, `refuse` | `keep`, `refuse` | `refuse`, `apply` | `ALTER TABLE ... ALTER COLUMN ... SET DATA TYPE ... USING CAST(...)`, for the pairs listed under [MySQL and DuckDB](#mysql-and-duckdb), inside the run's transaction. |
| `snowflake`, `databricks` | `apply`, `refuse` | `keep`, `refuse` | `refuse` | Not implemented. Use a state reset. |
| `mssql`, `bigquery` | `apply`, `refuse` | `refuse` | `refuse` | Not implemented. A removed column is a layout mismatch, or cannot take nulls. |
| `redshift` | `refuse` | `refuse` | `refuse` | Not implemented. The destination sends no `ALTER`: a table whose columns differ from the declared ones ends with `RNL-REDSHIFT-DESTINATION-LAYOUT-MISMATCH`, whatever the policy. Only a required field that became optional, or a change between kinds stored in the same `VARCHAR(65535)` column, reaches the drift check. |
| `clickhouse` | none | none | none | The adapter adds no column and keeps its own layout check: any change of the declared columns ends with `append_layout_mismatch`, after the source was read and before anything is staged. The drift check does not take part. |
| `sheets`, `pubsub`, `kafka`, `devnull` | none | none | none | No typed columns. |

### MySQL and DuckDB

With `widening: apply` these two destinations retype the column when the type change is lossless and the stored values keep the text they have. They apply a narrower set than PostgreSQL, because they cannot cast with an expression in every case (MySQL) or would change how a value reads:

| Existing column | Becomes | MySQL | DuckDB |
| --- | --- | --- | --- |
| `integer` (`bigint`) | `number` | `decimal(65,30)`: exact | `DOUBLE`: an integer above 2^53 is rounded (see above) |
| `integer` | a decimal with at least 19 digits before the point | applied | applied |
| `integer` | `string` | applied; reads as the same digits | applied; reads as the same digits |
| a decimal | a decimal with at least as many digits before and after the point | applied | applied |
| `date` | `date-time-local` | applied (midnight) | applied (midnight) |
| `date` | `date-time` | applied (midnight, UTC) | refused: DuckDB casts a date in the session's time zone, which the destination does not set |
| `date` | `string` | applied; reads as `YYYY-MM-DD` | applied; reads as `YYYY-MM-DD` |
| `boolean`, a decimal or a timestamp | `string` | refused | refused |

The drift check classes the last row as a widening, but the stored values would read differently afterwards (`1`, `7.50`, `2024-01-01 00:00:00.000000`), so these two destinations do not apply it. The run fails before it writes anything: MySQL with `RNL-MYSQL-DESTINATION-TYPE-CONFLICT`, DuckDB with the run failure `schema_type_conflict`, and the table and the cursor stay as they were. A change the drift check itself refuses (a breaking change, a widening under the default policy) ends with the `RNL-SCHEMA-DRIFT-*` code and the old and new type, as on every other destination. The type map has one integer type (`bigint`), so there is no narrower-integer-to-wider-integer change. An object or an array never widens to text, and `_runnel_record_json` and `_runnel_metadata_json` are not schema fields: their types do not change under a widening, and the output contract is unchanged.

A table that outlives an `overwrite` takes the widening too. MySQL's `ALTER` rewrites the table and takes effect before the run's transaction; if the run fails afterwards the column stays wide and the next run finds nothing left to change. The time an `ALTER` takes on a large table is not measured (unverified); on MySQL it is bounded by the run's time budget.

Notes:

- On object stores a view carries more than one schema after a change. A reader must match columns by name and merge schemas. See [Adding a column to an append view](../compatibility/destination-output-contract.md#adding-a-column-to-an-append-view).
- An Iceberg layout stays additive-only. A removal or a widening is refused with `RNL-ICEBERG-PUBLICATION-SCHEMA-CHANGE`.
- Snowflake creates its transient staging table before the check, so a refused Snowflake run can leave a `runnel_stage_*` table behind, and records its control documents. Nothing is published and the cursor does not move.
- Streaming-feed streams and discovered database sources are checked in the same preflight as other streams, before the first write of the run. One test runs a drift scenario through a streaming feed (a change of a gRPC stream's `position.field` on the local destination, refused as a cursor change before the feed subscribes); no test does so for a discovered database source, and the schema classes are not exercised through a streaming feed.

## Proof and what is not proven

What each destination's tests show, and what they cannot.

| Destination | Proof | Where |
| --- | --- | --- |
| `gcs`, `s3`, `azure_blob` | Every class through the `runnel` binary against the floci emulators. A refused run leaves the commit pointer's stream views and cursor states unchanged and sends the source no request. An applied run is read back: the new part holds the new column as null, a dropped field reads null, a widened id is stored as a number while the old parts keep their integers. | `drift::gcs`, `drift::s3`, `drift::azure` in `runnel/cli/tests/object_store_emulators.rs`, run by `dev/scripts/test-*-emulator.sh` |
| `local` | Every class through the `runnel` binary against a directory, with a scripted fake API: an additive change applied and refused, a stream policy over the pipeline policy, a removal, a widening, a breaking change, a primary key change and a cursor change. A refused run leaves the commit pointer unchanged and sends the source no request. The policies of the classes are also unit-tested in the core. | `runnel/cli/tests/schema_drift_local.rs`, `runnel/core/tests/unit/schema_drift/tests.rs` |
| `postgres`, `mysql` | Every class the destination lists, against a throwaway server. The `ALTER` statements run for real and the columns are read back from `information_schema`. The MySQL widening tests are in the suite that the hosted Gate's `mysql` job and the full sweep run against a `mysql:8.4` service container. This page records no result of a run, so treat the widening of MySQL as unverified until a run of that job shows it. | `adapters/postgres/tests/destination_db.rs`, `adapters/mysql/tests/destination.rs` (ignored by default; they need a disposable server) |
| `duckdb` | Every class the destination lists, against a database file. A removed column is kept with nulls. The widening tests are in the DuckDB suite that the hosted Gate builds against the pinned DuckDB library. This page records no result of a run, so treat the widening of DuckDB as unverified until a run of the Gate shows it. | `adapters/duckdb/tests/run.rs` |
| `snowflake`, `redshift`, `clickhouse`, `bigquery` | Run-level tests against statement-recording fakes. A fake records the text it receives and runs none of it. | The adapter's `tests` folder |
| `databricks` | The planner only. No run-level fake exists. | `adapters/databricks/tests/unit/planner.rs` |
| the external (table) path of the core check | Unit tests of the check with an in-memory store, in `overwrite` mode, including the key. | `runnel/core/tests/unit/execution/execute_commit/drift_tests.rs` |

Not proven:

- SQL Server: no drift test exists in `adapters/mssql/tests`, and no test ran. No hosted job starts a SQL Server service, so the destination, which the manifest labels `stable`, has no proof of this feature; the feature itself is labelled experimental above. The test image (`azure-sql-edge`) does not start on the aarch64 host used here, and no x86 host was available. The manifest and the planner tests are all there is.
- Snowflake, Redshift, ClickHouse, BigQuery: whether the real service accepts the statements the adapter sends. Databricks: the run path (refusal before any write, the `ALTER TABLE ... ADD COLUMNS` of the publication, the policy plumbing) is not exercised at all.
- BigQuery in `overwrite` mode: only a breaking change is tested. A primary-key or cursor change at run level is tested on `local` and in the core unit tests only.
- A streaming feed: only the change of the position field runs through it (gRPC, local destination). A discovered database source: no drift scenario runs through it.
- No test ran against a real cloud service, and the emulators are third-party implementations.
- A stream committed before the definition record existed has no primary-key comparison until its next run (see Classes).
