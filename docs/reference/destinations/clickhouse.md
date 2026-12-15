# ClickHouse destination

## At a glance

| Fact | clickhouse |
|---|---|
| Evidence | Stand-ins only. Never run against a ClickHouse server. |
| Stability | Experimental |
| Cargo feature | `clickhouse` |
| Full refresh write modes | `append`, `overwrite`, `overwrite_deduped` |
| Incremental write modes | `append` |
| Deduplication | Only for `overwrite_deduped`: a `ReplacingMergeTree` table ordered by the primary key. Until background merges complete, a reader can see two rows for a key. `append_deduped` is not accepted. |
| Formats | none |
| How a commit becomes visible | Per-table swap. Each overwritten table is replaced by one `EXCHANGE TABLES`; nothing is atomic across the streams of a run. Publication markers are rows of `<table_prefix>_control`. |
| Schema drift | typed columns: yes; additive: refused; removal: refused; widening: refused. See [schema drift](../schema-drift.md). |
| `runnel repair` | No. `runnel repair` is refused with `RNL-REPAIR-DESTINATION-UNSUPPORTED`. |
| Quality-check results stored | No. Checks run, and a result is not stored. |
| Operations | `status`: reads the control table. `state reset`: not verified for this destination. `gc`: no. `repartition`: no. |
| Required settings | `url`, `database`, `user_secret`, `password_secret` |
| Against a live service | Tested against statement-recording fakes and not run against a ClickHouse server in this release candidate. |


> [!WARNING]
> **Experimental.** The ClickHouse destination is experimental in this release candidate: implemented and tested against stand-ins, not yet proven against the live service in this project's tests; behaviour and settings may change before 0.1.0.
>
> Nothing on this page has run against a ClickHouse server. The adapter's tests check the exact
> statements it sends and their order against a transport fake; the test that reads tables back
> from a server exists and is ignored until a disposable server is provided. The statements are
> written against the published description of the HTTP interface. Build with the Cargo feature
> `clickhouse`.

`type: clickhouse` writes extracted streams into ClickHouse over the HTTP interface using `runnel-http` (rustls).

## Configuration

- `url`: ClickHouse HTTP endpoint (`https://` required by default; `http://` is permitted only for loopback hosts when `allow_insecure_http_loopback: true`).
- `database`: Target database name. It must use the `Atomic` database engine, because both overwrite modes publish with `EXCHANGE TABLES`.
- `table_prefix`: Prefix for target, staging, and control tables (default: `runnel`).
- `write_mode`: `overwrite`, `append`, or `overwrite_deduped` (default: `overwrite`). An incremental stream takes `append` only.
- `user_secret` / `password_secret`: Secret references resolved through Runnel's secret port.
- `use_json_type`: Map object/array fields to `JSON` (ClickHouse >= 24.8) instead of `String` (default: `false`).
- `allow_insecure_http_loopback`: Allow plain HTTP only to `127.0.0.1`, `::1`, or `localhost` (default: `false`).
- `reject_empty_overwrite`: Accepted only as `true`, which is also the default. An overwrite whose stream has no rows is always refused.
- `require_strict_lease`: Refused (`true` is unsupported). A fenced lease needs a conditional write, which ClickHouse does not have; the run lease described below is best effort.

Cluster deployments (`ON CLUSTER`, replicated tables) are out of scope for this version.

## Sync modes

Full refresh selections take `append`, `overwrite` or `overwrite_deduped`. Incremental selections take `write_mode: append`: a replacement would drop the rows an earlier run kept. An incremental selection with another write mode is refused before the run starts with `RNL-SYNC-DESTINATION-INCOMPATIBLE`, and the message names `write_mode append`. `write_mode: append_deduped` needs a merge this destination does not implement and is refused with the configuration.

### The committed cursor of an incremental stream

The server offers no conditional write, so the cursor is not kept in a store of its own. It is a field of the publication marker the destination already writes for the rows it covers (see the markers below):

- The cursor the source proposes for a stream is written with the `publishing` marker of the stream, before the visibility statement. It counts as committed only when a `published` marker carries it. There is no other place a cursor is kept, so it cannot advance without the publication it belongs to. It can stay behind a publication the server confirmed: the `published` marker is written after the visibility statement, and if that write fails the cursor does not move. A retry of the same run then confirms the rows from the target and writes the marker (next item), so the rows stay once. A new run reads the older cursor and appends the range again, so the delivery is at-least-once.
- A run reads the committed cursor before it reads the source: the cursor of the `published` marker with the highest generation among the other runs of the pipeline, which is the generation the run's stream took from the control table. The ordering is by that generation and never by the clocks of the machines that wrote the markers.
- A retry of a run leaves its own markers out, so it reads the range its first attempt read. When the first attempt's rows landed and its `published` marker did not, the retry confirms those rows from the target (the reconciliation below) and writes the `published` marker with the cursor of the first attempt's intent. The rows are not appended a second time.
- A cursor recorded for another cursor field or kind is refused with `cursor_identity_mismatch`, because reading with it would skip or repeat a range.
- A marker without a cursor never replaces the committed one: the committed cursor is read only from markers that carry one. A run whose source proposes a cursor and returns no row writes one `published` marker with zero rows and that cursor.

## Write modes and reader visibility

Every stream is validated before the first data statement of any stream is sent.

- **`overwrite`**: Loads every row into a staging `MergeTree` table created for this attempt, counts the staged rows, and only then swaps it with the target using `EXCHANGE TABLES <target> AND <staging>`. The previous table stays in place until the replacement is complete. A stream with no rows is refused with `empty_overwrite_rejected` and nothing is changed.
- **`overwrite_deduped`**: The same staged replacement, with a `ReplacingMergeTree(_runnel_version)` table ordered by the primary key. A key that is no longer in the origin is not in the new table. Until background merges complete, readers may observe two rows of one key that the same run delivered twice and should query with `SELECT ... FROM <target> FINAL`.
- **`append`**: If the target exists, its column names, types and order are read from `system.columns` and compared with the layout of this run; a difference is refused with `append_layout_mismatch` before anything is written. The rows are staged, counted, and added with `INSERT INTO <target> SELECT ... FROM <staging>`.

## Guarantees and limits

- **No multi-statement transactions**: Data visibility and control-table recording happen in separate statements. The order of the statements is what protects the data.
- **Staging per attempt**: The staging table name is a digest of the pipeline, the run, the attempt and the stream. Two attempts of one run never share a staging table, and a staging table is created without `IF NOT EXISTS`.
- **Publication markers**: Before the visibility statement of a stream the control table `<table_prefix>_control` receives a `publishing` row that names the staging table, and after the server confirmed the statement a `published` row. A later attempt of the same run reads them first. A stream that is `published` is not published again. A stream that is only `publishing` is reconciled: for an overwrite the table under the recorded staging name is dropped and a new complete replacement is staged and exchanged; for an append the rows of the run in the target are counted.
- **Append is at-least-once at one point**: An `INSERT ... SELECT` larger than one insert block is not atomic. When an interrupted append left only part of its rows, the retry stops with `append_publication_incomplete` instead of adding the landed part a second time; the rows of that run must be removed by hand before the run is repeated.
- **A slow append is found, not guessed**: The append statement of a run and stream carries the same `query_id` in every attempt. Before a retry counts the rows of the run, it asks `system.processes` for that id. While the server still runs the statement, the retry stops with `append_in_flight` and counts and adds nothing; run it again after the statement has ended. The server also refuses a second statement of the same id while the first runs.
- **Attempts that read different row counts**: Every attempt reads the source again. After a count of the run's rows in the target, the append counts as landed for the latest attempt whose recorded row count equals it. A count that matches no attempt is refused with `append_publication_incomplete`.
- **A finished run is not repeated**: A retry of a run whose success was recorded reads no source and writes nothing. Its manifest takes the rows and the target table of each stream from the `published` markers in `<table_prefix>_control`.
- **Run lease**: Each run claims the pipeline in the insert-only log `<table_prefix>_lease_log` before it reads the control table, renews the claim before each stream becomes visible, and withdraws it when the run ends. The server's clock sets the start and the end of a claim, and the end is the run deadline plus 60 seconds. ClickHouse has no conditional write, so the claim is checked by a read that follows the writer's own insert: a writer that then finds a live claim of another run withdraws its claim and fails with `lease_held`. Two runs that start together can both fail; they cannot both proceed. A renewal that finds another live claim fails the run with `lease_lost` before anything becomes visible.
- **Limits of the lease**: It assumes one server, where a finished insert is visible to the next read (no replicated tables, no `ON CLUSTER`). It is not fenced: a run that stalls for longer than its claim lasts can overlap a later run. A run that ends on a transport failure keeps its claim until the claim ends, because its last statement may still be running; a new run is refused with `lease_held` until then. The log is never pruned.

## Schema drift

ClickHouse manages a column change in its own adapter, with no core policy. The manifest declares `additive: apply` only; `removal` and `widening` have no values, and `runnel validate` refuses a `schema_drift` key for them. A breaking change is still refused before any write. See [Schema drift](../schema-drift.md). This has not been run against a ClickHouse server.


## Control column values

`_runnel_generation_id` is read from the control table `<table_prefix>_control` before the source is read: it is one more than the number of other runs of the pipeline that have a `published` marker for the stream, so the first publication of a stream is generation 1 and each later run is the next. A retry of the same run leaves its own markers out and takes the same generation. `_runnel_loaded_at` is the reading of the run's clock when the load begins, after the control table was read and before the first record is encoded; it is never earlier than `_runnel_extracted_at`, which is the reading at the start of the run, and a retry takes a new one. The position of a row in the extraction seeds `_runnel_raw_id`, so a retry writes the same ids. The attempt is the real attempt identifier of the invocation. The run lease keeps two runs of one pipeline from reading the same count while both are inside their claim; it does not fence a run that outlives its claim (see the limits above). The rule is in the [output contract](../output-contract.md#destinations-without-a-commit-pointer).

## Pipeline settings

Nothing beyond the common rules.

## What is atomic

One `EXCHANGE TABLES` statement: a reader sees the previous table or the complete replacement.
Nothing else. The control rows are separate statements.

## When a run fails

A run that fails prints one line beside its outcome, `Failure: clickhouse step=<step> code=<diagnostic>`, and carries the same pair, as `component`, `step` and `diagnostic`, in its terminal event. The step is one of a closed list: `invalid_url`, `secret_resolution_failed`, `http_transport_failed` (the call was lost or timed out), `clickhouse_http_error` (the server answered an error), `clickhouse_response_invalid`, `json_serialize_failed`, `destination_invalid`, `control_state_invalid`, `lease_held` (another run holds the claim), `lease_lost`, `staging_incomplete`, `append_layout_mismatch`, `append_in_flight`, `append_publication_incomplete`. No statement, table, value or server message is in it.

| Diagnostic | Meaning |
| --- | --- |
| `RNL-CLICKHOUSE-DESTINATION-DATABASE-FAILED` | ClickHouse refused or lost a statement, or answered something unreadable; the step names which. |
| `RNL-CLICKHOUSE-DESTINATION-CONTROL-STATE-INVALID` | The control table, the claim or a publication marker does not match this run; the step names which. |
| `RNL-CLICKHOUSE-DESTINATION-INVALID` | The `destination` block or its schema is invalid. |

The adapter has no retry loop of its own: a failed statement fails the run, and the next run reconciles what an unconfirmed attempt left behind (see [What is atomic](#what-is-atomic)). The claim of a run is released after the run. If that release fails, the run keeps its outcome and the log gets one `runnel_destination_cleanup_failed` warning with `component=clickhouse`, `step=release_lease` and a `reason` of `transport`, `refused`, `invalid_response`, `claim_lost` or `other`; the claim then ends at its own deadline. See [Destination failure steps](../../operations/observability.md#destination-failure-steps).

## Limits

The rows of a run are held in memory until they are staged, and each stream is sent to its staging
table in one insert request.

## What was not verified

No ClickHouse server was started for this adapter. The following rests on the vendor's
description and has not been observed:

- **`EXCHANGE TABLES`** swaps two tables in one step and needs an `Atomic` database.
- **The type names of `system.columns`** are compared as text with the names this adapter writes
  (`Int64`, `Nullable(String)`, `DateTime64(6, 'UTC')`, `Decimal(18, 4)`). A server that prints a
  type differently would refuse an append into a table this adapter created.
- **The count that reconciles an append** reads the run from the metadata column with
  `JSONExtractString(toString(_runnel_metadata_json), 'run_id')`, for both the `String` and the
  `JSON` column type.
- **`insert_deduplication_token`** on the append statement removes a repeated insert only while
  the table keeps a deduplication window; a plain `MergeTree` table keeps none unless
  `non_replicated_deduplication_window` is set above zero. The markers, not the token, are what
  the adapter relies on.
- **Two writers.** The lease is built from an insert-only log and a read after the insert. The
  argument that two runs cannot both proceed holds when a finished insert is visible to the next
  read on the same server. A writer that stalls past the end of its claim is not stopped.
- **The cursor markers.** The committed cursor is read with `JSONHas(payload, 'cursor')` and
  `JSONExtractInt(payload, 'cursor', 'generation')` on the payload of the `published` markers. The
  statement is written against the published description of the JSON functions and has not run on a
  server. The tests drive it against a stand-in that answers it from the markers.
- **`query_id` of the append.** A statement sent with a `query_id` is listed under that id in
  `system.processes` while it runs, and the server refuses a second statement of the same id from the
  same user meanwhile. A retry relies on both. A user setting that replaces a running query of the same
  id would let the second statement cancel the first.
