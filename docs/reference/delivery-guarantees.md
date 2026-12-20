# Delivery guarantees

This page states what Runnel guarantees about the data it delivers, and what it
does not. Where a statement names a test, that test checks it. A statement that
names no test is read from the code and has no dedicated test.
[Write modes: one contract](#write-modes-one-contract) states what `append`,
`overwrite`, `append_deduped` and `overwrite_deduped` promise on any destination,
and where a destination does less. [Known gaps](#known-gaps) lists the untested
cases that matter most, and [Limits of this release](#limits-of-this-release)
lists the behaviour you can meet and what to do about it.

## What a commit makes visible

| Destination | Commit boundary | Tests |
| --- | --- | --- |
| GCS and local directory | One conditional write of the commit pointer makes the verified data objects and their state visible together. Readers see the committed view through the pointer. | `checkpoint_commits_load_everything_once_and_later_runs_repeat_nothing`, `incremental_append_deduped_replaces_view_and_advances_cursor_atomically` |
| DuckDB | One transaction writes the rows, the state and the run record. If a checkpoint transaction fails, neither the rows nor the state change. Runnel adds the run record to the commit pointer in a separate step after that transaction. | `a_failed_checkpoint_transaction_leaves_no_rows_and_no_cursor` |
| PostgreSQL | One transaction writes the rows, the cursor state, the run record and the commit pointer. A reader of the tables and a reader of `runnel status` see the same state. If the connection is lost after the commit was sent, the run record decides whether it landed. | `a_connection_killed_before_commit_leaves_no_rows_no_table_and_no_cursor`, `a_connection_killed_after_commit_was_sent_is_recovered_by_the_run_key`, `an_unknown_outcome_is_settled_by_the_next_attempt_without_duplicate_rows`, `thirty_concurrent_runs_produce_a_single_commit`, `two_racing_runs_have_exactly_one_committer_in_each_of_thirty_rounds` |
| SQL Server | One transaction commits the rows, the cursor state, the run record and the fenced pointer; table creation and added columns are DDL that SQL Server runs inside that transaction, so a run cut before `COMMIT` leaves no table either. The run key identifies the committed outcome after a lost acknowledgement. A reader sees the old state or the new one under snapshot isolation; under `READ COMMITTED` it waits for the commit. Tested against Azure SQL Edge (the SQL Server 2019 engine). | `a_connection_killed_before_commit_leaves_no_rows_and_no_cursor`, `a_connection_killed_after_commit_was_sent_is_recovered_by_the_run_key`, `an_unknown_outcome_is_settled_by_the_next_attempt_without_duplicate_rows`, `a_reader_of_an_overwrite_sees_the_old_state_or_the_new_state_never_a_mixture`, `thirty_concurrent_runs_produce_a_single_commit`, `two_racing_runs_have_exactly_one_committer_in_each_of_thirty_rounds` (ignored SQL Server suite) |
| ClickHouse | Each overwritten table is replaced by one `EXCHANGE TABLES` statement, so a reader sees the previous table or the complete replacement of that table. Nothing is atomic across the streams of a run, because each stream is swapped on its own, and there is no multi-statement transaction. An append is not atomic when its insert spans more than one block. The publication markers are rows of `<table_prefix>_control`, and the lease is a best-effort insert-only log in `<table_prefix>_lease_log`. An incremental stream (append only) keeps its committed cursor in the marker of the rows it covers: the cursor is written with the `publishing` marker and counts only once a `published` marker carries it, so a retry that finds the rows landed and the `published` marker missing confirms them and moves the cursor without appending again. The cursor is fenced only as far as the lease is, which is best effort. The adapter's tests drive the statements against a transport fake, and no ClickHouse server has run them. See the [page](destinations/clickhouse.md). | none |
| BigQuery | One transaction script applies the table changes. Runnel saves the job intent before it submits the job. It publishes its own control state in a separate step after the job succeeds, and it can recover a successful job by its ID before it publishes that state. | `multi_stream_transaction_combines_targets_and_names_temp_tables_uniquely`, `bigquery_submission_persists_intent_first_and_retries_same_intent`, `expired_bigquery_attempt_recovers_success_before_marking_the_run_failed` |
| Snowflake | One request carries one `BEGIN` … `COMMIT` transaction. It moves the commit pointer in `runnel_control_objects`, writes the run receipt, and inserts the rows of each stream (deleting the old rows first for `overwrite`). The pointer update and each data statement carry the lease guard, so a run that lost its lease changes nothing. When the answer is lost, a new session reads the receipt to decide the outcome. Written against Snowflake's SQL API v2 description and never run against a Snowflake account. See the [page](destinations/snowflake.md). | `loopback_sql_api_async_poll_and_commit`, `polling_state_machine_and_recovery_table` (offline) |
| Databricks (a build with the `databricks` feature) | In `atomic` mode, the default, one `BEGIN ATOMIC` statement applies the control compare-and-set and every stream's DML to catalog-managed Delta tables. The design is that either all of it commits or none does. In `separate` mode, the run claims the control row first and runs one journaled statement per stream, so readers can see a partial publication until the control row commits. Runnel saves the intent in the control bucket before it publishes. Not yet run against a warehouse. See [the Databricks destination](destinations/databricks.md). | `table_and_control_statements_name_their_owner`, `the_recovery_table_decides_every_case` (offline; written, not run) |
| MySQL | One InnoDB transaction writes the rows, the cursor state, the run record and the commit pointer, for every write mode; an overwrite deletes and inserts inside it. A reader of the tables and a reader of `runnel status` see the same state. If the connection is lost after the commit was sent, the run record decides whether it landed. Table creation and added columns are DDL that MySQL commits before the transaction. | `a_reader_of_an_overwrite_sees_the_old_state_or_the_new_state_never_a_mixture`, `a_connection_killed_before_commit_leaves_no_rows_and_no_cursor`, `a_connection_killed_after_commit_was_sent_is_recovered_by_the_run_key`, `an_unknown_outcome_is_settled_by_the_next_attempt_without_duplicate_rows`, `an_overwrite_killed_before_commit_keeps_the_previous_rows_and_cursor`, `thirty_concurrent_runs_produce_a_single_commit`, `two_racing_runs_have_exactly_one_committer_in_each_of_thirty_rounds` |
| Amazon S3 (emulator only) | A compare-and-set of the commit pointer sends the ETag it read in `If-Match`, and a create uses `If-None-Match: *`. The verified objects and the state become visible together, as on Cloud Storage. Tested against the floci AWS emulator and never run against Amazon S3. See [Amazon S3 destination](#amazon-s3-destination). | Named in [Amazon S3 destination](#amazon-s3-destination) |
| Azure Blob Storage (emulator only) | A compare-and-set of the commit pointer sends the blob's ETag in `If-Match`, and a create uses `If-None-Match: *`. Tested against the floci-az emulator and never run against Microsoft's service. See [Azure Blob Storage destination](#azure-blob-storage-destination). | Named in [Azure Blob Storage destination](#azure-blob-storage-destination) |
| Amazon Redshift | One `BatchExecuteStatement` carries the publication: an `UPDATE` of the commit pointer guarded by the generation the run was leased at, a guard that fails unless the pointer holds this run's bytes, the run receipt, and for each stream a `DELETE` (`overwrite` only) and an `INSERT ... SELECT` from its staging table. The Data API is documented to run a batch as one transaction. When two runs of one pipeline saw one generation, the guard makes the second batch fail once the first has moved the pointer; that the service serializes the two writes is not verified here. Written against the Data API description; no test has run it against Amazon Redshift. See the [page](destinations/redshift.md). | The crate's tests use a transport fake; see the [page](destinations/redshift.md) |
| Google Sheets | An overwrite sends one `spreadsheets.batchUpdate` request for all selected streams. An append makes one request per tab, so a run over several tabs is not atomic, and a retried run appends its rows again. Without a `control` location, neither write mode keeps a commit pointer, a lease or a cursor, and only full refresh runs. With a `control` location (an object store or a directory of another destination type), an incremental append keeps its cursor, the run lease and one receipt per attempt there, and the tabs are written before the pointer: a run whose pointer write fails has already changed the tabs, and its retry appends the same rows again under the same record IDs. That delivery is at-least-once. Written against the Sheets API v4 reference and never run against the live service. See the [page](destinations/sheets.md). | none |
| Pub/Sub | Each batch of `batch_size` records (default 100, at most 1000) is one `topics:publish` request, and batches are separate requests. Publication is at-least-once: a retried run publishes again the batches an earlier attempt already published. The `_runnel_raw_id` attribute is the same for a record in every attempt of one run, so a subscriber deduplicates on it. Without a `control` location there is no commit pointer, lease or cursor, and only full refresh runs. With one (an object store or a directory of another destination type), an incremental stream keeps its cursor, the run lease and one receipt per attempt there; the batches are published before the pointer, so a run whose pointer write fails leaves the batches published and its retry publishes them again under the same record IDs. It has not been run against the live service in this project's tests. See the [page](destinations/pubsub.md). | none |
| Kafka-compatible topics | The messages of a stream are sent to each partition in batches of `batch_max_records`, one request for each batch, and a batch counts as sent only when the brokers acknowledged every message of it (`acks=all`). Delivery is at-least-once: a request the client repeats after a connection error, a batch the brokers did not acknowledge, and a retried run each put a message in the topic a second time, because the client has no idempotent producer. The `_runnel_raw_id` of a message is the same for a record in every attempt of one run, and a consumer deduplicates on the key plus the control columns. Without a `control` location there is no commit pointer, lease or cursor, and only full refresh runs. With one, the cursor and the receipt are written after the last acknowledgement, so a run whose pointer write fails leaves the batches in the topic and its retry sends them again under the same record IDs. It has not been run against a broker. See the [page](destinations/kafka.md). | none |
| devnull | Nothing is stored. The source is read and every record is discarded, so no commit and no committed view exist. Full refresh only. | none |

MySQL creates tables and adds nullable columns before the row transaction, and it commits
DDL at once, so a run that fails can leave an empty table or a nullable column it created. An
overwrite cannot change a column's type or switch a table between keyed and unkeyed modes; it is
refused with a diagnostic. See the [MySQL publication and recovery
steps](destinations/mysql.md#what-a-commit-makes-visible).

## Write modes: one contract

This section is the one place that states what a write mode promises, on any destination. A destination page
says how its type does it; where a destination does less than the promise, the divergence is named in
[Divergences](#divergences-from-the-single-contract) and nowhere else. Tests keep the matrix, the destination index,
the [schema drift table](schema-drift.md#support-by-destination) and the table of
[what a commit makes visible](#what-a-commit-makes-visible) equal to the manifests under
`destinations/` and to what each type declares in code (`runnel/cli/tests/type_pages.rs`,
`runnel/core/tests/destination_manifests.rs`).

A write mode says what a run leaves in the destination for a stream. There are four: `append`, `overwrite`,
`append_deduped` and `overwrite_deduped`. They pair with the sync mode of the stream. The pairs a destination can
accept are full refresh with `append`, `overwrite` or `overwrite_deduped`, and incremental with `append` or
`append_deduped`. Every other pair (full refresh with `append_deduped`, incremental with `overwrite` or
`overwrite_deduped`) is refused by `runnel validate` with `RNL-SYNC-DESTINATION-INCOMPATIBLE`, on every destination,
before a source is read. A destination accepts a subset of these pairs; the
[destination index](destinations/README.md) lists the pairs of each type.

### What every write mode promises

These promises hold on every destination, except where a row of the [divergence table](#divergences-from-the-single-contract)
says otherwise.

- **Control columns.** Every row carries the control columns of the [output contract](output-contract.md), with the
  values it defines. The mode changes which rows are kept, never which columns they have.
- **One commit.** A run publishes its rows and its state together, in one commit. A reader sees the view as it was
  before the run or as the run made it. Where the commit is made (a pointer, a transaction) differs by type; the
  table [What a commit makes visible](#what-a-commit-makes-visible) says how each type does it, and the matrix below
  gives the class.
- **Rerun.** A run has a run key. Running the run again after its commit landed, including after the acknowledgement
  of the commit was lost, adds no row a second time: the next attempt reads the run record and settles the outcome
  (see [A commit whose outcome is unknown](#a-commit-whose-outcome-is-unknown)).
- **Crash.** A run that stops before its commit leaves the previous view and the previous state in place. What it had
  staged (objects, staging tables) is not visible and is removed later.
- **Empty source.** A full-refresh run of `overwrite` or `overwrite_deduped` whose stream returns no row is refused
  with `empty_overwrite_rejected` (`RNL-EXECUTION-EMPTY-OVERWRITE-REJECTED`), and the previous data stay. Where
  `reject_empty_overwrite` is a setting, `false` lets an empty run replace the data with nothing. The append modes add
  no row for an empty run.
- **Schema drift.** The `schema_drift` policy of the Pipeline is read against the manifest of the destination type.
  `runnel validate` refuses a value the type cannot honour with `RNL-SCHEMA-DRIFT-POLICY-UNSUPPORTED`. A change the
  policy refuses stops the run before the first write of the view, and the state does not move
  ([Schema drift](schema-drift.md#what-a-refusal-does)). The table of values per destination is in
  [Schema drift](schema-drift.md#support-by-destination).

### What each write mode promises

- **`append`** (full refresh or incremental). The rows of the run are added after the rows already there. Nothing is
  deleted. Rows a `lookback_window` reads again stay as repeats (see [Delivery is at-least-once](#delivery-is-at-least-once)).
- **`overwrite`** (full refresh only). After the commit the view holds the rows of this run and no row of an earlier
  run. A reader never sees a mixture of the two (the divergences below name the types that cannot promise it for every
  stream).
- **`append_deduped`** (incremental only). The view keeps one row per primary key. The winner of each key in the run
  replaces the committed row, or is added when the key is new.
- **`overwrite_deduped`** (full refresh only). As `overwrite`, with one row per primary key.

For both deduplicating modes the key and the winner follow one rule:

- **Key.** The stream declares a primary key. A record with a null or missing value for a key path fails the run with
  `RNL-DEDUP-PRIMARY-KEY-MISSING` and nothing of the run is written.
- **Winner.** The highest typed cursor wins, when the stream declares a cursor (a null or missing cursor ranks below
  every present value). On a tie, a row of the current run wins over a committed row, and then the later extraction
  position wins. A stream without a cursor starts at the second step: the last record of the run wins. The cursor
  must be a typed destination column, or the run is refused before any source request
  (`RNL-DEDUP-CURSOR-*`). The full rule is in the
  [deduplication contract](../compatibility/destination-output-contract.md#deduplication-contract).

### The matrix

One row per destination type, one column per write mode. `supported` means the type declares the mode in its manifest and
the destination is stable. `experimental` means the type declares the mode and the destination is experimental, so
nothing has run it against a real service or an emulator (see the [destination index](destinations/README.md)). `refused (CODE)` means the
type does not declare the mode, and the document is refused before any write with `CODE`. A cell says whether the mode
is accepted at all; the pair of sync mode and write mode narrows it, and the index lists the pairs.

<!-- write-modes:begin -->
| Destination | `append` | `overwrite` | `append_deduped` | `overwrite_deduped` |
|---|---|---|---|---|
| [`local`](destinations/local.md) | supported | supported | supported | supported |
| [`gcs`](destinations/gcs.md) | supported | supported | supported | supported |
| [`s3`](destinations/s3.md) | supported | supported | supported | supported |
| [`azure_blob`](destinations/azure_blob.md) | supported | supported | supported | supported |
| [`iceberg`](destinations/iceberg.md) | experimental | experimental | experimental | experimental |
| [`duckdb`](destinations/duckdb.md) | supported | supported | supported | supported |
| [`postgres`](destinations/postgres.md) | supported | supported | supported | supported |
| [`mysql`](destinations/mysql.md) | supported | supported | supported | supported |
| [`mssql`](destinations/mssql.md) | supported | supported | supported | supported |
| [`bigquery`](destinations/bigquery.md) | supported | supported | supported | supported |
| [`databricks`](destinations/databricks.md) | experimental | experimental | experimental | experimental |
| [`clickhouse`](destinations/clickhouse.md) | experimental | experimental | refused (RNL-CLICKHOUSE-DESTINATION-INVALID) | experimental |
| [`snowflake`](destinations/snowflake.md) | experimental | experimental | refused (RNL-SNOWFLAKE-CONFIG) | refused (RNL-SNOWFLAKE-CONFIG) |
| [`redshift`](destinations/redshift.md) | experimental | experimental | refused (RNL-REDSHIFT-CONFIG) | refused (RNL-REDSHIFT-CONFIG) |
| [`sheets`](destinations/sheets.md) | experimental | experimental | refused (RNL-SHEETS-DESTINATION-INVALID) | refused (RNL-SHEETS-DESTINATION-INVALID) |
| [`pubsub`](destinations/pubsub.md) | experimental | refused (RNL-PUBSUB-DESTINATION-INVALID) | refused (RNL-PUBSUB-DESTINATION-INVALID) | refused (RNL-PUBSUB-DESTINATION-INVALID) |
| [`kafka`](destinations/kafka.md) | experimental | refused (RNL-KAFKA-DESTINATION-INVALID) | refused (RNL-KAFKA-DESTINATION-INVALID) | refused (RNL-KAFKA-DESTINATION-INVALID) |
| [`devnull`](destinations/devnull.md) | supported | supported | refused (RNL-SYNC-DESTINATION-INCOMPATIBLE) | supported |
<!-- write-modes:end -->

Reading the cells:

- `iceberg` is an option of `gcs`, `s3` and `azure_blob` (`table: iceberg`), has no manifest of its own and is
  experimental: it takes the four modes of its host, `append_deduped` only with `compact_every_runs` 1
  (`RNL-DESTINATION-ICEBERG-COMPACTION-INVALID`), and it needs `write_mode` named
  (`RNL-DESTINATION-ICEBERG-WRITE-MODE-INVALID`).
- `devnull` stores nothing: `supported` there means it accepts the mode and discards the rows. It takes full refresh
  only.
- `sheets`, `pubsub` and `kafka` run incremental streams only with a `control` location; without one they run full
  refresh only (`RNL-SYNC-DESTINATION-INCOMPATIBLE` at `/control`). ClickHouse takes an incremental stream with
  `append` only.
- A refused cell is refused by the type's own check of the document, with the type's own code, at `/write_mode`. Six of
  the seven types with a refused cell answer with the code of their own configuration error
  ([W1](#divergences-from-the-single-contract)); `devnull` answers with the pair code, once for each selected stream.
  A test pins today's code of each cell, so a change is visible.
- The matrix does not depend on the output format. An object destination (`local`, `gcs`, `s3`, `azure_blob`) takes the
  same four modes, the same pairs of sync mode and write mode and the same refusals for `avro`, `parquet`, `csv`, `orc`
  and `jsonl` (JSON Lines), and an absent or unknown mode is refused alike. A test checks every format of `gcs` against
  the same eight pairs (`every_output_format_of_an_object_destination_has_the_same_write_mode_contract`).

### Commit class and defaults

<!-- write-mode-classes:begin -->
| Destination | Commit boundary | When `write_mode` is omitted | Divergences |
|---|---|---|---|
| `local` | pointer | refused (RNL-DESTINATION-WRITE-MODE-INVALID) | W2, W3, W4, W6 |
| `gcs` | pointer | refused (RNL-DESTINATION-WRITE-MODE-INVALID) | W2, W3, W4, W6 |
| `s3` | pointer | refused (RNL-DESTINATION-WRITE-MODE-INVALID) | W2, W3, W4, W6 |
| `azure_blob` | pointer | refused (RNL-DESTINATION-WRITE-MODE-INVALID) | W2, W3, W4, W6 |
| `iceberg` | pointer, then snapshot | as the destination | W2, W6 |
| `duckdb` | transaction, then pointer | overwrite | W3, W4, W7 |
| `postgres` | transaction | overwrite | W3, W4 |
| `mysql` | transaction | overwrite | W3, W4, W7 |
| `mssql` | transaction | overwrite | W3, W4, W10 |
| `bigquery` | job, then control state | refused (RNL-BIGQUERY-DESTINATION-INVALID) | W2, W3, W4, W6, W7, W10 |
| `databricks` | statement or steps | refused (RNL-DESTINATION-WRITE-MODE-INVALID) | W2, W3, W4, W7, W10 |
| `clickhouse` | table swap, then markers | overwrite | W1, W3, W4, W5, W6, W7, W9, W10, W11 |
| `snowflake` | transaction | overwrite | W1, W3, W10 |
| `redshift` | transaction | overwrite | W1, W3, W10 |
| `sheets` | request | append | W1, W3, W7, W8, W9, W10, W11 |
| `pubsub` | request | append | W1, W7, W8, W9, W10, W11 |
| `kafka` | request | append | W1, W7, W8, W9, W10, W11 |
| `devnull` | none | append | W1, W7, W9, W10, W11 |
<!-- write-mode-classes:end -->

The commit boundary is the class of [What a commit makes visible](#what-a-commit-makes-visible): `pointer` is a
compare-and-set of the commit pointer over verified objects, `transaction` is one database transaction that
includes the pointer and the run record. A type that has a `repair` block in its manifest names the same word there
(`repair.commit`), and a test compares the two.

### Divergences from the single contract

Each row is a cell of the matrix that does not meet the promise above in full, stated as the code and the destination
pages have it today. None of them is hidden by the matrix: `supported` and `experimental` mean the mode is accepted,
not that every promise holds the same way.

<!-- write-mode-divergences:begin -->
| Label | What differs | Where |
|---|---|---|
| W1 | An absent mode is refused with the code of the type's own configuration error, at `/write_mode`: a different code on each of six types, and the pair code on `devnull`. `runnel pipeline create` refuses it with one code for every type (`RNL-VALUE-INVALID`), from the manifest. The core has a code for the case (`RNL-DESTINATION-WRITE-MODE-UNSUPPORTED`), which `runnel validate` does not reach for a Pipeline that selects a stream, because the type's own check refuses first. | `clickhouse`, `snowflake`, `redshift`, `sheets`, `pubsub`, `kafka`, `devnull` |
| W2 | `write_mode` has no default: a document that omits it is refused (the column above gives the code). On the other types an omitted mode is the one the column names. The Databricks page describes a default by sync mode that `runnel validate` does not reach, because the type declares no default. | `local`, `gcs`, `s3`, `azure_blob`, `iceberg`, `bigquery`, `databricks` |
| W3 | `reject_empty_overwrite` is a setting (default `true`) on `local`, `gcs`, `s3`, `azure_blob`, `duckdb`, `postgres`, `mysql`, `mssql`, `bigquery` and `databricks`. On ClickHouse it is accepted only as `true`, and on Snowflake, Redshift and Sheets the refusal is always on and no setting exists. | `local`, `gcs`, `s3`, `azure_blob`, `duckdb`, `postgres`, `mysql`, `mssql`, `bigquery`, `databricks`, `clickhouse`, `snowflake`, `redshift`, `sheets` |
| W4 | The shape of the primary key differs. Object stores take an ordered key of several paths. PostgreSQL takes one top-level column that is not `jsonb`. MySQL serialises the key into at most 2,048 bytes; a composite key is accepted by the code and no test covers it. SQL Server takes paths that are declared top-level scalar fields. BigQuery takes at most three keys. Databricks takes exactly one path of a type that compares exactly. ClickHouse orders the table by the key. The DuckDB page states no shape. | `local`, `gcs`, `s3`, `azure_blob`, `duckdb`, `postgres`, `mysql`, `mssql`, `bigquery`, `databricks`, `clickhouse` |
| W5 | The winner rule is owned by `runnel_core::dedup`, and object stores and BigQuery apply it from the shared code over the shared fixture `runnel/core/tests/fixtures/dedup/winner-parity.json`. DuckDB, PostgreSQL, MySQL, SQL Server and Databricks restate the rule in their own SQL (`cursor DESC`, then the later position, nulls last) and each has a test over the same fixture: DuckDB in the hosted gate, PostgreSQL, MySQL and SQL Server against a disposable server in their `test-*-local.sh` scripts, Databricks over the SQL its planner emits. ClickHouse gives every row of a run the same run version and lets `ReplacingMergeTree` pick one row per key, so the cursor does not take part in its ranking; the ignored test `open_a_clickhouse_overwrite_deduped_run_keeps_the_row_with_the_highest_cursor` states the rule and fails until that changes. ClickHouse also does not refuse a null or missing key (`RNL-DEDUP-PRIMARY-KEY-MISSING`) and does not apply the `RNL-DEDUP-CURSOR-*` checks of the shared code. | `clickhouse` |
| W6 | One row per key in the view a reader sees is not uniform. `compact_every_runs` above 1 on an object store leaves a key once per run until the next merge (Iceberg forces 1). BigQuery in an incremental run replaces only the keys it read, so a table has one row per key only if it had before. ClickHouse `overwrite_deduped` can show two rows of a key until background merges finish. | `local`, `gcs`, `s3`, `azure_blob`, `iceberg`, `bigquery`, `clickhouse` |
| W7 | The commit is not one atomic unit. DuckDB writes the rows, the state and the run record in one transaction and moves the pointer to it in a separate step. BigQuery publishes its control state after the job succeeded and can recover the job by its identifier. Databricks in `separate` mode runs one journaled statement per stream and a reader can see a partial publication. MySQL commits table creation and added columns before the row transaction. ClickHouse swaps each table on its own and keeps no transaction across streams, and an `append` whose insert spans more than one block is not atomic. Sheets appends one request per tab, and Pub/Sub and Kafka send their batches as separate requests, so a run is not one unit there. `devnull` stores nothing, so it has no commit and no view. | `duckdb`, `mysql`, `bigquery`, `databricks`, `clickhouse`, `sheets`, `pubsub`, `kafka`, `devnull` |
| W8 | A retried run delivers its rows again: Sheets append, Pub/Sub and Kafka are at-least-once, also with a `control` location, and ask the reader to drop repeats by `_runnel_raw_id`. | `sheets`, `pubsub`, `kafka` |
| W9 | The control columns `_runnel_generation_id` and `_runnel_loaded_at` come from the run clock (ClickHouse from its control table), so a retry gets another value, and the output contract version is recorded only where a control store exists. `devnull` writes no rows, so no column. See [Destinations without a commit pointer](output-contract.md#destinations-without-a-commit-pointer). | `clickhouse`, `sheets`, `pubsub`, `kafka`, `devnull` |
| W10 | The schema drift policy or its proof is weaker than on the other types. SQL Server is labelled stable and has no hosted job that runs its run-level suite or a drift scenario. BigQuery, Snowflake, Redshift and ClickHouse are proven against statement-recording fakes, Databricks against its planner only. ClickHouse, Sheets, Pub/Sub, Kafka and `devnull` honour no policy value, and Redshift refuses every change. Snowflake creates its transient staging table before the drift check, so a refused run can leave a `runnel_stage_*` table behind. See [Schema drift](schema-drift.md#proof-and-what-is-not-proven). | `mssql`, `bigquery`, `databricks`, `clickhouse`, `snowflake`, `redshift`, `sheets`, `pubsub`, `kafka`, `devnull` |
| W11 | The type accepts fewer pairs than the standard five. `devnull` takes full refresh only; ClickHouse takes incremental with `append` only; Sheets, Pub/Sub and Kafka take incremental only with a `control` location. | `clickhouse`, `sheets`, `pubsub`, `kafka`, `devnull` |
<!-- write-mode-divergences:end -->

### Refusal before any write

Every refusal in the matrix happens while the document is validated, offline: no source is read, no credential is
resolved and no destination is contacted. The codes of a mode a type does not accept today:

<!-- write-mode-refusals:begin -->
| Destination | Modes not accepted | Code | Where |
|---|---|---|---|
| `clickhouse` | `append_deduped` | `RNL-CLICKHOUSE-DESTINATION-INVALID` | `/write_mode` |
| `snowflake` | `append_deduped`, `overwrite_deduped` | `RNL-SNOWFLAKE-CONFIG` | `/write_mode` |
| `redshift` | `append_deduped`, `overwrite_deduped` | `RNL-REDSHIFT-CONFIG` | `/write_mode` |
| `sheets` | `append_deduped`, `overwrite_deduped` | `RNL-SHEETS-DESTINATION-INVALID` | `/write_mode` |
| `pubsub` | `overwrite`, `append_deduped`, `overwrite_deduped` | `RNL-PUBSUB-DESTINATION-INVALID` | `/write_mode` |
| `kafka` | `overwrite`, `append_deduped`, `overwrite_deduped` | `RNL-KAFKA-DESTINATION-INVALID` | `/write_mode` |
| `devnull` | `append_deduped` | `RNL-SYNC-DESTINATION-INCOMPATIBLE` | `/write_mode`, once per selected stream |
<!-- write-mode-refusals:end -->

Two checks read the write modes. `runnel pipeline create --write-mode` reads the `write_modes` list of the manifest of the
destination type and refuses a mode outside it with `RNL-VALUE-INVALID` at `/output/write_mode`, before it writes a file;
the same code for every type. `runnel validate` and `runnel run` do not read that list: they use the type's own check, which
gives the code in the table above. A pair outside the standard five, or outside the pairs of a type, is refused with
`RNL-SYNC-DESTINATION-INCOMPATIBLE` on every type. Seven codes for one situation in `runnel validate` is a known gap; they
are existing codes and stay as they are until the owner decides on one.

## Cross-destination conformance suite

The one contract above is also a test: `runnel/cli/tests/write_modes/` runs the same scenarios through the `runnel`
binary against each destination and compares what a reader sees with one model of the contract
(`dev/test-fixtures/src/write_modes.rs`, where the model `expected_view` is the only place the rule is written as code).
A destination takes part by implementing the `Harness` trait there: the lines of its destination document, how it reads
its committed view and its committed cursors, and how a run stops before its commit. The five standard pairs run for
every scenario that applies to them; the other pairs are refused offline and are covered over every type by
`runnel/cli/tests/destination_contracts.rs`.

| Scenario | Modes | What it states |
|---|---|---|
| `first_run` | all | The view holds the rows of the first run, one row per key for a deduplicating mode; an incremental stream commits a cursor. |
| `rerun_with_the_same_run_key` | all | A run with the run key of a committed run adds no row and moves nothing. |
| `rerun_with_the_same_data` | all | `append` on full refresh repeats the rows; every other pair leaves the view as it was. |
| `rerun_with_changed_data` | all | A changed row and a new row: each mode leaves what its promise says. |
| `crash_before_commit` | all | A run that stops before its commit leaves the previous view and cursor; its run key then completes it once. |
| `dedup_key_and_winner` | `append_deduped`, `overwrite_deduped` | One row per key; the highest cursor wins over a later position; a newer cursor replaces the committed row. |
| `schema_drift_addition` | all | A new nullable column is applied by default and the old rows read back with no value for it. |
| `empty_run` | all | An empty answer is refused by `overwrite` and `overwrite_deduped` with the previous data kept, and adds no row to the others. Two differences between destinations are recorded in the suite and not hidden: `duckdb` refuses the empty overwrite under the generic code `execution_failed` where an object destination reports `RNL-EXECUTION-EMPTY-OVERWRITE-REJECTED`; and for a deduplicating mode the records a run reports are the rows of the merged view, so a run that read nothing reports the rows already there (an object destination that merges its whole view on every run, `append_deduped` without `incremental_merge`, and DuckDB, which reports the row count of the table after the merge), with the view unchanged. |

Each destination declares one guarantee class, and the runner skips the scenarios the class does not state, so a
destination that does less than the contract runs a declared, weaker set and is never left out by omission:

| Class | Meaning | Scenarios it skips |
|---|---|---|
| `Atomic` | The rows and the state of a run become visible together, and a run that stops before its commit leaves nothing. | none |
| `Stepped` | A run is a series of repeatable steps, and a reader can see a middle state. | `crash_before_commit` |
| `AtLeastOnce` | A repeated run can deliver a row again. | `rerun_with_the_same_run_key`, `crash_before_commit` |
| `Discarding` | The destination stores nothing, so there is no view to read. | all |

`local` (once for each format its manifest lists, so a new format appears in the suite when the manifest names it) and
`duckdb` are ported and run in the hosted gate with no service. The crash of `local` is a process killed after its first
staged upload (`RUNNEL_TEST_ABORT_AT=after_upload`); the run that died holds the lease for about 90 seconds, so the
resume half is the ignored test `full_local_resumes_after_a_crash`, which the full sweep runs. `duckdb` has no point
between staging and commit in the binary, so its crash is a run that fails at its source: that proves a failed run
commits nothing and a new run completes it (the failed run's own key returns its recorded failure), and is weaker than a
killed process. The adapter test
`a_failed_checkpoint_transaction_leaves_no_rows_and_no_cursor` is the proof for the open transaction.

`gcs` is ported too, once for each format its manifest lists, over a real Cloud Storage client and the floci-gcp emulator
(`runnel/cli/tests/write_modes/gcs.rs`). Its tests are ignored without the emulator and run in the `gcs-emulator` job of the
Gate and in `dev/scripts/test-gcs-emulator.sh`. The crash is the same killed process as for `local`, and its resume half is
the ignored test `full_gcs_resumes_after_a_crash`, which waits once for the lease of the killed runs and runs in the same
job. The emulator is a third-party server, so the run shows the contract over the store's protocol and nothing about Google's service.

The other types are not ported yet. The pattern, for each of them:

1. Write `runnel/cli/tests/write_modes/<destination>.rs`: a struct that implements `Harness`, with the `type:` lines of a
   valid destination document, a `view` that reads the committed rows back as `Seen`, `committed_cursors` (the
   `cursor_states` of the commit pointer, which the table destinations keep in `runnel_control_objects`) and
   `stop_before_commit`.
2. Declare the class the type really gives. Object stores (`gcs`, `s3`, `azure_blob`) are `Atomic` and stop with the same
   failpoint as `local`. `postgres`, `mysql`, `mssql`, `snowflake` and `redshift` are `Atomic` with a stop that fails the
   run at its source, or a connection killed before the commit where the adapter tests already have one. `bigquery` and
   `databricks` publish in steps (`Stepped`). `clickhouse` swaps each table on its own (`Stepped`). `sheets`, `pubsub`
   and `kafka` are `AtLeastOnce` ([W8](#divergences-from-the-single-contract)). `devnull` is `Discarding`.
3. List the scenario names with `scenario_tests!`; a guard test fails when a module leaves one out.
4. For a server-backed type, ignore each test with the reason its neighbours give, read the server address from the
   environment variables of its destination tests, and add the test names to its script under `dev/scripts/`; the
   counts that `dev/tools/runnel-ci/tests/script_safety.rs` pins move with them.

A scenario that fails on a type is a break of the contract on that type: a contained one is fixed, and the rest is
recorded as a divergence above and as an ignored test named `open_<what must hold>`, as for ClickHouse and its winner.

## Where the commit control records live

The active lease is part of the commit pointer. The pointer, run records and
pointer history use the same store for a Pipeline.

| Destination | Store for the pointer, lease and run history |
| --- | --- |
| Local directory | The object store rooted at the Pipeline’s destination path. |
| DuckDB | `main.runnel_control_objects` in the Pipeline’s database file. |
| GCS | `[<prefix>/]_runnel/control/` in the Pipeline’s destination bucket. |
| S3 | `[<prefix>/]_runnel/control/` in the Pipeline’s destination bucket. |
| Azure Blob Storage | `[<prefix>/]_runnel/control/` in the Pipeline’s destination container. |
| BigQuery | `_runnel/control/` in the Cloud Storage bucket named by `RUNNEL_CONTROL_BUCKET`. |
| Databricks | `_runnel/control/` in the Cloud Storage bucket named by `RUNNEL_CONTROL_BUCKET`. |
| PostgreSQL | `runnel_control_objects` in the configured target schema. |
| MySQL | `runnel_control_objects` in the configured target database. |
| SQL Server | `runnel_control_objects` in the configured target schema. |
| Snowflake | `runnel_control_objects` in the configured target schema. |
| ClickHouse | No commit pointer. Publication markers are rows of `<table_prefix>_control`, and the lease log is `<table_prefix>_lease_log`, both in the target database. |
| Redshift | `_runnel_control_objects` in the target schema. |
| Google Sheets, Pub/Sub, Kafka | The `control` location in `destination.config`, when it declares one: the pointer, lease and cursor in `[<prefix>/]_runnel/control/` of an object store or a directory of another destination type (`gcs`, `s3`, `azure_blob` or `local`), and the receipts of the attempts under `sheets-commits/`, `pubsub-commits/` or `kafka-commits/` of that store. Without it, none: a full refresh keeps no pointer, lease or committed cursor. |
| devnull | None. It keeps no commit pointer, lease or committed cursor. |

## Control tables of the SQL destinations

The SQL destinations that hold their commit state in the database use one scheme: a table named
`runnel_control_objects` in the schema (or database) of the stream tables, holding the commit pointer,
the lease, the intents and the run records as objects, keyed by path, each with a generation that
only grows. PostgreSQL, MySQL, SQL Server, DuckDB and Snowflake follow it, and the database's own
transaction writes it together with the rows. Three differences remain:

- **SQL Server** keys the table by the SHA-256 of the path (`binary(32)`), not by the path, because an
  index key is limited to 900 bytes. It adds `runnel_table_owners`, the record of which pipeline
  and stream created each table, and also keeps that fact as an extended property of the table.
- **Databricks** keeps one control row per pipeline in `_runnel_control_<32 hex digits>`, because a
  Delta table has no index and no row lock to build the objects table on. The pointer, the intents and
  the run records live in a Cloud Storage control bucket.
- **Redshift** names its table `_runnel_control_objects` and stores `bytes` as base64 text. It enforces no primary key, so a path that appears twice is read as a damaged store and refuses the run.

ClickHouse keeps no objects table. It keeps its publication markers in `<table_prefix>_control` and a
best-effort lease log in `<table_prefix>_lease_log`, both in the target database.

## What a failed, cancelled or over-budget run leaves behind

- A run that fails or is cancelled before it commits leaves the previous
  committed view and state in place. Checkpoints that an earlier window of the
  same run committed stay committed. Tests
  `cancellation_after_prepare_leaves_the_prepared_record_unreferenced` and
  `a_source_failure_after_checkpoints_keeps_them_and_a_new_key_completes`.
- BigQuery, PostgreSQL, MySQL, SQL Server, Snowflake and Redshift do not commit a
  window on their own. With `commit_granularity: window` they commit the state of
  all windows the run read with the run, so a failed run keeps none of its
  windows, and the next run reads them again. A backfill of more windows than
  `limits.partitions` holds is read over chained runs (`windows_remaining`), and
  the windows of the runs that finished stay committed.
- Staged objects of an uncommitted run can remain in storage. They are not part
  of the committed view.
- A `full_refresh` stream with `write_mode: overwrite` that runs out of its
  request, page or record limit (`limits.max_requests`, `limits.max_pages`,
  `limits.max_records`) ends as failed with exit code 3, and the previous view stays
  intact. The test checks all three limits against the local destination and an
in-process fake of GCS.
  Test `data_integrity_overwrite_limits_leave_the_previous_view_intact`.

## Exit codes and `windows_remaining`

These exit codes apply to a run that started. A run that succeeds exits with
code 0, a run that fails exits with code 3, and a cancelled run exits with
code 4. A run that Runnel refuses before it starts, for example because of an
invalid document, exits with code 2. Invalid command-line syntax exits with
code 64.

Exit code 0 with `windows_remaining: true` means that the run committed
progress and that more windows remain to read. It does not mean that the
pipeline has caught up. Run the pipeline again to continue. Test
`hitting_a_run_limit_keeps_only_complete_parent_windows`.

A run also ends this way at its soft stop. `limits.soft_stop` is the share of the run's deadline
(`limits.deadline_seconds`) after which a stream that reads datetime request windows opens no new
one: 0.8 unless the Pipeline sets another value from 0.1 to 1, and 1 turns it off. The run keeps the
windows it read in full and ends the stream at the end of the last of them, so the cursor it commits
never passes a window it did not read. The window being read is never cut short, and a stream reads at
least one window, so a run that stops always moves its cursor forward and the next run does not repeat
it. It applies to every destination, whether the windows are committed one by one (a stream with
`commit_granularity: window`) or with the run. In the second case a run that reached its deadline in
the middle of a backfill used to fail and commit nothing, and the next run started from the same
cursor with the same budget; now it commits the windows it read. A child stream of an incremental
parent also soft stops: between two parent windows, and between two partitions of the window it is
reading, where it commits the partitions it read in full and the next run reads only the rest of the
window (see [partial parent windows](../operations/observability.md#partial-parent-windows)). Other
streams without datetime windows (full refresh, partitions of a list, sync tokens) are not affected
and still fail at the deadline. `runnel run --max-runs`
chains the runs. Event `runnel_run_soft_stop`, counter `runnel.run.soft_stop`; see
[observability](../operations/observability.md#soft-stop). Tests
`a_run_at_its_soft_stop_ends_the_stream_after_the_last_window_it_read_in_full` and
`a_soft_stop_commits_the_partitions_read_and_the_next_run_reads_only_the_rest`.

## A commit whose outcome is unknown

The pointer write can be applied while its response is lost, and the read that
should confirm it can fail as well. Runnel then cannot tell whether the commit
happened. This applies to the final commit of a run and to the commit of a
checkpoint. The command reports error code `commit_outcome_unknown` instead of
a failure, with the hint "Verify the run with `runnel status` before
retrying." The run log events report the run state `unknown`. The process exits
with code 3. Runnel writes no terminal record for the run, so the run stays
active until its lease expires. Check the run with `runnel status` before you
run it again. Test
`data_integrity_applied_cas_with_failed_readback_has_unknown_outcome`.

## Delivery is at-least-once

Runnel can deliver a record more than once. Repeats come from:

- a `lookback_window`, which reads records behind the saved cursor again. Test
  `client_lookback_recovers_late_records_without_lowering_the_cursor`;
- a partition whose saved cursor was evicted from bounded partition state. The
  run reports the count in `partition_states_evicted`. When a later run reads
  that partition again, it starts at the partition's start date. Test
  `data_integrity_append_reports_evictions_and_replays_an_evicted_partition`.

`write_mode: append` keeps the repeats, with one exception. An incremental
stream with one datetime cursor and no per-partition state asks the source again
for the records at the saved cursor value. Runnel skips the records at that
value that it already published, matched by content, and keeps every other
record.

`write_mode: append_deduped` with a primary key keeps one record per key in the
committed view. Every record must have a non-null value for each primary key
path. A record without one fails the run with `RNL-DEDUP-PRIMARY-KEY-MISSING`.
On BigQuery, an incremental run replaces only the rows of the keys that it
read. Rows of
other keys stay as they are, so the table holds one row per key only if it
already did before the run. Tests
`incremental_append_deduped_replaces_view_and_advances_cursor_atomically` and
`append_then_global_dedup_preserves_last_extraction_tie_across_reversed_dates`.

## Streaming sources (experimental)

A stream with a `streaming` block holds a connection open, or listens for requests, and commits what
it receives in micro-batches (see [Streaming HTTP sources](../streaming-sources.md)). **Every form is
experimental.** This section says what holds today and which test shows it. A statement with no test
named is read from the code.

**What holds for every form**

- **A micro-batch is one run.** It commits through the destination's commit protocol (the first table
  of this page), so the rows of the batch and the stream's position become visible together, or
  neither does. The position is stored as a `TokenCursor` in the same commit. A run that fails or is
  cancelled leaves the previous position, and the connection is dropped so that the next attempt
  reads again from it. Tests: `a_dropped_connection_resumes_from_the_committed_position_without_losing_the_tail`,
  `a_signal_ends_the_run_and_discards_the_open_batch` and, for a destination that refuses the commit,
  `event_stream_commits_to_gcs_and_destination_failure_does_not_advance_the_cursor`.
- **Delivery is at-least-once.** An event read after the last committed position
  is sent again after a drop, a crash or a restart, and a batch that a destination stored without
  confirming it arrives again. A stream with no `primary_key`, or one in `write_mode: append`, keeps
  the repeats. With a `primary_key` and `write_mode: append_deduped` a stream keeps one row for each
  key, also when the sender sends the same messages again. Tests:
  `an_event_stream_delivers_the_output_contract_and_a_replay_leaves_one_row_per_key` and
  `webhook_rows_carry_the_output_contract_and_a_repeated_message_leaves_one_row_per_key`.
- **The rows are the rows of a batch run.** The six `_runnel_*` columns of the
  [output contract](output-contract.md) are in each part, in the contract's names and types, each row
  holds a value in each of them, each part and the control store record the contract version, and
  `append_deduped` and `append` keep the same columns. One test of each form checks that, with the
  rule in `runnel/cli/tests/support/output_contract_check.rs`: the four pull forms in
  `runnel/cli/tests/streaming_source_run.rs` (`output_contract_conformance`), the webhook in
  `streaming_webhook_run.rs` and gRPC in `streaming_grpc_run.rs`.
- **The schema drift policy is the batch one.** A new field is applied and reported with
  `RNL-SCHEMA-DRIFT-ADDITIVE`, a type change that loses data is refused with
  `RNL-SCHEMA-DRIFT-BREAKING` before anything is committed and the position does not move, and the
  stream goes on once the schema is declared again. Proven for `event_stream`
  (`an_event_stream_follows_the_schema_drift_policy_of_a_batch_run`). The other forms share the code
  and have no drift test of their own. The additive change is in the text form of a run's result: the
  JSON result of a chain of several runs is the last run's, and does not list it.
- **A killed process.** Two tests kill `runnel run` between the staging of a batch and its commit,
  and check that nothing committed is missing after the restart, that only rows of the uncommitted
  batch may come twice, and that a deduplicating destination keeps one row for each key:
  `full_a_kill_between_staging_and_commit_leaves_no_committed_row_missing` and
  `full_a_kill_between_staging_and_commit_converges_under_deduplication`. Both are `#[ignore]`d
  because of the 90 second lease of the dead run, and **no workflow runs them**, so nothing keeps
  them passing.
- **What the source decides.** A record the source never sent, or no longer holds when Runnel
  reconnects (a position behind its retention), is not delivered, and Runnel cannot tell. Whether a
  reconnect replays the events sent while Runnel was away depends on the server.
- **No order is promised.** The tests compare rows as sets. No test asserts the order of rows in a
  part, across batches or after a reconnect.

**Form by form.** Every test below runs the `runnel` binary against a server or client the test file
starts, into a local directory unless it says otherwise. No form ran against a live service.

| Form | Position and resume | Tests through `runnel run` |
| --- | --- | --- |
| `event_stream` (server-sent events) | The event `id` goes back as `Last-Event-ID`, or a field of the event goes back in a header or a query parameter. `Retry-After` is honoured when the open is refused with `429` or `503`. | `an_event_stream_is_committed_in_batches_over_time`, `a_dropped_connection_resumes_from_the_committed_position_without_losing_the_tail`, `an_oversized_event_is_refused_without_advancing_the_cursor`, `maximum_duration_ends_the_run_with_a_clean_commit`, `a_signal_ends_the_run_and_discards_the_open_batch`, `full_refresh_selection_is_refused_for_a_streaming_stream`, `a_check_judges_each_micro_batch_and_a_failed_one_leaves_the_earlier_batches_committed`; on `gcs`, `s3` and `azure_blob` doubles: `event_stream_commits_to_gcs_and_destination_failure_does_not_advance_the_cursor`, `event_stream_commits_in_batches_to_s3_and_resumes`, `event_stream_commits_in_batches_to_azure_blob_and_resumes` |
| `ndjson` (one long response) | A field of the line goes back in a header or a query parameter. | `chunked_ndjson_commits_in_batches_resumes_by_query_parameter_and_handles_drops`, `an_ndjson_stream_delivers_the_output_contract` |
| Long polling (`ndjson` with `on_close: reconnect`) | Each completed response commits, and the next request carries the committed position. An empty answer is not a failure. | `long_polling_holds_open_until_events_arrive_commits_and_polls_again_with_cursor`, `a_long_polling_endpoint_that_answers_empty_again_and_again_does_not_exhaust_the_attempts`, `a_long_polling_stream_delivers_the_output_contract` |
| `websocket` | A field of the message goes back in the handshake request. | `websocket_commits_in_batches_answers_pings_and_resumes_after_drop`, `websocket_refuses_oversized_message_without_advancing_cursor`, `a_websocket_401_with_no_credential_to_refresh_fails_the_run_after_one_handshake`, `a_websocket_stream_delivers_the_output_contract`. No test refreshes a token at the handshake and succeeds. |
| `webhook` (Runnel listens) | The sender's number in `position_field`. The answer `200` comes only after the batch that holds the request is committed; a full queue or a failed commit gets the retry status, and the sender sends it again. Runnel does not remove a repeated request by itself. | `local_webhook_requests_are_acknowledged_after_each_batch_commits` (and the `gcs`, `s3` and `azure_blob` variants), `a_full_queue_gets_the_retry_status_and_the_resend_loses_nothing`, `a_failed_commit_is_not_acknowledged_and_the_resend_commits_after_recovery`, `unsigned_stale_and_oversized_requests_are_refused_and_the_handshake_is_echoed`, `serve_hosts_the_listener_commits_before_answering_and_stops_on_sigterm`, `webhook_rows_carry_the_output_contract_and_a_repeated_message_leaves_one_row_per_key` |
| `grpc` (server streaming; the `grpc` Cargo feature, not in the release binary) | A field of the message goes back in the request message. `UNAVAILABLE` and `DEADLINE_EXCEEDED` reconnect from the committed position; `UNAUTHENTICATED` fails the run. | `a_dropped_connection_resumes_from_the_committed_position`, `a_call_ended_with_unavailable_is_resumed_from_the_committed_position`, `an_oversized_message_is_refused_without_advancing_the_position`, `a_grpc_stream_commits_to_gcs_and_resumes` (and `s3` and `azure_blob`), `grpc_rows_carry_the_output_contract` |

**Destinations.** A streaming stream needs `sync_mode: incremental`. `local` is exercised by every
test above; `gcs`, `s3` and `azure_blob` by the tests named for them, against in-process doubles. The
database and warehouse destinations take a micro-batch through the same incremental path and have no
streaming test of their own.

**Telemetry.** The span `runnel.streaming.batch` and the metrics `runnel.streaming.batches`,
`runnel.streaming.batch.records`, `runnel.streaming.batch.window.duration`,
`runnel.streaming.batch.commit.lag` and `runnel.streaming.reconnects` are exported from a run
(`the_batch_span_and_the_streaming_metrics_are_exported_through_a_run`). The webhook listener's
counters are log events only, and there is no metric of how far the stream is behind its source.

**Why they are experimental.** No form ran against a real service or a conformance server of its
protocol; reconnect and resume are proven against test servers written for them; the bounded queue
that holds a fast source back while a batch commits is not measured; a batch commits at its window
and its size caps and nothing else sets the checkpoint cadence; no test asserts order; and the
kill test above is run by no workflow.

## Incomplete pagination

An `IGNORE` rule in a manifest error handler can treat the first response of a
read as empty, for example a 404 for a resource that has no data. That read
succeeds with no records, and the run says so: the WARNING event
`runnel_response_ignored` and the counter `runnel.responses.ignored` count the
responses ignored by stream and status class, and `ignored_responses` in the run
report is their total (see [Ignored responses](../operations/observability.md#ignored-responses)).
One exception: with `commit_granularity: window`, a
child stream reads its incremental parent window by window, and an `IGNORE`
rule that matches even the first response of that parent read fails the read
with `RNL-EXECUTION-RESPONSE`.

If an `IGNORE` rule matches a later page, the pages after it were never read.
Runnel then fails the read with `RNL-EXECUTION-INCOMPLETE-PAGINATION`. The run
ends as failed and does not:

- advance a window or cursor past the unread pages;
- advance a parent stream's floor past an incomplete child read;
- replace a complete `overwrite` view with a truncated one.

Earlier checkpoints of the run stay committed. Tests
`data_integrity_ignored_later_page_fails_the_read`,
`data_integrity_ignored_later_page_keeps_the_complete_overwrite_view`,
`data_integrity_ignored_later_page_cannot_checkpoint_a_window` and
`data_integrity_ignored_child_page_cannot_advance_parent_floor`.

A `RESET_PAGINATION` action whose `paging_reset` uses `action: RESET`
fails the read with `RNL-EXECUTION-PAGINATION-RESET-NO-PROGRESS` when it fires
after the first page, after records of the window were written, or a second
time in the same window. Reading from the first page again would stage the
earlier pages twice. Test
`data_integrity_unsafe_reset_fails_instead_of_appending_a_page_twice`.

A page that Runnel streams can fail after some of its records were handed on,
and Runnel then sends the request again. If an `IGNORE`, `RESET_PAGINATION` or
`SPLIT_REQUEST_WINDOW` rule matches that repeated request, the read fails with
the rule's own code: `RNL-EXECUTION-RESPONSE-IGNORED`,
`RNL-EXECUTION-PAGINATION-RESET-REQUESTED` or
`RNL-EXECUTION-REQUEST-WINDOW-SPLIT-REQUESTED`. The run ends as failed in the
same way.

## What the source decides

Runnel cannot guarantee the following, because the source controls them:

- A record can arrive late, with a cursor value before the lower bound of the
  window. The lower bound is the saved cursor minus the `lookback_window`, or
  the start date when that is later. Runnel excludes such a record only when
  the source applies the window bounds that the request carries, or when the
  stream filters records itself (`is_client_side_incremental` or
  `is_data_feed`). A `lookback_window` that covers the delay reads the record.
  Tests `client_lookback_recovers_late_records_without_lowering_the_cursor` and
  `client_lookback_respects_start_end_missing_state_and_zero_duration`.
- A record can carry a cursor value in the future (a mistyped date, a sentinel such as
  `9999-12-31`). The cursor does not follow it: it stops at the earlier of the window end and the
  run's clock (`incremental.beyond`, default `clamp`). The record is delivered, and with
  `write_mode: append` a run delivers it again until the ceiling reaches its date; `drop` discards it
  and `fail` stops the run. See [Cursor ceiling](../operations/observability.md#cursor-ceiling).
  Test `a_record_dated_after_the_run_clock_does_not_move_the_cursor_past_it`.
- A data feed (`is_data_feed`) stops after the first page whose last record has
  a cursor value before the lower bound of the window. A record that the source
  places on a later page out of order is not read. Test
  `data_integrity_unordered_data_feed_can_place_a_row_after_the_stop_boundary`.
- An `IGNORE` rule decides which first response counts as empty. The manifest
  author writes it, and Runnel trusts it.
- A `full_refresh` read that continues across attempts combines pages read at
  different times. Whether they form one consistent snapshot depends on the
  source. Test
  `a_continuing_attempt_publishes_every_confirmed_page_and_its_own_in_one_commit`.

## Garbage collection and continued attempts

Garbage collection keeps the pages that a continuation carries for as long as
the commit pointer lists that continuation, also after the retention period has
passed. After the run ends, the pages that its commit published stay referenced
by the committed view and are not collected. The other carried pages become
collectable when a commit of the stream removes the continuation's entry from the
commit pointer, or when a fresh generation replaces it. Tests
`data_integrity_gc_keeps_carried_pages_when_retention_expires_during_resume` and
`maintenance_carried_objects_remain_live_after_age_expiry_while_the_entry_exists`.

`runnel-ops gc --delete` never selects a part of a listed chain, whatever the
retention period says. The collector reads the commit pointer when it starts and reads it again before it
deletes. If the pipeline published or resumed a run in between, the collector
deletes nothing, prints `the pipeline published or resumed a run while
collection read its commit pointer; nothing was deleted. Run the command again.`
and ends with `concurrent_modification`. Run it again. A chain that no run
resumes stays listed until a fresh attempt replaces its entry, so its pages stay
in storage until then. Tests
`collection_does_not_select_a_part_of_a_registered_chain_whatever_its_clock_says`,
`an_expired_chain_is_kept_until_a_fresh_generation_replaces_its_entry` and
`collection_gives_no_answer_when_carried_pages_were_published_while_it_read`.

## Several streams with window commits

`commit_granularity: window` requires exactly one selected incremental stream.
Runnel refuses a pipeline with several selected streams before it reads
anything. Test
`data_integrity_multi_stream_window_commit_is_refused_before_extraction`.

## Local directory durability

The local destination writes each object to a temporary file, renames it into
place and then syncs the directory. If the directory sync fails, Runnel retries
it once. If the retry also fails, the write fails. A later read of that object
through the same open store, in the same process, syncs the directory again
before it returns the object, so that store does not confirm a commit from a
rename that was never made durable. Test
`data_integrity_local_readback_requires_a_successful_directory_sync`.

A writer records the rename it is about to make in a marker file,
`.runnel-unsynced`. It syncs the marker and its directory entry before the
rename, and it removes the marker only after the directory sync of the rename
succeeded. If the marker cannot be created, synced or looked up, the write fails
before the rename with a diagnostic. If the process stops between the rename and
the removal of the marker, the next writer finds the marker and syncs the
directory before it writes. A power loss before the marker is durable leaves the
previous view, because the rename has not happened yet. Tests
`the_marker_is_there_while_the_rename_syncs_and_gone_after_it_succeeded`,
`a_marker_that_cannot_be_created_or_looked_up_fails_closed` and
`after_a_failed_sync_each_handle_recovers_or_refuses_without_returning_an_unsynced_object`.

A store that is opened separately after a failed sync finds the marker. A
writable run syncs the directory, clears the marker and then returns the object.
A read-only command that meets the marker tries the same sync. If the sync
succeeds, it returns the object and leaves the marker for a writer. If it cannot
sync, it returns no object and fails with `RNL-COMMIT-DURABILITY-UNCONFIRMED`.
Run a writable command on the local store, such as `runnel run`, so that a
writer clears the marker. Test
`an_independently_opened_reader_does_not_confirm_a_rename_no_sync_made_durable`.

## GCS raw files and events

With `layout: flat_parts`, Runnel copies the committed view to
`<prefix>/raw/<raw_path>/<raw_name>/` after the pointer commit. `raw_path` is a
field of the destination and defaults to the pipeline ID. `raw_name` is a
field of the pipeline's stream entry and defaults to the stream name. The
pointer stays the authority: the `raw/` prefix trails it.

- A reader that globs the `raw/` prefix during publication can see a partial
  copy.
- During an overwrite, Runnel copies the new parts before it removes the
  superseded ones. A glob can see both generations from the first new copy
  until the removal completes. If the copy or the removal stops, that state
  lasts until a later successful run of the pipeline publishes the view
  again. Tests
  `data_integrity_raw_globs_can_see_both_overwrites_before_retirement` and
  `only_committed_runs_reach_the_raw_prefix_and_a_missed_publication_is_finished_by_the_next_run`.

Runnel sends the domain events of a run, including `run.committed`, after the
raw copy that follows the run. If the raw copy is pending, the run still
succeeds, holds back its events, logs `runnel_flat_parts_publication_pending`
and adds an entry to `publication_warnings` in the run result. Test
`an_idle_run_caps_events_at_the_verified_snapshot_run_when_a_commit_interleaves`.
With `commit_granularity: window`, Runnel also copies after each checkpoint. A
copy that fails after a checkpoint logs `runnel_flat_parts_publication_pending`,
and the run result can lack a `publication_warnings` entry for it.

A domain event announces rows that a commit made visible. It does not reference
a raw snapshot, and it does not say which parts of `raw/` hold those rows.

- The `raw/` folder of an `overwrite` stream holds the latest completed view of
  the stream. It does not hold one folder per run.
- While a publication runs, `raw/` trails the commit pointer, and it can hold
  parts of two generations at once.
- A publication that catches up after a failed copy can release the events of
  earlier runs after `raw/` already holds a newer view. The rows that such an
  event announces can be replaced in `raw/` by then.

Treat an event as a signal to read `raw/` again in full. The view that you read
is the latest completed one, not the view of the run that sent the event.

## Raw file landing

A stream whose manifest names a `file_uploader` lands the file of each record before
the record reaches the destination. Every file object exists before its row is
committed, so the commit pointer never moves ahead of a file. Each download goes
through the same staging as every other file: the sink writes the object under its
key, and a failed file is a status in its row, never a failed run.

- A file's origin must be in the pipeline's `allowed_origins`, checked on every
  redirect hop, after the URL template is rendered.
- A credential, named by the file's `auth`, goes only to an allowed origin. It goes
  over plain `http` only to a loopback host. A redirect to another origin is followed
  without the credential. A redirect from `https` to `http` is refused. Redirects are
  bounded at three hops.
- A `401` answer ends the file as `auth_failed`. A file that inherits the stream's own
  OAuth token (`files.auth: inherit`) takes the token the requests use. On a `401` the
  run refreshes that token once for the page and retries the files that got the `401`
  once on the new token. A second `401` ends the file as `auth_failed`. A static
  credential is never refreshed. Tests
  `a_401_on_the_run_token_refreshes_once_and_the_file_lands_on_the_new_token`,
  `a_second_401_after_the_refresh_ends_the_file_as_auth_failed` and
  `the_token_is_in_no_row_whatever_pass_sent_it` check the rule.
- The credential and the download URL never reach a log line, a diagnostic, a run
  record or a `_runnel_file_*` column. The landed metadata does not record the URL,
  with or without its query string.
- A record's URL template can change the path and the query of its file, never the
  origin. Tests `a_templated_url_stays_at_the_allowed_origin_whatever_the_record_holds`,
  `a_static_credential_goes_only_to_the_allowed_origin_and_never_into_a_row`,
  `a_redirect_from_https_to_plain_http_is_refused_even_to_a_listed_host` and
  `a_credential_goes_over_plain_http_only_to_loopback` check these rules.

### Lists of files

A stream whose `file_uploader` has a `list_extractor` (`files.list_path`) lands each
element of the record's list as one file. The record keeps its row. The row carries
one nullable column, `_runnel_files`, a JSON array as text, with one element per file in
list order. Each element has the keys `status`, `reason`, `http_status`, `path`,
`generation`, `bytes`, `sha256` and `content_type`, the single-file columns without their
`_runnel_file_` prefix. A stream that lists its files has this column instead of the eight
single-file columns.

A reader parses the text and reads each element. `path` is set when `status` is `stored`
or `reused`, and null otherwise. A missing, empty or non-array list lands a null column.

- A file that does not land is a status in its own element. The record and its other
  files still land. Test
  `a_failed_file_is_a_status_in_its_own_element_and_the_record_and_its_other_files_land`
  checks this with the second of three files missing.
- A record whose list is longer than `max_files_per_run` stops the run with
  `RNL-FILES-LIST-LIMIT` before any file of that page is downloaded. The list is never
  shortened. Test `a_list_over_max_files_per_run_is_a_diagnostic_and_no_file_of_the_page_is_downloaded`
  checks this.
- The files collectors count the `path` of every element as referenced, so a listed
  file is kept while a committed row names it.

## Azure Blob Storage destination

The `azure_blob` destination maps the commit protocol onto the Blob service's conditional
writes. Nothing here was verified against Microsoft's service. The mapping was tested against the
floci-az emulator (version 0.18.0): the shared publication contract in two tests, and five of the six
conformance cases of the client; the sixth is the block upload below. The destination's own page is
[Azure Blob Storage destination](destinations/azure_blob.md).

- **Generation.** Azure Blob Storage has no generation number. An object's generation is its ETag:
  `"0x"` and the blob's last-modified time in 100-nanosecond ticks, in upper-case hexadecimal. Each
  write gives a new ETag. Two writes to one blob within the same tick share an ETag, and a
  condition cannot tell them apart. The service's tick resolution is the only guard.
- **Conditions.** Put Blob, Put Block List and Copy Blob take `If-None-Match: *` for a create-only
  write and `If-Match` with the expected ETag for a compare-and-set. Copy Blob also checks its
  source with `x-ms-source-if-match`. Delete Blob takes `If-Match`. A failed condition (`412`, or
  `409 BlobAlreadyExists`) is a condition outcome, not a store failure.
- **Retried pointer writes.** When a compare-and-set of the commit pointer gets `412` and the blob
  already holds the bytes the run wrote, Runnel treats the write as applied and reads the
  generation of the blob that holds them.
- **Versioning.** Version IDs are not used. With blob versioning on, a conditional delete removes
  the current version. The superseded content stays as a previous version, under the account's
  versioning and retention settings.
- **Block upload.** Above 64 MiB, an object goes up as 16 MiB blocks: Put Block for each, then Put
  Block List. Uncommitted blocks left by a failed upload expire on the service's schedule. The
  emulator ignores `If-None-Match` on Put Block List, so a block upload over an existing blob
  succeeds there. Whether the service refuses it is not verified.
- **Copy Blob.** A copy may stay pending. Runnel polls the copy's properties every 200 ms until the
  call's timeout. A copy still pending at the timeout is aborted, with up to 10 seconds for the
  abort, and the call fails as a store failure. The caller does not know the outcome, so the run
  reports it under the rules for an unknown outcome, in
  [A commit whose outcome is unknown](#a-commit-whose-outcome-is-unknown).
- **Throttling and server errors.** The client does not retry `503 ServerBusy` or other `5xx`
  answers. Each becomes a store failure, which the run reports as it reports any failed write.
- **Listing.** Listing follows the service's continuation markers, 5000 names per page.
- **Iceberg tables.** `table: iceberg` publishes a snapshot after the commit, as on Cloud Storage, through a
  `rest` catalog and the destination's own container (`abfss://CONTAINER@ACCOUNT.dfs.core.windows.net/...`
  locations; the metadata objects go through the destination's own Blob client). Delivery stays at-least-once.
  Experimental: no storage account has run it, and no emulator serves the `abfss://` endpoint.

## Amazon S3 destination

The `s3` destination maps the commit protocol onto S3 conditional writes. Nothing here was verified
against Amazon's service. The mapping was tested against the floci AWS emulator (version 2.6.0): the
shared publication contract in two tests, the conformance case of the client, and sixteen writers
racing for the pointer in each of fifty rounds, with one winner every time. Those tests found two
defects of the client, since fixed: it checked only the generation of an output, never its digest or
length, and it replaced an existing output instead of creating it once.

- **Generation.** S3 has no generation number. The generation is a SHA-256 hash, first eight bytes, of
  the object's ETag. It is resolved from the object as it is now, so no state is kept between calls
  and every process resolves the same generation. Version IDs are not used.
- **Conditions.** A create-only write is `PUT` with `If-None-Match: *`. A compare-and-set resolves the
  ETag the key holds now and sends it in `If-Match`; the service compares it atomically, and `412`
  is a conflict. A key that is missing, or holds another generation, is a conflict without a write.
  Copy takes `x-amz-copy-source-if-match` and `If-None-Match: *`. Delete takes `If-Match`.
- **Identical bytes.** Two writes of identical bytes to one key share an ETag and so a generation.
  The commit pointer's bytes carry a fencing epoch that only grows, so the pointer never repeats its
  bytes. Staged objects must have names unique to their attempt. Both are Runnel's rules, not S3's:
  if an object name is reused for identical bytes, a stale generation matches the newer object.
- **ETags.** A response with no ETag, a weak ETag, or a value that is not a token is a store failure.
  A generation is never guessed from a missing ETag. The client logs `runnel_store_etag_unreadable`
  at `ERROR` with the operation, the object key, and the reason (`missing`, `weak`, or `unknown
  form`); the run sees only the generic store failure, and the blob's contents are not implicated.
- **Errors.** `412` and `404 NoSuchKey` on a conditional request are conflicts. `409`
  (`ConditionalRequestConflict`, a write in flight), `404 NoSuchBucket`, throttling and `5xx` are
  store failures. A multipart completion that answers `200` with an error document is a failure.
- **Multipart.** An object above 8 MiB goes up as 8 MiB parts, then `CompleteMultipartUpload`. A
  part without an ETag aborts the upload.
- **Write check.** The check opens a multipart upload on a fixed key and aborts it. That needs write
  permission and creates no object. A listing would prove only read permission.
- **Credentials and egress.** Credentials come from the AWS chain: environment, shared configuration,
  web identity, instance metadata. Requests go only to the bucket's virtual host, or to the custom
  endpoint, under the pipeline's egress policy.
- **Iceberg tables.** `table: iceberg` publishes a snapshot after the commit, as on Cloud Storage,
  through a `rest` catalog and the destination's own bucket (`s3://` locations; a catalog may name an
  S3 location `s3a://`). Delivery stays at-least-once. Experimental, and never run against a catalog
  on S3.
- **Not offered.** Raw file landing, `layout`, `events` and collection. Each is an unknown field at
  validation, except collection, which `runnel-ops gc` refuses before any call.

## Capabilities by store

Cells read yes, no, or condition. A condition names what must hold.

| Capability | Google Cloud Storage | S3 | Azure Blob | Local directory |
|---|---|---|---|---|
| Staged commit | yes | yes | yes | yes |
| Pointer compare-and-set | yes | condition: `If-Match` on the ETag the key holds now; create-only `If-None-Match: *` | condition: `If-Match` on the ETag; create-only `If-None-Match: *` | condition: one machine, not a network mount |
| Lease | yes | condition: the lease lives in the pointer, so it holds where the pointer compare-and-set holds | condition: as for S3 | condition: as for the local compare-and-set |
| Collection (`runnel-ops gc`) | yes | no: refused before any call with `RNL-DESTINATION-OPERATION-UNSUPPORTED` | no: as for S3 | yes |
| Raw file landing (`raw_path`) | yes | no: unknown field at validation | no: unknown field at validation | yes |
| Layout options (`layout`, `empty_part`) | yes | no: unknown field at validation | no: unknown field at validation | no: unknown field at validation |
| Events (`events`) | yes | no: unknown field at validation | no: unknown field at validation | no: unknown field at validation |
| Iceberg (`table: iceberg`) | yes | condition: experimental, a `rest` catalog and Parquet; build with `iceberg-rest` | condition: experimental, as for S3, with an `abfss://` table location | no: `table` is refused at validation |
| `status` | yes (`--pipeline`) | yes (`--pipeline`) | yes (`--pipeline`) | yes (`--pipeline`) |
| `state` (reset) | yes (`--pipeline`) | yes (`--pipeline`) | yes (`--pipeline`) | yes (`--pipeline`) |
| `serve` | yes | yes (readiness checks only; maintenance passes are Cloud Storage only) | yes (as for S3) | yes (as for S3) |

`status`, `state reset`, `history` (`audit`, `index`) and `serve` open the commit
control store through the destination contract (`open_control`) for every registered destination
type (`local`, `duckdb`, `gcs`, `s3`, `azure_blob`, `bigquery`, `databricks`, `postgres`, `mysql`,
`mssql`, `snowflake` and `redshift`) in builds that compile that adapter. `bigquery` and `databricks` read their control
bucket from `RUNNEL_CONTROL_BUCKET`.
Every command that remains Cloud Storage- or local-only (`gc`, `repartition`, `flat-parts`,
`attachments`, `export`) reads the destination type first from its Pipeline document and refuses
unsupported types before building a client, with `RNL-DESTINATION-OPERATION-UNSUPPORTED` naming the
`destination_type`.

The `runnel-ops` binary defaults to `gcs` and `local` and provides opt-in Cargo features for
`duckdb`, `s3`, `azure`, `bigquery`, `databricks`, `postgres-destination`, `mysql` and `mssql`.
When a destination type is compiled out of the binary, loading the pipeline refuses it before any
call with the registry's not-compiled diagnostic (`RNL-TYPE-NOT-COMPILED`), naming the feature.

## Limits of this release

- **PostgreSQL capture does not delete on TRUNCATE.** A `TRUNCATE` of a captured table is emitted as a marker row (`_runnel_cdc_op` set to `t`). A destination in append mode appends the marker and deletes nothing, so the rows written before it stay in the committed view. Schema changes are not emitted.
- **PostgreSQL capture waits for open writers.** The first snapshot of a `replication_method: cdc` stream can wait up to 60 seconds for the transactions that were open when it began.
- **No live run of the new destinations.** None of ClickHouse, Snowflake, Redshift, Google Sheets, Pub/Sub or the Kafka-compatible destination has been run against the live service or a broker in this project's tests. The control locations of Google Sheets, Pub/Sub and Kafka, and the cursor markers of ClickHouse, are proven against stand-ins and a local directory only. Their behavior rests on the statements the tests assert and on the service documentation named on each destination's page.
- **Slow staged-part verification can fail a commit.** Before it publishes, a
  run reads back the parts it staged. The reads of one batch of parts share one
  time limit, and the limit is not renewed while they run. On Cloud Storage, a
  run that stages many parts while the storage answers slowly (several seconds
  for each read) can exceed that limit. The run then ends `failed` with
  `commit_failed` (exit code 3), and the commit diagnostic
  `RNL-COMMIT-STORE-FAILURE` appears with it. Nothing is published, the view
  and the cursor stay as they were, and the staged parts stay in storage. What
  to do: run the pipeline again once storage responds normally. If the failed
  run already has a terminal record, give the next run a new idempotency key.
  `runnel-ops gc --delete` removes the leftover parts once they are older than
  its `min_age_seconds`.
- **Interrupted attempts can leave staged parts.** A run that stops after it
  uploaded its parts and before the commit, for example a killed process, leaves
  those parts in storage, and the recovery run that finishes the work does not
  remove them. They are not referenced by any commit, so no reader sees them,
  but they take space until they are collected. For Cloud Storage, remove them
  with `runnel-ops gc --pipeline <file> --delete` (it removes parts older than
  `min_age_seconds`, see [automatic maintenance](../operations/automatic-maintenance.md)); a local directory has the
  same collector. S3 and Azure Blob Storage have none: the command is refused
  with `RNL-DESTINATION-OPERATION-UNSUPPORTED`, so there the operator deletes
  the unreferenced parts by hand. An age-based lifecycle rule on
  `_runnel/staging/` is not safe, because committed views reference those
  objects in place; see [S3](destinations/s3.md#leftover-staged-parts) and
  [Azure Blob](destinations/azure_blob.md#leftover-staged-parts).
- **Amazon S3 and S3-compatible stores.** The `s3` destination is built and tested against one emulator, but it is not verified against Amazon S3 or any other S3-compatible store in this release. See [Amazon S3 destination](#amazon-s3-destination).
- **BigQuery control state trails the tables.** When the BigQuery job succeeds,
  its table changes are visible before Runnel publishes its control state. A
  reader of the tables can see the new rows while the commit pointer does not
  show the run yet and `runnel status` shows it as `pending`. If the process stops between
  the two steps, the run stays active until its lease expires. The next run
  recovers the job by its ID and publishes the control state. Before you act on
  new rows, check that the run is terminal with `runnel status`.
- **DuckDB pointer trails the transaction.** If the process stops after the
  DuckDB transaction and before the pointer update, the tables hold the new rows
  while the pointer does not show the run yet. The next run of the pipeline
  reconciles the run record with the pointer. Run the pipeline again before
  you rely on `runnel status`.
- **An idle release can have an unknown outcome.** If the release write and
  its confirmation read both fail, the command reports
  `commit_outcome_unknown`. Run the pipeline again with the same idempotency
  key. If the lease is still active, retry after its deadline.
- **`runnel status` does not say which window landed.** After
  `commit_outcome_unknown` on a checkpoint, `runnel status` shows the state
  `pending` with `attempt_id` and `lease_deadline` until the lease expires. It
  does not say whether the last checkpoint landed. Run the pipeline again
  after `lease_deadline`; the next run starts from the state that the commit
  pointer holds.
- **`runnel status` reads every compiled destination through `--pipeline`.** `runnel status`,
  `runnel state reset`, `runnel serve`, and `runnel-ops history` open the
  destination's commit control store through the destination contract for every adapter compiled
  into the binary (`local`, `duckdb`, `gcs`, `s3`, `azure_blob`, `bigquery`, `databricks`,
  `postgres`, `mysql`, `mssql`, `snowflake`, and `redshift`).
- **An empty suffix answered with 404 fails.** A source with an ascending
  datetime cursor and a `paging_reset` with `action: SPLIT_USING_CURSOR`
  restarts its window at the last cursor value it read. If the source answers
  that request with an error that an `IGNORE` rule matches, such as a 404 for
  an empty range, the read fails with `RNL-EXECUTION-INCOMPLETE-PAGINATION`
  and nothing of that window is committed. A source that answers an empty range
  with 404 cannot use `SPLIT_USING_CURSOR` in this release.
- **A record-limited reset fails when the window goes on past the limit.** A
  `paging_reset` with `action: RESET` and `limits.number_of_records` fails the
  read with `RNL-EXECUTION-PAGINATION-RESET-NO-PROGRESS` when the window reaches that
  number of records and another page follows, because a plain reset would read the
  same records again. A window that reaches the number of records on its last page
  finishes normally. Set `number_of_records` above the number of records one window
  can hold. If the stream has a `step`, a smaller `step` also keeps each window below
  it.
- **A request-window split after a delivered page.** When a `SPLIT_REQUEST_WINDOW`
  rule matches a page after the first page of a window, the halves of the window
  would read the delivered page again. The run fails before it reads the halves
  and ends with `RNL-EXECUTION-REQUEST-WINDOW-SPLIT-AFTER-DELIVERY`. This holds
  for every write mode, including `append_deduped` and `overwrite_deduped`, and
  for `runnel read`. A deduplicating mode reduces by the primary key of the
  destination. The request interval does not decide that key, so the repeat is
  not known to be absorbed. A window that the source splits before it delivers a
  page is split and read as usual. To fix the failure, narrow the request window
  in the manifest with `incremental.step`, or in the pipeline with its start
  and end. The diagnostic names these settings. A retry fails the same way until
  the window is narrower.
  - The checkpoints that earlier windows of the run committed stay committed.
    The refused window publishes none.
  - Staged objects and landed files of the failed attempt belong to no commit.
    On a GCS or local destination, `runnel-ops gc` removes the staged objects. The
    landed-files collector removes landed files that no committed row names once
    they are seven days old.
  - A retry with the idempotency key of the failed run returns the stored
    failure and prints that a new key is needed.

  Tests
  `a_run_level_window_split_after_a_delivered_page_is_refused_for_every_write_mode`,
  `a_window_split_after_a_delivered_page_is_refused_in_a_read_for_every_write_mode`,
  `a_refused_split_leaves_the_checkpoints_of_the_windows_read_before_it`,
  `a_split_after_a_delivered_page_is_refused_by_a_real_deduplicating_sink_and_publishes_nothing`
  and `a_reused_failed_key_says_that_a_retry_with_it_does_not_run_again`.
- **Raw readers driven by events.** See [GCS raw files and events](#gcs-raw-files-and-events)
  for what an event announces and what `raw/` holds when the event arrives.
- **Databricks has not run against a workspace.** Its statements and the
  recovery rules are written and type-checked, but no test has run them on a
  warehouse. In `separate` mode, readers can see a partial publication until the
  control row commits. An append whose outcome is unknown leaves its run active
  and is not submitted again without a check. See
  [the Databricks destination](destinations/databricks.md).

### Publication of a derived output

Each output of a Runnel Transform or Runnel Enrich pipeline publishes after its own run, while the
pipeline that holds the outputs still holds its lease and nothing renews that lease
during the publication. The tests listed below verify the following for the flat parts of
an output, its events, the calls its Iceberg snapshot makes to a REST catalog and to the
BigLake retry catalog (the BigLake test opens an injected catalog, not Google credentials),
the control store writes of a commit and the renewal of the lease: the publication ends a
third of the lease's time to live before the lease lapses, and each call is given no more
time than that. A publication that has not finished is pending, like one that failed on
storage: the output stays committed, the run succeeds, the `publication_warnings` of the
run result and the log name each pending output and its reason, and the next run of the
pipeline finishes the publication, also for an output that publishes flat parts only.
An output that reaches its publication with no time left makes no call to storage and is
pending. A run that loses its lease to another holder keeps its exit code and its
diagnostic. No test drives a Runnel Enrich pipeline through this path end to end, and nothing
here was run against Google Cloud Storage, a real catalog or Pub/Sub, except the
emulator test `a_publication_that_runs_out_of_budget_is_pending_and_the_next_run_finishes_it`,
which is ignored without the emulator. Tests
`each_outputs_publication_is_given_the_time_the_lease_window_leaves`,
`a_run_whose_outputs_cannot_reach_storage_commits_inside_its_lease`,
`the_retry_of_an_output_committed_earlier_is_bounded_by_the_lease_window`,
`a_publication_the_window_left_no_time_for_commits_and_is_reported_pending`,
`a_non_deduplicating_input_still_bounds_each_publication_by_the_outer_lease`,
`an_idle_run_finishes_the_raw_publication_a_flat_parts_output_left_pending`,
`the_retry_of_a_committed_output_with_no_time_is_reported_pending_and_touches_nothing`,
`the_writes_of_a_commit_end_together_by_the_lease_that_is_left`,
`a_renewal_ends_by_the_lease_it_renews`,
`a_catalog_operation_ends_by_its_one_timeout_whatever_it_takes_to_authenticate_and_retry`,
`the_catalog_a_biglake_retry_opens_ends_by_the_budget_of_the_retry`,
`an_upload_and_the_check_that_follows_it_end_together_by_the_timeout_the_upload_was_given`
and `an_unreachable_store_ends_the_publication_at_its_budget_as_pending`.

## Known gaps

- The raw `overwrite` exposure described above is documented, not fixed.
- No test on this branch covers a checkpoint commit, as opposed to a run
  commit, whose pointer read-back fails. The code reports it as
  `commit_outcome_unknown` in the same way.
- No test on this branch shows what a BigQuery reader sees between the
  committed table change and Runnel's control state.
- An `IGNORE` rule that matches the first request after a `paging_reset`
  with `action: SPLIT_USING_CURSOR` restarted the window fails the read. No test
  covers that case. An `IGNORE` rule that matches the first request of a half
  that `SPLIT_REQUEST_WINDOW` produced counts as an empty response, like any
  first response.
- No test checks the command output of `commit_outcome_unknown`. The test above
  checks the run state and the error code that the run result carries.
- The SQL Server destination is tested against Azure SQL Edge, which has the SQL Server 2019
  engine, with a plain loopback connection. No test covers SQL Server 2022, Azure SQL Database, TLS to
  a real server, or a lease that expires during a long publication.
- The PostgreSQL destination is tested against one PostgreSQL 17 server with a plain loopback
  connection. No test covers TLS to a real server, a lease that expires during a long publication,
  or a publication transaction that outlasts the statement timeout.
- The MySQL destination is tested against one MySQL 8.4 server over a plain loopback connection.
- The `azure_blob` destination is tested against one emulator, which ignores `If-None-Match` on Put
  Block List, so no test shows that a block upload refuses to replace an existing blob.
- No Databricks test runs against a workspace. The offline tests cover the
  statement text and the recovery table. The live check is
  `adapters/databricks/tests/integration.rs`, and it is ignored by default.

## Amazon Redshift (`redshift`)

The `redshift` destination accepts a full refresh with `overwrite` or `append`, and an incremental stream with `append`. The [Redshift destination page](destinations/redshift.md) has the configuration, the column types and the limits.

- **Atomicity**: One `BatchExecuteStatement` carries the publication: the lock of the control table, the commit pointer update, the guard, the run receipt and, for each stream, a `DELETE` (`overwrite` only) and an `INSERT ... SELECT` from its staging table. The Data API is documented to run the batch as one transaction, and a reader then sees the previous committed state or the new one. Every other write to the control table is a batch that takes the same lock first, because the table enforces no key.
- **Control store**: The commit pointer, with the committed cursors, and one receipt per committed run are rows of `_runnel_control_objects` in the target schema. A run claims the pipeline in the pointer, and a second run of the same pipeline stops with `pipeline_active` while the first is active. `runnel state` and `runnel status` read the same table.
- **Overlapping runs**: When two runs of one pipeline both hold the pointer at one generation, the first batch to commit moves it. The second batch fails at its guard and changes neither the rows nor the cursor of the first. The lock makes the second writer wait for the commit of the first, so the guard reads the table as that commit left it. That the service honours the lock this way is taken from its documentation and not verified here.
- **Cursors**: A cursor the source proposed is written by the publication batch only, so it advances exactly when the rows it covers were published.
- **Unknown outcome**: When the answer to the publication request is lost, or its poll fails, the run asks the service about the batch by its statement id and cancels it when it still runs. A receipt of its attempt, or a batch the service reports as finished, means the batch committed and the run succeeded. A batch the service reports as failed or aborted was rolled back, and only then is the run marked failed. When the service cannot say, the run is not marked failed and reports `RNL-COMMIT-OUTCOME-UNKNOWN`: the pointer keeps it as the active run until its lease runs out, and the staging tables stay in place, because a batch that may still be running reads them.
- **Empty overwrite**: A selected `overwrite` stream that delivers no record fails the run with `RNL-EXECUTION-EMPTY-OVERWRITE-REJECTED` before the publication batch is sent, and every table keeps what it held. This cannot be turned off.
- **Limits**: A batch holds at most 40 statements, so a run publishes at most 17 streams with `overwrite` and 35 with `append`. A row whose staging statement is more than 100 KB is refused with `RNL-REDSHIFT-DESTINATION-ROW-TOO-LARGE`. An existing stream table is written only when its columns, their types and its mark of this pipeline and stream match.
- **Not run live**: Written against the published Amazon Redshift Data API description. No test has run it against Amazon Redshift. The crate's tests assert the exact statements and their order against a transport fake.

## SQL Server

Tested against Azure SQL Edge with the tests named in the table above; see [what was run and what was not](destinations/mssql.md#what-was-run).

SQL Server commits at run granularity. Each extraction page is bulk loaded over TDS into a session-local staging table. Publication locks the pipeline pointer, checks the active lease, and commits the target tables, cursor checkpoints and terminal record together. A lost session before commit discards staging and rolls back an open publication transaction. A lost commit acknowledgement is reconciled against the pointer using the run and attempt IDs.

The writer takes exclusive table locks before changing rows. A single locking READ COMMITTED query of an existing table sees a committed version of that table. With READ COMMITTED SNAPSHOT enabled, SQL Server provides a committed statement snapshot. Use a snapshot transaction for a consistent view across multiple queries where the server supports it. READ UNCOMMITTED and NOLOCK can expose uncommitted changes, including a partially replaced table.

Session staging is transient. A failed attempt whose transaction rolled back must extract again. The sink reserves an estimated encoding budget and refuses rows whose estimated encoding and packet scratch exceed it. Client staging memory scales with one encoded row and TDS packet buffering in addition to the source page. The estimate does not measure driver allocations or process RSS. SQL Server holds staging, sort and transaction log data. See the [SQL Server destination reference](destinations/mssql.md).
