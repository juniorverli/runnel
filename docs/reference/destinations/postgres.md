# PostgreSQL destination

## At a glance

| Fact | postgres |
|---|---|
| Evidence | Tested against PostgreSQL 17. |
| Stability | Stable |
| Cargo feature | `postgres-destination` |
| Full refresh write modes | `append`, `overwrite`, `overwrite_deduped` |
| Incremental write modes | `append`, `append_deduped` |
| Deduplication | Yes. By the primary key (one top-level column that is not `jsonb`), in the database, inside the run transaction. The winner is the last record of the run, or the record with the latest cursor. |
| Formats | none |
| How a commit becomes visible | Transaction. One transaction writes the rows, the cursor state, the run record and the commit pointer. |
| Schema drift | typed columns: yes; additive: `apply`, `refuse`; removal: `keep`, `refuse`; widening: `refuse`, `apply`. See [schema drift](../schema-drift.md). |
| `runnel repair` | Yes, through one transaction per window. `--dedup` values: `replace`, `skip_existing`, `when_changed`. Proven end to end in the `postgres` job of the Gate, against a PostgreSQL 17 container. See [repair](../repair.md#evidence-per-destination). |
| Quality-check results stored | No. Checks run, and a result is not stored. |
| Operations | `status`: yes. `state reset`: yes, through the control table. `gc`: no. `repartition`: no. |
| Required settings | `host`, `database`, `username`, `password_secret` |
| Against a live service | Run against a real PostgreSQL 17 server in this repository's tests. Not run against a managed service. |


`type: postgres` writes a run's records into tables of a PostgreSQL schema. The rows, the cursor
and the control state of a run become visible in one transaction, so a reader sees the old state
or the new one and never a mixture. This page is the reference for its settings, tables, write
modes, types and limits. [Delivery guarantees](../delivery-guarantees.md) says what a commit
makes visible for every destination.

The destination is a separate Cargo feature from the PostgreSQL source. Reading from a database
does not link a writer, and the reverse holds: build with `postgres-destination` to write and with
`postgres` to read. A build without `postgres-destination` rejects `type: postgres` with
`RNL-TYPE-NOT-COMPILED` naming the feature. See [Build features](../../operations/build-features.md).

## Settings

The `destination` block of the Pipeline holds the server, the target and what is written:
`manifest: postgres` selects the type, `config` holds the values below, and the password is a reference in `secrets`.

| Field | Required | Meaning |
| --- | --- | --- |
| `host` | yes | Server host name or address. |
| `port` | no | Server port. Default 5432. |
| `database` | yes | Database name, at most 63 bytes. |
| `username` | yes | Role the destination connects as. |
| `password_secret` | yes | Secret reference of the role's password. The password is never a field of a document, a log line or a diagnostic. The resolved version is recorded with the run. |
| `target_schema` | no | PostgreSQL schema that holds the stream tables and the control table. Default `public`. It is not called `schema`: that field holds the record schema. The destination creates the schema when it is absent. |
| `ssl_mode` | no | `verify-full` (default) or `disable`. |
| `connect_timeout_seconds` | no | 1 to 60. Default 10. |
| `statement_timeout_seconds` | no | 1 to 3600. Default 120. The publication transaction also bounds each statement by the time left of the run's publication budget. |
| `table_prefix` | no | Letters, digits and underscores, at most 32 bytes. Default `runnel`. |
| `write_mode` | no | `append`, `overwrite`, `append_deduped` or `overwrite_deduped`. Default `overwrite`. |
| `reject_empty_overwrite` | no | `true` makes an `overwrite` or `overwrite_deduped` run fail with `empty_overwrite_rejected` when a selected stream produced no records, so an empty answer does not replace the table with nothing. Nothing of the run is written. Append modes are unchanged. Default `true`. Set `false` to allow an empty replacement. |
| `schema` | yes | The record schema; see [Types](#types). |

### TLS

The connection uses rustls with the aws-lc-rs provider and the platform certificate verifier, the
same connector the PostgreSQL source uses. It is TLS with certificate and host name verification
unless the document says otherwise. `ssl_mode: disable` is accepted only when `host` is `localhost`
or a loopback address; for any other host the document is invalid at `/ssl_mode`. A password never
crosses a network in the clear.

## Tables

All tables live in `target_schema`.

* **`runnel_control_objects`** holds the commit pointer, the terminal record of each run and the
  other control records. It is created with `CREATE TABLE IF NOT EXISTS`, under a transaction
  advisory lock that serializes only this DDL. The lease never depends on that lock.
* **`<table_prefix>_<stream>`** holds one stream. For a stream with a namespace the name is
  `<table_prefix>_<namespace>_<stream>`. It has one typed column per top-level property of the
  schema, a `_runnel_record_json jsonb` column that holds the whole record, and the control columns
  of the [output contract](../output-contract.md): `_runnel_raw_id`, `_runnel_extracted_at`,
  `_runnel_loaded_at`, `_runnel_generation_id` and `_runnel_metadata_json`, all nullable. Names that
  would exceed 63 bytes are refused rather than truncated, because PostgreSQL would silently merge
  two streams whose names share a prefix.

A table the destination creates carries the comment `runnel:v1:<pipeline id>`. A table that
exists without that comment, or with another pipeline's, is never written to and never changed:
the run fails with `RNL-POSTGRES-DESTINATION-TABLE-NOT-OWNED` and the table and its rows are
untouched. The destination never drops or truncates a table and never alters a table it does not
own.

Because an identifier comes from a document, a schema or a stream name, every identifier is quoted
when it enters SQL. A double quote is doubled and every other character, a semicolon or a space
included, is part of the name. Every value is a bind parameter or `COPY` data. An empty name, a
name with NUL and a name over 63 bytes are refused when the document is validated. Column names
that start with `_runnel_` and the name `_runnel_record_json` are reserved, except the `_runnel_enrich_*` row columns of a Runnel Enrich stage.

## Types

The schema's top-level properties become columns:

| Schema | Column |
| --- | --- |
| `string` | `text` |
| `string` with `format: date` | `date` |
| `string` with `format: date-time` | `timestamp with time zone` |
| `string` with `format: date-time-local` (or `datetime`) | `timestamp without time zone` |
| `string` with `format: time` | `time without time zone` |
| `integer` | `bigint` |
| `number` | `numeric`, unconstrained |
| `number` with `format: decimal`, `x-runnel-precision` and `x-runnel-scale` | `numeric(precision,scale)` |
| `boolean` | `boolean` |
| `object`, `array`, a property with several types, a property with no type | `jsonb` |
| `null` as one of the types | the column allows null |

A property is `NOT NULL` when the schema requires it and does not allow null. The whole record,
the fields the schema does not declare included, is kept as one JSON object in
`_runnel_record_json`; nothing is dropped. A declared field that is absent or `null` in a record is SQL
null.

A value the column cannot hold fails the run before it commits with
`RNL-POSTGRES-DESTINATION-VALUE-REFUSED`, whose step names the reason and never the column or the
value: a date that is not a date, a time zone on a `timestamp without time zone` column, `NaN` in
a `numeric` column, a NUL character in text or inside `jsonb`.

Decimals are exact: a `numeric` column takes the decimal text of the value without rounding, and a
`numeric(p,s)` column holds what the server rounds to its scale. A JSON number is read by the
source as a double before the destination sees it, so a number with more digits than a double
holds reaches the destination already rounded; a source that sends such values as strings, under a
`string` or `number` schema that accepts them, keeps every digit.

## Write modes

The pairs are the same as for the other SQL destinations: `full_refresh` with `append`,
`overwrite` or `overwrite_deduped`; `incremental` with `append` or `append_deduped`. A pair
outside this list is refused when the document is validated with
`RNL-SYNC-DESTINATION-INCOMPATIBLE`.

* **`append`** adds every record of the run after the rows already in the table.
* **`overwrite`** replaces the table's rows with the run's records. It deletes the rows and
  inserts the new ones in one transaction with `DELETE`, not `TRUNCATE`, so no reader at any
  isolation level sees a half-replaced table. An empty run replaces the table only with
  `reject_empty_overwrite: false`.
* **`overwrite_deduped`** is `overwrite` with one row per key: the winner of each key is the last
  record of the run, or the record with the latest cursor when the stream has a cursor field.
* **`append_deduped`** updates by key: the winner of each key in the run replaces the committed
  row, or inserts when the key is new. With a cursor field, a committed row yields only to a row
  whose cursor is not lower, and the run wins a tie. A row with a null cursor loses.

A deduplicating mode requires a primary key of one top-level column that is not `jsonb`; the table
gets a unique index on it. A record with a null or missing key value is refused with its position
and nothing of the run is written. A table that already holds duplicate keys cannot get the index:
the run fails with `RNL-POSTGRES-DESTINATION-KEY-CONFLICT`. A composite key and a nested key path
are not supported.

## One writer

The lease is the pointer's `active_run` record: attempt, owner, fence and deadline. Claiming,
renewing and releasing it are compare-and-swap updates (`UPDATE ... WHERE path = $1 AND
generation = $2`) that PostgreSQL enforces with the row lock; at most one of any number of
concurrent claims is applied. No advisory lock is involved. A second run of the same pipeline
fails with `pipeline_active` while the first holds the lease, and it fails before it changes any
data. The publication transaction starts by locking the pointer row with `SELECT ... FOR UPDATE`
and checking that its own attempt, owner and fence still hold the lease and that the lease has not
expired. A holder whose lease was taken over fails with `lease_lost` and writes nothing.

## What a commit makes visible

A run's rows are staged with `COPY ... FROM STDIN` into session-local temporary tables, one source
page at a time. Publication is then one transaction:

1. lock the pointer row and check the lease;
2. create or widen the stream tables;
3. move each stream's staged rows into its table with one statement;
4. insert the run's terminal record;
5. advance the pointer through the same transaction: cursor state, history, lease released;
6. check the lease and the budget once more, then commit.

The pointer is part of the transaction. A reader of the tables and a reader of `runnel status`
see the same state, which is not so for DuckDB and BigQuery, where the pointer is written in a
separate step. Any error before the commit rolls the transaction back: the rows, the cursor, the
tables the run created and the control state stay as they were. PostgreSQL DDL is transactional,
so a table created or widened by a failed run does not exist.

### When the answer to the commit is lost

If the connection dies after the commit was sent and before its answer was read, the run does not
guess. The terminal record and the pointer are written in the same transaction, so either both
exist or neither does. The destination opens a new connection, waits for the old backend's lock on
the pointer row to clear, and reads the terminal record by the run key. When it is there the run
reports success without writing anything again; when it is not, the transaction did not commit and
the run fails. When even this cannot be read, the run ends with `commit_outcome_unknown` and the
next run of the pipeline decides from the pointer. Running the same run key again returns the
committed outcome and publishes nothing a second time.

## Schema evolution

The destination creates tables and adds columns. It retypes a column only for a widening that the pipeline's `schema_drift` policy allows, and it never drops a column. See [Schema drift](../schema-drift.md) for the classes and the policy.

* A column the schema declares and the table lacks is added, nullable. Old rows read null.
* A column whose `NOT NULL` the schema no longer asks for is relaxed.
* A column that exists with another type is refused with
  `RNL-POSTGRES-DESTINATION-TYPE-CONFLICT`; nothing is converted. The one exception is a lossless
  widening (`integer` to `number`, for example) under `schema_drift: {widening: apply}`: the
  destination runs `ALTER TABLE ... ALTER COLUMN ... TYPE ... USING` for that column.
* A table column the schema does not declare is left alone, unless it is `NOT NULL`, which the
  destination could not fill; that is refused with `RNL-POSTGRES-DESTINATION-COLUMN-UNFILLABLE`.
  Under an approved removal (`schema_drift: {removal: keep}`, the default) the destination drops the
  `NOT NULL` of that column instead, and the column reads null from then on.
* An `append` or `append_deduped` stream whose schema changed must be additive, or a removal or
  widening the policy allows. The destination proves that with the recorded schemas, and a change
  it cannot show that way fails the run with
  `RNL-COMMIT-APPEND-IDENTITY-MISMATCH` before anything is written, so a retyped column never
  reaches the table.

## Refusals

A run that fails prints one line beside its outcome, `Failure: postgres step=<step>
code=<diagnostic>`, and carries the same pair in its log events. The step is a closed label. No
table, column, value or server message is in it. Nothing of the run is published after any of
these.

| Diagnostic | Meaning |
| --- | --- |
| `RNL-POSTGRES-DESTINATION-TABLE-NOT-OWNED` | A table of that name exists that this pipeline did not create. |
| `RNL-POSTGRES-DESTINATION-TYPE-CONFLICT` | A column has another type than the schema declares. |
| `RNL-POSTGRES-DESTINATION-COLUMN-UNFILLABLE` | The table has a `NOT NULL` column the schema does not declare. |
| `RNL-POSTGRES-DESTINATION-KEY-CONFLICT` | The unique index of a deduplicating mode cannot be created. |
| `RNL-POSTGRES-DESTINATION-TABLE-NAME-CONFLICT` | A stream table would take the control table's name or another stream's. |
| `RNL-POSTGRES-DESTINATION-TABLE-NAME-INVALID` | A table name is not a safe identifier, or is over 63 bytes. |
| `RNL-POSTGRES-DESTINATION-CURSOR-INVALID` | A deduplicating stream's cursor is not a declared, typed column. |
| `RNL-POSTGRES-DESTINATION-VALUE-REFUSED` | A value cannot be written to its column; the step names the reason. |
| `RNL-POSTGRES-DESTINATION-DATABASE-FAILED` | PostgreSQL refused or lost a statement; the step names which. |
| `RNL-POSTGRES-DESTINATION-CONTROL-STATE-INVALID` | The control table, the lease or the run record does not match this run. |

For `RNL-POSTGRES-DESTINATION-DATABASE-FAILED` the failure also carries a closed `reason`, the class of the answer: `connection`, `authorization`, `integrity`, `data`, `transaction`, `resource`, `operator`, `statement`, `server_internal`, `timeout`, `other` or `unknown` (no answer was seen). The class is the first two characters of the SQLSTATE. The server's message, statement, table and values are never in it. See [Destination failure steps](../../operations/observability.md#destination-failure-steps).

A missing or null primary key is reported with the core's own diagnostic for it, with the position
of the record. `empty_overwrite_rejected`, `pipeline_active`, `lease_lost` and
`commit_outcome_unknown` are outcomes the core defines; the [diagnostics reference](../diagnostics.md)
lists the codes above.

## What the tests cover

Run against one disposable `postgres:17` container, by `dev/scripts/test-postgres-local.sh
--local-podman` (or `--external` with a server you provide):

* the control table against the store contract, and racing pointer updates with one winner;
* thirty runs of one pipeline started together, and two runs started together in each of thirty
  rounds, with exactly one committing each time;
* a connection cut before the `COMMIT` reaches the server (no rows, no table, no cursor, no
  record), a connection cut after it was sent (the run recovers by its run key), and a cut that
  leaves the server unreachable (the run says `commit_outcome_unknown`, the next attempt of the
  same run key writes nothing again, a new run key appends once);
* a second run after a first has committed, failed in three ways: its writer killed before the
  `COMMIT` (the first run's rows stay whole, the retry of the same run key adds its rows once), the
  answer to its `COMMIT` lost (the same run key reads no source and writes nothing again), and a
  changed schema (a breaking change is refused before any write and the first run's rows and record
  stay as they were); these ran in no hosted job yet and are unrun on this revision;
* every write mode with exact row contents, overlapping keys in a second run, and a null or
  missing key;
* every column type with nulls and undeclared fields, hostile column names, additive schema
  evolution and each refusal above, and `reject_empty_overwrite`;
* the `runnel` binary run twice against a loopback source.

Not covered by a test: TLS to a real server (`ssl_mode: disable` on loopback is what runs, and the
verifying connector is the one the source tests exercise), PostgreSQL versions other than 17, other
servers that speak the protocol, a lease that expires during a long publication, and runs larger than
a few thousand rows.

## Repair

`runnel repair` works on the stream's table of this destination when its `write_mode` is `append` (with `--dedup replace`,
`skip_existing` or `when_changed`) or `append_deduped` (without `--dedup`: each window is merged by the stream's key);
`overwrite` and `overwrite_deduped` are refused with `RNL-REPAIR-WRITE-MODE-UNSUPPORTED`. A window is
one PostgreSQL transaction that replaces or adds the window's rows and records the repair's progress in the
`runnel_control_objects` row of the pipeline. See [Repair on table destinations](../repair.md#repair-on-table-destinations)
for what each `--dedup` does and what a failure leaves behind. The account needs `DELETE` on the stream's table besides
the privileges above. Repair ran end to end against a disposable local PostgreSQL 17 server in this repository's tests (a window, repetition, each `--dedup`, a failure, `repair abandon`, a killed process and a lost connection, a bound a `DATE` column cannot hold, the quality checks of a window, and a plan of a table whose cursor column is text); it was not run against a managed service. The Gate runs these cases on every pull request (the `postgres` job; [evidence](../repair.md#evidence-per-destination)).

## Memory

The destination holds one source page, which the core already counts against the run's memory
budget, plus one 64 KiB `COPY` chunk and one encoded row. Staging, ranking and deduplication run
in the server, so the peak does not depend on the size of a stream. The staging tables are
temporary tables of the pipeline and use the server's `temp_buffers` and temporary file space.
A deduplicating mode ranks the staged rows with a window function in the server, which can spill
to temporary files.

## Limits

* The commit unit is the run. With `commit_granularity: window` the run reads as many datetime
  windows as its `limits.partitions` hold, publishes them with the cursor at the end of the last,
  and reports that windows remain; a backfill of more windows than `max_partitions` is read over
  chained runs. A run that stops part way does not keep its earlier windows.
* The destination keeps no staging between processes. A run that fails before its commit is
  recorded as failed and the next run extracts again.
* One table per stream. A stream that flattens to the name of another stream, or to
  `runnel_control_objects`, is refused with `RNL-POSTGRES-DESTINATION-TABLE-NAME-CONFLICT`; a name
  that is not a safe identifier or is over 63 bytes, with `RNL-POSTGRES-DESTINATION-TABLE-NAME-INVALID`.
* A primary key of several columns or of a nested path, and a `jsonb` key, are refused in the
  deduplicating modes.
* A failed run keeps the closed outcome of every destination (`execution_failed` or
  `commit_failed`); the cause is the diagnostic printed beside it, see
  [Refusals](#refusals). A run record read later by `runnel status` carries only the closed outcome.
* `runnel status` does not read the PostgreSQL control table. The terminal record of each run is
  a row of `runnel_control_objects` and the run's output lists the tables.
* The role needs `CREATE` on the database when the target schema does not exist, `CREATE` on the
  schema when a table does not exist, and `INSERT`, `UPDATE`, `DELETE` and `SELECT` on the tables.
