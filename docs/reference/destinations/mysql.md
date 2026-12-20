# MySQL destination

## At a glance

| Fact | mysql |
|---|---|
| Evidence | Tested against MySQL 8.4. |
| Stability | Stable |
| Cargo feature | `mysql` |
| Full refresh write modes | `append`, `overwrite`, `overwrite_deduped` |
| Incremental write modes | `append`, `append_deduped` |
| Deduplication | Yes. By the primary key, in the database, inside one InnoDB transaction (hidden columns `_runnel_key` and `_runnel_cursor_rank`). |
| Formats | none |
| How a commit becomes visible | Transaction. One InnoDB transaction writes the rows, the cursor state, the run record and the commit pointer. Table creation and added columns are DDL that MySQL commits before the transaction. |
| Schema drift | typed columns: yes; additive: `apply`, `refuse`; removal: `keep`, `refuse`; widening: `refuse`, `apply`. See [schema drift](../schema-drift.md). |
| `runnel repair` | Yes, through one transaction per window. `--dedup` values: `replace`, `skip_existing`, `when_changed`. Proven end to end in the `mysql` job of the Gate, against a MySQL 8.4 container. See [repair](../repair.md#evidence-per-destination). |
| Quality-check results stored | No. Checks run, and a result is not stored. |
| Operations | `status`: yes. `state reset`: yes, through the control table. `gc`: no. `repartition`: no. |
| Required settings | `host`, `database`, `user`, `password_secret` |
| Against a live service | Run against a real MySQL 8.4 server in this repository's tests. Not run against a managed service. |


`type: mysql` writes a run's records into InnoDB tables of a MySQL 8.4 database. The rows, the
cursor and the control state of a run become visible in one transaction, so a reader sees the old
state or the new one. MySQL commits every `CREATE`, `ALTER` and `RENAME` at once and a transaction
cannot contain them, so this destination differs from the [PostgreSQL destination](postgres.md)
in what happens around the transaction, never in what is inside it; [What MySQL cannot do](#what-mysql-cannot-do)
lists each difference. [Delivery guarantees](../delivery-guarantees.md) says what a commit
makes visible for every destination.

Build the command line with the `mysql` Cargo feature. A build without it rejects `type: mysql`
with `RNL-TYPE-NOT-COMPILED` naming the feature. The feature adds the MySQL source as well as the
writer. See [Build features](../../operations/build-features.md).

## Settings

The `destination` block of the Pipeline holds the server, the target and what is written:
`manifest: mysql` selects the type, `config` holds the values below, and a secret is a reference in `secrets`.

| Field | Required | Meaning |
| --- | --- | --- |
| `host` | yes | Server host name or address. |
| `port` | no | Server port. Default 3306. |
| `database` | yes | Database that holds the stream tables and the control table, at most 64 characters. In MySQL a database is also a schema. It must exist. |
| `user` | yes | Account the destination connects as. |
| `password_secret` | yes | Secret reference of the account's password. The password is never a field of a document, a log line or a diagnostic. The resolved version is recorded with the run. |
| `allow_plain_loopback` | no | `true` allows a connection without TLS, and only to a numeric loopback address. Default `false`. |
| `table_prefix` | no | Default `runnel`. At most 64 characters, not starting with `_runnel_`. |
| `write_mode` | no | `append`, `overwrite`, `append_deduped` or `overwrite_deduped`. Default `overwrite`. |
| `reject_empty_overwrite` | no | `true` makes an `overwrite` or `overwrite_deduped` run fail with `empty_overwrite_rejected` when a selected stream produced no records, so an empty answer does not replace the table with nothing. Nothing of the run is written. Append modes are unchanged. Default `true`. Set `false` to allow an empty replacement. |
| `schema` | yes | The record schema; see [Types](#types). |

TLS is required unless `allow_plain_loopback` is set, and the connection uses rustls with the
aws-lc-rs provider. The plain loopback connection is what the tests here ran; a TLS connection to a
real server has not been run against this destination.

Use a dedicated database and an account that may read and write its tables and create and alter
tables in it. The destination never drops a table and never needs the privilege to.

## Tables

All tables live in `database`.

* **`runnel_control_objects`** holds the commit pointer, the terminal record of each run and the
  other control records. Its name and its columns, `path`, `generation`, `bytes` and
  `updated_at`, are those of the PostgreSQL destination; `path` is a `VARCHAR(512)` with the
  `utf8mb4_0900_bin` collation because MySQL can index only a bounded key. The table carries the
  comment `runnel-mysql-control-v1`. A table of that name without the comment is refused with
  `RNL-MYSQL-DESTINATION-CONTROL-STATE-INVALID` and left as it is. The table is created with
  `CREATE TABLE IF NOT EXISTS`; no lock is involved, because no run depends on one.
* **`<table_prefix>_<stream>`** holds one stream. For a stream with a namespace the name is
  `<table_prefix>_<namespace>_<stream>`. It has one typed column per top-level property of the
  schema, a `_runnel_record_json` column that holds the whole record as JSON text, and the control
  columns of the [output contract](../output-contract.md): `_runnel_raw_id`, `_runnel_extracted_at`,
  `_runnel_loaded_at`, `_runnel_generation_id` and `_runnel_metadata_json`. A deduplicating mode
  adds two invisible columns, `_runnel_key` (the serialized key, the primary key) and
  `_runnel_cursor_rank`. The table is `utf8mb4` with the `utf8mb4_0900_bin` collation.

A table the destination creates carries a comment that names the pipeline and stream that own
it and the key policy it was built for. A table that exists with another comment is never written
to and never changed: the run fails with `RNL-MYSQL-DESTINATION-TABLE-NOT-OWNED`, or with
`RNL-MYSQL-DESTINATION-KEY-CONFLICT` when the owner is right and the key policy is not.

Because an identifier comes from a document, a schema or a stream name, every identifier is quoted
with backticks when it enters SQL, and a backtick inside a name is doubled. Every value is a bind
parameter. The tests write a column and a stream named with backticks, semicolons, quotes and spaces
and find the control table intact. Names over 64 characters are refused with
`RNL-MYSQL-DESTINATION-TABLE-NAME-INVALID` rather than truncated, and a stream whose table would
be named `runnel_control_objects`, or like another stream's table, with
`RNL-MYSQL-DESTINATION-TABLE-NAME-CONFLICT`. Column names starting with `_runnel_` and the name
`_runnel_record_json` are reserved, except the `_runnel_enrich_*` row columns of a Runnel Enrich stage.

## Types

The schema's top-level properties become columns:

| Schema | Column |
| --- | --- |
| `string` | `longtext` |
| `string` with `format: date` | `date` |
| `string` with `format: date-time` | `datetime(6)`, converted to UTC |
| `string` with `format: date-time-local` (or `datetime`) | `datetime(6)`, the wall clock as written |
| `integer` | `bigint` |
| `number` | `decimal(65,30)` |
| `number` with `format: decimal`, `x-runnel-precision` and `x-runnel-scale` | `decimal(precision,scale)` |
| `boolean` | `tinyint(1)` |
| `object`, `array`, a property with several types, a property with no type | `json` |
| `null` as one of the types | the column allows null |

Every column allows null. The whole record, the fields the schema does not declare included, is kept
as one JSON object in `_runnel_record_json`; nothing is dropped. A declared field that is absent
or `null` in a record is SQL null.

The time zone rule is one: the destination's session runs at `+00:00`, a zoned timestamp is
converted to UTC, and `datetime(6)` stores no zone. A local timestamp is stored as written.

A value the column cannot hold fails the run before the transaction with
`RNL-MYSQL-DESTINATION-VALUE-REFUSED`, whose step names no column and no value: a date that does
not exist, a decimal that would lose digits (the destination never rounds), an integer outside
`bigint`, a record that is not an object. MySQL stores a JSON number as a double, so a number inside
a `json` column that a double cannot hold exactly is refused too.

## Write modes

The pairs are the same as for the other SQL destinations: `full_refresh` with `append`,
`overwrite` or `overwrite_deduped`; `incremental` with `append` or `append_deduped`. A pair
outside this list is refused when the document is validated with
`RNL-SYNC-DESTINATION-INCOMPATIBLE`.

* **`append`** adds every record of the run after the rows already in the table.
* **`overwrite`** replaces the table's rows with the run's records. It deletes every row and inserts
  the new ones inside the publication transaction, with `DELETE` and not `TRUNCATE` (which MySQL
  commits at once). An empty run replaces the table only with `reject_empty_overwrite: false`.
* **`overwrite_deduped`** is `overwrite` with one row per key: the winner of each key is the
  last record of the run, or the record with the highest cursor when the stream has a cursor field.
* **`append_deduped`** updates by key with `INSERT ... ON DUPLICATE KEY UPDATE`: the winner of each
  key in the run replaces the committed row, or inserts when the key is new. With a cursor field,
  a committed row yields only to a row whose cursor is not lower, and the run wins a tie.

A deduplicating mode requires a primary key. The destination serializes the key values into one
binary key of at most 2,048 bytes; a longer key is refused. A record with a null or missing key
value is refused with its position, and nothing of the run is written. A required cursor field
missing from a record is refused the same way. The tests prove a single top-level integer key; a
composite or nested key path is accepted by the code and is not covered by a test.

## One writer

The lease is the pointer's `active_run` record: attempt, owner, fence and deadline. Claiming,
renewing and releasing it are compare-and-swap updates (`UPDATE ... WHERE path = ? AND generation =
?`, or one `INSERT ... ON DUPLICATE KEY UPDATE` that changes nothing when the row exists) that
InnoDB serializes with its row lock; at most one of any number of concurrent claims is applied. A
second run of the same pipeline fails with `pipeline_active` while the first holds the lease,
and it fails before it changes any data. The publication transaction starts by locking the pointer
row with `SELECT ... FOR UPDATE` at the generation the run was leased, so a holder whose lease was
taken over fails with `lease_lost` and writes nothing. The one named lock is held for the creation
of the control table alone: runs that meet an empty database together make the table one after the
other (`GET_LOCK`, released at once), so none of them fails on the server's own locks. Two
connections to one database do not block each other otherwise, and the ownership comment keeps them
off each other's tables.

A statement outside a transaction that the server rolls back because of a deadlock (error 1213) or
a lock wait that ran out (1205) is sent again, at most four attempts in all and within the
statement's own time, with a wait of 50 ms that grows with each repeat. Each repeat is the event
`runnel_destination_retry` (`component` `mysql`, `step` `statement`, `reason` `precondition` for a
deadlock and `timeout` for a lock wait) and a count of `runnel.destination.retries`; see
[Observability](../../operations/observability.md#warehouse-destinations). A statement inside
the publication transaction is never sent again alone: the server rolled back the whole
transaction, and the run ends as a failed commit that the next attempt settles by the run's
receipt. A lost connection is not a repeat either; the outcome of the statement is not known.

## What a commit makes visible

A run's rows are staged with prepared multi-row `INSERT` statements into session-local temporary
tables, one source page at a time. This avoids `LOAD DATA LOCAL INFILE`, which would need the
server and the client to enable it. A batch holds at most 1 MiB of estimated parameters, so the
client holds one page of records and one batch; the staged rows are held by MySQL, not the client.

Publication has two parts:

1. Before the transaction, DDL that MySQL commits at once: create a missing stream table, or add a
   nullable column the schema declares and the table lacks.
2. One InnoDB transaction:
   1. `START TRANSACTION`, then `SELECT ... FOR UPDATE` on the pointer row at the leased
      generation;
   2. for `overwrite` and `overwrite_deduped`, `DELETE FROM` the stream table;
   3. move each stream's staged rows into its table with one statement (`INSERT ... SELECT`, with
      `ON DUPLICATE KEY UPDATE` for `append_deduped`);
   4. insert the run's terminal record;
   5. advance the pointer in the same transaction: cursor state, history, lease released;
   6. check the lease and the budget once more, then `COMMIT`.

The pointer is part of the transaction. A reader of the tables and a reader of `runnel status` see
the same state. An overwrite is a delete and an insert inside it, so a reader at any isolation
level sees the previous rows or the new rows, never a table that is empty or half replaced; a test
reads the rows and the pointer in one snapshot while an overwrite runs and finds only those two
states. Any error before the commit rolls the transaction back, and a kill of the connection
before `COMMIT` does too: the rows, the cursor and the previous rows of an overwrite stay as they
were. The DDL of part 1 is not rolled back, so a run that fails can leave an empty table, or a
nullable column, that it created.

### When the answer to the commit is lost

If the connection dies after the commit was sent and before its answer was read, the run does not
guess. The terminal record and the pointer are written in the same transaction, so either both
exist or neither does. The destination opens a new connection, reads the terminal record by the run
key and, when it is there, reports success without writing anything again. When it is not, the
transaction did not commit and the run fails with `commit_failed`. When a new connection cannot be
opened, the run ends with `commit_outcome_unknown` and the next attempt decides from the pointer.
Running the same run key again returns the committed outcome and publishes nothing a second time.
A server answer to `COMMIT` that is an error is a plain failure; only a lost connection or a
timeout is an unknown outcome.

When the server is slow to finish a commit whose connection was cut, the run reads its record again
before it reports. If the commit landed meanwhile, the run reports success; it never reports
`lease_lost` for a commit that landed. If the record cannot be read, the run ends with
`commit_outcome_unknown`. A test holds the `COMMIT` back until the run has begun to end itself as
failed, so it does not depend on the server's speed.

## Repair

`runnel repair` works on the stream's table of this destination when its `write_mode` is `append` (with `--dedup replace`,
`skip_existing` or `when_changed`) or `append_deduped` (without `--dedup`: each window is merged by the stream's key);
`overwrite` and `overwrite_deduped` are refused with `RNL-REPAIR-WRITE-MODE-UNSUPPORTED`. A window is
one InnoDB transaction that replaces or adds the window's rows and records the repair's progress in the
`runnel_control_objects` row of the pipeline. See [Repair on table destinations](../repair.md#repair-on-table-destinations)
for what each `--dedup` does and what a failure leaves behind. The account needs `DELETE` on the stream's table besides
the privileges above. Repair ran end to end against a disposable local MySQL 8.4 server in this repository's tests (a window, repetition, each `--dedup`, a failure, `repair abandon`, a killed process and a lost connection, a bound a `DATE` column cannot hold, the quality checks of a window, and a plan of a table whose cursor column is text); it was not run against a managed service. The Gate runs these cases on every pull request (the `mysql` job; [evidence](../repair.md#evidence-per-destination)).

## Schema evolution

The destination creates tables and adds columns and never drops anything. It retypes a column only for a widening that the pipeline's `schema_drift` policy allows.

* A column the schema declares and the table lacks is added, nullable. Old rows read null.
* A column that exists with another type is refused with `RNL-MYSQL-DESTINATION-TYPE-CONFLICT`;
  nothing is converted. This includes `overwrite`: the destination does not rebuild a table, and it
  cannot switch a table between keyed and unkeyed modes (`RNL-MYSQL-DESTINATION-KEY-CONFLICT`). Use
  another `table_prefix`, or drop the table yourself. The one exception is a lossless widening under
  `schema_drift: {widening: apply}`, in `append` and in `overwrite` alike: the destination runs
  `ALTER TABLE ... MODIFY COLUMN ... NULL` and the server converts the rows already there. The pairs
  it applies are listed in [Schema drift](../schema-drift.md#mysql-and-duckdb); a widening to text of
  a boolean, a decimal or a timestamp is refused with the type conflict, because the stored values
  would read differently.
* A table column the schema does not declare is left alone.
* An `append` or `append_deduped` stream whose schema changed must be additive, or a widening the
  policy allows. The destination proves that with the recorded schemas, and a change it cannot show that way fails the run with
  `RNL-COMMIT-APPEND-IDENTITY-MISMATCH` before anything is written.

## Schema drift

`schema_drift` accepts `additive: apply | refuse`, `removal: keep | refuse` and `widening: refuse | apply`. `apply` changes the column to the wider type (see Schema evolution above); the default `refuse` stops the run. MySQL commits an `ALTER` at once, so a widened column stays wide if the run fails afterwards. See [Schema drift](../schema-drift.md).

## What MySQL cannot do

* **DDL is not transactional.** Creating a table or adding a column is visible to readers before the
  run commits and stays if the run fails. PostgreSQL rolls it back.
* **An overwrite cannot rebuild a table.** The PostgreSQL destination does not retype columns
  either, but it can add a unique index in the transaction when a deduplicating mode begins on an
  existing table; MySQL cannot add a primary key to a table in the same transaction, so a table
  built unkeyed refuses a keyed mode. An earlier design swapped shadow tables with `RENAME TABLE`
  after the commit; it let a reader see the new tables with the previous run's pointer, and a
  crash there stayed that way until a later run, so it was removed.
* **A large overwrite is one transaction.** `DELETE` of every row keeps the old rows in the undo
  log until the commit; a very large table needs the disk and the time for that.
* **`path` is bounded.** A control path over 512 characters is refused by the server.
* **Checkpoints publish with the run.** Independent window checkpoints are not published: the run
  publishes once. With `commit_granularity: window` the run reads as many datetime windows as its
  `limits.partitions` hold, publishes them with the cursor at the end of the last, and the terminal
  record keeps the flag that windows remain for the next run, so a backfill of more windows than
  `max_partitions` is read over chained runs. A run that stops part way does not keep its earlier
  windows.

## Refusals

A run that fails prints one line beside its outcome, `Failure: mysql step=<step> code=<diagnostic>`,
and carries the same pair in its log events. The step is a closed label. No table, column, value or
server message is in it. Nothing of the run is published after any of these.

| Diagnostic | Meaning |
| --- | --- |
| `RNL-MYSQL-DESTINATION-TABLE-NOT-OWNED` | A table of that name exists that this pipeline and stream did not create. |
| `RNL-MYSQL-DESTINATION-TYPE-CONFLICT` | A column has another type than the schema declares. |
| `RNL-MYSQL-DESTINATION-KEY-CONFLICT` | The table was built for another key policy. |
| `RNL-MYSQL-DESTINATION-TABLE-NAME-CONFLICT` | A stream table would take the control table's name or another stream's. |
| `RNL-MYSQL-DESTINATION-TABLE-NAME-INVALID` | A table name is not a safe identifier, or is over 64 characters. |
| `RNL-MYSQL-DESTINATION-CURSOR-INVALID` | A deduplicating stream's cursor is not a declared, typed column. |
| `RNL-MYSQL-DESTINATION-VALUE-REFUSED` | A value cannot be written to its column. |
| `RNL-MYSQL-DESTINATION-DATABASE-FAILED` | MySQL refused or lost a statement; the step names which. |
| `RNL-MYSQL-DESTINATION-CONTROL-STATE-INVALID` | The control table, the lease or the run record does not match this run. |
| `RNL-MYSQL-DESTINATION-INVALID` | The `destination` block or its schema is invalid. |

For `RNL-MYSQL-DESTINATION-DATABASE-FAILED` the failure also carries a closed `reason`, the class of the answer: `connection`, `authorization`, `integrity`, `data`, `transaction`, `resource`, `operator`, `statement`, `server_internal`, `timeout`, `other` or `unknown` (no answer was seen). The class is the first two characters of the SQLSTATE. The server's message, statement, table and values are never in it. See [Destination failure steps](../../operations/observability.md#destination-failure-steps).

## What the tests ran

Against one disposable MySQL 8.4 over plain loopback: every write mode with exact row contents, the
types above, hostile names, additive and refused schema evolution, a kill of the connection before
and after the commit was sent (for an append and for an overwrite), a server that stayed
unreachable after the cut followed by a second attempt, two racing runs in each of 30 rounds, 30
runs at once, two connections to one database, and the binary end to end, run twice. Not run: TLS
to a real server, other MySQL versions or MariaDB, a lease that expires during publication, and
large volumes.
