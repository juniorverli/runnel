# Snowflake destination (`type: snowflake`)

## At a glance

| Fact | snowflake |
|---|---|
| Evidence | Stand-ins only. Never run against an account. |
| Stability | Experimental |
| Cargo feature | `snowflake` |
| Full refresh write modes | `append`, `overwrite` |
| Incremental write modes | `append` |
| Deduplication | No. There is no deduplicating write mode. |
| Formats | none |
| How a commit becomes visible | Transaction. One request carries one `BEGIN` … `COMMIT` transaction that moves the commit pointer, writes the run receipt and inserts the rows of each stream. |
| Schema drift | typed columns: yes; additive: `apply`, `refuse`; removal: `keep`, `refuse`; widening: `refuse`. See [schema drift](../schema-drift.md). |
| `runnel repair` | Yes, through one transaction per window. `--dedup` values: `replace`, `skip_existing`, `when_changed`. Experimental: only a statement-recording fake inside this repository has run it, never a Snowflake account. See [repair](../repair.md#repair-on-table-destinations). |
| Quality-check results stored | No. Checks run, and a result is not stored. |
| Operations | `status`: yes. `state reset`: yes, through the control table. `gc`: no. `repartition`: no. |
| Required settings | `account`, `database` |
| Against a live service | Written against the SQL API v2 description and tested against a statement-recording fake. Never run against a Snowflake account. |


> [!NOTE]
> **Experimental.** The Snowflake destination is experimental in this release candidate: implemented and tested against stand-ins, not yet proven against the live service in this project's tests; behaviour and settings may change before 0.1.0.

`type: snowflake` writes a run's records into tables of one Snowflake schema through the Snowflake
SQL API v2 (`POST /api/v2/statements`) over HTTPS. There is no Snowflake driver and no C library.
A run stages its rows in transient tables and publishes them in one transaction together with the
run receipt and the committed cursors, so a reader sees the rows of the previous run or the rows of
this one. [Delivery guarantees](../delivery-guarantees.md) says what a commit makes visible for
every destination.

Build the command line with the `snowflake` Cargo feature. See
[Build features](../../operations/build-features.md).

> **Not run against the service.** This destination was written against Snowflake's public
> documentation and has not been run against a Snowflake account. The offline tests drive the
> real runtime against a stand-in for the SQL API that records every statement; they prove which
> statements are sent, in which order and with which bound values, not how Snowflake answers
> them. [What was not verified](#what-was-not-verified) lists what rests on the documentation
> alone.

## Settings

| Field | Required | Meaning |
| --- | --- | --- |
| `account` | yes | The account identifier, for example `myorg-myaccount` or the older `xy12345.us-east-1.aws`: one to four labels of letters, digits, hyphens and underscores, separated by dots. It is never a URL. Every request, and with it the credential, goes to `https://<account>.snowflakecomputing.com` and nowhere else. A value that is not an account identifier is refused with `RNL-SNOWFLAKE-CONFIG` when the document is validated, before any secret is resolved. |
| `database` | yes | The database. It must exist. |
| `target_schema` | no | The schema of the stream tables and of the control table. Default `PUBLIC`. It must exist. |
| `warehouse` | no | The warehouse the statements run on. Without it the user's default warehouse is used. |
| `role` | no | The role of the session. Without it the user's default role is used. |
| `user`, `private_key_secret`, `public_key_fingerprint` | one of the two | Key-pair authentication: the user, the secret reference of the PKCS#8 private key in PEM form, and the base64 SHA-256 fingerprint of the public key registered for the user. |
| `oauth_token_secret` | one of the two | The secret reference of an OAuth token, instead of the key pair. |
| `table_prefix` | no | A prefix of every stream table, joined with an underscore. No prefix by default. It cannot start with `_runnel`. Set in the `output` block of the Pipeline. |
| `schema` | yes | The record schema; its properties are the typed columns. Set in the `output` block of the Pipeline, or taken from the stream's declared schema. |

`write_mode`, in the `output` block of the Pipeline, is `overwrite` or `append`. The default is
`overwrite`, which replaces each stream table with the rows of the run and is accepted only for a
full refresh. `append` adds the rows of the run and is accepted for a full refresh and for an
incremental read; an incremental stream needs it. There is no `reject_empty_overwrite`, because
the refusal is always on (see [What a run does](#what-a-run-does)).

```yaml
api_version: runnel/v1
kind: pipeline
id: snowflake-prod
source:
  manifest: orders-api
destination:
  manifest: snowflake
  config:
    account: myorg-myaccount
    database: ANALYTICS
    target_schema: PUBLIC
    warehouse: COMPUTE_WH
    user: RUNNEL_SVC
    public_key_fingerprint: "<base64-sha256-spki-fingerprint>"
  secrets:
    private_key_secret: env:SNOWFLAKE_PRIVATE_KEY_PEM
output:
  write_mode: append
streams:
  - name: orders
    sync_mode: full_refresh
```

The role needs `USAGE` on the database, the schema and the warehouse, `CREATE TABLE` on the
schema, and `SELECT`, `INSERT`, `UPDATE` and `DELETE` on the tables it creates. The destination
drops only its own staging tables.

## Tables

Each selected stream has one table: the prefix, the stream's namespace and the stream's name,
joined by underscores. The namespace is part of the name, so two streams that differ only in their
namespace have two tables. When two selected streams would still share a name, the run is refused
before anything is written. Identifiers are always quoted, so their case is kept.

A table the destination creates carries a comment that names the pipeline and the stream that
own it. A table of that name with another comment (another stream's, another pipeline's, or a
table the destination did not make) is never written: the run fails with
`RNL-COMMIT-APPEND-IDENTITY-MISMATCH` and the table is left as it was.

The columns are the typed columns of the schema, in byte order of their names, then the columns of the
[output contract](../output-contract.md). Every column is nullable.

| Schema type | Snowflake type |
| --- | --- |
| `string` | `VARCHAR` |
| `string`, `format: date` | `DATE` |
| `string`, `format: date-time` | `TIMESTAMP_TZ` |
| `string`, `format: date-time-local` | `TIMESTAMP_NTZ` |
| `integer` | `NUMBER(38, 0)` |
| `number` | `NUMBER(38, 9)` |
| `number`, `format: decimal` with `x-runnel-precision` and `x-runnel-scale` | `NUMBER(precision, scale)`, precision at most 38 |
| `boolean` | `BOOLEAN` |
| `object`, `array`, several types, no type | `VARIANT` |

| Contract column | Snowflake type |
| --- | --- |
| `_runnel_record_json` | `VARCHAR`, the record's JSON text |
| `_runnel_raw_id` | `VARCHAR` |
| `_runnel_extracted_at`, `_runnel_loaded_at` | `TIMESTAMP_TZ` |
| `_runnel_generation_id` | `NUMBER(38, 0)` |
| `_runnel_metadata_json` | `VARIANT` |

`_runnel_record_json` is text because a `VARIANT` keeps a number it cannot hold as a fixed-point
value as a double, which would change the record. For the same reason a value that a typed column
cannot hold exactly is refused and the run fails; nothing is rounded or truncated. That covers a
number with more digits than its column, a number inside a `VARIANT` column that is neither an
integer of at most 38 digits nor a number of at most 15 significant digits, and a date or a
timestamp outside the years 1 to 9999.

When a table exists, the run compares it with the columns it writes. A column the table lacks is
added. A column the table holds under another type fails the run with
`RNL-COMMIT-APPEND-IDENTITY-MISMATCH` before any row is written; nothing is converted or dropped.
An append also continues a table only under the identity it was written with: the record schema,
this destination's column layout and the output contract version. A changed identity is refused
with the same code, unless the change is a schema evolution the commit protocol accepts.

## Control column values

The context of a row is the one the run reserved for its stream on the commit pointer in the control table, before the source was read. `_runnel_generation_id` is the generation of the stream, which rises by one when a run replaces the stream's data (the first publication is generation 1, and every `overwrite` after it is the next). `_runnel_loaded_at` is the load timestamp of the run: the clock at the reservation, never earlier than the extraction instant and later than every value already published for the stream. `_runnel_extracted_at` is the instant the run was created. The position of a row in the extraction seeds its `_runnel_raw_id`, so the rows of a stream have increasing positions within a run and different ids. The run's attempt is the attempt identifier of the invocation. The rules are in the [output contract](../output-contract.md#_runnel_loaded_at). Two offline runs of the destination, with the service replaced by a recording stand-in, check each of these values (`two_runs_carry_their_own_generation_load_instant_and_offsets`).

## What a run does

1. **Control table.** The control records of the commit protocol (the commit pointer with the
   committed cursors, and one receipt per committed run) are rows of the table
   `runnel_control_objects` in the target schema: `path`, `generation`, `bytes` (base64 text) and
   `updated_at`. The run creates the table when it is absent and refuses a table of that name it
   did not make. It is a standard table, and Snowflake does not enforce a primary key on a
   standard table, so nothing in the service stops two rows of one path. See
   [Keys the service does not enforce](#keys-the-service-does-not-enforce).
2. **Lease.** The run claims the pipeline in the pointer, as every destination does. The
   cursors the source continues from are read from the pointer.
3. **Staging.** Every page of records is inserted into a transient staging table of its stream,
   named for the attempt. The rows of a batch travel as one bound text parameter that holds a JSON
   array; the statement holds column names and casts only. No record content is ever part of a
   statement, so no character of a record (a quote, a backslash, a line break) can change how the
   statement is read.
4. **Empty refusal.** An `overwrite` run that read no record for a stream fails with
   `empty_overwrite_rejected`. Nothing has been changed at that point, and the table keeps its
   rows. This cannot be turned off.
5. **Table check.** The stream tables are created or checked as [Tables](#tables) describes.
   `CREATE TABLE` and `ALTER TABLE` commit at once in Snowflake, so they run before the
   transaction; none of them removes data.
6. **Read-back.** Each staging table is read back: the number of rows, and a digest over the
   payload and the raw id of every row, computed by Snowflake with `SHA2`, must equal what the run
   sent. A row that was stored differently from the text that was sent fails the run here.
7. **Publication.** One request carries one transaction:
   `BEGIN`; an `UPDATE` that moves the pointer from the generation the run was leased at; a guard
   that fails unless the pointer path holds one row and that row holds exactly this run's bytes;
   the receipt, with a guard of its own that also requires one row; for each stream a `DELETE` of
   the old rows (`overwrite` only) and an `INSERT ... SELECT` from the staging table; the two
   guards again as a last look; `COMMIT`. A statement that fails ends the request
   before `COMMIT`, and each data statement also carries the guard's condition, so a run that lost
   its lease changes nothing. `DELETE` and `INSERT` are DML: the previous rows stay visible to
   every reader until `COMMIT`.
8. **Cleanup.** The staging tables are dropped once the outcome is known.

The SQL API accepts no bound parameter in a request of several statements, so the transaction
carries the pointer and the receipt as base64 text and their paths as literals. Both are checked to
hold only letters, digits and `. _ / = + -`; a path with any other character fails the run before
the request is sent.

## Repair (experimental)

`runnel repair` works on the stream's table of this destination when its `write_mode` is `append`. A window is one
Snowflake transaction in one SQL API request: the pointer row of the pipeline moves by the window's progress, the
rows of the window replace or join the table's as `--dedup` says, and the stream's staging table is emptied. The
cursor column must be declared as a date, a `date-time` or a `date-time-local` for `--dedup replace`; a primary key
of top-level, declared columns is needed for `skip_existing` and `when_changed`. See
[Repair on table destinations](../repair.md#repair-on-table-destinations). This path was exercised
only against statement-recording fakes inside this repository, never against a Snowflake account: the unit tests
cover the statements and how a window is composed, and the run-level tests of `adapters/snowflake/tests/integration.rs`
drive a repair through the runtime against an in-memory stand-in for the SQL API (the order of a window's statements,
the pointer fence, a lost answer, the re-run, the counts of the plan). They do not show how Snowflake answers the
statements. It stays experimental until a repair runs end to end against a Snowflake account. No test through the
binary covers a resume after a kill, `repair abandon` or the repair's telemetry on this destination. `--dedup replace`
refuses a window bound the cursor column cannot hold (`RNL-REPAIR-BOUND-UNREPRESENTABLE`, as on the other table
destinations; a `DATE` column holds midnights only); the refusal runs against the stand-in, not through the binary.

## Schema drift

`schema_drift` accepts `additive: apply | refuse`, `removal: keep | refuse` and `widening: refuse`. A widening is not applied. The mapping from schema types to Snowflake types is in [Schema drift](../schema-drift.md#type-mapping). This has not been run against a Snowflake account.


## Cursors and delivery

A cursor the source proposed is written by the publication transaction and by nothing else. It
therefore advances exactly when the rows it covers were committed, and a run that failed leaves
the cursor where it was: the next run reads that range again. `runnel state` and `runnel status`
read the same control table.

### When the answer to the publication is lost

When the answer to the publication request is lost (a transport error or a poll timeout), the
outcome is unknown: the transaction may still be running on Snowflake and may commit after the
run looked. The run reads the control table on a new session:

- A receipt of this attempt means the transaction committed. The run succeeds with that receipt.
- Without a receipt, the run does not mark itself failed. A failure stamp written now could race
  the transaction that is about to commit the pointer, the receipt and the rows. The run ends
  with the code `commit_outcome_unknown`, the run outcome state is `unknown`, and the
  run's claim on the pipeline and its staging tables stay as they are.

The cursor does not move in either case unless the receipt exists, because the cursor is part of
the same transaction.

**What to do.** Run the pipeline again. Until the lease of the unknown
run has expired (the run's deadline plus 60 seconds), the next run refuses with
`pipeline_active`. After that, the next run reconciles from the control table: if the
transaction committed in the meantime, the receipt answers and the run is reported as already
done; if it did not, the run recovers the pipeline and runs from the committed cursor. Check
with `runnel status` before retrying by hand. If `commit_outcome_unknown` persists across runs,
the transaction is not finishing: look in Snowflake's query history for a long-running or queued
statement on the control table, cancel it there, and run again. Drop any
`runnel_stage_<32 hex digits>` table of the run once it is settled.

## Keys the service does not enforce

Snowflake documents that a primary key on a standard table is informational only, and that
`INSERT` is not held back by the locks that `UPDATE`, `DELETE` and `MERGE` take. Two runs that both
see a path absent can both insert it, so the store does not rely on the key:

- **Creating a path.** The row is inserted, then the rows of the path are counted. A writer that
  counts more than one row deletes the rows that carry its own bytes and reports a conflict, and
  the run that lost fails. Of two racing writers at least one sees both rows, so two creators never
  leave two rows behind; both may back off, which leaves the path absent for a retry.
- **Moving the pointer.** The `UPDATE` answers the number of rows it changed. One row means this
  write moved it, none means a conflict. Another count means the path is duplicated and the store
  is damaged. An answer without a count is an unknown outcome; the row is not read back to guess,
  because another writer may have moved it on again.
- **Publication.** The guards require exactly one row for the pointer path and for the receipt
  path, at the start and again before `COMMIT`.
- **Reading.** A path that holds more than one row fails the read with an invalid-pointer error
  and is never merged. This means the control table was damaged outside these guards. Do not edit
  the table by hand; inspect the rows of that path in Snowflake and ask for help before changing
  them.

The guard rests on what Snowflake documents, and a stand-in without a unique key checks it
offline. A hybrid table would enforce the key, and this destination does not use one.

## Limits

- One pipeline writes to one account, database and schema.
- The write modes are `overwrite` and `append`. There is no deduplicated mode and no change data
  capture.
- A batch of staged rows is at most 1 MiB of JSON text and 1,000 rows; one record larger than
  that fails the run.
- A result this client reads must fit the first partition of the SQL API's answer. A larger one
  is refused, not read in part. In practice this bounds the commit pointer at a few megabytes.
- Requests go only to `<account>.snowflakecomputing.com`, and the process egress policy refuses a
  private address, so private connectivity endpoints are not supported.
- A staging table left by a run whose outcome was unknown, or whose process died, is not removed
  by a later run. It is a transient table named `runnel_stage_<32 hex digits>`.
- The crate still holds an earlier planner for loading Parquet files from an external stage
  (`COPY INTO`). No run uses it.

## What was not verified

Everything that needs a Snowflake account. In particular, these properties come from Snowflake's
documentation and were not observed:

- That `UPDATE`, `DELETE` and `MERGE` on one table do not run in parallel, and that a statement
  that waited for the table's lock then sees the committed rows. The pointer's compare-and-swap
  and the publication's guard depend on it.
- That a request of several statements stops at the first statement that fails, and that the
  transaction it opened is rolled back when its session ends.
- That `1 / IFF(condition, 1, 0)` raises a division-by-zero error when the condition does not hold.
- That an `INSERT` committed by another session becomes visible to the next statement of a
  session, which the count after an insert depends on.
- That DML statements answer their row counts in the first cell of the result, which the
  compare-and-swap reads. When the cell is absent, the outcome is reported as unknown.
- That `PARSE_JSON` of a bound text keeps every string it holds unchanged. The read-back of step 6
  exists to catch a difference.
- The exact spelling of the information schema (`COMMENT`, `DATA_TYPE` values such as `TEXT` and
  `NUMBER`), which the table check reads.

The ignored test `snowflake_live_account_round_trip` in `adapters/snowflake/tests/integration.rs`
runs the real runtime against an account named by environment variables: a full refresh, a second
full refresh with no records that must be refused with the rows intact, and a read-back of a
record with quotes, backslashes and line breaks.
