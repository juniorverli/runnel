# Amazon Redshift destination (`type: redshift`)

## At a glance

| Fact | redshift |
|---|---|
| Evidence | Stand-ins only. Never run against a cluster. |
| Stability | Experimental |
| Cargo feature | `redshift` |
| Full refresh write modes | `append`, `overwrite` |
| Incremental write modes | `append` |
| Deduplication | No. There is no deduplicating write mode. |
| Formats | none |
| How a commit becomes visible | Transaction. One Data API `BatchExecuteStatement` carries the pointer update, the run receipt and each stream's `DELETE` and `INSERT ... SELECT`; the service runs a batch as one transaction. |
| Schema drift | typed columns: yes; additive: `refuse`; removal: `refuse`; widening: `refuse`. See [schema drift](../schema-drift.md). |
| `runnel repair` | Yes, through one transaction per window. `--dedup` values: `replace`, `skip_existing`, `when_changed`. Experimental: only a recording transport inside this repository has run it, never a Redshift cluster. See [repair](../repair.md#repair-on-table-destinations). |
| Quality-check results stored | No. Checks run, and a result is not stored. |
| Operations | `status`: yes. `state reset`: yes, through the control table. `gc`: no. `repartition`: no. |
| Required settings | `region`, `database`, `s3_bucket`, `iam_role_arn` |
| Against a live service | Tested against a recording transport. Never run against a Redshift cluster. |


> [!NOTE]
> **Experimental.** The Amazon Redshift destination is experimental in this release candidate: implemented and tested against stand-ins, not yet proven against the live service in this project's tests; behaviour and settings may change before 0.1.0.
>
> This destination was written against the published Amazon Redshift Data API description and has not been run against the live service. The offline tests drive the real runtime against a stand-in for the Data API that records every statement; they prove which statements are sent and in which order, not how Redshift answers them. [What was not verified](#what-was-not-verified) lists what rests on the documentation alone. The check that does run against the service, `redshift_serverless_incremental_round_trip` in `adapters/redshift/tests/runs.rs`, is ignored unless a workgroup is configured.

The `redshift` destination (`runnel-redshift`, compiled in with the Cargo feature `redshift`, which implies `s3`) writes one table per selected stream through the Redshift Data API, with requests signed with AWS Signature Version 4. It serves provisioned clusters and Serverless workgroups. A run stages its rows and publishes them in one batch, together with the run receipt and the committed cursors, so a reader sees the rows of the previous run or the rows of this one, and a cursor advances exactly when the rows it covers were published. [Delivery guarantees](../delivery-guarantees.md) says what a commit makes visible for every destination.

## Configuration

| Field | Required | Description |
| --- | --- | --- |
| `region` | Yes | AWS region (for example `us-east-1`). |
| `database` | Yes | Target Redshift database name. |
| `target_schema` | No | The database schema of the stream tables and of the control table. Default `public`. Letters, digits and underscores, not starting with a digit. The run creates it when it is absent. |
| `write_mode` | No | `overwrite` (the default) or `append`. Set in the `output` block of the Pipeline. See [Write modes](#write-modes). |
| `cluster_identifier` | Conditional | Provisioned cluster identifier (mutually exclusive with `workgroup_name`). |
| `workgroup_name` | Conditional | Redshift Serverless workgroup name (mutually exclusive with `cluster_identifier`). |
| `db_user` | No | Database user for provisioned clusters. |
| `secret_arn` | No | AWS Secrets Manager ARN for database credentials. |
| `s3_bucket` | Yes | Bucket of the adapter's Parquet staging path. The runtime of this release does not read or write it. |
| `s3_prefix` | No | Key prefix in that bucket. |
| `iam_role_arn` | Yes | IAM role of the adapter's Parquet staging path. The runtime of this release does not use it. |

The record schema of the pipeline (`output.schema`) reaches the destination as `schema`, as for every table destination. A Pipeline that sets `schema` to the name of a database schema is refused with `RNL-REDSHIFT-CONFIG`; name the database schema in `target_schema`.

## Pipeline settings

A stream writes the table named after it. A stream with a namespace writes `<namespace>_<name>`, so two streams of the same name in different namespaces have a table each. Redshift folds identifiers to lower case, so names are compared without regard to case. A run stops before it reads the source, with `RNL-REDSHIFT-DESTINATION-TABLE-NAME-CONFLICT`, when two selected streams would write the same table, and with `RNL-REDSHIFT-DESTINATION-TABLE-NAME-INVALID` when a name is empty, longer than 127 bytes or starts with `_runnel_`.

### Columns

A table holds the declared fields of the record schema as typed columns, then `_runnel_record_json` and the control columns of the [output contract](../output-contract.md), in that order. Every column is nullable.

| Schema type | Column type |
| --- | --- |
| `string` | `VARCHAR(65535)` |
| `string` with `format: date` | `DATE` |
| `string` with `format: date-time` | `TIMESTAMPTZ` |
| `string` with `format: date-time-local` or `datetime` | `TIMESTAMP` |
| `string` with `format: time` | `TIME` |
| `integer` | `BIGINT` |
| `number` | `DOUBLE PRECISION` |
| `number` with `format: decimal`, `x-runnel-precision` and `x-runnel-scale` | `DECIMAL(p, s)` |
| `boolean` | `BOOLEAN` |
| `object`, `array`, several types, or no type | `VARCHAR(65535)`, JSON text |
| `_runnel_record_json`, `_runnel_metadata_json`, `_runnel_raw_id` | `VARCHAR(65535)` |
| `_runnel_extracted_at`, `_runnel_loaded_at` | `TIMESTAMPTZ` |
| `_runnel_generation_id` | `BIGINT` |

A value its column cannot hold stops the run before any statement is sent, with `RNL-REDSHIFT-DESTINATION-VALUE-REFUSED`: an integer outside `BIGINT`, a date that does not exist, a text or a record whose JSON is longer than 65535 bytes, a text with a NUL character. Nothing is rounded, cut or converted to fit. A `number` column is a floating-point column; the exact decimal text of the value is in `_runnel_record_json`.

## Control column values

The context of a row is the one the run reserved for its stream on the commit pointer in the control table, before the source was read. `_runnel_generation_id` is the generation of the stream, which rises by one when a run replaces the stream's data (the first publication is generation 1, and every `overwrite` after it is the next). `_runnel_loaded_at` is the load timestamp of the run: the clock at the reservation, never earlier than the extraction instant and later than every value already published for the stream. `_runnel_extracted_at` is the instant the run was created. The position of a row in the extraction seeds its `_runnel_raw_id`, so the rows of a stream have increasing positions within a run and different ids. The run's attempt is the attempt identifier of the invocation. The rules are in the [output contract](../output-contract.md#_runnel_loaded_at). Two offline runs of the destination, with the service replaced by a recording stand-in, check each of these values (`two_runs_carry_their_own_generation_load_instant_and_offsets`).

## Write modes

`write_mode`, in the `output` block of the Pipeline, is `overwrite` or `append`. The default is `overwrite`, which replaces each stream table with the rows of the run and is accepted only for a full refresh. `append` adds the rows of the run and is accepted for a full refresh and for an incremental read; an incremental stream needs it. `runnel validate` refuses an incremental selection under `overwrite` with `RNL-SYNC-DESTINATION-INCOMPATIBLE`.

An empty result never replaces a table. When a selected `overwrite` stream delivers no record, the run fails with `RNL-EXECUTION-EMPTY-OVERWRITE-REJECTED` before the publication batch is sent, and every table keeps what it held. This cannot be turned off.

## What a run does

1. **Control table.** The control records of the commit protocol (the commit pointer with the committed cursors, and one receipt per committed run) are rows of the table `_runnel_control_objects` in the target schema: `path`, `generation`, `bytes` (base64 text) and `updated_at`. The run creates the schema and the table when they are absent and refuses a table of that name whose columns are not these four, in this order, under the types `VARCHAR(1024)`, `BIGINT`, `VARCHAR(65535)` and `TIMESTAMP`. Redshift does not enforce a primary key, and under snapshot isolation two transactions that both find a path absent can both insert it. So every write to the table is one `BatchExecuteStatement` that takes `LOCK TABLE` before it reads the table: a competing writer waits for the commit of the one before it and then reads the table as that commit left it. The answer of a compare-and-swap or of a delete is the answer of its own batch, which ends in a guard, not a second query that a later write could have changed. A path that appeared twice anyway is read as a damaged store and refuses the run.
2. **Lease.** The run claims the pipeline in the pointer, as every destination does. The cursors the source continues from are read from the pointer. A second run of the same pipeline finds the first one active and stops with `pipeline_active`.
3. **Table check.** The columns of every stream table that already exists are read from `information_schema.columns` and compared with the columns the run would write, before the source is read: the names and their order, the data type of each column, the length of a text column and the precision and scale of a decimal. The comment of the table is read too, and must be the mark of this pipeline and stream, `runnel-redshift-v1-` followed by the SHA-256 digest, in hexadecimal, of `<pipeline id>:<stream key>`. A table that differs in any of these, or that carries no mark or another mark, is refused with `RNL-REDSHIFT-DESTINATION-LAYOUT-MISMATCH`, and nothing was changed. Drop or rename the table, or select another `target_schema`. A table that an earlier release made carries no mark: drop it, or set its comment to the mark with `COMMENT ON TABLE`.
4. **Staging.** The run drops and creates a staging table named `_runnel_stage_<32 hex digits>` for each stream, which belongs to this attempt alone. Every page of records is inserted into it by `INSERT ... VALUES` statements of at most 64 KiB each (unless one row alone is larger), sent in `BatchExecuteStatement` requests of at most 40 statements. The rows are not kept in memory. A statement of more than 100 KB is not sent: the run fails with `RNL-REDSHIFT-DESTINATION-ROW-TOO-LARGE` before anything is published.
5. **Empty refusal.** An `overwrite` run that read no record for a stream fails as described under [Write modes](#write-modes). Nothing has been changed in a stream table at that point.
6. **Tables.** A stream table that does not exist is created, empty, with the columns of the run, and marked with its comment, in one batch. The batch has no `IF NOT EXISTS`: when another writer made the table first, the batch fails as a whole and that writer's mark is not replaced. Either way the table is read again, and it must pass the check of step 3.
7. **Read-back.** Each staging table is read back: the number of rows, and a digest over the payload and the raw id of every row must equal what the run sent. The digest is `STRTOL` of the first eight hexadecimal digits of `SHA2` of the digest of the payload followed by the digest of the raw id, so that no text longer than the payload is built: a payload of up to 65535 bytes is checked as well as a short one. A row that was stored differently from the text that was sent fails the run here.
8. **Publication.** One `BatchExecuteStatement` carries all of it. The service runs the statements of a batch as one transaction and rolls all of them back when one fails. The batch holds, in order: `LOCK TABLE` of the control table, before any read of it, so that a writer of the control table that began earlier commits first; an `UPDATE` that moves the pointer from the generation the run was leased at; a guard, `SELECT 1 / COUNT(*)`, that fails with a division by zero unless the pointer row now holds exactly this run's bytes; the receipt, with a guard of its own; for each stream a `DELETE` of the old rows (`overwrite` only) and an `INSERT ... SELECT` from the staging table. Each data statement also carries the guard's condition, so a run that lost its lease changes nothing. The batch has no `BEGIN` and no `COMMIT`, and `TRUNCATE` is never used because it commits the transaction it runs in. `DELETE` and `INSERT` are DML: the previous rows stay visible to every reader until the batch commits.
9. **Cleanup.** The staging tables are dropped once the outcome is known.

The batch takes no parameter, so the pointer and the receipt travel as base64 text and their paths as literals. Both are checked to hold only letters, digits and `. _ / = + -`; a path with any other character fails the run before the batch is sent.

## Repair (experimental)

`runnel repair` works on the stream's table of this destination when its `write_mode` is `append`. A window is one
Data API batch, which the service runs as one transaction: the control table is locked, the pointer row of the
pipeline moves by the window's progress, the rows of the window replace or join the table's as `--dedup` says,
and the stream's staging table is emptied. The cursor column must be declared as a date, a `date-time` or a
`date-time-local` for `--dedup replace`; a primary key of top-level, declared columns is needed for `skip_existing`
and `when_changed`. See [Repair on table destinations](../repair.md#repair-on-table-destinations).
This path was exercised only against recording fakes inside this repository, never against a cluster: the unit tests
cover the statements and how a window is composed, and the run-level tests of `adapters/redshift/tests/runs.rs` drive
a repair through the runtime against an in-memory stand-in for the Data API (the order of a window's statements, the
pointer fence, a lost answer, the re-run, the counts of the plan). They do not show how Redshift answers the
statements. It stays experimental until a repair runs end to end against a Redshift cluster. No test through the
binary covers a resume after a kill, `repair abandon` or the repair's telemetry on this destination. `--dedup replace`
refuses a window bound the cursor column cannot hold (`RNL-REPAIR-BOUND-UNREPRESENTABLE`, as on the other table
destinations; a `DATE` column holds midnights only); the refusal runs against the stand-in, not through the binary.

## Schema drift

`schema_drift` accepts `additive: apply | refuse`, `removal: refuse` and `widening: refuse`. A column can be `NOT NULL` and Redshift cannot drop that constraint, so a removal is refused. A type change is never applied. See [Schema drift](../schema-drift.md). This has not been run against the live service.


## Cursors and delivery

A cursor the source proposed is written by the publication batch and by nothing else. It therefore advances exactly when the rows it covers were published, and a run that failed leaves the cursor where it was: the next run reads that range again. `runnel state` and `runnel status` read the same control table.

When two runs of one pipeline both hold the pointer at one generation, the first batch to commit moves it. The second batch finds the pointer moved, its guard fails, the service rolls the batch back, and the run fails without changing a row or the cursor of the first.

When the answer to the publication request is lost, or its poll fails, the outcome is unknown and the batch may still be running. The run asks the service: it describes the batch by its statement id and, when the batch is still running, cancels it and describes it again. A batch the service reports as finished committed, and the run reads its receipt on a new session and succeeds; a batch it reports as failed or aborted was rolled back, and only then is the run marked failed. When the service cannot say, because the request never returned a statement id or the Data API does not answer, the run is not marked failed: a failed outcome written for a batch that then commits would be false. The run reports `RNL-COMMIT-OUTCOME-UNKNOWN` and the pointer keeps it as the active run. Its lease runs out, the next run recovers it, and the batch, fenced by the generation of the pointer, cannot land once the pointer has moved. Whenever a receipt of the attempt is found, the batch committed, the run succeeded and the staging tables are dropped. The staging tables of a run whose outcome stayed unknown are left in place, because a batch that may still be running reads them. Running the same run again after its receipt exists replays the stored result and publishes nothing.

## Limits

- One batch holds at most 40 statements, so one run publishes at most 17 streams with `overwrite` and 35 with `append`. A run of more streams is refused before the source is read, with `RNL-REDSHIFT-DESTINATION-BATCH-TOO-LARGE`, because it could not be published in one transaction. A statement of more than 100 KB is refused the same way; this bounds the size of the commit pointer. Split the streams across pipelines.
- The write modes are `overwrite` and `append`. There is no deduplicated mode and no change data capture.
- A row whose staging statement is more than 100 KB cannot be staged, and the run fails with `RNL-REDSHIFT-DESTINATION-ROW-TOO-LARGE` before anything is published. A text with a backslash or a control character is sent as the hexadecimal digits of its bytes, so it takes twice its length. The payload is canonical JSON, in which a quotation mark or a line break is a backslash sequence, so a record with such text is refused once its payload is about 49,000 bytes. A declared text column repeats the text of the payload, so a long declared text halves the size a record can have. A record without such text fits up to the 65535 bytes of a `VARCHAR`.
- The mark in the comment of a table is the only ownership the destination checks. It proves that this destination made the table for this pipeline and stream, not who may write to it: the grants of the table are the operator's.
- A staging table stays behind when the process is stopped before the run drops it, and when the outcome of the publication was unknown and no receipt was found. It is named `_runnel_stage_<32 hex digits>` and can be dropped.
- The table keeps its grants across a run, because it is never dropped or recreated.
- The Parquet `COPY` path of the adapter (`commit_staged_run` and the planner behind it) is not wired to the runtime. `s3_bucket`, `s3_prefix` and `iam_role_arn` are required by the document and not used by a run.
- The identity of a table is its record schema, this destination's column layout and the output contract version. An append continues a table only under the identity it was written with; a changed identity is refused with `RNL-COMMIT-APPEND-IDENTITY-MISMATCH`, unless the change is a schema evolution the commit protocol accepts.

## What was not verified

Nothing on this page was run against Amazon Redshift. The tests of the crate assert the exact statements and their order against a transport fake. These behaviors of the service are taken from its documentation and matter most:

- That a `BatchExecuteStatement` runs its statements as one transaction by default and rolls all of them back when one fails, and that it takes at most 40 statements. The publication and the fence depend on it.
- That `LOCK TABLE` as the first statement of a batch makes a competing writer of the control table wait for the commit of the batch, and that the competing writer reads the table as that commit left it, because Redshift takes the snapshot of a transaction at its first read of a table and the documentation advises locking a table before any operation. The default isolation level is snapshot isolation on Serverless and, depending on the date a cluster was created, on provisioned clusters; the destination does not depend on either, because every write holds the lock.
- That `DescribeStatement` and `CancelStatement` of a batch statement id answer as the Data API reference says, and that a cancelled batch rolls back its transaction.
- That `information_schema.columns` reports `data_type`, `character_maximum_length`, `numeric_precision` and `numeric_scale` under the names the check reads, that a `TIMESTAMP` is reported as `timestamp without time zone`, and that `pg_class` joined to `pg_description` returns the comment set by `COMMENT ON TABLE`.
- That `SELECT 1 / COUNT(*)` raises a division-by-zero error when the count is zero.
- That a failed guard of the control table statements, a division by zero or a serialization failure, reaches the caller as a failed statement whose error text contains `zero` or `serializable isolation`. The compare-and-swap and the delete of a control record take their answer from that failure.
- That `SHA2(text, 256)` and `STRTOL(text, 16)` give the values the read-back computes in Rust, and that `FROM_VARBYTE(FROM_HEX(...), 'utf8')` returns the text of the given bytes (a text with a backslash or a control character is sent this way, so that no escape rule of a string literal applies to it).
- The spelling of `DATEDIFF(microsecond, ...)` and of `SYSDATE` as the service accepts them in the control table statements.
