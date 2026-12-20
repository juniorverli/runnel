# Databricks destination

## At a glance

| Fact | databricks |
|---|---|
| Evidence | Stand-ins only. Never run against a workspace. |
| Stability | Experimental |
| Cargo feature | `databricks` |
| Full refresh write modes | `append`, `overwrite`, `overwrite_deduped` |
| Incremental write modes | `append`, `append_deduped` |
| Deduplication | Yes. By a primary key with exactly one path, comparable exactly (not a float, object or array column), in the warehouse by SQL. |
| Formats | none |
| How a commit becomes visible | Transaction, by default. In `atomic` mode one `BEGIN ATOMIC` statement applies the control compare-and-set and every stream's changes. In `separate` mode readers can see a partial publication until the control row commits. |
| Schema drift | typed columns: yes; additive: `apply`, `refuse`; removal: `keep`, `refuse`; widening: `refuse`. See [schema drift](../schema-drift.md). |
| `runnel repair` | No. `runnel repair` is refused with `RNL-REPAIR-DESTINATION-UNSUPPORTED`. |
| Quality-check results stored | No. Checks run, and a result is not stored. |
| Operations | `status`: yes. `state reset`: yes, through the control table. `gc`: no. `repartition`: no. |
| Required settings | `host`, `warehouse_id`, `catalog`, `target_schema`, `staging_bucket`, `staging_prefix` |
| Against a live service | Tested against recorded statements only. Never run against a Databricks workspace. |


> **Status: written against the published API description and has not been run against the live service.** The crate and the CLI build with the `databricks` feature type-check. The offline unit tests cover statement text, the planner, the token client, the SQL client against a loopback server, and the recovery decision table. They are written but have not been run. The live check in `adapters/databricks/tests/integration.rs` is ignored and has not been run.

The `databricks` destination writes a Unity Catalog Delta table through a Databricks SQL warehouse. It stages Parquet files in a Cloud Storage bucket, loads them with `COPY INTO`, and publishes them with one SQL transaction or with journaled statements. The runtime exists only in a build with the `databricks` feature. A document with `type: databricks` in a build without it is refused with `RNL-TYPE-NOT-COMPILED`.

## Pipeline settings

The `destination` block of the Pipeline (`manifest: databricks`) holds the pipeline to the workspace. The record schema, `write_mode` and `table_prefix` belong to the `output` block of the Pipeline, as the [destination manifest schema](../../../schemas/runnel-destination-manifest.schema.json) states.

| Field | Required | Meaning |
| --- | --- | --- |
| `host` | yes | `https` origin of the workspace, with no path, query, fragment or userinfo. |
| `warehouse_id` | yes | Id of the SQL warehouse that runs every statement. |
| `catalog` | yes | Unity Catalog catalog that holds the target tables. |
| `target_schema` | yes | Schema in that catalog that holds the target tables and the control table. |
| `staging_bucket` | yes | Cloud Storage bucket for the staged Parquet files. 3 to 63 characters: lowercase letters, digits, `-`, `.`, `_`. |
| `staging_prefix` | yes | Object prefix under the staging bucket. At most 200 characters. |
| `staging_volume` | no | `/Volumes/<catalog>/<schema>/<volume>[/...]` path that maps onto the staging bucket and prefix. |
| `pat_secret` | one of two | Secret reference of a personal access token. |
| `client_id_secret`, `client_secret` | one pair | Secret references of an OAuth client (client-credentials grant). Give both, and not `pat_secret`. |
| `publication` | no | `atomic` (default) or `separate`. See [What is atomic](#what-is-atomic). |
| `nested_type` | no | `string` (default): objects and arrays are JSON text. `variant`: they are `VARIANT`. |
| `reject_empty_overwrite` | no | `true` makes a run that produced no records fail, so an overwrite never empties a table. Default `true`. Set `false` to allow an empty replacement. |

The runtime also needs the pipeline's control bucket (`control_bucket`). A run without it is refused with `control_bucket_required`.

Secrets are read through the secret port. Runnel never writes their values into a document, a log or a run record. A run records the version of each secret it used, so a recovery reads the same version.

### Authentication

- A personal access token is sent as a bearer token.
- An OAuth client credential is exchanged once at `oidc/v1/token` with the `all-apis` scope. The token is reused until 30 seconds before it expires. A lifetime longer than 24 hours is cut to 24 hours.

## Target tables

A stream writes to `<catalog>.<target_schema>.<table_prefix>_<stem>_<24 hex digits>`. The default `table_prefix` is `runnel`. The stem is the stream's namespace and name, with letters lowercased and every other character replaced by `_`, cut to 50 characters. The 24 hex digits are a digest of the pipeline and the stream, so two streams never share a table.

Runnel creates a target table only if it does not exist, with the owner property `runnel.owner`. It refuses a table that another pipeline owns, a table that is not Delta, and a table whose columns conflict with the record schema. It adds columns that are new to the record schema. It never drops, renames or retypes a column.

The control table of a pipeline is `_runnel_control_<32 hex digits>` in the same schema. It holds one row: the holder, the version, the run key and whether the publication committed.

### Columns of a target table

A target table has one column per declared property, then the payload column `_runnel_record_json` (`STRING`, the record's JSON text) and the control columns of the [output contract](../output-contract.md): `_runnel_raw_id` (`STRING`), `_runnel_extracted_at` (`TIMESTAMP`), `_runnel_loaded_at` (`TIMESTAMP`), `_runnel_generation_id` (`BIGINT`) and `_runnel_metadata_json` (`STRING`, JSON text). The staged Parquet files carry the payload and the control columns as text, derived from the same definition as every other destination, and the publication copies them into the table by name. A schema that declares a property whose name starts with `_runnel_` is refused. The format identity of a target includes the output contract version, so an append onto a table an earlier release created is refused with `RNL-COMMIT-APPEND-IDENTITY-MISMATCH` before any statement changes the table. An overwrite gets the missing columns added and then replaces the rows.

This conformance is code only: no run has loaded these columns into a Databricks table.

## Write modes

`write_mode` must be one of the four below, and the pipeline document must set it: the destination type declares no default, so a document that omits it is refused with `RNL-DESTINATION-WRITE-MODE-INVALID` before anything runs. (The adapter holds a fallback of `overwrite` for a `full_refresh` stream and `append` for an `incremental` stream; validation refuses an omitted mode before that code can run, so do not rely on it.)

| Source | `write_mode` | Effect |
| --- | --- | --- |
| full refresh | `overwrite` | Replace the table's rows with the run's rows. |
| full refresh | `overwrite_deduped` | Replace the table with one row per primary key. Rows whose key is not in the run are deleted. |
| full refresh | `append` | Add the run's rows to the table. |
| incremental | `append` | Add the run's rows to the table. Repeats of earlier rows stay. |
| incremental | `append_deduped` | Merge the run's rows by primary key, and keep the row with the newest cursor. |

The deduplicating modes need a primary key with exactly one path, and the key must be a column of a type that can be compared exactly (not a floating-point, object or array column).

## What is atomic

Before the intent is written, a run creates the control row and the target tables and adds new columns. These changes touch only the schema, not the rows. The publication then loads the run's Parquet files into one stage table per stream, named `_runnel_stage_<uuid>`, and writes the rows.

### `atomic` (default)

One `BEGIN ATOMIC ... END` statement contains the control compare-and-set and every stream's DML. The control check runs first, so the statement applies only if the control row still holds the version the run read. Either every stream and the control row change, or none does.

This mode requires catalog-managed Delta tables. Runnel checks that each table reports the `catalogManaged` table feature and is a managed table. A table without that feature is refused with `RNL-DATABRICKS-CATALOG-MANAGED-REQUIRED`.

### `separate`

The run claims the control row (`committed = false`), runs one journaled statement per stream, and sets `committed = true` last. Each stream's statement records its statement id in a journal before the journal is marked done. A reader can see the streams that finished and the ones that did not, until the control row commits. Use this mode only when the warehouse cannot run `BEGIN ATOMIC`.

## Run order and crash points

The commit pointer, intents and terminal records live in the control bucket. The warehouse holds only the control row and the target tables.

1. **Stage.** Runnel writes the Parquet files to the staging bucket. Files of a run that never commits are removed by the core garbage collection. A crash here leaves no warehouse effect.
2. **Prepare.** Runnel creates the control row and the target tables, and adds new columns. A failure here ends the run before any row is written. A crash here leaves the run active, and a later run retries it.
3. **Intent.** Runnel writes the intent (receipt, staged files, expected control row) create-only at `databricks-intents/<pipeline>/<run>/<attempt>.json` in the control bucket. A crash before this point leaves the run active, and a later run retries it.
4. **Publish.** Runnel loads each stream's files into a stage table. In `atomic` mode, the statement is submitted and its id is written to `<path>.atomic` in the control bucket. A crash after submission is resolved by the control row: a recovery waits up to 5 seconds for the recorded statement, then reads the row. In `separate` mode, each step has a journal at `<path>.step-<n>`, and the journal version is written before each submission. A crash can leave stage tables behind. They are named `_runnel_stage_<uuid>` and can be removed by hand.
5. **Terminal record.** The receipt is written create-only at `databricks-commits/<pipeline>/<run>/<attempt>.json`.
6. **Commit pointer.** The pointer records the run as committed. A later run finishes a terminal record that is not yet in the pointer.

### Unknown outcomes

- A statement whose outcome is unknown and that is not an append leaves the run active until the lease expires. A later run checks the statement and decides.
- An append whose outcome is unknown is never submitted again blindly. The run stays active (`RNL-DATABRICKS-APPEND-OUTCOME-UNKNOWN`), and a later run retries only if the target's history shows the table did not change since the journal was written.
- A recovery finds a lost statement id by its query tag in `system.query.history`. That needs read access to the system tables. Without it, the run waits. An operator can set `RUNNEL_DATABRICKS_QUIESCENT_OPERATION` to one operation tag to confirm that no statement with that tag is running. The variable is read only when no statement id can be recovered.

## Limits

- **Staging and control need buckets.** A run needs the staging bucket and the control bucket. The control bucket must be a valid Cloud Storage bucket name.
- **Result size.** Every statement returns inline JSON, with no chunked results. A response over 8 MiB is refused. A result that the service splits into chunks is refused with `RNL-DATABRICKS-RESPONSE`.
- **Statement size.** A statement text over 900,000 bytes is refused before submission. A `COPY INTO` names at most 1,000 files. Stage files are loaded in groups of that size.
- **Polling.** A statement is polled every 250 ms with `wait_timeout` set to zero. At the run's deadline or on cancellation, Runnel cancels the statement and reports the outcome as unknown.
- **Run lease.** The run's lease lasts the run deadline plus 60 seconds.
- **Schema changes.** New columns are added before a publication. A column whose type or name case differs from the record schema is refused with `RNL-DATABRICKS-SCHEMA-MISMATCH`. Runnel never drops or retypes a column. A column that the record schema no longer has stays in the table.
- **Values.** Values are staged as exact text and cast by the warehouse. A value that the column type cannot hold fails the statement, and the run fails with `RNL-DATABRICKS-STATEMENT-FAILED`.
- **Partial visibility in `separate` mode.** Readers can see a partial publication until the control row commits. Use `atomic` when that matters.
- **Orphan stage tables.** A crash can leave `_runnel_stage_*` tables in `target_schema`. They hold no committed data.
- **No live test.** No test has run against a workspace, including the test that the control columns are written. The statements listed under [What was not verified](#what-was-not-verified) have not been run against a warehouse.

## Type mapping

| Record schema | Delta type |
| --- | --- |
| `integer` | `DECIMAL(38, 0)` |
| `number` with a `decimal` scale `s` | `DECIMAL(38, s)`. The value must be exact at that scale, or the run fails. |
| `number` | `DOUBLE` |
| `boolean` | `BOOLEAN` |
| `string` | `STRING` |
| `string`, format `date` | `DATE` |
| `string`, format `date-time` | `TIMESTAMP` |
| `string`, format `date-time-ntz` | `TIMESTAMP_NTZ` |
| `string`, format `binary` or `byte` | `BINARY` (base64 input) |
| `object`, `array` | `STRING` (JSON text), or `VARIANT` with `nested_type: variant` |
| `null` | `STRING` |

## Schema drift

`schema_drift` accepts `additive: apply | refuse`, `removal: keep | refuse` and `widening: refuse`. A widening is not applied. See [Schema drift](../schema-drift.md). This has not been run against a workspace.


## Output

A succeeded run prints one line per committed table: `Committed Databricks table <catalog>.<schema>.<table>`. The JSON output has a `databricks_outputs` array with the stream, catalog, schema, table and record count of each table.

## What was not verified

These statements come from the published API description and the Delta and Unity Catalog documentation. None has run against a warehouse.

- `BEGIN ATOMIC ... END` with `IF EXISTS ... THEN ... END IF` and `MERGE` inside it.
- `query_tags` on the statement request, and `element_at(query_tags, ...)` and the `execution_status` column on `system.query.history`.
- The `information_schema.tables` columns `data_source_format` and `table_type`.
- The `DESCRIBE DETAIL` columns `format` and `tableFeatures`, and the `delta.feature.catalogManaged` table property.
- `COPY INTO ... FILEFORMAT = PARQUET` from a `gs://` path and from a `/Volumes/` path.
- The control columns: the cast of each staged text column to its table type (`TIMESTAMP`, `BIGINT`) in the stage table, and the `ALTER TABLE ... ADD COLUMNS` that adds them to a table of an earlier release.

## Tests

- Offline: `adapters/databricks/tests/unit/`. They check statement text and quoting, the type mapping, the output contract (`conformance.rs`: the staged rows, with the control values of a run, against the shared conformance check), the planner, the configuration parser, the OAuth exchange and the SQL polling loop against a loopback server, and the recovery decision table.
- Live: `adapters/databricks/tests/integration.rs`, ignored and gated on `RUNNEL_TEST_DATABRICKS_HOST`. It needs a workspace, a warehouse, an existing catalog and schema, a staging bucket and a token. Run it with `cargo test -p runnel-databricks --test integration -- --ignored --nocapture`, with these variables set: `RUNNEL_TEST_DATABRICKS_HOST`, `RUNNEL_TEST_DATABRICKS_WAREHOUSE`, `RUNNEL_TEST_DATABRICKS_CATALOG`, `RUNNEL_TEST_DATABRICKS_SCHEMA`, `RUNNEL_TEST_DATABRICKS_STAGING_BUCKET`, `RUNNEL_TEST_DATABRICKS_STAGING_PREFIX`, `RUNNEL_TEST_DATABRICKS_PAT_REFERENCE` (a Secret Manager path) and `RUNNEL_TEST_DATABRICKS_PAT` (the token value, which the test never prints).
