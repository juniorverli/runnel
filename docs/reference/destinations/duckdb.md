# DuckDB destination

Writes tables into one DuckDB database file. It needs the pinned DuckDB library; see [build features](../../operations/build-features.md).

## At a glance

| Fact | duckdb |
|---|---|
| Evidence | Tested. |
| Stability | Stable |
| Cargo feature | `duckdb` |
| Full refresh write modes | `append`, `overwrite`, `overwrite_deduped` |
| Incremental write modes | `append`, `append_deduped` |
| Deduplication | Yes. By the primary key, in the DuckDB transaction; a unique index lets a deduplicating run touch only its own keys. |
| Formats | `parquet`, `jsonl` |
| How a commit becomes visible | Transaction. One DuckDB transaction writes the rows, the state and the run record; the run record is added to the commit pointer in a separate step afterwards. |
| Schema drift | typed columns: yes; additive: `apply`, `refuse`; removal: `keep`, `refuse`; widening: `refuse`, `apply`. See [schema drift](../schema-drift.md). |
| `runnel repair` | Yes, through one transaction per window. `--dedup` values: `none`, `skip_existing`, `when_changed`. Experimental. See [repair](../repair.md). |
| Quality-check results stored | No. Checks run, and a result is not stored. |
| Operations | `status`: yes. `state reset`: yes, through the control table. `gc`: no. `repartition`: no. |
| Required settings | `path` |
| Against a live service | Runs against a DuckDB file with the pinned library. No service is involved. |

## Schema widening

With `schema_drift: {widening: apply}` the destination changes a column to the wider type inside the run's transaction (`ALTER TABLE ... ALTER COLUMN ... SET DATA TYPE ... USING CAST(...)`), after it drops the unique key index of a deduplicating table, which the same run builds again. It applies the pairs listed in [Schema drift](../schema-drift.md#mysql-and-duckdb): an integer to a double, a wider decimal or text, a decimal to a wider decimal, a date to a local timestamp or to text. Any other pair the drift check approves, such as a decimal to text, fails the run with `schema_type_conflict` and leaves the table as it was. The DuckDB widening tests have not been run (unverified).

## When a run fails

A run that fails prints one line beside its outcome, `Failure: duckdb step=<step> code=<diagnostic>`, and carries the same pair, as `component`, `step` and `diagnostic`, in its terminal event. The step is a closed label: `database_read_failed`, `database_write_failed`, `database_schema_failed`, `database_lock_failed`, `database_commit_failed`, `database_transaction_failed`, a control-state step such as `pointer_conflict` or `run_receipt_invalid`, or a setting step such as `destination_invalid`. No statement, table, path, value or engine message is in it.

| Diagnostic | Meaning |
| --- | --- |
| `RNL-DUCKDB-DESTINATION-DATABASE-FAILED` | DuckDB refused a statement, or its database file could not be used; the step names which. |
| `RNL-DUCKDB-DESTINATION-CONTROL-STATE-INVALID` | The control tables, the commit pointer or the run record do not match this run; the step names which. |
| `RNL-DUCKDB-DESTINATION-INVALID` | The `destination` block or its schema is invalid, or a stream does not fit it. |

A failure to publish after the extraction is durable releases the run for the next run to retry; that release is not a loop inside the run, so no retry counter moves. The adapter ignores no error after its work: a rollback and the end record of a failed run return their error.

## See also

- [Run locally](../../operations/run-locally.md)
- [Delivery guarantees](../delivery-guarantees.md)
