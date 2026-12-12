# DuckDB destination

Writes tables into one DuckDB database file. It needs the pinned DuckDB library; see [build features](../../operations/build-features.md).

## At a glance

| Fact | duckdb |
|---|---|
| Status | Tested. |
| Cargo feature | `duckdb` |
| Full refresh write modes | `append`, `overwrite`, `overwrite_deduped` |
| Incremental write modes | `append`, `append_deduped` |
| Deduplication | Yes. By the primary key, in the DuckDB transaction; a unique index lets a deduplicating run touch only its own keys. |
| Formats | `parquet`, `jsonl` |
| How a commit becomes visible | Transaction. One DuckDB transaction writes the rows, the state and the run record; the run record is added to the commit pointer in a separate step afterwards. |
| Schema drift | typed columns: yes; additive: `apply`, `refuse`; removal: `keep`, `refuse`; widening: `refuse`. See [schema drift](../schema-drift.md). |
| `runnel repair` | Yes, through one transaction per window. `--dedup` values: `none`, `skip_existing`, `when_changed`. Experimental. See [repair](../repair.md). |
| Quality-check results stored | No. Checks run, and a result is not stored. |
| Operations | `status`: yes. `state reset`: yes, through the control table. `gc`: no. `repartition`: no. |
| Required settings | `path` |
| Against a live service | Runs against a DuckDB file with the pinned library. No service is involved. |

## See also

- [Run locally](../../operations/run-locally.md)
- [Delivery guarantees](../delivery-guarantees.md)
