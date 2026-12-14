# BigQuery destination

Loads staged files into BigQuery tables with load jobs and one transaction script per run.

## At a glance

| Fact | bigquery |
|---|---|
| Evidence | Tested. A live proof ran through an operator-run smoke script. |
| Stability | Stable |
| Cargo feature | `bigquery` |
| Full refresh write modes | `append`, `overwrite`, `overwrite_deduped` |
| Incremental write modes | `append`, `append_deduped` |
| Deduplication | Yes. By the primary key, in BigQuery, in one transaction script. An incremental run replaces only the rows of the keys it read, so the table holds one row per key only if it already did. |
| Formats | `parquet`, `jsonl`, `avro` |
| How a commit becomes visible | Transaction. One transaction script applies the table changes. Runnel saves the job intent first and publishes its own control state in a separate step after the job succeeds. |
| Schema drift | typed columns: yes; additive: `apply`, `refuse`; removal: `refuse`; widening: `refuse`. See [schema drift](../schema-drift.md). |
| `runnel repair` | No. `runnel repair` is refused with `RNL-REPAIR-DESTINATION-UNSUPPORTED`. |
| Quality-check results stored | No. Checks run, and a result is not stored. |
| Operations | `status`: yes. `state reset`: yes, through the control table. `gc`: no. `repartition`: no. |
| Required settings | `project_id`, `dataset_id`, `location` |
| Against a live service | A live proof ran through an operator-run smoke script. No scheduled live test runs in this repository. |

## See also

- [BigQuery migration](../../operations/bigquery-migration.md)
- [Delivery guarantees](../delivery-guarantees.md)
