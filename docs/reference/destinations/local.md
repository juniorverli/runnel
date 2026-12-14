# Local directory destination

Writes the same objects and commit pointer as `gcs` to a directory on the machine that runs Runnel. The quickstart uses it.

## At a glance

| Fact | local |
|---|---|
| Evidence | Tested. |
| Stability | Stable |
| Cargo feature | `localfs` (default build) |
| Full refresh write modes | `append`, `overwrite`, `overwrite_deduped` |
| Incremental write modes | `append`, `append_deduped` |
| Deduplication | Yes. Same as `gcs`: by the primary key of the stream, in the Runnel process. |
| Formats | `parquet`, `avro`, `csv`, `orc` |
| How a commit becomes visible | Pointer. Same protocol as `gcs` on a directory: one conditional write of the commit pointer makes the objects and the cursor visible together. |
| Schema drift | typed columns: yes; additive: `apply`, `refuse`; removal: `keep`, `refuse`; widening: `refuse`, `apply`. See [schema drift](../schema-drift.md). |
| `runnel repair` | Yes, through the commit pointer. `--dedup` values: `none`, `skip_existing`, `when_changed`. Experimental. See [repair](../repair.md). |
| Quality-check results stored | Yes. Results are stored with the commit. |
| Operations | `status`: yes. `state reset`: yes. `gc` (`runnel-ops gc`): yes. `repartition` (`runnel-ops repartition`): no. |
| Required settings | `path`, `format` |
| Against a live service | Runs on the local file system only. No cloud account is involved. |

## See also

- [Run locally](../../operations/run-locally.md)
- [Delivery guarantees](../delivery-guarantees.md)
- [Output contract](../output-contract.md)
