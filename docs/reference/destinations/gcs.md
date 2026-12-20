# Google Cloud Storage destination

Writes committed objects to a Cloud Storage bucket and records the commit in a pointer object in the same bucket. This page is the fact table; the settings are in the [destination manifest](../../../destinations/gcs/manifest.yaml) and in `runnel destination describe gcs --json`.

## At a glance

| Fact | gcs |
|---|---|
| Evidence | Tested. A live proof ran through an operator-run smoke script; the repository tests use an emulator. |
| Stability | Stable |
| Cargo feature | `gcs` (default build) |
| Full refresh write modes | `append`, `overwrite`, `overwrite_deduped` |
| Incremental write modes | `append`, `append_deduped` |
| Deduplication | Yes. By the primary key of the stream, one record per key in the committed view. The Runnel process reduces the rows; a record without a key value fails the run with `RNL-DEDUP-PRIMARY-KEY-MISSING`. |
| Formats | `parquet`, `avro`, `csv`, `orc`, `jsonl` |
| How a commit becomes visible | Pointer. One conditional write of the commit pointer makes the verified objects and the cursor visible together. |
| Schema drift | typed columns: yes; additive: `apply`, `refuse`; removal: `keep`, `refuse`; widening: `refuse`, `apply`. See [schema drift](../schema-drift.md). |
| `runnel repair` | Yes, through the commit pointer. `--dedup` values: `replace`, `skip_existing`, `when_changed`. Proven end to end in the `repair-emulators` job of the Gate, against the floci-gcp emulator (the `staging` layout in full, the `flat_parts` layout for the cases the evidence table lists). See [repair](../repair.md#evidence-per-destination). |
| Quality-check results stored | Yes. Results are stored with the commit. |
| Operations | `status`: yes. `state reset`: yes. `gc` (`runnel-ops gc`): yes. `repartition` (`runnel-ops repartition`): yes, Avro or Parquet, one stream in the same namespace. |
| Required settings | `bucket`, `format` |
| Against a live service | A live proof ran through an operator-run smoke script. No scheduled live test runs in this repository. |

## Empty overwrite

`reject_empty_overwrite` is a boolean setting of the destination. The default is `true`. With the write mode `overwrite` or `overwrite_deduped`, a run in which a full-refresh stream returns no rows is refused: the run fails with `empty_overwrite_rejected`, nothing of it is published, and the data of the previous run stays. The append modes are unchanged. Set it to `false` for full-refresh streams that are sometimes empty, knowing that an empty stream then replaces the previous data with nothing.

## See also

- [Delivery guarantees](../delivery-guarantees.md)
- [Output contract](../output-contract.md)
- [Iceberg](iceberg.md) (`table: iceberg` on this destination)
- [Repair](../repair.md)
- [Read the raw prefix with BigQuery](../../operations/bigquery-external-table.md) (`layout: flat_parts`)
