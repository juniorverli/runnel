# Iceberg (an option of `gcs`) destination

Iceberg is not a destination type of its own. A `gcs` destination with `table: iceberg` commits Parquet data files as an Iceberg table through a BigLake or REST catalog. The full reference is the [Iceberg destination](../../compatibility/iceberg-destination.md) page.

## At a glance

| Fact | iceberg |
|---|---|
| Status | Experimental. |
| Cargo feature | `iceberg`, with a `gcs` destination that sets `table: iceberg` |
| Full refresh write modes | as `gcs` |
| Incremental write modes | as `gcs`; `append_deduped` only for an incremental stream |
| Deduplication | Yes. Same as `gcs`: by the primary key, before the Iceberg snapshot is committed. |
| Formats | `parquet` |
| How a commit becomes visible | Pointer, then snapshot. The `gcs` commit pointer commits first; a build with the `iceberg` feature then publishes an Iceberg snapshot through a REST catalog. |
| Schema drift | typed columns: yes; additive: `apply`, `refuse`; removal: `keep`, `refuse`; widening: `refuse`, `apply`. See [schema drift](../schema-drift.md). |
| `runnel repair` | Yes, through the commit pointer. `--dedup` values: `none`, `skip_existing`, `when_changed`. Experimental. See [repair](../repair.md). |
| Quality-check results stored | Yes. Same as `gcs`. |
| Operations | As `gcs`. |
| Required settings | `table: iceberg` and an `iceberg` block with `catalog`, `namespace` and `table` |
| Against a live service | See the live runs recorded in the [Iceberg destination](../../compatibility/iceberg-destination.md) page. |

## See also

- [Iceberg destination](../../compatibility/iceberg-destination.md)
- [gcs](gcs.md)
