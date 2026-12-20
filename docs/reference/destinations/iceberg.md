# Iceberg (an option of `gcs`, `s3` or `azure_blob`) destination

Iceberg is not a destination type of its own. A `gcs` destination with `table: iceberg` commits Parquet data files as an Iceberg table through a BigLake or REST catalog. An `s3` destination with `table: iceberg` does the same through a REST catalog; its table location is an `s3://` location in the destination's own bucket. An `azure_blob` destination with `table: iceberg` does the same through a REST catalog, at an `abfss://CONTAINER@ACCOUNT.dfs.core.windows.net/` location of its own container; no storage account has run it. The full reference is the [Iceberg destination](../../compatibility/iceberg-destination.md) page.

## At a glance

| Fact | iceberg |
|---|---|
| Evidence | Live runs recorded in the [Iceberg destination](../../compatibility/iceberg-destination.md) page. |
| Stability | Experimental |
| Cargo feature | `iceberg-rest` (REST catalogs, no Google Cloud code), `biglake` (the BigLake catalog) or `iceberg` (both), with a `gcs`, `s3` or `azure_blob` destination that sets `table: iceberg` |
| Full refresh write modes | as the destination |
| Incremental write modes | as the destination; `append_deduped` only for an incremental stream |
| Deduplication | Yes. Same as the destination: by the primary key, before the Iceberg snapshot is committed. |
| Formats | `parquet` |
| How a commit becomes visible | Pointer, then snapshot. The destination's commit pointer commits first; a build with the `iceberg-rest` feature then publishes an Iceberg snapshot through a REST catalog. |
| Schema drift | typed columns: yes; additive: `apply`, `refuse`; removal: `keep`, `refuse`; widening: `refuse`, `apply`. See [schema drift](../schema-drift.md). |
| `runnel repair` | Yes, through the commit pointer of the destination, with `--dedup` values: `replace`, `skip_existing`, `when_changed`. Experimental (unproven): no repair test runs with `table: iceberg`, and the repair code does not look at it. A repair runs through the destination's run, so by the code the publication that follows a run follows it too and publishes the whole committed view as one snapshot, an `overwrite` snapshot when a `replace` removed parts from the view; no test runs that. A snapshot published before the repair still lists the data files a `replace` deletes, so reading the table as of that snapshot can fail. See [repair](../repair.md#support-by-destination-and-operation). |
| Quality-check results stored | Yes. Same as the destination. |
| Operations | As the destination. |
| Catalogs | `biglake` (Google, `gcs` only; live run 2026-11-20), and `rest`: none, bearer or OAuth2 client credentials (body or Basic client authentication), and AWS SigV4 for Glue and Amazon S3 Tables (the second likely unfit, see the Iceberg page). A `rest` catalog takes a namespace of up to 8 dot-separated levels. Every `rest` catalog is Experimental: no run against a real REST catalog is recorded. Recipes: [Iceberg destination](../../compatibility/iceberg-destination.md#catalog-recipes). |
| Required settings | `table: iceberg` and an `iceberg` block with `catalog`, `namespace` and `table` |
| Against a live service | See the live runs recorded in the [Iceberg destination](../../compatibility/iceberg-destination.md) page. |

## See also

- [Iceberg destination](../../compatibility/iceberg-destination.md)
- [gcs](gcs.md)
- [s3](s3.md)
- [azure_blob](azure_blob.md)
