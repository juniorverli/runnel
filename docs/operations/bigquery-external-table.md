# Read the raw prefix of a `gcs` destination with BigQuery

A `gcs` destination with `layout: flat_parts` copies each committed view to a stable prefix, so a BigQuery external table can read it without Iceberg. This page records the setup. The design and the live proof of 2026-11-20 are in the [architecture note](../architecture/bigquery-readable-raw-layout-2026-11-20.md).

## What the layout gives a reader

- After the commit pointer moves, Runnel copies the committed objects to `<prefix>/raw/<raw_path>/<raw_name>/part-NNNNNNNN.<ext>`. With `date_partitioning` the parts sit under `dt=YYYY-MM-DD/`.
- `raw_path` is a destination field and defaults to the pipeline ID. `raw_name` is a field of the stream entry and defaults to the stream name.
- With `empty_part: true` and `format: parquet`, a stream that commits an empty view still has one zero-row Parquet part, so an external table always matches a file.
- `flat_parts` exists on `gcs` only. It is refused together with `table: iceberg` (`RNL-DESTINATION-LAYOUT-WITH-ICEBERG`). `s3` and `azure_blob` have no such layout, so a plain external table over their output is not possible; use the [Iceberg destination](../compatibility/iceberg-destination.md) there.

## The table

A plain table over every part of one stream:

```sql
CREATE OR REPLACE EXTERNAL TABLE `PROJECT.DATASET.TABLE`
OPTIONS (format = 'PARQUET',
         uris = ['gs://BUCKET/PREFIX/raw/RAW_PATH/RAW_NAME/*']);
```

With `date_partitioning`, a Hive-partitioned table that prunes by day:

```sql
CREATE OR REPLACE EXTERNAL TABLE `PROJECT.DATASET.TABLE_BY_DAY`
WITH PARTITION COLUMNS (dt DATE)
OPTIONS (format = 'PARQUET',
         uris = ['gs://BUCKET/PREFIX/raw/RAW_PATH/RAW_NAME/*'],
         hive_partition_uri_prefix = 'gs://BUCKET/PREFIX/raw/RAW_PATH/RAW_NAME',
         require_hive_partition_filter = true);
```

Parquet carries its own schema, and BigQuery reads the schema of one file. After an additive schema change of the stream, recreate the table or declare the schema.

## Read the committed view

The files under `raw/` are the committed view, but the commit pointer, not the prefix, is the authority.

- A reader that globs `raw/` during publication can see a partial copy.
- During an `overwrite`, Runnel copies the new parts before it removes the superseded ones, so a reader can see both generations until the removal completes. A stopped copy leaves that state until a later successful run publishes the view again.
- The `raw/` prefix trails the pointer. A run that succeeded can have a copy pending: the run logs `runnel_flat_parts_publication_pending` and adds an entry to `publication_warnings` in its result.
- The control columns `_runnel_extracted_at`, `_runnel_generation_id` and `_runnel_raw_id` are in the files. To read one version of each record, order by the cursor field first, then `_runnel_extracted_at`.

A table that must never show a partial view is an [Iceberg table](../compatibility/iceberg-destination.md): the snapshot is the commit.
