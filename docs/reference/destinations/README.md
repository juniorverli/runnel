# Destination types

One page per destination type. Each page opens with the same fact table. The legend is the one of the [README](../../../README.md#what-is-supported). `runnel validate` refuses any pair of sync mode and write mode that a destination does not list, with `RNL-SYNC-DESTINATION-INCOMPATIBLE`. Table and file destinations write the typed fields of each stream, the whole record as JSON and the control columns of the [output contract](../output-contract.md); Sheets, Pub/Sub and `devnull` store them differently.

| Type | Kind | Full refresh modes | Incremental modes | Deduplication | Formats | Status | Feature |
|---|---|---|---|---|---|---|---|
| [`gcs`](gcs.md) | Object store | `append`, `overwrite`, `overwrite_deduped` | `append`, `append_deduped` | Yes | `parquet`, `avro`, `csv`, `orc` | Tested | `gcs` (default build) |
| [`local`](local.md) | Directory | `append`, `overwrite`, `overwrite_deduped` | `append`, `append_deduped` | Yes | `parquet`, `avro`, `csv`, `orc` | Tested | `localfs` (default build) |
| [`s3`](s3.md) | Object store | `append`, `overwrite`, `overwrite_deduped` | `append`, `append_deduped` | Yes | `avro`, `parquet` | Emulator-tested | `s3` |
| [`azure_blob`](azure_blob.md) | Object store | `append`, `overwrite`, `overwrite_deduped` | `append`, `append_deduped` | Yes | `avro`, `parquet` | Emulator-tested | `azure` |
| [`bigquery`](bigquery.md) | Warehouse | `append`, `overwrite`, `overwrite_deduped` | `append`, `append_deduped` | Yes, in the warehouse | `parquet`, `jsonl`, `avro` | Tested | `bigquery` |
| [`duckdb`](duckdb.md) | Database file | `append`, `overwrite`, `overwrite_deduped` | `append`, `append_deduped` | Yes, in the database | `parquet`, `jsonl` | Tested | `duckdb` |
| [`iceberg`](iceberg.md) | Table format (option of `gcs`) | as `gcs` | as `gcs` | As `gcs` | `parquet` | Experimental | `iceberg`, with a `gcs` destination that sets `table: iceberg` |
| [`devnull`](devnull.md) | Discard | `append`, `overwrite`, `overwrite_deduped` | none | Accepted, nothing stored | none | Tested | Always compiled |
| [`postgres`](postgres.md) | Database | `append`, `overwrite`, `overwrite_deduped` | `append`, `append_deduped` | Yes, in the database | none | Tested against PostgreSQL 17 | `postgres-destination` |
| [`mysql`](mysql.md) | Database | `append`, `overwrite`, `overwrite_deduped` | `append`, `append_deduped` | Yes, in the database | none | Tested against MySQL 8.4 | `mysql` |
| [`mssql`](mssql.md) | Database | `append`, `overwrite`, `overwrite_deduped` | `append`, `append_deduped` | Yes, in the database | none | Tested against the SQL Server 2019 engine (Azure SQL Edge) | `mssql` |
| [`databricks`](databricks.md) | Warehouse | `append`, `overwrite`, `overwrite_deduped` | `append`, `append_deduped` | Yes, in the warehouse | none | Experimental | `databricks` |
| [`clickhouse`](clickhouse.md) | Database | `append`, `overwrite`, `overwrite_deduped` | `append` | `overwrite_deduped` only | none | Experimental | `clickhouse` |
| [`snowflake`](snowflake.md) | Warehouse | `append`, `overwrite` | `append` | No | none | Experimental | `snowflake` |
| [`redshift`](redshift.md) | Warehouse | `append`, `overwrite` | `append` | No | none | Experimental | `redshift` |
| [`sheets`](sheets.md) | Spreadsheet | `append`, `overwrite` | `append` (needs a `control` location) | No | none | Experimental | `sheets` |
| [`pubsub`](pubsub.md) | Message topic | `append` | `append` (needs a `control` location) | No | none | Experimental | `pubsub` |
