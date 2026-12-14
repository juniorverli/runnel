# Destination types

One page per destination type. Each page opens with the same fact table. The legend is the one of the [README](../../../README.md#what-is-supported): **Evidence** says what the tests ran against, and **Stability** says whether the destination may change. They are two facts. A destination with no run against a real service or an emulator in this repository's tests is **Experimental**, and `runnel validate` prints a notice, not a failure, for a Pipeline that uses one. `runnel validate` refuses any pair of sync mode and write mode that a destination does not list, with `RNL-SYNC-DESTINATION-INCOMPATIBLE`. Table and file destinations write the typed fields of each stream, the whole record as JSON and the control columns of the [output contract](../output-contract.md); Sheets, Pub/Sub and `devnull` store them differently.

| Type | Kind | Full refresh modes | Incremental modes | Deduplication | Formats | Evidence | Stability | Feature |
|---|---|---|---|---|---|---|---|---|
| [`gcs`](gcs.md) | Object store | `append`, `overwrite`, `overwrite_deduped` | `append`, `append_deduped` | Yes | `parquet`, `avro`, `csv`, `orc` | Tested | Stable | `gcs` (default build) |
| [`local`](local.md) | Directory | `append`, `overwrite`, `overwrite_deduped` | `append`, `append_deduped` | Yes | `parquet`, `avro`, `csv`, `orc` | Tested | Stable | `localfs` (default build) |
| [`s3`](s3.md) | Object store | `append`, `overwrite`, `overwrite_deduped` | `append`, `append_deduped` | Yes | `avro`, `parquet` | Emulator-tested | Stable | `s3` |
| [`azure_blob`](azure_blob.md) | Object store | `append`, `overwrite`, `overwrite_deduped` | `append`, `append_deduped` | Yes | `avro`, `parquet` | Emulator-tested | Stable | `azure` |
| [`bigquery`](bigquery.md) | Warehouse | `append`, `overwrite`, `overwrite_deduped` | `append`, `append_deduped` | Yes, in the warehouse | `parquet`, `jsonl`, `avro` | Tested | Stable | `bigquery` |
| [`duckdb`](duckdb.md) | Database file | `append`, `overwrite`, `overwrite_deduped` | `append`, `append_deduped` | Yes, in the database | `parquet`, `jsonl` | Tested | Stable | `duckdb` |
| [`iceberg`](iceberg.md) | Table format (option of `gcs`, `s3` or `azure_blob`) | as the destination | as the destination | As the destination | `parquet` | Live runs recorded | Experimental | `iceberg-rest`, `biglake` or `iceberg`, with a `gcs`, `s3` or `azure_blob` destination that sets `table: iceberg` |
| [`devnull`](devnull.md) | Discard | `append`, `overwrite`, `overwrite_deduped` | none | Accepted, nothing stored | none | Tested | Stable | Always compiled |
| [`postgres`](postgres.md) | Database | `append`, `overwrite`, `overwrite_deduped` | `append`, `append_deduped` | Yes, in the database | none | Tested against PostgreSQL 17 | Stable | `postgres-destination` |
| [`mysql`](mysql.md) | Database | `append`, `overwrite`, `overwrite_deduped` | `append`, `append_deduped` | Yes, in the database | none | Tested against MySQL 8.4 | Stable | `mysql` |
| [`mssql`](mssql.md) | Database | `append`, `overwrite`, `overwrite_deduped` | `append`, `append_deduped` | Yes, in the database | none | Tested against the SQL Server 2019 engine (Azure SQL Edge) | Stable | `mssql` |
| [`databricks`](databricks.md) | Warehouse | `append`, `overwrite`, `overwrite_deduped` | `append`, `append_deduped` | Yes, in the warehouse | none | Stand-ins only; never run against a workspace | Experimental | `databricks` |
| [`clickhouse`](clickhouse.md) | Database | `append`, `overwrite`, `overwrite_deduped` | `append` | `overwrite_deduped` only | none | Stand-ins only; not run against a server | Experimental | `clickhouse` |
| [`snowflake`](snowflake.md) | Warehouse | `append`, `overwrite` | `append` | No | none | Stand-ins only; never run against an account | Experimental | `snowflake` |
| [`redshift`](redshift.md) | Warehouse | `append`, `overwrite` | `append` | No | none | Stand-ins only; never run against a cluster | Experimental | `redshift` |
| [`sheets`](sheets.md) | Spreadsheet | `append`, `overwrite` | `append` (needs a `control` location) | No | none | Stand-ins only; not run against the live service | Experimental | `sheets` |
| [`pubsub`](pubsub.md) | Message topic | `append` | `append` (needs a `control` location) | No | none | Stand-ins only; not run against the live service | Experimental | `pubsub` |
| [`kafka`](kafka.md) | Message topic | `append` | `append` (needs a `control` location) | No | none | Stand-ins only; not run against a broker | Experimental | `kafka` |
