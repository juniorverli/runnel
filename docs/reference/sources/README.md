# Source types

One page per source type. Each page opens with the same fact table. The legend is the one of the [README](../../../README.md#what-is-supported): **Tested** ran in this repository's tests against the real engine or service, **Emulator-tested** ran end to end against a local emulator only, **Experimental** is implemented and tested against stand-ins.

Incremental reads need a cursor: a stream declares a `cursor_field`, or a database source reads its change log with `replication_method: cdc` ([change capture](../change-capture.md)).

| Type | Reads | Sync modes | Change capture | Status | Feature |
|---|---|---|---|---|---|
| [`api`](api.md) | An HTTP API described by a manifest | `full_refresh`, `incremental` (cursor) | none | Tested | `http` (default) |
| [`gtfs-realtime`](gtfs-realtime.md) | GTFS Realtime feeds (vehicle positions, trip updates, alerts); a shipped `api` manifest | `full_refresh`, `incremental` (header time) | none | Experimental | `protobuf` |
| [`postgres`](postgres.md) | Tables | `full_refresh`, `incremental` (cursor) | logical replication: Experimental | Tested | `postgres` |
| [`mysql`](mysql.md) | Tables | `full_refresh`, `incremental` (cursor) | binlog: Experimental | Tested (one live test) | `mysql` |
| [`mssql`](mssql.md) | Tables | `full_refresh`, `incremental` (cursor) | Change Tracking: Experimental | Experimental | `mssql` |
| [`bigquery`](bigquery.md) | Tables | `full_refresh`, `incremental` (cursor) | `CHANGES()`: Experimental | Experimental | `bigquery` |
| [`duckdb`](duckdb.md) | Tables of a DuckDB file | `full_refresh`, `incremental` (cursor) | none | Tested | `duckdb` |
| [`sheets`](sheets.md) | One spreadsheet, one stream per tab, read-only | `full_refresh` | none | Experimental | `sheets` |
| [`files`](files.md) | Parquet, CSV, JSON, JSONL, Avro, ORC and Excel objects; read by `runnel-transform` | `full_refresh`, `incremental` | none | Tested | `files` |
| [`view`](view.md) | Another pipeline's committed view; read by `runnel-transform` | `incremental` | none | Tested | `view` |

**Which executable reads a source.** `runnel` reads `api` in the default build. `postgres`, `mysql`, `mssql`, `bigquery`, `duckdb` and `sheets` are optional Cargo features of `runnel`, and a build without one refuses a Pipeline that uses the type with `RNL-TYPE-NOT-COMPILED` ([build features](../../operations/build-features.md)). `files` and `view` are read by `runnel-transform run`, the separate `runnel-transform` executable, for a Pipeline with a `transform` block; `runnel` does not read them.
