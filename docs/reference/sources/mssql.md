# SQL Server source

The `mssql` source type reads tables of a SQL Server database. A stream with a `cursor_field` can run `incremental`; with `replication_method: cdc` it reads Change Tracking.

- [Change capture](../change-capture.md): what SQL Server needs for Change Tracking.
- [SQL Server destination](../destinations/mssql.md).
- [Source types](../../compatibility/native-source-families.md): the support boundary and the evidence.

## At a glance

| Fact | mssql |
|---|---|
| Status | Experimental. |
| Cargo feature | `mssql` |
| Sync modes | `full_refresh`; `incremental` when the stream declares a `cursor_field` (or uses change capture). |
| Change capture | Yes. `replication_method: cdc`, by Change Tracking (with `ALLOW_SNAPSHOT_ISOLATION` on). Experimental. |
| What a stream is | One table. |
| Required settings | `host`, `database`. |
| Against a real server | Tested against the SQL Server 2019 engine (Azure SQL Edge) and stand-ins. Change Tracking capture was not run against a real server. |

## Column selection

A stream of the Pipeline can list the columns to read with `columns: [...]`. The list is checked
against the declared schema (`RNL-COLUMNS-UNKNOWN`, `RNL-COLUMNS-KEY-OMITTED`,
`RNL-COLUMNS-INVALID`), the output carries only the listed columns, and the output contract is
unchanged. See [Column selection](postgres.md#column-selection) for the rules and for what the
destination does with a column that is no longer listed.
