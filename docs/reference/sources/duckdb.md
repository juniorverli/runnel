# DuckDB source

The `duckdb` source type reads tables of a DuckDB database file. A stream with a `cursor_field` can run `incremental`.

- [DuckDB destination](../destinations/duckdb.md).
- [Source types](../../compatibility/native-source-families.md): the support boundary and the evidence.
- [Build features](../../operations/build-features.md): the pinned DuckDB library.

## At a glance

| Fact | duckdb |
|---|---|
| Status | Tested. |
| Cargo feature | `duckdb` |
| Sync modes | `full_refresh`; `incremental` when the stream declares a `cursor_field`. |
| Change capture | No. |
| What a stream is | One table of a DuckDB file. |
| Required settings | `path`. |
| Against a real server | Runs against a DuckDB file with the pinned library. No service is involved. |

## Column selection

A stream of the Pipeline can list the columns to read with `columns: [...]`. The list is checked
against the declared schema (`RNL-COLUMNS-UNKNOWN`, `RNL-COLUMNS-KEY-OMITTED`,
`RNL-COLUMNS-INVALID`), the output carries only the listed columns, and the output contract is
unchanged. See [Column selection](postgres.md#column-selection) for the rules and for what the
destination does with a column that is no longer listed.
