# BigQuery source

The `bigquery` source type reads tables of a BigQuery dataset. A stream with a `cursor_field` can run `incremental`; with `replication_method: cdc` it reads `CHANGES()` intervals.

- [Change capture](../change-capture.md): the table option and the time-travel window BigQuery needs.
- [BigQuery destination](../destinations/bigquery.md).
- [Source types](../../compatibility/native-source-families.md): the support boundary and the evidence.

## At a glance

| Fact | bigquery |
|---|---|
| Status | Experimental. |
| Cargo feature | `bigquery` |
| Sync modes | `full_refresh`; `incremental` when the stream declares a `cursor_field` (or uses change capture). |
| Change capture | Yes. `replication_method: cdc`, by `CHANGES()` (table option `enable_change_history`). Experimental. |
| What a stream is | One table. |
| Required settings | `project`, `dataset`. |
| Against a real server | Tested against stand-ins. Not run against the live service in this repository's tests. |

## Column selection

A stream of the Pipeline can list the columns to read with `columns: [...]`. The list is checked
against the declared schema (`RNL-COLUMNS-UNKNOWN`, `RNL-COLUMNS-KEY-OMITTED`,
`RNL-COLUMNS-INVALID`), the output carries only the listed columns, and the output contract is
unchanged. See [Column selection](postgres.md#column-selection) for the rules and for what the
destination does with a column that is no longer listed.
