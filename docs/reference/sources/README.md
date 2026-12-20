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
| [`files`](files.md) | Parquet, CSV, JSON, JSONL, Avro, ORC and Excel objects under a local directory, `gs://`, `s3://` or `az://` prefix | `full_refresh`, `incremental` | none | Tested (a local directory, `gs://`); `s3://` and `az://` against emulators only | `files`, with `gcs`, `s3` or `azure` for a store |
| [`view`](view.md) | Another pipeline's committed view; read by `runnel-transform` | `incremental` | none | Tested | `view` |

**Which executable reads a source.** `runnel` reads `api` in the default build. `postgres`, `mysql`, `mssql`, `bigquery`, `duckdb` and `sheets` are optional Cargo features of `runnel`, and a build without one refuses a Pipeline that uses the type with `RNL-TYPE-NOT-COMPILED` ([build features](../../operations/build-features.md)). `files` is an optional Cargo feature of `runnel` too (the default build leaves it out), and with it `runnel` reads `s3://` and `az://` prefixes when the build also has `s3` or `azure` (section Object stores of the `files` page). `files` and `view` are also read by `runnel-transform run`, the separate `runnel-transform` executable, for a Pipeline with a `transform` block; `view` is read by it only, and `runnel` does not read it.

## Versions of the official manifests

An official manifest (`kind: manifest`) is published in versions, and each published version is immutable. The version of a manifest moves independently of the version of Runnel: a new Runnel release does not change a manifest, and a new manifest version needs no release.

```text
sources/
  index.json                    every published version of every versioned id
  <id>/
    README.md                   the versions and what changed in each
    <x.y.z>/manifest.yaml       one published version; never edited after it is published
    <x.y.z>/<sidecar>           the other files of that version, if the manifest needs any
```

`sources/index.json` lists, for each id, its versions with `version`, `min_runnel` (the oldest Runnel that supports it), `date` and `files`: every file of the version as `path` (`<id>/<version>/<name>`, relative to `sources/`) and its own `sha256` (of the bytes of the file). `manifest.yaml` is always one of them. The Gate fails when the index and the files disagree, when a version is listed twice, when a version is not `x.y.z`, when a version folder holds a file the index does not list (or the index lists one that is missing), or when a version published on the base branch was changed or removed. To change a manifest, add a new version folder and a new entry; do not edit a published file.

The versioned ids today are `api` (the reference example of the type), `pokeapi` and `gtfs-realtime`, which is an `api` source whose version holds two files: `manifest.yaml` and its `gtfs-realtime.pb` descriptor. The other folders of `sources/` are references of the other source types (postgres, files and so on), which have no version of their own and are not in the index.

`runnel source list` shows the versions the binary knows (`available`, and `versions` with `--json`) without a network. `runnel source pull <id>[@<version>]` downloads every file of one version into the bundle from the `main` branch of the public repository (so a new version reaches a running binary without a Runnel release; the version a binary takes by default is the newest whose `min_runnel` it meets), checks each file's SHA-256 against the index before writing any, and refuses to replace a file of the bundle without `--replace`; see the [CLI reference](../cli.md#runnel-source-pull). The binary ships the newest version of each id it embeds (`sources/image-manifest-allowlist.sha256`), so a bundle made by `pipeline create` starts from that version.
