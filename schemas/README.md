# Runnel JSON Schemas

These schemas describe the documents you write, so an editor can validate and complete them. A manifest (`kind: manifest`) describes one HTTP API. A Connection (`kind: connection`) holds the `source` block, which names a manifest of the bundle and binds its `config`, `secrets` and `network` rules, and the `destination` block, which names a destination type and binds its `config` and `secrets`; a `files` or `view` source names its own manifest document, `kind: files` or `kind: runnel-view`. The [glossary](../docs/reference/glossary.md) gives one term for each concept.

- `runnel-connection.schema.json`: a Connection document (`kind: connection`). It names itself with `id`, and holds the inline `source` and `destination` blocks. Each item of `streams` may carry the `schema`, `write_mode` and `date_partitioning` the stream is written with; `output` holds what applies to every stream, and is the only place for `prefix`, `table_prefix` and `raw_path`. A stream with no schema in the connection is written with the schema its manifest declares.
- `runnel-manifest.schema.json`: a manifest (`kind: manifest`). It declares only what `runnel validate` accepts: `runnel/core/tests/manifest_schema_coverage.rs` loads a manifest for every enum value and every optional field.
- `runnel-destination-manifest.schema.json`: the file of one destination type (`kind: destination_manifest`), embedded in the binary: what the type accepts in `destination.config` and `destination.secrets`.
- `runnel-view.schema.json`: the document of a `view` source (`kind: runnel-view`, `api_version: runnel/v1`), which the `source.manifest` of a Connection names; its origin is a GCS bucket or a local directory.
- `enrich.schema.json`: the `enrich` key of a Connection document: either the old single block or a map of named stages (`enrich: {<stage id>: ...}`). A stage names the stream it reads in `input`, writes its own tables under `outputs`, and keeps its own limits; `runnel-connection.schema.json` names the file with a `$ref` to the file next to it. `runnel-enrich validate` is authoritative for it.
- `transform-stage.schema.json`: the `transform` key of a Connection document, in the same two forms: a map of named stages, each with `inputs`, `output` (placement and `schema_drift`), `limits` and `outputs.<table>.{sql,primary_key,order_by,schema}`. `runnel-transform validate` is authoritative for it.
- `enrich-taxonomy.schema.json`: a taxonomy document (`kind: taxonomy`, `api_version: enrich/v1`), the versioned label set of a classification.
- `runnel-serve.schema.json`: a serve project (`kind: serve`), the Connection documents one `runnel serve --serve-project` hosts and the limits of the process. `runnel validate --serve-project` is authoritative for it.
- `runnel-files.schema.json`: the document of a `files` source (`kind: files`, `api_version: runnel/v1`), which the `source.manifest` of a Connection names; see [files source](../docs/reference/sources/files.md).

## Editor setup

Add a modeline as the first line of a document. The path is relative to the document, so adjust `./` when the document sits at a different depth:

```yaml
# yaml-language-server: $schema=runnel-connection.schema.json
```

Use `runnel-manifest.schema.json`, `runnel-files.schema.json`, `runnel-view.schema.json` or `runnel-serve.schema.json` for the other files.

The schemas check shape only. `runnel validate` stays authoritative: it checks document links, stream declarations, secrets and the rules of each source and destination type.

## Versioning policy for `api_version`

Proposed policy, not yet decided by the maintainers. Every document carries `api_version`, and the only value today is `runnel/v1`; any other value is refused (`RNL-DOCUMENT-VERSION-INVALID`).

- **Within `runnel/v1`**, a change may only add optional fields, add enum values a reader may ignore, or relax a limit. A document that validated before still validates and keeps its identity hashes.
- **A breaking change** (removing or renaming a field, changing a default, tightening a rule, changing what a field means) needs a new value, `runnel/v2`. It is announced in `CHANGELOG.md` before it ships.
- **The reader of `runnel/v2`** also reads `runnel/v1` for at least one release and says so in `runnel validate`. Write the newer document; the reader accepts the older one until that period ends.
- **A schema file** under `schemas/` is regenerated with the code that reads it and changes in the same commit.
