# Runnel JSON Schemas

These schemas describe the documents you write, so an editor can validate and complete them. A manifest (`kind: manifest`) describes one HTTP API. A Source document (`kind: source`) binds a `type`, a manifest path, `config`, `secrets` and `network` rules; the `view` and `files` types name their own document, `kind: runnel-view` or `kind: files`, in `manifest`. The [glossary](../docs/reference/glossary.md) gives one term for each concept.

- `runnel-source.schema.json`: a Source document (`kind: source`).
- `runnel-destination.schema.json`: a Destination document (`kind: destination`): the type, the location and the format. It holds nothing that varies by connection.
- `runnel-connection.schema.json`: a Connection document (`kind: connection`). It names itself with `id`. Each item of `streams` may carry the `schema`, `write_mode` and `date_partitioning` the stream is written with; `output` holds what applies to every stream, and is the only place for `prefix`, `table_prefix` and `raw_path`. A stream with no schema in the connection is written with the schema its manifest declares.
- `runnel-manifest.schema.json`: a manifest (`kind: manifest`). It declares only what `runnel validate` accepts: `runnel/core/tests/manifest_schema_coverage.rs` loads a manifest for every enum value and every optional field.
- `runnel-view.schema.json`: the document of a `view` source (`kind: runnel-view`, `api_version: runnel/v1`), which a Source document with `type: view` names in `manifest`; its origin is a GCS bucket or a local directory.
- `ouzel.schema.json`: the `ouzel` key of a Connection document: either the old single block or a map of named stages (`ouzel: {<stage id>: ...}`). A stage names the stream it reads in `input`, writes its own tables under `outputs`, and keeps its own limits; `runnel-connection.schema.json` names the file with a `$ref` to the file next to it. `ouzel validate` is authoritative for it.
- `sluice-stage.schema.json`: the `sluice` key of a Connection document, in the same two forms: a map of named stages, each with `inputs`, `output` (placement and `schema_drift`), `limits` and `outputs.<table>.{sql,primary_key,order_by,schema}`. `sluice validate` is authoritative for it.
- `ouzel-taxonomy.schema.json`: a taxonomy document (`kind: taxonomy`, `api_version: ouzel/v1`), the versioned label set of a classification.
- `runnel-serve.schema.json`: a serve project (`kind: serve`), the Connection documents one `runnel serve --serve-project` hosts and the limits of the process. `runnel validate --serve-project` is authoritative for it.
- `runnel-files.schema.json`: the document of a `files` source (`kind: files`, `api_version: runnel/v1`), which a Source document with `type: files` names in `manifest`; see [files source](../docs/reference/sources/files.md).

## Editor setup

Add a modeline as the first line of a document. The path is relative to the document, so adjust `./` when the document sits at a different depth:

```yaml
# yaml-language-server: $schema=runnel-connection.schema.json
```

Use `runnel-source.schema.json`, `runnel-destination.schema.json` or `runnel-serve.schema.json` for the other files.

The schemas check shape only. `runnel validate` stays authoritative: it checks document links, stream declarations, secrets and the rules of each source and destination type.

## Versioning policy for `api_version`

Proposed policy, not yet decided by the maintainers. Every document carries `api_version`, and the only value today is `runnel/v1`; any other value is refused (`RNL-DOCUMENT-VERSION-INVALID`).

- **Within `runnel/v1`**, a change may only add optional fields, add enum values a reader may ignore, or relax a limit. A document that validated before still validates and keeps its identity hashes.
- **A breaking change** (removing or renaming a field, changing a default, tightening a rule, changing what a field means) needs a new value, `runnel/v2`. It is announced in `CHANGELOG.md` before it ships.
- **The reader of `runnel/v2`** also reads `runnel/v1` for at least one release and says so in `runnel validate`. Write the newer document; the reader accepts the older one until that period ends.
- **A schema file** under `schemas/` is regenerated with the code that reads it and changes in the same commit.
