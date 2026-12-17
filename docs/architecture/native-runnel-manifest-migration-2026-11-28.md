# Native Runnel manifest (`api_version: runnel/v1`, `kind: manifest`)

Runnel's native HTTP source manifest format uses the same `api_version: runnel/v1` envelope, `snake_case` keys, and published JSON Schema conventions as the rest of Runnel's configuration documents (`pipeline`, `source`, `destination`, `serve`). Its schema lives at `schemas/runnel-manifest.schema.json`, and its field reference is [Runnel manifest reference](../reference/runnel-manifest.md).

## Format overview

A `kind: manifest` document defines top-level defaults (`base_url`, `auth`, `headers`, `retry`, `api_budget`, `config_schema`) that streams inherit unless overridden, with MiniJinja expressions (`{{ config.page_size }}`, `{{ stream_interval.start_time }}`) evaluated by Runnel's bounded template engine.

Minimal example (from `sources/pokeapi/manifest.yaml`):

```yaml
api_version: runnel/v1
kind: manifest
id: pokeapi
version: 0.1.0
config_schema:
  type: object
  additionalProperties: false
  properties:
    page_size:
      type: integer
      minimum: 1
      maximum: 1000
      default: 200
base_url: https://pokeapi.co/api/v2/
auth:
  type: none
streams:
  - name: pokemon
    path: pokemon
    method: GET
    records_path: [results]
    pagination:
      type: offset
      page_size: "{{ config.page_size }}"
      offset_param: offset
      limit_param: limit
    schema:
      type: object
      properties:
        name: { type: string }
        url: { type: string, format: uri }
      required: [name, url]
```

## Loading and auto-detection

A Pipeline document's `source` block names a manifest by ID (resolved under `<bundle>/manifests/<id>/manifest.yaml`) or path, and the loader auto-detects whether the file is a native `api_version: runnel/v1` + `kind: manifest` document. First-party HTTP source manifests under `sources/` (such as `sources/pokeapi/manifest.yaml`) are authored in `kind: manifest`.

## Compiler seam (M3)

Native manifests compile through a two-stage strategy (see also [ADR-36](../decisions/ADR-36-native-compiler-and-layout.md)):

- **Current implementation (Phase 1 — lowering seam):** `runnel_core::native_manifest::lower` (`runnel/core/src/native_manifest.rs`) validates a `kind: manifest` document against `schemas/runnel-manifest.schema.json` and lowers it into the declarative component graph validated against the embedded component schema (`runnel/core/src/components.rs`). From there, one resolver, validator, and `ExecutionPlan` compiler follow.
- **Planned follow-up (Phase 2 — direct compilation):** compile `kind: manifest` directly to `ExecutionPlan` without an intermediate component graph. This phase is not yet implemented.

## CLI authoring tools

- `runnel manifest infer-schema` infers stream JSON Schemas from a bounded sample read and writes them to the manifest.
- `runnel manifest detect-pagination` probes pagination with bounded `GET`-only requests and writes the detected configuration to the manifest.
- `runnel pipeline create` generates a Pipeline document referencing a source manifest and destination manifest by ID.

## Compatibility and limits

- **Runtime capability boundary:** because Phase 1 lowers `kind: manifest` into the engine's component model, every native manifest executes within the supported component subset documented in [Native manifest coverage](../reference/native-manifest-coverage.md).
- **Non-HTTP sources:** `kind: manifest` covers HTTP API sources only; relational (`sources/postgres`), view (`sources/view`), files (`sources/files`), and Sheets (`sources/sheets`) sources use their own adapter contracts.

## Internal component model

A native manifest is lowered into an internal component graph before it is compiled, and that graph derives from the declarative component model of the Airbyte CDK at the pinned release (MIT licence; the notice is in [third-party notices](../compatibility/THIRD_PARTY_NOTICES.md)). The graph is an implementation detail of the engine: its component names are not part of the manifest contract.
