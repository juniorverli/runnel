# ADR-36: Native Manifest Compiler Seam & Sources Layout

- **Status**: Accepted

## Decisions
1. **Inverted Compiler Seam (`36-6`)**: First-party manifests are authored in native `kind: manifest` YAML; Airbyte declarative manifests are compiled/imported into the native IR via `runnel manifest import --from airbyte`.
2. **Sources Layout (`36-8`)**: `sources/` holds declarative API and CDC manifests (`kind: manifest` / `kind: cdc_manifest`) rather than imperative adapter crates.

## Correction, 2026-12-05

Decision 1 describes the target, not what is built. The seam is not inverted yet.

What is built (Phase 1 of `docs/architecture/native-runnel-manifest-migration-2026-11-28.md`, section M3):

- First-party manifests under `sources/` are written in the native format (`api_version: runnel/v1`, `kind: manifest`). Example: `sources/pokeapi/manifest.yaml`.
- `runnel_core::native_manifest::lower` (`runnel/core/src/native_manifest.rs`) validates a native document against `schemas/runnel-manifest.schema.json` and then lowers it into the Airbyte-shaped component graph (`type: DeclarativeSource`, `CheckStream`, `InlineSchemaLoader` and the other CDK component names).
- The loader calls `lower` for a native source (`runnel/core/src/load/source_documents.rs`, `runnel/core/src/load/finalize.rs`). The lowered graph then goes through the same resolution and the same validation against the embedded Airbyte CDK v7.45.0 declarative component schema (`runnel/core/src/components.rs`, `runnel/core/schema/airbyte-cdk-v7.45.0-declarative-component-schema.*`) as an Airbyte manifest.
- `runnel manifest import --from airbyte` converts an Airbyte manifest into a native document (`runnel/cli/src/commands/manifest/import.rs`).

What remains (Phase 2 of the migration note):

- Compile `kind: manifest` straight to the execution plan, with no Airbyte-shaped intermediate graph.
- Remove the embedded CDK schema from `runnel-core`, so that only the converter depends on the Airbyte format.
- `runnel init --openapi` still writes a `type: DeclarativeSource` manifest (`runnel/cli/src/commands/init/openapi.rs`).

Decision 2 is also partly unmet: `sources/` holds `kind: manifest` files and one `kind: postgres` stream file (`sources/postgres/manifest.yaml`). The `kind: cdc_manifest` form was sketched and removed, and no CDC code exists (`docs/roadmap.md`).

The remaining work is planned as the native compiler and converter split; until it lands, a native manifest and an Airbyte manifest share one compiler.
