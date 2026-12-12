# Product layout and configuration boundaries

This page summarizes the structural rules that the repository layout, configuration loader, and architecture tests enforce today. For the full directory map and crate dependency graph, see [Repository layout](repository-layout.md).

## D1. Product code lives in its product directory

Runnel, Runnel Transform, and Runnel Enrich are separate products under `runnel/`, `transform/`, and `enrich/`. Each product keeps its engine/core crate and CLI composition root inside its own directory (`runnel/core`, `runnel/cli`, `runnel/ops`, `runnel/mcp`, `runnel/airbyte`; `transform/engine`, `transform/cli`; `enrich/engine`, `enrich/cli`).

## D2. Shared crates live in `common/`

Cross-product crates live under `common/`: `common/http` (`runnel-http`), `common/formats` (`runnel-formats`), `common/object-store`, and `common/runtime` (`runnel-runtime`). Cloud-provider credentials, secret backends, and cloud SDK clients live under `providers/` (`providers/aws/`, `providers/azure/`, `providers/gcp/`). A `common/` crate never depends on an adapter crate; `runnel-runtime` is the shared composition helper. Enforced by `runnel/cli/tests/architecture.rs`.

## D3. Adapters and YAML references are separated

Source families and destination runtimes live as Rust crates under `adapters/` (with cloud-coupled writers still under `providers/` pending relocation; see [Repository layout](repository-layout.md#adapters-providers-and-references)). Each source and destination type has one YAML reference under `sources/<type>/manifest.yaml` or `destinations/<type>/manifest.yaml`, alongside reusable API manifests such as `sources/pokeapi/manifest.yaml`.

## D4. The destination hidden area has three roots: `staging/`, `control/`, and `config/`

Under a destination's `[<prefix>/]_runnel/` directory (`runnel/core/src/commit/hidden_area.rs`), only three root directories exist:

- `staging/` — uncommitted and committed staged data parts;
- `control/` — commit pointers, leases, run records, outcomes, maintenance records, raw-folder owners, and Runnel Enrich control records;
- `config/` — operator-published configuration bundles.

Published reader-facing data lives beside `_runnel/` under `[<prefix>/]raw/`.

## D5. Configuration lives outside the container image

The container image ships no connections. Operators publish configuration bundles under `_runnel/config/` or resolve them locally from `$RUNNEL_CONFIG_DIR`, `$XDG_CONFIG_HOME/runnel`, or `~/.config/runnel` (`runnel/cli/src/commands/config_dir.rs`), mirroring the bucket layout (`config/{connections,sources,destinations,manifests}` and `control/`).

## D6. Connections reference manifests by ID

A Connection document (`api_version: runnel/v1`, `kind: connection`) carries inline `source:` and `destination:` blocks that name a source manifest ID (resolved under `<bundle>/manifests/<id>/manifest.yaml`) and a destination manifest ID (resolved from the catalog compiled into the binary), together with connection-specific values and secret references (`runnel/core/src/load/connection_document.rs`). Legacy linked three-document configurations (`source`, `destination`, `connection`) remain readable during migration and merge into the same internal shape before validation and digest computation.

## D7. Connection-owned destination settings live in the Connection document

Fields that describe what one connection writes and where below a destination live on the Connection document's `output` block (and per-stream overrides in `streams`), never on a reusable Destination document. `CONNECTION_OWNED_DESTINATION_FIELDS` (`runnel/core/src/documents.rs`) lists: `write_mode`, `schema`, `stream_schemas`, `stream_overrides`, `date_partitioning`, `events`, `prefix`, `table_prefix`, and `raw_path`.

## D8. Source network policy stays with source configuration

Transport allow-lists (`network` on a Source document or inline `source` block) stay attached to the source configuration so read-only commands (`read`, `check`, `dry-run`, `discover`) enforce the same egress and TLS policy without requiring a full destination setup.

## D9. Shipped manifests vs. operator bundles

Built-in destination manifests ship compiled into the binary catalog; reusable source manifests live in `<bundle>/manifests/<id>/manifest.yaml` (or are shipped under `sources/`). The older `official:` URI prefix is retired (`runnel/core/src/load/connection_document.rs`).

## D10. Single-connection CLI selection

`runnel` operates on Connection documents via `--connection <selector>` (or a serve project via `--serve-project`). Combined legacy triple flags (`--source` + `--connection` + `--destination`) and `--project` are not part of the `runnel` CLI.

## D11. Minimal default features; adapters are opt-in

`runnel/cli/Cargo.toml` enables `default = ["http", "gcs", "localfs", "secrets"]`. Additional sources, destinations, and telemetry backends (`s3`, `azure`, `bigquery`, `databricks`, `postgres`, `postgres-iam`, `mysql`, `mssql`, `duckdb`, `sheets`, `view`, `iceberg`, `events`, `otel`, `otel-otlp`) are opt-in Cargo features; a cloud-free local profile compiles with `--no-default-features --features local`.

## D12. Provider-neutral core

`runnel-core` depends on no cloud SDK, database driver, or file-format adapter and names no provider outside recorded exceptions. Crate boundaries and neutral-crate guards are enforced by `runnel/cli/tests/architecture.rs`.

## D13. Planning records stay outside the product

Planning documents, internal audits, research spikes, and planning tooling are kept outside the public repository. `runnel/cli/tests/repository_hygiene.rs` fails if any tracked path starts with `_bmad` or `spikes/`, or contains internal planning labels. Product references, operations guides, and architecture notes stay with the code; see [Repository layout](repository-layout.md).
