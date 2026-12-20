# Repository layout

Runnel extracts and loads, Runnel Transform transforms, and Runnel Enrich is planned for enrichment. Product code belongs in its product directory. Shared code belongs in `common/`. Source and destination adapters belong in `adapters/`, cloud providers in `providers/`, and each source and destination type has one YAML reference in `sources/` or `destinations/`. This page records where each part of the repository lives and where parts moved to in the product layout.

## Dependency rule

A product does not depend on another product. Every product depends on `common/`, `sources/` and `destinations/`. The current crate dependencies predate this layout: for example, common crates and Runnel Transform use `runnel-core`, which lives in the `runnel/` product directory. Moving the directories does not change those dependencies; the architecture test in `runnel/cli/tests/architecture.rs` still enforces the crate-level rules listed below.

## Naming rules

1. Use a plural name for a directory that holds one subdirectory per item of the same kind: `sources`, `destinations`, `examples`, `schemas`, `docs`.
2. Use a singular name for one thing: `runnel`, `runnel-transform`, `common`, `deploy`, `dev`.

Name items in kebab-case.

## Top-level directories

| Directory | Contents |
|---|---|
| `runnel/` | The Runnel product: `core`, `cli` (the `runnel` binary), and `ops` (the `runnel-ops` operator binary). |
| `transform/` | The Runnel Transform product: `engine` (the SQL transform library `runnel-transform`) and `cli` (the `runnel-transform` binary, package `runnel-transform-cli`). |
| `enrich/` | The Runnel Enrich product (enrichment): `engine` (the contract library `runnel-enrich`, package `runnel-enrich-engine`: the `enrich` and taxonomy parsers, column naming, digests), `cli` (the `runnel-enrich` binary, package `runnel-enrich-cli`) and `examples/` (a complete example project). |
| `common/` | Code used across products: `http` (the hardened HTTP client), `formats` (Avro, Parquet, dedup and Iceberg encoding), `runtime` (the shared CLI run plumbing and post-commit publication, package `runnel-runtime`), and the Google Cloud pieces that more than one product shares: `gcp-auth` (the ADC token provider, package `runnel-gcp-auth`), `gcs-client` (the Cloud Storage client, package `runnel-gcs-client`), `secret-manager` (Secret Manager, package `runnel-secret-manager`) and `pubsub` (the domain-event publisher, package `runnel-pubsub`). A `common/` crate never depends on a `destinations/` or `sources/` crate; `runtime` alone wires adapters. |
| `sources/` | One YAML reference per source type: `api`, `view`, `sheets`, `postgres`, `files` and `derived`. The reusable API manifest `pokeapi` sits beside them. The adapters that read them live in `adapters/`. See [Adapters, providers and references](#adapters-providers-and-references). |
| `destinations/` | One YAML reference per destination type, each a `destination_manifest`. A type whose Cargo feature the build leaves out fails validation with `RNL-TYPE-NOT-COMPILED`. The writers live in `adapters/` and `providers/`. See [Adapters, providers and references](#adapters-providers-and-references). |
| `adapters/` | One directory per adapter: the source families and destination runtimes that read or write records, such as `postgres`, `mssql`, `runnel-view` and `snowflake`. |
| `providers/` | The cloud-account crates, `aws/`, `azure/` and `gcp/`: credentials, secret resolution and storage clients. They carry no records. Some destination crates still sit here; see [the pending move](#adapters-providers-and-references). |
| `docs/examples/` | Examples under `docs/` (there is no top-level `examples/` directory): one manifest for each streaming form, `streaming-source/`, `streaming-webhook/` and `streaming-grpc/`. They carry placeholder values and are documentation, not runtime configuration. Crate examples live in `runnel/core/examples/` and `enrich/examples/`. |
| `schemas/` | The JSON Schemas of the document kinds. |
| `deploy/` | The `Dockerfile`, the release build script, the provenance records and deployment examples: Cloud Run and Kubernetes manifests, systemd units, orchestrator examples, templates for a separate pipelines repository and one Terraform example module (`deploy/terraform/multi-pipeline/`). The image carries no pipeline configuration; a deployment supplies it at runtime. The examples name no real project or account; the infrastructure of a real deployment lives outside this repository. |
| `docs/` | Operations guides, architecture records, compatibility records and references. |
| `dev/` | Development tooling: `benchmarks/`, `fuzz/`, `tools/` (Rust tooling such as `runnel-ci`) and `scripts/` (shell entry points for CI, image builds and measurements). |

Planning records, dated audits, planning tooling and spikes are kept outside the product repository, as recorded in [D13](product-layout-decisions-2026-11-26.md#d13-planning-records-stay-outside-the-product). The root also holds `Cargo.toml`, `Cargo.lock`, the toolchain pin, `deny.toml`, `.cargo/`, `.github/` and the license and policy files.

Cargo manifests keep their package names. The workspace members and the crate dependency paths point to the locations below.

## Adapters, providers and references

- **Adapter rule.** An adapter reads or writes records. A source family or a destination runtime is an adapter, and each one lives in `adapters/`.
- **Provider rule.** A provider supplies what a cloud account gives, such as credentials, secret resolution or a storage client. It carries no records, and it lives in `providers/`.
- **One-YAML rule.** Every source type and every destination type has exactly one YAML reference, `sources/<type>/manifest.yaml` or `destinations/<type>/manifest.yaml`, database types included. A destination reference is a `destination_manifest`. A source reference is a native manifest (`kind: manifest`) or the document or config its adapter reads. A native manifest for one API, such as `sources/pokeapi/0.1.0/manifest.yaml`, is an instance of the `api` type and needs no type name. A versioned manifest (`api`, `pokeapi`, `gtfs-realtime`) lives in one folder per published version, `sources/<id>/<x.y.z>/manifest.yaml` (with its sidecar files, for `gtfs-realtime` the descriptor), listed with the digest of every file in `sources/index.json`; the rule then holds for the newest version ([versions](../reference/sources/README.md#versions-of-the-official-manifests)). `runnel/core/tests/shipped_sources.rs` and `runnel/cli/tests/destination_contracts.rs` fail when a registered type has no reference, or when a reference names a type the registry lacks.
- **Pending move.** `providers/aws/s3`, `providers/azure/blob`, `providers/gcp/bigquery` and `providers/gcp/gcs` write records, so under the adapter rule they belong in `adapters/`. They stay in `providers/` until after the release candidate.

## Crate categories

Every workspace member, including every tool and benchmark under `dev/`, belongs to one category. The architecture test in `runnel/cli/tests/architecture.rs` lists the members of each category and fails when a new member is not classified, so a new crate is classified in the same change that adds it.

The core, `runnel-core`, is provider-agnostic. It must not depend on an adapter or on a cloud or file-format SDK. The adapters implement external effects, such as the HTTP, cloud storage, Parquet, DuckDB, local directory, files and PostgreSQL adapters. They depend on the core and not on each other, except for the edges recorded with a reason in the test. Two rules keep the Google Cloud crates apart: `runnel-gcs` never depends on `runnel-bigquery`, `runnel-pubsub` or `runnel-sheets`, so a GCS-only build contains none of them, and a `common/` crate (except `runnel-runtime`) never depends on a `destinations/` or `sources/` crate. The shared runtime crate, `runnel-runtime` (`common/runtime`), holds the common CLI run plumbing (logging, limits, resources, secrets/GCS composition, invocation keys, run IDs, result formatting, exit codes, cancellation) and post-commit publication helpers (`events`, Iceberg snapshots, GCS staging/object execution) used by both `runnel` and `runnel-transform-cli`; core and adapters never depend on `runnel-runtime`, and `runnel-runtime` keeps its own `gcp`, `gcs`, `events`, and `iceberg` feature gates so default `runnel` builds never pull Pub/Sub or Iceberg. The composition roots are the `runnel` binary, the `runnel-transform` binary (`runnel-transform-cli`), the `runnel-ops` operator binary, the maintainer tools, and the benchmarks. They wire the adapters together, and nothing depends on them.

The transform crates hold the conversion from raw batches to derived batches. Today the only one is `runnel-transform` (`transform/engine`). A transform crate depends on third-party crates only, never on a workspace crate, so it has no route to the core or to an adapter. Core and adapters never depend on a transform crate. The one composition root that depends on one is `runnel-transform-cli`, the `runnel-transform` binary: `runnel-transform run` reads what Runnel committed, runs the SQL with Runnel Transform, writes the output tables through the core's commit protocol, and publishes any declared Iceberg snapshots (`iceberg` feature) and domain events (`events` feature); `runnel-transform develop` runs one SQL file over a local Parquet file. Neither `runnel-transform-cli` nor `runnel-runtime` ever depends on the `runnel` package (and `runnel-runtime` never depends on `runnel-transform`, `runnel-transform-cli` or DataFusion), and both reach `runnel-http` only behind the opt-in `events` (Pub/Sub) or `iceberg` (Iceberg REST/BigLake) features. The `runnel` package and `runnel-ops` never depend on `runnel-transform`, `runnel-transform-cli` or DataFusion, under any feature set, and `runnel` has no `transform` feature. See [Runnel Transform](../operations/transform.md).

Runnel Enrich follows the same pattern. `runnel-enrich-engine` (`enrich/engine`, the library `runnel-enrich`) is classified with the transform crates for every edge rule: it depends on third-party crates only, core, adapters and the shared runtime never depend on it, and only `runnel-enrich-cli` does. `runnel-enrich-cli` is a composition root. It never depends on the `runnel` package, `runnel-ops`, `runnel-transform`, `runnel-transform-cli` or DataFusion, and none of those depends on a Runnel Enrich crate. Its workspace dependencies are a recorded list in `runnel/cli/tests/architecture.rs`; the edge to `runnel-core` is a recorded exception that the core split removes. The Pipeline document gains an `enrich` key, a map of stages whose own keys the core keeps opaque, and gates like `transform` (a `files` or `runnel-view` source, and not together with `transform`); `runnel` and `runnel-transform` refuse it with `RNL-ENRICH-NOT-IN-RUNNEL`, and `runnel-enrich validate` checks it offline. The `ENR-*` diagnostic codes are registered in `enrich/engine/registry/diagnostics.tsv`.

## Where the names are defined

Every name that carries the product's name is defined once, and the code reads it by path. Two files of `runnel-core` hold them: `runnel/core/src/product.rs` and `runnel/core/src/product/env.rs`. `runnel-core` is the lowest crate that every product crate reaches, so a name defined there needs no copy.

| Name | Defined in |
|---|---|
| The product name, its display name, the directory names of the user configuration and of a project | `product::NAME`, `product::DISPLAY_NAME`, `product::CONFIG_DIRECTORY_NAME`, `product::PROJECT_DIRECTORY` |
| The executables (`runnel`, `runnel-ops`, `runnel-mcp`, `runnel-transform`, `runnel-enrich`) | `product::binary` |
| The environment variable prefix and each variable the product code reads | `product::env` (`PREFIX`, one constant per variable, and `ALL`) |
| The prefix of the diagnostic codes | `product::diagnostic` (a code itself stays a literal: the registry files name it) |
| The telemetry namespace and the service names | `product::telemetry`, `product::binary` (an instrument, span or attribute stays a literal: the guard `runnel/core/tests/telemetry_docs.rs` reads it) |
| The document identifiers `api_version` and the view kind | `product::document` |
| The names of the HTTP headers the product sets and reads | `product::header` |
| The name, title and resource URI scheme of the MCP server | `product::mcp` and the macro `resource_uri!` |

Stored names stay out of these files. A `_runnel_*` column, the `_runnel` hidden area, a `runnel_*` control table, an ownership marker or a hashed identity string sits in users' data and keeps its own definition beside the code that reads it. A crate without a dependency on `runnel-core` (`runnel-gcp-auth`, `runnel-transform`, `runnel-enrich` and the tools of `dev/`) keeps the few names it needs as its own constants.

To add a name, add it to one of the two files and use it by path. `product_names_are_defined_once` in `runnel/cli/tests/architecture.rs` counts the literals that still spell these names in product source, in nine categories, and fails when a count rises above its ceiling or falls below it. A ceiling only goes down: replace a literal by its constant, then lower the ceiling to the number the test prints.

## Unit tests

A unit test of a private item stays compiled inside its crate as a `#[cfg(test)]` module, but its file lives under the crate's `tests/unit/` directory, at the path of the source file it tests. A test for `src/a/b.rs` is `tests/unit/a/b/tests.rs`. The source file declares it with `#[path]`, relative to its own directory:

```rust
#[cfg(test)]
#[path = "../../tests/unit/a/b/tests.rs"]
mod tests;
```

- A file loaded through `#[path]` is treated as a `mod.rs` file. A `mod x;` inside a moved test file therefore needs its own `#[path]`. Its file moves with the test, to the same place relative to it: a child of `tests/unit/a/b/tests.rs` lives in `tests/unit/a/b/tests/x.rs` and is declared with `#[path = "tests/x.rs"]`.
- `include_str!`, `include_bytes!` and fixture paths resolve from the file that contains them. Fixtures under the test's directory move with it.
- An inline `#[cfg(test)] mod tests { ... }` keeps its body in `src/`. When its children are unit-test files, one `#[path]` on the inline module names their directory, for example `#[path = "../tests/unit/tests"]`.
- `src/` holds no `tests.rs`, no `*_tests.rs` file and no `tests/` directory. Integration tests stay in each crate's `tests/` directory.

## Moves

| Previous path | Current path |
|---|---|
| `crates/runnel-core` | `runnel/core` |
| `crates/runnel-cli` | `runnel/cli` |
| `crates/runnel-ops` | `runnel/ops` |
| `crates/runnel-transform` | `transform/engine` |
| `crates/runnel-transform-cli` | `transform/cli` |
| (new) `runnel-enrich-engine` | `enrich/engine` |
| (new) `runnel-enrich-cli` | `enrich/cli` |
| `crates/runnel-http` | `common/http` |
| `crates/runnel-formats` | `common/formats` |
| `crates/runnel-runtime` | `common/runtime` |
| `crates/runnel-gcp` | `destinations/gcp`, then split (below) |
| `destinations/gcp` (package `runnel-gcp`, removed) | `destinations/gcs` (package `runnel-gcs`): the GCS destination, object store, control store, binary transfer and attachment backup |
| the ADC token provider, lazy runtime and loopback endpoint check of `runnel-gcp` | `common/gcp-auth` (package `runnel-gcp-auth`) |
| the Cloud Storage client port and its SDK implementation of `runnel-gcp` | `common/gcs-client` (package `runnel-gcs-client`) |
| Secret Manager and its reference syntax in `runnel-gcp` | `common/secret-manager` (package `runnel-secret-manager`) |
| the Pub/Sub publisher in `runnel-gcp` | `common/pubsub` (package `runnel-pubsub`) |
| the BigQuery modules of `runnel-gcp` | `destinations/bigquery` (package `runnel-bigquery`) |
| the Sheets source in `runnel-gcp` | `sources/sheets` (package `runnel-sheets`) |
| the BigLake catalog client in `runnel-gcp` | `destinations/iceberg`, module `biglake` behind the `biglake` feature |
| `crates/runnel-duckdb` | `destinations/duckdb` |
| `crates/runnel-iceberg` | `destinations/iceberg` |
| `crates/runnel-local` | `destinations/local` |
| `crates/runnel-postgres` | `sources/postgres` alongside its manifest |
| `crates/runnel-view` | `sources/runnel-view` |
| `crates/runnel-files` | `sources/files` |
| `benchmarks/` | `dev/benchmarks/` |
| `fuzz/` | `dev/fuzz/` |
| `tools/` | `dev/tools/` |
| `scripts/` | `dev/scripts/` |
| `runnel.yaml` | Removed. |
| `data/` | Removed; the DuckDB example uses `target/pokeapi.duckdb`. |

There was no root `tests/` directory in the starting tree. Dated architecture records retain the paths they used when written.

## Earlier moves

These moves happened before the product layout.

| Old | New |
|---|---|
| `Dockerfile` | `deploy/Dockerfile` (the build context stays the repository root: `docker build --file deploy/Dockerfile .`) |
| `runnel.postgres.example.yaml` | `examples/postgres/{source,destination,pipeline}.yaml` |
| `pipelines/postgres.example.yaml` | `examples/postgres/pipeline.yaml` |
| `postman/simulations/` | Formerly moved to `sources/fleetio/simulations/`. The simulations have since been removed. |
| `destinations/postgres/destination.yaml` | `examples/postgres/destination.yaml` |
| `runnel.bigquery.example.yaml` | `examples/bigquery/{pipeline,destination}.yaml` |
| `destinations/bigquery/destination.example.yaml` | `examples/bigquery/destination.yaml` |
| (new) | `examples/pokeapi/{source,destination,pipeline}.yaml` |
| (new) | `deploy/example/README.md` |
| `infrastructure/terraform/**` | `runnel-deploy/gcp/**`, in the deployment repository that sits next to this one |
| `pipelines/pokeapi.yaml` | `examples/pokeapi/pipeline.yaml` (single-file fixture under `runnel/core/tests/fixtures/kindless-pokeapi/`) |
| `destinations/gcs/destination.yaml` | `examples/pokeapi/destination.yaml` |
| `destinations/duckdb/pokeapi.yaml` | `examples/pokeapi/destination-duckdb.yaml` |
| The Fleetio example pipelines and destinations, in the two top-level folders | Deleted with their tests. Fleetio is a source, so its example documents are not kept. |
| `sources/fleetio/extraction-plan.json` | Deleted with the Fleetio example documents it described. |
| `.postman/logs/postman-cli.log` | Deleted. `.postman/` is now ignored. |
| Planning records and `reviews/**` | Moved out of the product repository. Reviews and dated audits are kept outside it. |
| `crates/runnel-core/src/parent_batch.rs` and `parent_batch/inventory.rs` | Deleted. No `mod` declaration reached them, so they were never compiled. |

The Fleetio example pipelines and destinations were removed with their tests.
The converted Fleetio source manifest was removed on 2026-12-05 with the rest of the
converted corpus.
