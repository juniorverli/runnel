# Runnel Documentation

Every page under `docs/` is linked once on this page, by topic. A test (`docs_index.rs`) fails when a page is missing, linked twice or no longer exists. The pages of one source type or one destination type are listed by the two index pages that the Reference section links, and each of those links its own pages once. What changed in each release is in the [changelog](../CHANGELOG.md); the project [README](../README.md) is the short path.

## Run

- [Run locally without a cloud account](operations/run-locally.md): a local directory destination, a Runnel Transform stage over it, and `runnel-ops export`. The [CLI reference](reference/cli.md#runnel-pipeline-create) has the flags of `pipeline create`, and the [PokeAPI source manifest](../sources/pokeapi/0.1.0/manifest.yaml) is the manifest it uses.
- [Discover and select streams from the terminal](operations/stream-selection.md)
- [Create a connector from documentation](operations/connector-from-documentation.md)
- [Run status and Cloud Run logs](operations/run-status-and-logs.md)
- [Runnel Transform](operations/transform.md) and [Runnel Enrich](operations/enrich.md): the companion tools that read what Runnel committed.
- [Windows operator commands](reference/windows-ops.md) for native PowerShell.

## Deploy

- [Deployment contract](operations/deployment-contract.md): what a deployment must set and what the runtime reads, including how to resolve and verify a release image and how to schedule a transform or enrich job.
- [External configuration](operations/runnel-config-outside-image.md): the pipeline bundle outside the image.
- [Cloud Run scheduling](operations/cloud-run-scheduling.md) and its [benchmark](operations/cloud-run-benchmark.md)
- [Kubernetes deployment](operations/kubernetes.md)
- [Docker Compose](operations/docker-compose.md)
- [Scheduling on AWS](operations/aws-scheduling.md) (documented from the contract, not run)
- [Compute Engine VM runbook](reference/gce-vm-runbook.md) for scheduled runs with systemd.
- [Orchestrators](operations/orchestrators.md): Airflow, Dagster, Prefect, Kestra, Argo, GitHub Actions and Google Workflows.
- [Short intervals, streaming reads and chaining](operations/near-real-time.md)
- [Build features](operations/build-features.md): build only the adapters a deployment uses.
- [Memory sizing](operations/memory-sizing.md)
- [Egress](operations/egress.md) and [mutual TLS](operations/mutual-tls.md)
- [Coordinating rotating OAuth credentials](operations/oauth-rotation.md)
- [Shared request budgets](operations/shared-request-budgets.md)
- [Binding an incremental cursor to a source](operations/source-identity.md)

## Operate

- [Upgrading](operations/upgrading.md): what each version from 0.1.0 to 0.1.11 asks of an operator, the contract version 3 migration and its limits, and what a rollback can and cannot do.
- [Observability with OpenTelemetry](operations/observability.md)
- [MCP server](operations/mcp.md) and [MCP client recipes](operations/mcp-clients.md)
- [Automatic maintenance](operations/automatic-maintenance.md) and the [commit pointer archive](operations/commit-pointer-archive.md)
- [Repartitioning committed objects](operations/repartition.md)
- [Recovering asynchronous source jobs](operations/async-source-jobs.md)
- [Backup observed attachment bytes](operations/attachment-backup.md)
- [Destination operation capabilities](operations/destination-capabilities.md)
- [Claim cost as terminal history grows](operations/commit-history-claim-scaling.md)
- [Read the raw prefix of a `gcs` destination with BigQuery](operations/bigquery-external-table.md) and the [BigQuery migration guide](operations/bigquery-migration.md)

## Release and maintenance

- [Release](operations/release.md), the [release image and binaries](operations/release-image.md), [release numbers](operations/release-numbers.md) and the [release sweep](operations/release-sweep.md)
- [Release and upgrades runbook](operations/release-and-upgrades-runbook.md): the maintainers' checklist (fork dry run, dependency and toolchain moves), not the operator upgrade path.
- [CI API replay and cloud release smoke](operations/ci-and-release-smoke.md)
- [Supply-chain checks](operations/supply-chain.md)
- [Runnel validation language and release readiness](operations/tooling-policy.md)

## Reference

- [Reference index](reference/README.md): one canonical reference per topic. Start with the [glossary](reference/glossary.md), the [output contract](reference/output-contract.md), the [manifest reference](reference/runnel-manifest.md) and the [diagnostic codes](reference/diagnostics.md).
- [Delivery guarantees](reference/delivery-guarantees.md) and the [evidence per destination](reference/evidence.md)
- [Native manifest coverage](reference/native-manifest-coverage.md) and [source conformance](reference/source-conformance.md)
- [Source types](reference/sources/README.md) and [destination types](reference/destinations/README.md): one page per type, with a comparison table. [Source execution](source-execution.md) describes how a run reads and [destination events](destination-events.md) what a committed run can publish.
- [Repair a stream's history](reference/repair.md) and its [state contract](reference/repair-state.md)
- [Data-quality checks](reference/quality-checks.md), [schema drift and typed columns](reference/schema-drift.md) and [change capture](reference/change-capture.md)
- Streaming reads (all experimental): [streaming HTTP sources](streaming-sources.md), [webhook streams](reference/streaming-webhooks.md) and [gRPC server streaming](reference/streaming-grpc.md)

## Compatibility

- [Destination output contract: sync modes, typing and formats](compatibility/destination-output-contract.md)
- [Iceberg destination](compatibility/iceberg-destination.md)
- [Native source-family coverage](compatibility/native-source-families.md)
- [Source HTTP error conformance](compatibility/http-error-conformance.md)
- [OAuth refresh failure classification](compatibility/oauth-refresh-errors.md)
- [Request transport controls](compatibility/requester-transport.md)
- [Template engine supported set](compatibility/template-engine-supported-set.md)
- [Template provenance and licensing](compatibility/template-provenance-and-licensing.md)
- [Third-party notices](compatibility/THIRD_PARTY_NOTICES.md)

## Roadmap

- [What is planned and not built](roadmap.md)

## Architecture

- [Repository layout](architecture/repository-layout.md) and [product layout and configuration boundaries](architecture/product-layout-decisions-2026-11-26.md)
- [Native Runnel manifest (`kind: manifest`)](architecture/native-runnel-manifest-migration-2026-11-28.md) and [template engine architecture (MiniJinja seam)](architecture/minijinja-replacement-note.md)
- [Date partitioning](architecture/date-partitioning.md) and [checkpointing partitioned streams](architecture/checkpoint-partitioned-streams-2026-11-23.md)
- [Sub-minute pulls with `interval_seconds`](architecture/interval-loop-note.md) and [multi-pipeline hosting (`--serve-project`)](architecture/multi-pipeline-serve-2026-11-21.md)
- [Event publication for `append_deduped` and mid-run resume](architecture/events-delta-and-resume-note.md) and [retrying unready child partitions (`partition_retry`)](architecture/survey-memos-retry-2026-11-21.md)
- [The idle run](architecture/idle-run-note.md), [incremental append-deduped](architecture/incremental-append-deduped-2026-11-21.md), [the run index](architecture/run-index-note.md), [window bounds in identity](architecture/window-bounds-in-identity-2026-11-24.md), [conditional requests for a stream that polls](architecture/conditional-get-note.md), [BigQuery-readable raw layout](architecture/bigquery-readable-raw-layout-2026-11-20.md), [the Runnel Enrich analysis operation](architecture/enrich-analysis-operation-2026-11-21.md) and the [history repair design](architecture/repair-design-2026-12-05.md)

## Architecture Decision Records

- [ADR-11-20-34](decisions/ADR-11-20-34-packaging-and-protocol.md): manifest scope, output evidence and multi-arch packaging
- [ADR-24-6](decisions/ADR-24-6-transform-sql-engine.md): Apache DataFusion as Runnel Transform's SQL engine (**Accepted**)
- [ADR-34](decisions/ADR-34-platform-tiers.md): platform tiers
- [ADR-36](decisions/ADR-36-native-compiler-and-layout.md): native manifest compiler seam and sources layout (**Accepted**)
- [ADR-44-49](decisions/ADR-44-49-workspace-and-packaging.md): workspace and packaging (**Accepted**)
- [ADR-48](decisions/ADR-48-binary-profiles-and-memory.md): binary profiles and memory
- [ADR-49-1](decisions/ADR-49-1-output-contract-and-delivery-layout.md): output contract and delivery layout (**Accepted**)
- [ADR-50-3](decisions/ADR-50-3-aws-azure-serverless-contracts.md): AWS and Azure serverless contracts
