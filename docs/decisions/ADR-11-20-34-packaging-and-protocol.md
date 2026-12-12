# ADR-11-20-34: Airbyte Protocol Scope, Migration Evidence, and Multi-Arch Packaging

- **Status**: Accepted; decision 1 superseded on 2026-11-29 (the protocol subcommands and the connector images were removed; see the CHANGELOG)

## Decisions
1. **Manifest and state conversion (`11-1`, `11-2`, `11-3`)**: Airbyte declarative manifests and exported cursor state can be converted for use in Runnel (`runnel manifest import --from airbyte`, `runnel state import --from airbyte`). The `source-protocol` and `destination-protocol` subcommands this decision first recorded were removed; Runnel does not speak the Airbyte Protocol.
2. **Migration & Output Parity Evidence (`5-4`, `8-3`)**: Direct typed Parquet/Avro/Iceberg outputs preserve cursor continuity (`cursor_definition_sha256`) and schema parity across migration.
3. **Multi-Arch Releases & DuckDB Sidecar (`20-2`, `34-7`, `34-8`)**: Release artifacts target Linux `x86_64`/`aarch64`, macOS `arm64`/`x86_64`, and Windows `x86_64`, with optional DuckDB dynamic library co-located beside the binary when `--features local` is enabled.
