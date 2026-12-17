# ADR-11-20-34: Manifest Scope, Output Evidence, and Multi-Arch Packaging

- **Status**: Accepted; decision 1 superseded on 2026-11-29 (the protocol subcommands and the connector images were removed) and again on 2026-12-17 (the conversion commands were removed; see the CHANGELOG)

## Decisions
1. **Manifest scope (`11-1`, `11-2`, `11-3`)**: Runnel reads `kind: manifest` documents only. The protocol subcommands and the conversion commands this decision first recorded were removed.
2. **Output Evidence (`5-4`, `8-3`)**: Direct typed Parquet/Avro/Iceberg outputs preserve cursor continuity (`cursor_definition_sha256`) and schema parity.
3. **Multi-Arch Releases & DuckDB Sidecar (`20-2`, `34-7`, `34-8`)**: Release artifacts target Linux `x86_64`/`aarch64`, macOS `arm64`/`x86_64`, and Windows `x86_64`, with optional DuckDB dynamic library co-located beside the binary when `--features local` is enabled.
