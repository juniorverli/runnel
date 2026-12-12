# ADR-34: Supported Platform Tiers & Feature Decoupling

- **Status**: Accepted

## Decisions
1. **Tier-1 Platforms**: Linux `x86_64`/`aarch64` and macOS `arm64` (`--locked`, `http,localfs` and `http,gcs` profiles).
2. **Tier-2 Platforms**: macOS `x86_64` and Windows `x86_64` (graceful shutdown without Unix signals via `GracefulShutdownFlag`).
3. **DuckDB & Secrets Decoupling (`31-11`)**: `gcp-secrets` and `duckdb` are optional Cargo features so `runnel` builds cleanly without C++ DuckDB linkage when only `http,localfs` or `http,gcs` is needed.
