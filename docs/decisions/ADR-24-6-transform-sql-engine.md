# ADR-24-6: Apache DataFusion as Runnel Transform's SQL engine

- **Status**: Accepted

## Decision

Use Apache DataFusion as Runnel Transform's embedded SQL engine. The `runnel-transform` library (`transform/engine`) accepts named Arrow record batches and one read-only SQL query per output table, and returns Arrow record batches. DataFusion stays behind that pure-computation boundary while the separate `runnel-transform` binary (`transform/cli`) handles storage I/O and commit orchestration, keeping the SQL engine out of `runnel` and `runnel-ops`.

`transform/engine/Cargo.toml` pins the compatible DataFusion and Arrow dependency set together:

- `datafusion = "=55.3.0"` (`default-features = false`, features: `sql`, `nested_expressions`, `unicode_expressions`, `datetime_expressions`, `crypto_expressions`)
- `arrow = "=59.3.3"` (matching workspace `parquet`)
- `datafusion-functions-json = "=0.55.6"`
- `object_store = "=0.13.2"`

Upgrade these four crates together so Arrow and DataFusion versions stay aligned.

## Rationale and trade-offs

- **Native Arrow interoperability without C/C++ toolchains:** DataFusion is pure Rust and consumes the workspace's Arrow record batches directly without FFI, IPC serialization overhead, or bundling a native C++ engine library.
- **SQL and JSON expression support:** With `datafusion-functions-json` and DataFusion's `unicode_expressions`, `datetime_expressions`, and `crypto_expressions` features enabled, Runnel Transform supports standard SQL substring/extract forms, cryptographic hashes, and nested JSON traversal directly over Arrow batches.
- **Alternatives not chosen:** DuckDB requires linking a native library and introduced Arrow version conversion overhead; Polars SQL lacked required JSON functions and relied on its own Arrow representation.
- **Binary size trade-off:** Embedding a SQL engine substantially increases binary size, which is why Runnel Transform ships as a separate binary (`runnel-transform`) rather than linking into `runnel` or `runnel-ops`.

## Consequences and limits

- Runnel Transform restricts execution to read-only SQL over explicitly supplied Arrow relations, rejects object-store access from SQL, disables disk spill, and enforces bounded query memory.
- Mixed-case identifiers must be quoted according to DataFusion's SQL identifier rules.
- See the [Runnel Transform engine guide](../../transform/engine/README.md), [Runnel Transform operations guide](../operations/transform.md), and [Repository layout](../architecture/repository-layout.md) for usage, limits, and crate dependency boundaries.
