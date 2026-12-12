# ADR-49-1: Output Contract, Airbyte Scope, Control Plane, and Delivery Layout

- **Status**: Accepted

## Decisions
1. **Direct Output Contract**: Runnel writes typed columnar Parquet/Avro/Iceberg outputs directly without duplicating the full raw JSON record.
2. **Airbyte Scope**: Airbyte declarative manifests can be converted for use in Runnel (`runnel manifest import --from airbyte`); `kind: manifest` is the runtime format.
3. **Control Plane Separation**: Commit pointers, run manifests, archive chains, and version tokens live in a dedicated control-plane namespace separate from data parts.
4. **Delivery Layout**: `flat_parts` and pointer-free per-stream snapshot listings provide engine-agnostic consumption for BigQuery, Snowflake, DuckDB, and Spark.
