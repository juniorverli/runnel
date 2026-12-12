# ADR-48: Binary Profiles, Thin-LTO, and Memory Budgeting

- **Status**: Accepted

## Decisions
1. **Per-Binary Images (`48-7`)**: `runnel`, `runnel-transform`, `runnel-enrich`, and `runnel-ops` ship with minimal feature sets (`http,localfs` or `http,gcs`) to keep container image sizes small.
2. **Profile & LTO (`48-8`)**: Release builds use `lto = "thin"`, `codegen-units = 1`, and stripped debuginfo; dev/test builds use `debug = 0` on low-memory hosts.
