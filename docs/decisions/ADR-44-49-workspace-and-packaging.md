# ADR-44-49: Workspace Hygiene, Shared CLI Bootstrap, and Packaging

- **Status**: Accepted

## Decisions
1. **Shared Bootstrap (`44-6`)**: All four binaries (`runnel`, `runnel-transform`, `runnel-enrich`, `runnel-ops`) share `runnel_runtime::{exit, log, panic_hook}` for uniform exit codes, `--log-level`, `--json`, `--quiet`, and `completions`.
2. **Workspace Dependencies (`44-8`)**: Shared crates are pinned in the root `Cargo.toml` `[workspace.dependencies]` with `--locked` enforced in CI.
3. **Default Image Target (`49-5`)**: `runnel` is the primary container image target; Airbyte protocol executables are migration-only.
