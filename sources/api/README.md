# api source

Reads an HTTP API described by a manifest. The manifest of the newest version is the reference example, for a made-up service at `example.com`.

Evidence: Tested.

Reference: [docs/reference/sources/api.md](../../docs/reference/sources/api.md)

## Versions

Each version is immutable at `<version>/manifest.yaml` and listed in [`../index.json`](../index.json). `runnel source pull api[@<version>]` downloads one.

| Version | Needs Runnel | Date | What changed |
|---|---|---|---|
| 0.1.0 | 0.1.7 | 2026-12-18 | The first published version: the reference example of the `api` type. |
