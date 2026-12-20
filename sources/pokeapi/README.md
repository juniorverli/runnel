# pokeapi source

Reads the public PokeAPI list of Pokémon, with no authentication. It is a bundled manifest of the `api` type, and the one the quickstart loads.

Evidence: Tested, as the `api` type. The quickstart reads the public PokeAPI, and no other third-party API is run by this repository's tests.

Reference: [docs/reference/sources/api.md](../../docs/reference/sources/api.md)

## Versions

Each version is immutable at `<version>/manifest.yaml` and listed in [`../index.json`](../index.json). `runnel source pull pokeapi[@<version>]` downloads one.

| Version | Needs Runnel | Date | What changed |
|---|---|---|---|
| 0.1.0 | 0.1.7 | 2026-12-18 | The first published version: the `pokemon` stream, paginated by `offset`. |
