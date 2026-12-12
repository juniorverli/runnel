# Fuzz harness

Coverage-guided fuzz targets for the template, strict JSON, document and manifest parsers in `runnel-core`.
The harness compiles on stable. Coverage-guided runs with sanitizer instrumentation use nightly.
This package is outside the workspace: the workspace build, test run and `Cargo.lock` never see it.

## Targets

| Target        | Entry point                                | Feature set                  |
|---------------|--------------------------------------------|------------------------------|
| `strict_json` | `runnel_core::fuzz_api::strict_json`        | `fuzzing`                    |
| `template`    | `runnel_core::fuzz_api::template`           | `fuzzing`                    |
| `document`    | `runnel_core::fuzz_api::document`           | `fuzzing`                    |
| `manifest`    | `runnel_core::fuzz_api::manifest`           | `fuzzing`                    |

`dev/fuzz/Cargo.toml` enables `fuzzing` on `runnel-core`. The `fuzzing` feature is never set by a product build.

## Install

```sh
cargo install cargo-fuzz
rustup toolchain install nightly
```

## Run

```sh
cargo +nightly fuzz run template -- -max_total_time=600
```

Replace `template` with `strict_json`, `document` or `manifest` for the other targets.
The manifest target uses a dedicated corpus to reach reference expansion and parameter
binding. For a bounded smoke run without modifying the checked-in corpus:

```sh
corpus=$(mktemp -d)
cp dev/fuzz/corpus/manifest/* "$corpus/"
cargo +nightly fuzz run manifest "$corpus" -- -runs=1000
```

## Crashes

A crash writes its input to `dev/fuzz/artifacts/<target>/`. To turn it into a regression test:

1. Copy the input bytes into a test in `runnel/core`.
2. Call the same `runnel_core::fuzz_api` function from a `#[cfg(feature = "fuzzing")]` test, or call the parser directly.
3. Run `cargo test -p runnel-core --features fuzzing --lib fuzz_api`.

## Corpus

Seed inputs in `dev/fuzz/corpus/<target>/` are committed. Newly discovered inputs stay local: keep them out of git, or minimize them with `cargo +nightly fuzz cmin <target>` before committing.

CI does not run the fuzzers.
