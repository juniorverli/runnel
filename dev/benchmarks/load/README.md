# Offline manifest load measurement

From the repository root, build the CLI and the in-process timing example:

```sh
export PATH="$HOME/.cargo/bin:/opt/homebrew/bin:$PATH" CARGO_TARGET_DIR="$PWD/target" CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 DUCKDB_LIB_DIR=/opt/homebrew/lib
nice -n 15 cargo build --locked --offline --release -p runnel -p runnel-core --example measure_load --bin runnel
./dev/scripts/measure-load.sh --label before
```

Uses the unchanged release profile (fat LTO), default CLI features, macOS BSD
`/usr/bin/time -l`, and Python's standard library. Each row measures ten fresh
`runnel validate` processes and ten fresh `measure_load` processes. Wall time
includes process startup and, when available, BSD time overhead; RSS is the median and maximum
of the ten CLI peak resident sizes. The example's `Instant` covers `load_connection`
(including file reads, schema initialization, validation and compilation) and
excludes startup and final destruction. No warmup: every load has a cold schema
cache, with normally warm filesystem pages. No instruction counter is available
on this macOS host; the in-process timing is the substitute.

Connections and destination use placeholders in a temporary directory. Validation
and the example are offline: no credentials are resolved and no HTTP is sent.
The current script measures the project-authored PokeAPI manifest with its
`pokemon` stream. Historical measurements used earlier inputs and are kept
in the results table. Keep the same build and input settings at every step.

In this sandbox BSD time exits with `sysctl kern.clockrate: Operation not
permitted`. The script probes it, then falls back to the exact child's
`wait4().ru_maxrss` (macOS reports bytes), with the wall clock still around that
child. The fallback does not include a wrapper process in the measurement.

For an alternating comparison against an earlier saved CLI, add
`--compare-cli target/load-snapshots/before-runnel`. Use a binary that supports
`validate --connection` with the current document layout. Each executable gets ten
samples with alternating order. The saved executable's in-process column is
blank because its timing example is not being measured. Keep the snapshots
inside `target`; the final cleanup removes them with the build artifacts.

Recorded measurements and behavior limits are in [RESULTS.md](RESULTS.md).

Cargo commands used `nice -n 15`; this sandbox denied `setpriority` and cargo
continued. This affects build scheduling, not the timed child command.
