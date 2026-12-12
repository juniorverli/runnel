#!/usr/bin/env bash
# Feature-matrix check for the adapters the `runnel` binary can leave out.
#
# For every combination of `http`, `gcs`, and `bigquery`, this builds, tests,
# and lints the binary. The local profile also proves GCP is absent from its
# dependency tree. PostgreSQL is checked as a stand-alone feature and again in
# the all-adapters build, which names every adapter because the default is only
# `http,gcs`. The `--all-features` build of `runnel` follows, and so does one build of each of
# `clickhouse`, `snowflake`, `redshift`, `pubsub`, `sheets`, `files`, `mssql`, `s3` and `azure`, alone.
# The script also checks each Google Cloud crate (`runnel-gcp-auth`, `runnel-gcs-client`,
# `runnel-secret-manager`, `runnel-pubsub`, `runnel-gcs`, `runnel-bigquery`, `runnel-sheets`) and
# `runnel-iceberg` with and without its `biglake` feature, `runnel-core`, which has no adapter feature,
# and the `runnel-transform` transform tool (`runnel-transform` and `runnel-transform-cli`), whose dependency tree
# `dev/scripts/check-transform-tree.sh` proves apart from `runnel`'s. It proves that each build lists
# only the Google Cloud crates it names: a GCS-only build lists no BigQuery, Pub/Sub or Sheets crate.
#
# CI calls this script; run it locally before merging changes to adapters,
# feature gates, or the composition root. DuckDB needs native libduckdb 1.5.6:
#
#   dev/scripts/check-features.sh
#
# The script runs every combination and does not stop at the first failure. A failed build, test
# run, lint or tree proof is recorded, the next combination still runs, and a summary at the end
# lists every failure; the exit status is non-zero when the list is not empty. A failed build skips
# the test run and lint of the same combination, which would only repeat it. Two proofs run before
# any build and stop the script when they fail, because the builds that follow would say nothing
# useful: every shipped binary that links rustls prefers the post-quantum group, and the
# cloud-free `local` tree names no Google Cloud crate.
#
# See docs/operations/build-features.md.
set -euo pipefail

cd "$(dirname "$0")/../.."

# Every combination of the HTTP and destination features; "" means none.
features=(http gcs bigquery)
combinations=()
for ((mask = 0; mask < 1 << ${#features[@]}; mask++)); do
  selected=()
  for ((bit = 0; bit < ${#features[@]}; bit++)); do
    if ((mask & 1 << bit)); then
      selected+=("${features[bit]}")
    fi
  done
  combinations+=("$(IFS=,; echo "${selected[*]-}")")
done

run() {
  echo "+ $*" >&2
  "$@"
}

# Every failure of the run, one line each, for the summary at the end.
failures=()

# Prints a failure and records it. The script goes on with the next check.
fail() {
  echo "$*" >&2
  failures+=("$*")
}

# Builds, tests and lints one package with the given cargo arguments. A failed step is recorded
# under the package and its arguments.
check() {
  local package=$1 label
  shift
  label="$package${*:+ $*}"
  if ! run cargo build --locked -p "$package" "$@"; then
    fail "build failed: $label"
    return 0
  fi
  run cargo test --locked --no-fail-fast -p "$package" "$@" || fail "test failed: $label"
  run cargo clippy --locked -p "$package" --all-targets "$@" -- -D warnings ||
    fail "clippy failed: $label"
}

# Returns non-zero, after printing why, when the runnel tree of the feature set names a Google Cloud
# crate. The caller decides whether that stops the script.
check_cloud_free_tree() {
  local feature_set=$1 tree
  tree=$(cargo tree --locked -p runnel --no-default-features --features "$feature_set" --prefix none) ||
    return 1
  if grep -E '(^|[[:space:]])(runnel-gcp-auth|runnel-gcs|runnel-gcs-client|runnel-secret-manager|runnel-pubsub|runnel-bigquery|runnel-sheets) v|google-cloud-' <<<"$tree" >/dev/null; then
    echo "$feature_set profile unexpectedly includes GCP dependencies" >&2
    return 1
  fi
}

# The package names of one `cargo tree`, one per line. The arguments are the `cargo tree` selection.
tree_names() {
  cargo tree --locked --prefix none "$@" | awk '{print $1}' | sort -u
}

# Proves one build lists the crates it names and none of the crates it must not carry. The first
# argument is the build's label; the next, up to `--`, are the crates that must be listed; the rest,
# after `--`, are the crates that must be absent. The `cargo tree` selection is in `TREE_ARGS`.
check_tree() {
  local label=$1 names present=() absent=() listed=1 bad=0
  shift
  for argument in "$@"; do
    if [[ $argument == -- ]]; then
      listed=0
    elif ((listed)); then
      present+=("$argument")
    else
      absent+=("$argument")
    fi
  done
  if ! names=$(tree_names "${TREE_ARGS[@]}"); then
    fail "$label: cargo tree failed"
    return 0
  fi
  for crate in "${present[@]-}"; do
    [[ -z $crate ]] || grep -Fxq "$crate" <<<"$names" || {
      fail "$label does not list $crate"
      bad=1
    }
  done
  for crate in "${absent[@]-}"; do
    if [[ -n $crate ]] && grep -Fxq "$crate" <<<"$names"; then
      fail "$label unexpectedly lists $crate"
      bad=1
    fi
  done
  ((bad)) || echo "ok: $label" >&2
}

# Proves the resolved tree of one shipped build: when it links rustls, rustls has the
# `prefer-post-quantum` feature, so the client offers the hybrid X25519MLKEM768 key exchange first.
# A build that links no rustls passes. The arguments are the `cargo tree` selection.
check_post_quantum() {
  local label=$1 tree
  shift
  if ! tree=$(cargo tree --locked -e features,normal -i rustls "$@" 2>/dev/null); then
    echo "$label: cargo tree failed, so the post-quantum preference is not proved" >&2
    exit 1
  fi
  if grep -q '^rustls v' <<<"$tree" && ! grep -q 'rustls feature "prefer-post-quantum"' <<<"$tree"; then
    echo "$label links rustls without the prefer-post-quantum feature" >&2
    exit 1
  fi
  echo "ok: post-quantum preference: $label" >&2
}

echo "== every shipped binary that links rustls prefers the post-quantum hybrid group" >&2
check_post_quantum "runnel default" -p runnel
for features in http gcs secrets gcp sheets bigquery postgres postgres-iam mysql iceberg events otel-otlp local; do
  check_post_quantum "runnel --features $features" -p runnel --no-default-features --features "$features"
done
check_post_quantum "runnel-ops default" -p runnel-ops
check_post_quantum "runnel-ops gcs" -p runnel-ops --no-default-features --features gcs
check_post_quantum "runnel-ops http" -p runnel-ops --no-default-features --features http
check_post_quantum "runnel-transform-cli default" -p runnel-transform-cli
check_post_quantum "runnel-transform-cli events" -p runnel-transform-cli --features events
check_post_quantum "runnel-transform-cli iceberg" -p runnel-transform-cli --features iceberg
check_post_quantum "runnel-enrich-cli default" -p runnel-enrich-cli
check_post_quantum "runnel-enrich-cli events" -p runnel-enrich-cli --features events

echo "== runnel cloud-free local profile" >&2
check_cloud_free_tree local || exit 1
check runnel --no-default-features --features local

for features in "${combinations[@]}"; do
  echo "== runnel --no-default-features --features '${features}'" >&2
  check runnel --no-default-features --features "$features"
done

echo "== runnel view source (runnel-view over the GCS control store)" >&2
check runnel --no-default-features --features http,gcs,view

echo "== runnel local directory destination with the view source, with no cloud adapter" >&2
check_cloud_free_tree http,localfs,view ||
  failures+=("http,localfs,view profile unexpectedly includes GCP dependencies")
check runnel --no-default-features --features http,localfs,view

echo "== runnel events (domain events to Pub/Sub after a committed GCS run)" >&2
check runnel --no-default-features --features http,events

echo "== runnel opt-in telemetry and the Sheets source, each alone" >&2
check runnel --no-default-features --features http,otel
check runnel --no-default-features --features http,otel-otlp
check runnel --no-default-features --features http,secrets,sheets

echo "== the Google Cloud crates, one thing each" >&2
check runnel-gcp-auth
check runnel-gcs-client
check runnel-secret-manager
check runnel-pubsub
check runnel-gcs
check runnel-bigquery
check runnel-sheets
check runnel-iceberg
check runnel-iceberg --features biglake,publish

echo "== dependency-tree proofs: a build lists only the Google Cloud crates it names" >&2
TREE_ARGS=(-p runnel-gcs)
check_tree "runnel-gcs" runnel-gcs runnel-gcs-client -- runnel-bigquery runnel-pubsub runnel-sheets runnel-iceberg
TREE_ARGS=(-p runnel)
check_tree "runnel default build (GCS only)" runnel-gcs runnel-gcs-client runnel-secret-manager -- runnel-bigquery runnel-pubsub runnel-sheets
TREE_ARGS=(-p runnel --no-default-features --features http,events)
check_tree "runnel with events" runnel-gcs runnel-pubsub -- runnel-bigquery runnel-sheets
TREE_ARGS=(-p runnel --no-default-features --features http,gcs,bigquery)
check_tree "runnel with bigquery" runnel-gcs runnel-bigquery -- runnel-pubsub runnel-sheets
TREE_ARGS=(-p runnel --no-default-features --features http,gcs,sheets)
check_tree "runnel with sheets" runnel-gcs runnel-sheets -- runnel-bigquery runnel-pubsub

echo "== runnel --no-default-features --features postgres" >&2
check runnel --no-default-features --features postgres

echo "== runnel --no-default-features --features postgres-iam" >&2
check runnel --no-default-features --features postgres-iam

echo "== runnel (all adapters: the former default feature set)" >&2
check runnel --no-default-features --features http,gcs,bigquery,postgres,iceberg

for features in gcp http,gcp,duckdb duckdb http,duckdb postgres,duckdb http,gcs,bigquery,postgres,duckdb postgres-destination http,postgres-destination http,gcs,postgres,postgres-destination mysql http,mysql; do
  echo "== runnel --no-default-features --features '${features}'" >&2
  check runnel --no-default-features --features "$features"
done

echo "== runnel with every feature at once" >&2
check runnel --all-features

echo "== runnel with the destination and source features that the matrix did not build alone" >&2
for features in clickhouse snowflake redshift pubsub sheets files mssql s3 azure; do
  echo "== runnel --no-default-features --features '${features}'" >&2
  check runnel --no-default-features --features "$features"
done

echo "== runnel-runtime (default, gcs, and all publication features)" >&2
check runnel-runtime --no-default-features
check runnel-runtime --no-default-features --features gcs
check runnel-runtime --no-default-features --features localfs
check runnel-runtime --all-features

echo "== runnel-transform library (third-party crates only: no clap, no parquet, no runnel crate)" >&2
check runnel-transform

echo "== runnel-enrich engine and CLI (offline enrichment tool)" >&2
check runnel-enrich-engine
check runnel-enrich-cli
check runnel-enrich-cli --features events

echo "== runnel-transform-cli (GCS only, events, iceberg, and events+iceberg)" >&2
check runnel-transform-cli
check runnel-transform-cli --features events
check runnel-transform-cli --features iceberg
check runnel-transform-cli --features events,iceberg

echo "== runnel-transform-cli and runnel-runtime stay off forbidden crates and gate HTTP" >&2
run dev/scripts/check-transform-tree.sh || fail "check-transform-tree.sh failed"

echo "== runnel-duckdb" >&2
check runnel-duckdb

echo "== runnel-postgres (source only, then with the destination)" >&2
check runnel-postgres
check runnel-postgres --features destination

echo "== runnel-mysql" >&2
check runnel-mysql

echo "== runnel-core" >&2
check runnel-core

if ((${#failures[@]})); then
  echo "feature matrix failed: ${#failures[@]} failure(s)" >&2
  printf '  %s\n' "${failures[@]}" >&2
  exit 1
fi
echo "feature matrix passed" >&2
