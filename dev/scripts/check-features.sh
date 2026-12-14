#!/usr/bin/env bash
# Feature-matrix check for the adapters the `runnel` binary can leave out.
#
#   dev/scripts/check-features.sh            # every group, in the order below (same as `all`)
#   dev/scripts/check-features.sh all
#   dev/scripts/check-features.sh <group>    # one group
#   dev/scripts/check-features.sh list       # the group names, one per line
#
# The matrix is split into named groups so that CI runs them as parallel jobs
# (.github/workflows/gate.yml, job `feature-group`): one job took about three hours as a single
# run. Every group is independent of the others, and the groups together run exactly the checks
# the single run did. A local run without an argument runs all of them in one process.
#
# Two kinds of check. A feature set is type-checked and linted only (`check_types`: one
# `cargo clippy --all-targets -D warnings`, which type-checks every library, binary and test target
# with those features, links nothing and writes metadata only), unless it is one of the full
# profiles, which are built, tested and linted (`check_full`: `cargo build`, `cargo test`, `cargo
# clippy`). The full profiles are chosen so that every feature-gated test runs in at least one of
# them. Per package:
#   runnel            small host (`http,localfs`), default, every feature (`--all-features`), and
#                     two sets that only a build with the feature OFF runs: `gcs` without `http`
#                     (the `not(http)` tests) and `http,otel` (the `otel` without `otel-otlp` test)
#   runnel-runtime, runnel-core, runnel-transform-cli, runnel-enrich-cli, runnel-iceberg,
#   runnel-postgres, runnel-gcs, runnel-bigquery, runnel-pubsub, runnel-duckdb, runnel-mysql
#                     the default features and `--all-features`
#   the other packages  once (they have no features)
# A test gated on a feature (`required-features`, an inner `#![cfg(feature = ...)]`) runs under
# `--all-features`; a test gated on the absence of a feature runs under the default features or one
# of the two extra `runnel` sets. docs/operations/build-features.md lists both and the reason.
#
# Groups, in the order `all` runs them:
#   profiles         the cloud-free `local` profile, then every combination of `http`, `gcs` and
#                    `bigquery`, then the tested profiles `small` and `default` (full: `gcs`,
#                    `small` and `default`; the rest type-checked)
#   cloud-crates     the `view`, `events`, telemetry and Sheets builds; each Google Cloud crate and
#                    `runnel-iceberg`; the `s3` build with the Iceberg REST catalog; the
#                    dependency-tree proofs that a build lists only the Google Cloud crates it
#                    names, among them that `s3` with `iceberg-rest` lists none
#   databases        the PostgreSQL and MySQL builds of `runnel` (source, IAM, destination), and
#                    `runnel-postgres` and `runnel-mysql`
#   adapters         the all-adapters build, the `gcp` and DuckDB builds, and `runnel-duckdb`
#   every-feature    `runnel --all-features`
#   single-adapters  one build of each of `clickhouse`, `snowflake`, `redshift`, `pubsub`,
#                    `kafka`, `sheets`, `files`, `mssql`, `s3` and `azure`, alone (all of them
#                    type-checked only: the group has no full profile)
#   transform        `runnel-transform`, `runnel-transform-cli` with and without `events`,
#                    `iceberg-rest` and `iceberg`, and the dependency tree of the transform tool
#                    (`dev/scripts/check-transform-tree.sh`)
#   enrich-runtime-core
#                    `runnel-enrich-engine`, `runnel-enrich-cli`, `runnel-runtime` and
#                    `runnel-core`
#
# Two proofs run before the checks of any group, so each group job states them again, and stop the
# script when they fail, because the builds that follow would say nothing useful: every shipped
# binary that links rustls prefers the post-quantum group, and the cloud-free `local` tree names no
# Google Cloud crate. The script also proves that each build lists only the Google Cloud crates it
# names: a GCS-only build lists no BigQuery, Pub/Sub or Sheets crate.
#
# CI calls this script; run it locally before merging changes to adapters,
# feature gates, or the composition root. DuckDB needs native libduckdb 1.5.6. Without an
# argument it takes hours on a small machine; name the group your change touches instead:
#
#   dev/scripts/check-features.sh
#   dev/scripts/check-features.sh databases
#
# The script runs every check of the selected groups and does not stop at the first failure. A
# failed build, test run, lint or tree proof is recorded, the next check still runs, and a summary
# at the end lists every failure; the exit status is non-zero when the list is not empty. A failed
# build of a full profile skips the test run and lint of the same combination, which would only
# repeat it.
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

# Type-checks and lints one package with the given cargo arguments: `cargo clippy --all-targets`
# type-checks every library, binary, example, test and benchmark target with those features and
# denies warnings. It links nothing and writes metadata only, so it costs a fraction of a build and a
# test run, and it fails on any code or test that does not compile with the feature set. It does not
# run a test. A failed lint is recorded under the package and its arguments.
check_types() {
  local package=$1 label
  shift
  label="$package${*:+ $*}"
  run cargo clippy --locked -p "$package" --all-targets "$@" -- -D warnings ||
    fail "clippy failed: $label"
}

# Builds, tests and lints one package with the given cargo arguments: the full profile. A failed
# step is recorded under the package and its arguments.
check_full() {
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

# The two proofs that stop the script. Every group job runs them again; they cost a few seconds.
proofs() {
  echo "== every shipped binary that links rustls prefers the post-quantum hybrid group" >&2
  check_post_quantum "runnel default" -p runnel
  for features in http gcs secrets gcp sheets bigquery postgres postgres-iam mysql iceberg-rest iceberg events otel-otlp local; do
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
}

# Type-checks `runnel` with no default features and each feature set named, one set per argument.
check_runnel_types() {
  local features
  for features in "$@"; do
    echo "== runnel --no-default-features --features '${features}' (type-check)" >&2
    check_types runnel --no-default-features --features "$features"
  done
}

group_profiles() {
  check_types runnel --no-default-features --features local

  # Every combination is type-checked. One is also built and tested: `gcs` alone, the only
  # combination that has `gcs` and no `http`, so the only one that runs the tests of a build
  # without `http` that also needs `gcs`. The other combinations run no test that a full profile
  # does not run.
  for features in "${combinations[@]}"; do
    if [[ $features == gcs ]]; then
      echo "== runnel --no-default-features --features '${features}' (full: the build without http)" >&2
      check_full runnel --no-default-features --features "$features"
    else
      echo "== runnel --no-default-features --features '${features}' (type-check)" >&2
      check_types runnel --no-default-features --features "$features"
    fi
  done

  echo "== runnel tested profiles of docs/operations/build-features.md: small host and default (full)" >&2
  check_full runnel --no-default-features --features http,localfs
  check_full runnel
}

group_cloud_crates() {
  echo "== runnel view source (runnel-view over the GCS control store)" >&2
  check_types runnel --no-default-features --features http,gcs,view

  echo "== runnel local directory destination with the view source, with no cloud adapter" >&2
  check_cloud_free_tree http,localfs,view ||
    failures+=("http,localfs,view profile unexpectedly includes GCP dependencies")
  check_types runnel --no-default-features --features http,localfs,view

  echo "== runnel events (domain events to Pub/Sub after a committed GCS run)" >&2
  check_types runnel --no-default-features --features http,events

  echo "== runnel opt-in telemetry and the Sheets source, each alone" >&2
  # `http,otel` is built and tested: it is the one build with `otel` and without `otel-otlp`.
  check_full runnel --no-default-features --features http,otel
  check_types runnel --no-default-features --features http,otel-otlp
  check_types runnel --no-default-features --features http,secrets,sheets

  echo "== runnel protobuf response decoder, without the gRPC transport" >&2
  check_types runnel --no-default-features --features http,localfs,protobuf

  echo "== the Google Cloud crates, one thing each (default features and all features)" >&2
  check_full runnel-gcp-auth
  check_full runnel-gcs-client
  check_full runnel-secret-manager
  check_full runnel-pubsub
  check_full runnel-pubsub --all-features
  check_full runnel-gcs
  check_full runnel-gcs --all-features
  check_full runnel-bigquery
  check_full runnel-bigquery --all-features
  check_full runnel-sheets
  check_full runnel-iceberg
  check_full runnel-iceberg --all-features
  check_types runnel-iceberg --features biglake,publish
  check_types runnel-iceberg --features rest,publish,sigv4

  echo "== runnel with the Iceberg REST catalog and no Google Cloud crate (Amazon S3 destination)" >&2
  check_types runnel --no-default-features --features s3,iceberg-rest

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
  TREE_ARGS=(-p runnel --no-default-features --features s3,iceberg-rest)
  check_tree "runnel with s3 and iceberg-rest" runnel-s3 runnel-iceberg -- runnel-gcs runnel-gcs-client runnel-gcp-auth runnel-secret-manager runnel-pubsub runnel-bigquery runnel-sheets
  TREE_ARGS=(-p runnel-iceberg --features rest,publish,sigv4)
  check_tree "runnel-iceberg without biglake" runnel-iceberg -- runnel-gcs runnel-gcs-client runnel-gcp-auth
  TREE_ARGS=(-p runnel-runtime --no-default-features --features iceberg-rest)
  check_tree "runnel-runtime with iceberg-rest" runnel-iceberg -- runnel-gcs runnel-gcs-client runnel-gcp-auth
}

group_databases() {
  echo "== runnel --no-default-features --features postgres (type-check)" >&2
  check_types runnel --no-default-features --features postgres

  echo "== runnel --no-default-features --features postgres-iam (type-check)" >&2
  check_types runnel --no-default-features --features postgres-iam

  check_runnel_types postgres-destination http,postgres-destination http,gcs,postgres,postgres-destination mysql http,mysql

  echo "== runnel-postgres (source only, with the destination, and with every feature)" >&2
  check_full runnel-postgres
  check_types runnel-postgres --features destination
  check_full runnel-postgres --all-features

  echo "== runnel-mysql (default features and all features)" >&2
  check_full runnel-mysql
  check_full runnel-mysql --all-features
}

group_adapters() {
  echo "== runnel (all adapters: the former default feature set)" >&2
  check_types runnel --no-default-features --features http,gcs,bigquery,postgres,iceberg

  check_runnel_types gcp http,gcp,duckdb duckdb http,duckdb postgres,duckdb http,gcs,bigquery,postgres,duckdb

  echo "== runnel-duckdb (default features and all features)" >&2
  check_full runnel-duckdb
  check_full runnel-duckdb --all-features
}

group_every_feature() {
  echo "== runnel with every feature at once (full)" >&2
  check_full runnel --all-features
}

group_single_adapters() {
  echo "== runnel with the destination and source features that the matrix did not build alone (type-check)" >&2
  check_runnel_types clickhouse snowflake redshift pubsub kafka sheets files mssql s3 azure
}

group_transform() {
  echo "== runnel-transform library (third-party crates only: no clap, no parquet, no runnel crate)" >&2
  check_full runnel-transform

  echo "== runnel-transform-cli (default and all features in full; GCS only, events, iceberg-rest, iceberg, and events+iceberg type-checked)" >&2
  check_full runnel-transform-cli
  check_types runnel-transform-cli --features events
  check_types runnel-transform-cli --features iceberg-rest
  check_types runnel-transform-cli --features iceberg
  check_types runnel-transform-cli --features events,iceberg
  check_full runnel-transform-cli --all-features

  echo "== runnel-transform-cli and runnel-runtime stay off forbidden crates and gate HTTP" >&2
  run dev/scripts/check-transform-tree.sh || fail "check-transform-tree.sh failed"
}

group_enrich_runtime_core() {
  echo "== runnel-runtime (default and all features in full; gcs, localfs and iceberg-rest type-checked)" >&2
  check_full runnel-runtime --no-default-features
  check_types runnel-runtime --no-default-features --features gcs
  check_types runnel-runtime --no-default-features --features localfs
  check_types runnel-runtime --no-default-features --features iceberg-rest
  check_full runnel-runtime --all-features

  echo "== runnel-enrich engine and CLI (offline enrichment tool)" >&2
  check_full runnel-enrich-engine
  check_full runnel-enrich-cli
  check_types runnel-enrich-cli --features events
  check_full runnel-enrich-cli --all-features

  echo "== runnel-core (default and all features in full; protobuf type-checked)" >&2
  check_full runnel-core
  check_types runnel-core --features protobuf
  check_full runnel-core --all-features
}

# The group names, in the order `all` runs them. A group's function is `group_` and its name with
# `-` written as `_`. .github/workflows/gate.yml lists the same names; workflow_policy.rs fails
# when the two differ.
group_names=(profiles cloud-crates databases adapters every-feature single-adapters transform enrich-runtime-core)

usage() {
  local IFS='|'
  echo "usage: dev/scripts/check-features.sh [all|list|${group_names[*]}]" >&2
  exit 2
}

[[ $# -le 1 ]] || usage
selection=${1:-all}
case "$selection" in
  list)
    printf '%s\n' "${group_names[@]}"
    exit 0
    ;;
  all) selected=("${group_names[@]}") ;;
  *)
    case " ${group_names[*]} " in
      *" $selection "*) selected=("$selection") ;;
      *) usage ;;
    esac
    ;;
esac

proofs
for name in "${selected[@]}"; do
  echo "== group: $name" >&2
  "group_${name//-/_}"
done

if ((${#failures[@]})); then
  echo "feature matrix failed: ${#failures[@]} failure(s)" >&2
  printf '  %s\n' "${failures[@]}" >&2
  exit 1
fi
echo "feature matrix passed: $selection" >&2
