#!/usr/bin/env bash
# Proves that Runnel, `runnel-runtime`, and Sluice keep clean dependency boundaries.
#
# - `runnel` never lists `sluice`, `sluice-cli` or DataFusion, under the default, the cloud-free
#   `local` and the `--all-features` builds. `runnel-ops` is held to the same.
# - `runnel-runtime` (`--all-features`) never lists `sluice`, `sluice-cli`, DataFusion,
#   `runnel-airbyte`, `runnel` or `runnel-ops`, and `--features gcs` never lists `runnel-http`.
# - `sluice-cli` lists `sluice`, DataFusion, `clap`, `parquet` and `runnel-runtime`, never lists
#   `runnel-airbyte` or `runnel` (`--all-features`), and never lists `runnel-http` in its default
#   (GCS-only) build (`runnel-http` is allowed only behind opt-in `events` or `iceberg` features).
# - the `sluice` library lists neither `clap` nor `parquet` nor any `runnel-*` crate.
# - a GCS-only build lists no `runnel-bigquery`, `runnel-pubsub` or `runnel-sheets`: that holds for
#   `runnel-ops`, for `runnel-runtime --features gcs` and for the default `sluice-cli`. With `events`,
#   `runnel-runtime` and `sluice-cli` list `runnel-pubsub` and still no `runnel-bigquery`.
#
# Run it before merging changes to Sluice, `runnel-runtime`, `sluice-cli`, or the composition roots:
#
#   dev/scripts/check-transform-tree.sh
#
# See docs/operations/sluice.md and docs/operations/build-features.md.
set -euo pipefail

cd "$(dirname "$0")/../.."

# The package names of one `cargo tree`, one per line. The first argument is the package.
tree_of() {
  local package=$1
  shift
  cargo tree --locked -p "$package" --prefix none "$@" | awk '{print $1}' | sort -u
}

fail() {
  echo "transform tree proof failed: $*" >&2
  exit 1
}

check_absent() {
  local label=$1 package=$2 names
  shift 2
  names=$(tree_of "$package" "$@")
  if grep -Eq '^(sluice|sluice-cli|datafusion)' <<<"$names"; then
    fail "$label lists sluice, sluice-cli or datafusion"
  fi
  echo "ok: $label lists none of sluice, sluice-cli and datafusion" >&2
}

check_absent "runnel default build" runnel
check_absent "runnel local build" runnel --no-default-features --features local
check_absent "runnel all-features build" runnel --all-features
check_absent "runnel-ops default build" runnel-ops
check_absent "runnel-ops all-features build" runnel-ops --all-features

# The shared runtime crate stays off transforms, Airbyte, and CLI roots, and gates HTTP behind events/iceberg.
runtime_gcs=$(tree_of runnel-runtime --no-default-features --features gcs)
if grep -Eq '^(runnel-http|runnel-airbyte|runnel|runnel-ops|sluice|sluice-cli|datafusion.*)$' <<<"$runtime_gcs"; then
  fail "runnel-runtime --features gcs lists forbidden or un-gated dependency"
fi
runtime_all=$(tree_of runnel-runtime --all-features)
if grep -Eq '^(runnel-airbyte|runnel|runnel-ops|sluice|sluice-cli|datafusion.*)$' <<<"$runtime_all"; then
  fail "runnel-runtime --all-features lists forbidden dependency"
fi
echo "ok: runnel-runtime stays off transforms, Airbyte and CLI roots, and gates runnel-http" >&2

# Default sluice-cli carries Sluice and DataFusion, with no runnel-http, runnel-airbyte or runnel.
cli_default=$(tree_of sluice-cli)
if grep -Eq '^(runnel-http|runnel-airbyte|runnel)$' <<<"$cli_default"; then
  fail "default sluice-cli lists runnel-http, runnel-airbyte or the runnel package"
fi
cli=$(tree_of sluice-cli --all-features)
grep -Fxq sluice <<<"$cli" || fail "sluice-cli does not list sluice"
grep -Fxq datafusion <<<"$cli" || fail "sluice-cli does not list datafusion"
grep -Fxq runnel-runtime <<<"$cli" || fail "sluice-cli does not list runnel-runtime"
if grep -Eq '^(runnel-airbyte|runnel)$' <<<"$cli"; then
  fail "sluice-cli --all-features lists runnel-airbyte or the runnel package"
fi
echo "ok: sluice-cli lists sluice, datafusion and runnel-runtime, gates runnel-http behind features, and omits runnel-airbyte/runnel" >&2

# The library is third-party only: the developer CLI's clap and parquet live in sluice-cli.
library=$(tree_of sluice --all-features)
if grep -Eq '^(clap|parquet|runnel.*)$' <<<"$library"; then
  fail "the sluice library lists clap, parquet or a runnel crate"
fi
echo "ok: the sluice library lists no clap, no parquet and no runnel crate" >&2
grep -Fxq clap <<<"$cli" && grep -Fxq parquet <<<"$cli" || fail "sluice-cli does not list clap and parquet"
echo "ok: sluice-cli lists clap and parquet" >&2

# A GCS-only build carries none of the BigQuery, Pub/Sub and Sheets code; `events` adds only Pub/Sub.
check_provider_free() {
  local label=$1 package=$2 names
  shift 2
  names=$(tree_of "$package" "$@")
  if grep -Eq '^(runnel-bigquery|runnel-pubsub|runnel-sheets)$' <<<"$names"; then
    fail "$label lists runnel-bigquery, runnel-pubsub or runnel-sheets"
  fi
  echo "ok: $label lists none of runnel-bigquery, runnel-pubsub and runnel-sheets" >&2
}

check_provider_free "runnel-ops default build" runnel-ops
check_provider_free "runnel-runtime --features gcs" runnel-runtime --no-default-features --features gcs
check_provider_free "sluice-cli default build" sluice-cli
check_provider_free "sluice-cli --features iceberg" sluice-cli --features iceberg

runtime_events=$(tree_of runnel-runtime --no-default-features --features events)
grep -Fxq runnel-pubsub <<<"$runtime_events" || fail "runnel-runtime --features events does not list runnel-pubsub"
if grep -Eq '^(runnel-bigquery|runnel-sheets)$' <<<"$runtime_events"; then
  fail "runnel-runtime --features events lists runnel-bigquery or runnel-sheets"
fi
cli_events=$(tree_of sluice-cli --features events)
grep -Fxq runnel-pubsub <<<"$cli_events" || fail "sluice-cli --features events does not list runnel-pubsub"
if grep -Eq '^(runnel-bigquery|runnel-sheets)$' <<<"$cli_events"; then
  fail "sluice-cli --features events lists runnel-bigquery or runnel-sheets"
fi
echo "ok: with events, runnel-runtime and sluice-cli list runnel-pubsub and neither runnel-bigquery nor runnel-sheets" >&2
