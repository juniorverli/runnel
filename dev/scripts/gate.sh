#!/usr/bin/env bash
# The gate: the checks a change must pass before it merges. CI (.github/workflows/gate.yml and
# supply-chain.yml) and CONTRIBUTING.md both call this script, so they cannot drift apart.
#
#   dev/scripts/gate.sh                 # every step, in the order below
#   dev/scripts/gate.sh fmt clippy      # only the named steps
#   dev/scripts/gate.sh --profile small # fmt, clippy and test of one feature profile only
#
# Steps:
#   fmt     cargo fmt --all -- --check
#   clippy  cargo clippy on the workspace, all targets, warnings denied
#   test    cargo test on the workspace
#   deny    cargo deny check licenses bans sources advisories (needs cargo-deny 0.20.2)
#   corpus  the five Airbyte-format manifests written in this repository (dev/corpus/airbyte-format):
#           content and state assertions, then manifest-conformance --execute against the reviewed
#           baseline. Nothing is downloaded.
#
# One more step runs only when it is named:
#   battery the full profile of the audit regression battery (runnel/cli/tests/audit_regression.rs):
#           the scenarios that wait for a 90 s lease to expire. About four minutes. The `test` step
#           already runs the fast profile.
#
# Profiles: `--profile NAME` comes first and takes the place of the full run. It runs `fmt`, `clippy`
# and `test` for the `runnel` package with the feature set of the profile and nothing else (the
# steps `deny`, `corpus` and `battery` do not take a profile). Name steps after the profile to run
# only those. The profiles are the four of docs/operations/build-features.md:
#   small       --no-default-features --features http,localfs
#   default     the default features of the package
#   sql         --no-default-features --features http,postgres-destination
#   everything  --all-features (links DuckDB)
# CI never passes `--profile`: without it the gate runs as before.
#
# The clippy, test and corpus steps link DuckDB: set DUCKDB_LIB_DIR, and the loader path of your
# platform, to a directory that holds libduckdb 1.5.6 (see CONTRIBUTING.md).
#
# Environment:
#   CARGO_TARGET_DIR                where cargo writes; default target
set -euo pipefail

cd "$(dirname "$0")/../.."

# The one feature list of the gate. A change that renames a feature updates it here.
FEATURES=runnel/duckdb,runnel/bigquery,runnel/postgres,runnel/iceberg
ALL_STEPS=(fmt clippy test deny corpus)
# Steps that run only when named.
EXTRA_STEPS=(battery)
# The tested profiles, and the steps that take one. A change to a profile updates this list,
# profile_arguments below and docs/operations/build-features.md.
PROFILES=(small default sql everything)
PROFILE_STEPS=(fmt clippy test)
PROFILE=
PROFILE_ARGS=()

# Sets PROFILE_ARGS to the cargo arguments of the profile $1, after `-p runnel`.
profile_arguments() {
  case $1 in
    small) PROFILE_ARGS=(--no-default-features --features http,localfs) ;;
    default) PROFILE_ARGS=() ;;
    sql) PROFILE_ARGS=(--no-default-features --features http,postgres-destination) ;;
    everything) PROFILE_ARGS=(--all-features) ;;
    *)
      echo "gate: unknown profile '$1' (profiles: ${PROFILES[*]})" >&2
      exit 2
      ;;
  esac
}

run() {
  echo "+ $*" >&2
  "$@"
}

step_fmt() {
  run cargo fmt --all -- --check
}

step_clippy() {
  if [[ -n $PROFILE ]]; then
    run cargo clippy --locked -p runnel --all-targets ${PROFILE_ARGS[@]+"${PROFILE_ARGS[@]}"} -- -D warnings
  else
    run cargo clippy --workspace --all-targets --locked --features "$FEATURES" -- -D warnings
  fi
}

step_test() {
  if [[ -n $PROFILE ]]; then
    run cargo test --locked --no-fail-fast -p runnel ${PROFILE_ARGS[@]+"${PROFILE_ARGS[@]}"}
  else
    run cargo test --workspace --locked --no-fail-fast --features "$FEATURES"
  fi
}

step_deny() {
  run cargo deny check licenses bans sources advisories
}

step_corpus() {
  local target=${CARGO_TARGET_DIR:-target} corpus=dev/corpus/airbyte-format
  run cargo test --locked -p runnel-core --features airbyte-import --test airbyte_corpus
  run cargo build --locked -p manifest-conformance -p runnel --features "$FEATURES"
  run "$target/debug/manifest-conformance" --execute \
    --manifests "$corpus/manifests" \
    --corpus-provenance "$corpus/provenance.json" \
    --baseline dev/tools/manifest-conformance/baselines/in-repository-five-strict.json \
    --report "$target/in-repository-five-conformance.json"
}

step_battery() {
  run cargo test --locked -p runnel --features "$FEATURES" --test audit_regression -- --ignored full_
}

if [[ ${1:-} == --profile ]]; then
  if [[ $# -lt 2 ]]; then
    echo "gate: --profile needs a name (profiles: ${PROFILES[*]})" >&2
    exit 2
  fi
  PROFILE=$2
  profile_arguments "$PROFILE"
  shift 2
fi
steps=("$@")
if [[ ${#steps[@]} -eq 0 ]]; then
  if [[ -n $PROFILE ]]; then
    steps=("${PROFILE_STEPS[@]}")
  else
    steps=("${ALL_STEPS[@]}")
  fi
fi
if [[ -n $PROFILE ]]; then
  for step in "${steps[@]}"; do
    case " ${PROFILE_STEPS[*]} " in
      *" $step "*) ;;
      *)
        echo "gate: step '$step' does not take a profile (steps: ${PROFILE_STEPS[*]})" >&2
        exit 2
        ;;
    esac
  done
fi
for step in "${steps[@]}"; do
  case " ${ALL_STEPS[*]} ${EXTRA_STEPS[*]} " in
    *" $step "*) ;;
    *)
      echo "gate: unknown step '$step' (steps: ${ALL_STEPS[*]} ${EXTRA_STEPS[*]})" >&2
      exit 2
      ;;
  esac
done
for step in "${steps[@]}"; do
  echo "== gate: $step" >&2
  "step_$step"
done
echo "gate passed: ${PROFILE:+profile $PROFILE: }${steps[*]}" >&2
