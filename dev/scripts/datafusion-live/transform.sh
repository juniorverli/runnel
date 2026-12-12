#!/usr/bin/env bash
# Runs, or verifies, the correctness transform (connection runnel-e2e-df-derived).
#
#   transform.sh run LABEL [CONFIG]       one run of the derived project CONFIG (default derived); prints the
#                                         exit status, the answer and the stage lines of the run's log
#   transform.sh verify LABEL WINDOWS     downloads origin and output views and checks them: the oracles
#                                         (WINDOWS is the space-separated origin object indexes whose
#                                         transform output the views must hold) and the output schemas
#
#   CLOUD_PROOF_WORK=$HOME/runnel-proof-work/df ./transform.sh run first
#   CLOUD_PROOF_WORK=$HOME/runnel-proof-work/df ./transform.sh verify first "0"
set -euo pipefail

source "$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)/lib.sh"
cloud_proof_require_work
cloud_proof_require_binary
cloud_proof_require_cloud

mode="${1:?run or verify}"
label="${2:?label}"
OUT="$CLOUD_PROOF_WORK/transform-$label"
mkdir -p -- "$OUT"
export RUNNEL_DEDUP_SPILL_DIR="$CLOUD_PROOF_WORK/spill"
mkdir -p -- "$RUNNEL_DEDUP_SPILL_DIR"

case "$mode" in
run)
    config="${3:-derived}"
    status="$(df_run run --project "$CLOUD_PROOF_WORK/configs/$config/runnel.yaml")"
    echo "exit=$status"
    tail -n 1 "$OUT/run.stdout" || true
    grep -E '^(transform|proof)' "$OUT/run.stderr" || true
    echo "$status" >"$OUT/exit"
    ;;
verify)
    windows="${3:?windows}"
    # shellcheck disable=SC2086
    set -- $windows
    df_download_origin "$DF_ORIGIN" pokemon type ability
    df_download_outputs "$DF_DERIVED" $DF_CORR_TABLES
    df_oracle "pokemon type ability" "$DF_CORR_TABLES" "$windows" "$OUT/oracle-report.json" || CLOUD_PROOF_FAILURES=$((CLOUD_PROOF_FAILURES + 1))
    df_check_outputs verify $DF_CORR_TABLES || CLOUD_PROOF_FAILURES=$((CLOUD_PROOF_FAILURES + 1))
    echo "proof: verify $label failures=$CLOUD_PROOF_FAILURES"
    [[ $CLOUD_PROOF_FAILURES -eq 0 ]]
    ;;
*) cloud_proof_die "unknown mode $mode" ;;
esac
