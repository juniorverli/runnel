#!/usr/bin/env bash
# Cloud steps of the conformance proof. Project example-project and one bucket only.
#   cloud.sh preflight | run N | verify-pointer | cleanup | list
# Names: connection ids and control entries start with runnel-e2e-conf-; data under e2e-conformance/.
set -euo pipefail

# Set RUNNEL_PROOF_PROJECT and RUNNEL_PROOF_BUCKET to a disposable development project and bucket.
# The defaults are placeholders that name nothing real.
readonly PROJECT="${RUNNEL_PROOF_PROJECT:-example-project}"
readonly BUCKET="${RUNNEL_PROOF_BUCKET:-example-bucket}"
# PROOF_TAG names the connections (runnel-e2e-<tag>-) and PROOF_DATA the data directory under the bucket
# (e2e-<data>/). A second proof uses conf2 and conformance2. PROOF_SETS lists the raw sets to run.
readonly TAG="${PROOF_TAG:-conf}"
readonly DATA_PREFIX="e2e-${PROOF_DATA:-conformance}/"
readonly CONN_PREFIX="runnel-e2e-${TAG}-"
read -r -a SETS <<<"${PROOF_SETS:-runnel airbyte airbyte-raw}"
readonly SETS
CLEAN_SETS=()
for set in "${SETS[@]}"; do CLEAN_SETS+=("${set}" "derived-${set}"); done
readonly CLEAN_SETS
readonly ROOTS=(connections runs commits outcomes)
readonly WORK="${PROOF_WORK:?set PROOF_WORK}"
readonly BIN="${PROOF_BIN:?set PROOF_BIN}"
export GOOGLE_CLOUD_PROJECT="${PROJECT}"

gc() { gcloud "$@" --project "${PROJECT}"; }

adc_ok() {
    gcloud auth application-default print-access-token >/dev/null 2>&1 ||
        { echo "ADC failed: run gcloud auth application-default login --project ${PROJECT}" >&2; exit 3; }
}

# One gs:// entry per line under a bucket path; nothing when empty.
entries() { gc storage ls "gs://${BUCKET}/$1" 2>/dev/null || true; }

preflight() {
    adc_ok
    local bad=0
    for root in "${ROOTS[@]}"; do
        local all mine
        all="$(entries "${root}/" | grep -c 'gs://' || true)"
        mine="$(entries "${root}/${CONN_PREFIX}*" | grep -c "${root}/${CONN_PREFIX}" || true)"
        echo "root ${root}/: ${all} entries, ${mine} of ours (${CONN_PREFIX}*)"
        [[ "${mine}" == 0 ]] || bad=1
    done
    local data
    data="$(entries "${DATA_PREFIX}" | grep -c 'gs://' || true)"
    echo "data prefix ${DATA_PREFIX}: ${data} entries"
    [[ "${data}" == 0 ]] || bad=1
    [[ "${bad}" == 0 ]] || { echo "collision: stop" >&2; exit 4; }
    echo "preflight ok: no collision"
}

run_n() {
    local n="$1"
    adc_ok
    mkdir -p "${WORK}/run${n}"
    for set in "${SETS[@]}"; do
        local out="${WORK}/run${n}/${set}"
        echo "== run ${n} ${set} $(date -u +%FT%TZ)"
        set +e
        "${BIN}" run --connection "${WORK}/configs/${set}/connection.yaml" --json >"${out}.stdout" 2>"${out}.stderr"
        local status=$?
        set -e
        echo "exit=${status}"
        if grep -i -E 'http|status|retry|throttl|too many' "${out}.stderr" "${out}.stdout" | grep -q '429'; then
            echo "429 seen: stop" >&2
            exit 5
        fi
        [[ "${status}" == 0 ]] || { tail -n 3 "${out}.stderr" >&2; exit 6; }
        tail -n 1 "${out}.stdout" | cut -c1-600
        sleep 2
    done
}

list_ours() {
    for root in "${ROOTS[@]}"; do
        echo "-- ${root}/${CONN_PREFIX}*"
        entries "${root}/${CONN_PREFIX}*"
    done
    echo "-- ${DATA_PREFIX}"
    gc storage ls --recursive "gs://${BUCKET}/${DATA_PREFIX}" 2>/dev/null || true
}

cleanup() {
    adc_ok
    for root in "${ROOTS[@]}"; do
        for set in "${CLEAN_SETS[@]}"; do
            local p="${root}/${CONN_PREFIX}${set}/"
            if [[ -n "$(entries "${p}")" ]]; then
                case "${p}" in "${root}/${CONN_PREFIX}"*) ;; *) echo "refused ${p}" >&2; exit 2 ;; esac
                gc storage rm --recursive "gs://${BUCKET}/${p}" >/dev/null
                echo "deleted ${p}"
            fi
        done
    done
    if [[ -n "$(entries "${DATA_PREFIX}")" ]]; then
        gc storage rm --recursive "gs://${BUCKET}/${DATA_PREFIX}" >/dev/null
        echo "deleted ${DATA_PREFIX}"
    fi
    echo "-- after cleanup"
    list_ours
}

case "${1:-}" in
    preflight) preflight ;;
    run) run_n "${2:?run number}" ;;
    list) list_ours ;;
    cleanup) cleanup ;;
    *) echo "usage: cloud.sh preflight | run N | list | cleanup" >&2; exit 2 ;;
esac
