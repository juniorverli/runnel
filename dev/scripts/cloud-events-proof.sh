#!/usr/bin/env bash
# Creates, inspects and removes the Pub/Sub topics, subscriptions and storage objects of the events
# cloud proof. Every name is a proof test name in a development project only.
#
# usage: dev/scripts/cloud-events-proof.sh preflight | create | list | cleanup
#
# preflight  read only: lists the control roots and fails if a proof run name already exists there.
# create     creates the main topic and its two subscriptions; skips what exists.
# list       read only: reports which proof topics, subscriptions and objects exist.
# cleanup    deletes proof subscriptions and topics, proof run entries under the control roots, and
#            everything under the data prefix. Nothing else in the bucket is touched.
set -euo pipefail

# Set RUNNEL_PROOF_PROJECT and RUNNEL_PROOF_BUCKET to a disposable development project and bucket.
# The defaults are placeholders that name nothing real.
readonly PROJECT="${RUNNEL_PROOF_PROJECT:-example-project}"
readonly BUCKET="${RUNNEL_PROOF_BUCKET:-example-bucket}"
readonly DATA_PREFIX="e2e-events/"
# The connection ids of this proof. Narrower than the proof prefix on purpose: other proofs of the same
# proof keep entries under runnel-e2e-<name>, and this script must never list or delete them.
readonly RUN_PREFIX="runnel-e2e-events-"
# The bucket-root trees that a full runnel run writes under its connection id. Each is named by the
# connection id, so a proof run writes only under entries that start with RUN_PREFIX.
readonly CONTROL_ROOTS=("connections" "runs" "outcomes" "commits")

export GOOGLE_CLOUD_PROJECT="${PROJECT}"

# Every gcloud call names the project, because the operator's default project is another one.
gc() {
    gcloud "$@" --project "${PROJECT}"
}

exists() {
    gc "$@" >/dev/null 2>&1
}

# Topics and subscriptions of this proof carry the proof prefix.
readonly NAME_PREFIX="runnel-e2e-"

require_name() {
    case "$1" in
        "${NAME_PREFIX}"*) ;;
        *)
            echo "refused: $1 does not start with ${NAME_PREFIX}" >&2
            exit 2
            ;;
    esac
}

# The top-level entries of a bucket path, one gs:// URL per line. Empty when the path holds nothing.
entries_of() {
    gc storage ls "gs://${BUCKET}/$1" 2>/dev/null || true
}

preflight() {
    local collisions=0
    for root in "${CONTROL_ROOTS[@]}"; do
        local listing
        listing="$(entries_of "${root}/")"
        local total
        total="$(printf '%s\n' "${listing}" | grep -c 'gs://' || true)"
        echo "root ${root}/: ${total} entries (not touched)"
        if printf '%s\n' "${listing}" | grep -q "^gs://${BUCKET}/${root}/${RUN_PREFIX}"; then
            echo "  COLLISION: an entry starts with ${RUN_PREFIX} under ${root}/" >&2
            collisions=$((collisions + 1))
        fi
    done
    local data
    data="$(entries_of "${DATA_PREFIX}")"
    if [[ -n "${data}" ]]; then
        echo "COLLISION: objects already exist under gs://${BUCKET}/${DATA_PREFIX}" >&2
        collisions=$((collisions + 1))
    else
        echo "data prefix gs://${BUCKET}/${DATA_PREFIX}: empty"
    fi
    if [[ "${collisions}" -ne 0 ]]; then
        echo "preflight failed: ${collisions} collision(s); do not write until they are resolved" >&2
        exit 1
    fi
    echo "preflight ok: no proof run name exists under the control roots or the data prefix"
}

create() {
    require_name "runnel-e2e-main"
    if exists pubsub topics describe "runnel-e2e-main"; then
        echo "exists: topic runnel-e2e-main"
    else
        gc pubsub topics create "runnel-e2e-main" >/dev/null
        echo "created: topic runnel-e2e-main"
    fi
    if exists pubsub subscriptions describe runnel-e2e-main-sub; then
        echo "exists: subscription runnel-e2e-main-sub"
    else
        gc pubsub subscriptions create runnel-e2e-main-sub \
            --topic runnel-e2e-main --ack-deadline 60 >/dev/null
        echo "created: subscription runnel-e2e-main-sub"
    fi
    if exists pubsub subscriptions describe runnel-e2e-main-ordered-sub; then
        echo "exists: subscription runnel-e2e-main-ordered-sub"
    else
        gc pubsub subscriptions create runnel-e2e-main-ordered-sub \
            --topic runnel-e2e-main --enable-message-ordering --ack-deadline 60 >/dev/null
        echo "created: subscription runnel-e2e-main-ordered-sub (message ordering on)"
    fi
}

list() {
    for topic in runnel-e2e-main runnel-e2e-late runnel-e2e-cli-late; do
        if exists pubsub topics describe "${topic}"; then
            echo "present: topic ${topic}"
        else
            echo "absent: topic ${topic}"
        fi
    done
    for sub in runnel-e2e-main-sub runnel-e2e-main-ordered-sub runnel-e2e-late-sub runnel-e2e-cli-late-sub; do
        if exists pubsub subscriptions describe "${sub}"; then
            echo "present: subscription ${sub}"
        else
            echo "absent: subscription ${sub}"
        fi
    done
    for root in "${CONTROL_ROOTS[@]}"; do
        local run_entries
        run_entries="$(entries_of "${root}/" | grep "^gs://${BUCKET}/${root}/${RUN_PREFIX}" || true)"
        if [[ -n "${run_entries}" ]]; then
            printf '%s\n' "${run_entries}" | sed 's/^/present: /'
        else
            echo "absent: ${RUN_PREFIX}* under ${root}/"
        fi
    done
    local data
    data="$(entries_of "${DATA_PREFIX}")"
    if [[ -n "${data}" ]]; then
        printf '%s\n' "${data}" | sed 's/^/present: /'
    else
        echo "absent: objects under gs://${BUCKET}/${DATA_PREFIX}"
    fi
}

cleanup() {
    local root_failures=0
    for sub in runnel-e2e-main-sub runnel-e2e-main-ordered-sub runnel-e2e-late-sub runnel-e2e-cli-late-sub; do
        require_name "${sub}"
        if exists pubsub subscriptions describe "${sub}"; then
            gc pubsub subscriptions delete "${sub}" --quiet >/dev/null
            echo "deleted: subscription ${sub}"
        fi
    done
    for topic in runnel-e2e-main runnel-e2e-late runnel-e2e-cli-late; do
        require_name "${topic}"
        if exists pubsub topics describe "${topic}"; then
            gc pubsub topics delete "${topic}" --quiet >/dev/null
            echo "deleted: topic ${topic}"
        fi
    done
    # Only entries whose names start with RUN_PREFIX. Each entry is one connection's tree.
    for root in "${CONTROL_ROOTS[@]}"; do
        while IFS= read -r entry; do
            case "${entry}" in
                "gs://${BUCKET}/${root}/${RUN_PREFIX}"*)
                    if gc storage rm --recursive "${entry}" >/dev/null; then
                        echo "deleted: ${entry}"
                    else
                        echo "failed: ${entry}" >&2
                        root_failures=$((root_failures + 1))
                    fi
                    ;;
                *) ;;
            esac
        done <<< "$(entries_of "${root}/")"
    done
    # Only objects under the proof data prefix.
    if [[ -n "$(entries_of "${DATA_PREFIX}")" ]]; then
        gc storage rm --recursive "gs://${BUCKET}/${DATA_PREFIX}" >/dev/null
        echo "deleted: objects under gs://${BUCKET}/${DATA_PREFIX}"
    else
        echo "absent: objects under gs://${BUCKET}/${DATA_PREFIX}"
    fi
    # Verify: a run entry that survives the deletion is a failure, not a silent success.
    for root in "${CONTROL_ROOTS[@]}"; do
        if [[ -n "$(entries_of "${root}/" | grep "^gs://${BUCKET}/${root}/${RUN_PREFIX}" || true)" ]]; then
            echo "failed: ${RUN_PREFIX}* entries remain under ${root}/" >&2
            root_failures=$((root_failures + 1))
        fi
    done
    if [[ "${root_failures}" -ne 0 ]]; then
        echo "cleanup incomplete: ${root_failures} failure(s); run cleanup again and check with list" >&2
        exit 1
    fi
}

case "${1:-}" in
    preflight) preflight ;;
    create) create ;;
    list) list ;;
    cleanup) cleanup ;;
    *)
        echo "usage: $0 preflight | create | list | cleanup" >&2
        exit 2
        ;;
esac
