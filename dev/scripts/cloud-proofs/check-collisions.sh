#!/usr/bin/env bash
# Read-only check before the first write of a proof run. It lists the pipeline prefixes under the
# data prefix (one level, not recursive; each holds a pipeline's data and its control records) to
# see whether any name is already taken, and lists the data prefix. Nothing is written. The operator's approval covers this listing and no other read
# outside the two approved prefixes.
#
#   CLOUD_PROOF_WORK=$HOME/runnel-proof-work/run1 ./check-collisions.sh
set -euo pipefail

source "$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)/lib.sh"
cloud_proof_require_work
cloud_proof_require_cloud

echo "proof: pipeline prefixes under $CLOUD_PROOF_DATA_PREFIX (one level):" >&2
err="$CLOUD_PROOF_WORK/collisions.err"
if ! root_listing="$(gcloud storage ls --project "$CLOUD_PROOF_PROJECT" "gs://$CLOUD_PROOF_BUCKET/$CLOUD_PROOF_DATA_PREFIX" 2>"$err")"; then
    if grep -q 'matched no objects' "$err"; then
        root_listing=""
    else
        cat "$err" >&2
        cloud_proof_die "listing of $CLOUD_PROOF_DATA_PREFIX failed; fix the operator login before any write"
    fi
fi
printf '%s\n' "$root_listing" | sed '/^$/d' | sed "s#gs://$CLOUD_PROOF_BUCKET/##"

listing_names="$(printf '%s\n' "$root_listing" | sed "s#gs://$CLOUD_PROOF_BUCKET/##")"
ours="$(
    for id in $CLOUD_PROOF_OWN_PIPELINES; do
        printf '%s\n' "$listing_names" | grep -x "$(cloud_proof_data_prefix_of "$id")" || true
    done
)"
data="$(cloud_proof_list "$CLOUD_PROOF_DATA_PREFIX")"

status=0
if [[ -n "$ours" ]]; then
    echo "FAIL pipeline prefixes of this proof already exist:" >&2
    printf '%s\n' "$ours" >&2
    status=1
else
    echo "PASS no pipeline prefix of this proof exists"
fi
if [[ -n "$data" ]]; then
    echo "FAIL $CLOUD_PROOF_DATA_PREFIX already holds objects:" >&2
    printf '%s\n' "$data" | head -20 >&2
    status=1
else
    echo "PASS $CLOUD_PROOF_DATA_PREFIX is empty"
fi
exit "$status"
