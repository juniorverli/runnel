#!/usr/bin/env bash
# Read-only collision check of the DataFusion live proof. Lists the control families one level deep and
# the data prefix, and stops when a name of this proof is taken. Run it before the first write.
#
#   CLOUD_PROOF_WORK=$HOME/runnel-proof-work/df ./check-collisions.sh
set -euo pipefail

source "$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)/lib.sh"
cloud_proof_require_work
cloud_proof_require_cloud

taken=0
for family in connections runs commits outcomes derived-outputs; do
    set +e
    listing="$(gcloud storage ls --project "$CLOUD_PROOF_PROJECT" "gs://$CLOUD_PROOF_BUCKET/$family/" 2>&1)"
    set -e
    hits="$(printf '%s\n' "$listing" | grep "/$CLOUD_PROOF_CONNECTION_PREFIX" || true)"
    if [[ -n "$hits" ]]; then
        echo "TAKEN $family: $hits" >&2
        taken=$((taken + 1))
    else
        echo "free  $family/ ($(printf '%s\n' "$listing" | grep -c 'gs://' || true) entries listed, none named $CLOUD_PROOF_CONNECTION_PREFIX*)"
    fi
done
if [[ -n "$(cloud_proof_list "$CLOUD_PROOF_DATA_PREFIX")" ]]; then
    echo "TAKEN data prefix $CLOUD_PROOF_DATA_PREFIX holds objects" >&2
    taken=$((taken + 1))
else
    echo "free  $CLOUD_PROOF_DATA_PREFIX"
fi
if [[ $taken -ne 0 && "${CLOUD_PROOF_REUSE:-0}" != 1 ]]; then
    cloud_proof_die "$taken names are taken; run cleanup.sh first, or set CLOUD_PROOF_REUSE=1"
fi
echo "proof: collision check done"
