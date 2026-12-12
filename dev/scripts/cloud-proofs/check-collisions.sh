#!/usr/bin/env bash
# Read-only check before the first write of a proof run. It lists the bucket's connection
# prefixes (one level, not recursive) to see whether any name is already taken, and lists the
# data prefix. Nothing is written. The operator's approval covers this listing and no other read
# outside the two approved prefixes.
#
#   CLOUD_PROOF_WORK=$HOME/runnel-proof-work/run1 ./check-collisions.sh
set -euo pipefail

source "$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)/lib.sh"
cloud_proof_require_work
cloud_proof_require_cloud

echo "proof: connection prefixes at the bucket root (one level):" >&2
err="$CLOUD_PROOF_WORK/collisions.err"
if ! root_listing="$(gcloud storage ls --project "$CLOUD_PROOF_PROJECT" "gs://$CLOUD_PROOF_BUCKET/connections/" 2>"$err")"; then
    cat "$err" >&2
    cloud_proof_die "listing of connections/ failed; fix the operator login before any write"
fi
printf '%s\n' "$root_listing" | sed '/^$/d' | sed "s#gs://$CLOUD_PROOF_BUCKET/##"

ours="$(printf '%s\n' "$root_listing" | sed "s#gs://$CLOUD_PROOF_BUCKET/##" | grep "^connections/$CLOUD_PROOF_CONNECTION_PREFIX" || true)"
data="$(cloud_proof_list "$CLOUD_PROOF_DATA_PREFIX")"

status=0
if [[ -n "$ours" ]]; then
    echo "FAIL control prefixes of this proof already exist:" >&2
    printf '%s\n' "$ours" >&2
    status=1
else
    echo "PASS no connections/$CLOUD_PROOF_CONNECTION_PREFIX* prefix exists"
fi
if [[ -n "$data" ]]; then
    echo "FAIL $CLOUD_PROOF_DATA_PREFIX already holds objects:" >&2
    printf '%s\n' "$data" | head -20 >&2
    status=1
else
    echo "PASS $CLOUD_PROOF_DATA_PREFIX is empty"
fi
exit "$status"
