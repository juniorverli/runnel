#!/usr/bin/env bash
# Deletes what the cloud proof wrote: the control prefix and the data prefix of each
# connection in CLOUD_PROOF_OWN_CONNECTIONS, or of the subset named in CLOUD_PROOF_ONLY (a space-separated list
# of those ids). Nothing else is deleted. Other proofs' objects under the same prefixes are listed
# and left in place. The script lists first, saves the list, deletes, then checks that each prefix
# it touched is empty.
#
#   CLOUD_PROOF_WORK=$HOME/runnel-proof-work/run2 CLOUD_PROOF_CONFIRM_DELETE=1 ./cleanup.sh
#   CLOUD_PROOF_WORK=$HOME/runnel-proof-work/run2 CLOUD_PROOF_ONLY="runnel-e2e-cas" CLOUD_PROOF_CONFIRM_DELETE=1 ./cleanup.sh
#   CLOUD_PROOF_WORK=$HOME/runnel-proof-work/run2 CLOUD_PROOF_DRY_RUN=1 ./cleanup.sh    (lists only)
set -euo pipefail

source "$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)/lib.sh"
cloud_proof_require_work

selected="$CLOUD_PROOF_OWN_CONNECTIONS"
if [[ -n "${CLOUD_PROOF_ONLY:-}" ]]; then
    for id in $CLOUD_PROOF_ONLY; do
        case " $CLOUD_PROOF_OWN_CONNECTIONS " in
            *" $id "*) ;;
            *) cloud_proof_die "not one of this proof's connections: $id" ;;
        esac
    done
    selected="$CLOUD_PROOF_ONLY"
fi

dry_run="${CLOUD_PROOF_DRY_RUN:-0}"
if [[ "$dry_run" != 1 && "${CLOUD_PROOF_CONFIRM_DELETE:-0}" != 1 ]]; then
    cloud_proof_die "cleanup deletes objects in the test bucket; set CLOUD_PROOF_CONFIRM_DELETE=1 to run it, or CLOUD_PROOF_DRY_RUN=1 to list"
fi
cloud_proof_require_cloud

# The ids are a space-separated list, split on purpose.
# shellcheck disable=SC2086
prefixes="$(cloud_proof_prefixes_for $selected)"
LISTING="$CLOUD_PROOF_WORK/cleanup-listing.txt"
: >"$LISTING"
{
    while IFS= read -r prefix; do
        [[ -n "$prefix" ]] || continue
        echo "# prefix $prefix"
        cloud_proof_list "$prefix"
    done <<EOF
$prefixes
EOF
} >"$LISTING"
objects="$(grep -c -v '^#' "$LISTING" || true)"
echo "proof: $objects objects listed under $(echo "$prefixes" | wc -l | tr -d ' ') prefixes, saved to $LISTING" >&2

# Other proofs' state under the same families: listed for the record, never deleted here.
others="$(gcloud storage ls --project "$CLOUD_PROOF_PROJECT" "gs://$CLOUD_PROOF_BUCKET/connections/" 2>/dev/null | sed "s#gs://$CLOUD_PROOF_BUCKET/##" |
    grep "^connections/$CLOUD_PROOF_CONNECTION_PREFIX" || true)"
while IFS= read -r prefix; do
    [[ -n "$prefix" ]] || continue
    own=0
    for id in $CLOUD_PROOF_OWN_CONNECTIONS; do
        [[ "$prefix" == "connections/$id/" ]] && own=1
    done
    if [[ $own -eq 0 ]]; then
        echo "proof: left in place, not this proof's: $prefix" >&2
    fi
done <<EOF
$others
EOF

if [[ "$dry_run" == 1 ]]; then
    echo "proof: dry run, nothing deleted"
    exit 0
fi

if [[ "$objects" -gt 0 ]]; then
    while IFS= read -r prefix; do
        [[ -n "$prefix" ]] || continue
        if [[ -n "$(cloud_proof_list "$prefix")" ]]; then
            cloud_proof_require_in_scope "$prefix"
            gcloud storage rm --recursive --project "$CLOUD_PROOF_PROJECT" "gs://$CLOUD_PROOF_BUCKET/$prefix" >/dev/null
        fi
    done <<EOF
$prefixes
EOF
fi

remaining=0
while IFS= read -r prefix; do
    [[ -n "$prefix" ]] || continue
    if [[ -n "$(cloud_proof_list "$prefix")" ]]; then
        remaining=$((remaining + 1))
    fi
done <<EOF
$prefixes
EOF

cloud_proof_check "every prefix this run touched is empty after cleanup" "$([[ "$remaining" -eq 0 ]] && echo 0 || echo 1)" "remaining=$remaining"
echo "proof: deleted list is in $LISTING"
[[ $CLOUD_PROOF_FAILURES -eq 0 ]]
