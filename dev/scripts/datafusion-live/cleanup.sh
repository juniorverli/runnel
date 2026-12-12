#!/usr/bin/env bash
# Deletes what the DataFusion live proof wrote: the control entries of every connection in
# DF_OWN_CONNECTIONS (input, output and origin connections) and the data prefix e2e-datafusion/.
# Nothing else is deleted, and nothing by pattern. It lists first, saves the list, deletes, then lists
# again and fails if anything of the proof remains.
#
#   CLOUD_PROOF_WORK=$HOME/runnel-proof-work/df CLOUD_PROOF_DRY_RUN=1 ./cleanup.sh     (lists only)
#   CLOUD_PROOF_WORK=$HOME/runnel-proof-work/df CLOUD_PROOF_CONFIRM_DELETE=1 ./cleanup.sh
set -euo pipefail

source "$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)/lib.sh"
cloud_proof_require_work

dry_run="${CLOUD_PROOF_DRY_RUN:-0}"
if [[ "$dry_run" != 1 && "${CLOUD_PROOF_CONFIRM_DELETE:-0}" != 1 ]]; then
    cloud_proof_die "cleanup deletes objects in the test bucket; set CLOUD_PROOF_CONFIRM_DELETE=1, or CLOUD_PROOF_DRY_RUN=1 to list"
fi
cloud_proof_require_cloud

# One listing per control family finds the ids of this proof that exist. Each must be one of
# DF_OWN_CONNECTIONS, so a name that only looks alike is reported and left alone.
found=""
for family in connections runs commits outcomes derived-outputs; do
    names="$(gcloud storage ls --project "$CLOUD_PROOF_PROJECT" "gs://$CLOUD_PROOF_BUCKET/$family/" 2>/dev/null |
        sed -e "s#gs://$CLOUD_PROOF_BUCKET/$family/##" -e 's#/$##' -e 's#\.json$##' | grep "^$CLOUD_PROOF_CONNECTION_PREFIX" || true)"
    for id in $names; do
        case " $DF_OWN_CONNECTIONS " in
            *" $id "*)
                case " $found " in
                    *" $id "*) ;;
                    *) found="$found $id" ;;
                esac
                ;;
            *) echo "proof: left in place, not one of this proof's ids: $family/$id" >&2 ;;
        esac
    done
done
echo "proof: ids found:$found" >&2
# The data prefix is wholly this proof's; the ids add their control prefixes. The ids are a
# space-separated list, split on purpose.
# shellcheck disable=SC2086
prefixes="$( { echo "$CLOUD_PROOF_DATA_PREFIX"; [[ -n "$found" ]] && cloud_proof_prefixes_for $found; } | sort -u)"
LISTING="$CLOUD_PROOF_WORK/cleanup-listing.txt"
: >"$LISTING"
while IFS= read -r prefix; do
    [[ -n "$prefix" ]] || continue
    echo "# prefix $prefix" >>"$LISTING"
    cloud_proof_list "$prefix" >>"$LISTING"
done <<EOF
$prefixes
EOF
objects="$(grep -c -v '^#' "$LISTING" || true)"
echo "proof: $objects objects listed, saved to $LISTING" >&2
if [[ "$dry_run" == 1 ]]; then
    echo "proof: dry run, nothing deleted"
    exit 0
fi

while IFS= read -r prefix; do
    [[ -n "$prefix" ]] || continue
    if [[ -n "$(cloud_proof_list "$prefix")" ]]; then
        cloud_proof_require_in_scope "$prefix"
        case "$prefix" in
            */) gcloud storage rm --recursive --project "$CLOUD_PROOF_PROJECT" "gs://$CLOUD_PROOF_BUCKET/$prefix" >/dev/null ;;
            *) gcloud storage rm --project "$CLOUD_PROOF_PROJECT" "gs://$CLOUD_PROOF_BUCKET/$prefix" >/dev/null ;;
        esac
    fi
done <<EOF
$prefixes
EOF

remaining=0
while IFS= read -r prefix; do
    [[ -n "$prefix" ]] || continue
    if [[ -n "$(cloud_proof_list "$prefix")" ]]; then
        echo "remaining under $prefix" >&2
        remaining=$((remaining + 1))
    fi
done <<EOF
$prefixes
EOF
# A fresh listing of every family, by the proof's name prefix.
for family in connections runs commits outcomes derived-outputs; do
    left="$(gcloud storage ls --project "$CLOUD_PROOF_PROJECT" "gs://$CLOUD_PROOF_BUCKET/$family/" 2>/dev/null | grep "/$CLOUD_PROOF_CONNECTION_PREFIX" || true)"
    if [[ -n "$left" ]]; then
        echo "remaining in $family: $left" >&2
        remaining=$((remaining + 1))
    fi
done
cloud_proof_check "nothing of this proof remains after cleanup" "$([[ "$remaining" -eq 0 ]] && echo 0 || echo 1)" "remaining=$remaining"
echo "proof: deleted list is in $LISTING"
[[ $CLOUD_PROOF_FAILURES -eq 0 ]]
