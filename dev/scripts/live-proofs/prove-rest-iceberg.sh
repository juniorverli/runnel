#!/usr/bin/env bash
# Live proof of the generic Iceberg REST catalog kind on an S3-compatible store, read back by Trino.
#
# Not run by CI and not run when it was written. It writes a namespace, a table, a data file and two
# snapshots to the catalog and bucket you name, and it has no defaults for them: a default would be a
# shared resource. It needs the same RUNNEL_LIVE_REST_ICEBERG_* variables as
# adapters/iceberg/tests/rest_live.rs (read that header), plus:
#
#   RUNNEL_LIVE_REST_TRINO_SERVER   the Trino coordinator, such as http://127.0.0.1:8080
#   RUNNEL_LIVE_REST_TRINO_CATALOG  a Trino catalog on the same REST catalog, with its static S3 settings
#   RUNNEL_LIVE_REST_TRINO_VENDED   optional: a second Trino catalog on the same REST catalog that reads
#                                   with vended credentials (Trino's REST catalog setting for them; from
#                                   memory, unverified). It settles whether the table location lets a
#                                   vended reader see the data file.
#
# Steps: run the ignored test (create table, two snapshots, a retry that writes nothing, the catalog
# reports both snapshots); then count the rows through each Trino catalog and print the result. The
# evidence is the printed output, to be pasted into docs/compatibility/iceberg-destination.md by hand.
# Nothing is deleted: drop the table and the bucket prefix yourself when you are done.
set -euo pipefail
: "${RUNNEL_LIVE_REST_ICEBERG:?Set RUNNEL_LIVE_REST_ICEBERG=1 to allow writes}"
: "${RUNNEL_LIVE_REST_ICEBERG_NAMESPACE:?Name a namespace starting with runnel_e2e_}"
: "${RUNNEL_LIVE_REST_TRINO_SERVER:?Name the Trino server}"
: "${RUNNEL_LIVE_REST_TRINO_CATALOG:?Name the Trino catalog}"
command -v trino >/dev/null || { echo "The trino CLI is required" >&2; exit 2; }

repo=$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT

(
    cd "$repo"
    cargo test -p runnel-iceberg --features rest,publish,sigv4 --test rest_live \
        -- --ignored --nocapture publishes_snapshots_to_a_rest_catalog_on_s3
) 2>&1 | tee "$work/test.log"

line() { sed -n "s/^$1=//p" "$work/test.log" | tail -n 1; }
table=$(line LIVE_TABLE)
snapshots=$(line LIVE_SNAPSHOTS)
[[ -n "$table" && "$snapshots" == 2 ]] || { echo "The test did not report two snapshots" >&2; exit 1; }
namespace=${table%%.*}
name=${table#*.}
echo "Table: $table at $(line LIVE_TABLE_LOCATION)"

count() {
    trino --server "$RUNNEL_LIVE_REST_TRINO_SERVER" --catalog "$1" --schema "$namespace" \
        --output-format CSV_UNQUOTED --execute "SELECT count(*) FROM \"$name\""
}

rows=$(count "$RUNNEL_LIVE_REST_TRINO_CATALOG")
echo "Rows read by Trino (static credentials): $rows"
[[ "$rows" -gt 0 ]] || { echo "Trino read no rows" >&2; exit 1; }

if [[ -n "${RUNNEL_LIVE_REST_TRINO_VENDED:-}" ]]; then
    if vended=$(count "$RUNNEL_LIVE_REST_TRINO_VENDED" 2>"$work/vended.err"); then
        echo "Rows read by Trino (vended credentials): $vended"
    else
        echo "Trino with vended credentials was refused:" >&2
        cat "$work/vended.err" >&2
        echo "The table location is outside what the catalog vends; set RUNNEL_LIVE_REST_ICEBERG_TABLE_LOCATION to the prefix root." >&2
        exit 1
    fi
fi
echo "Proof complete: both snapshots committed and the rows were read back."
