#!/usr/bin/env bash
# Item 5 of the cloud proof: a derived view read of a segmented origin view of about 350k rows,
# and the incremental read after one more origin object. The origin is a PokeAPI connection in append
# mode with page size 1000: each run adds about 1,350 rows as two API pages. Its view is grown to
# CLOUD_PROOF_BULK_OBJECTS objects (default 260). Past 256 inline objects the view moves into segments, so
# the derived read follows segments. The origin's rows are fetched from PokeAPI, not copied: each run is
# one extract. Runs are paced, one at a time, CLOUD_PROOF_PACE_SECONDS apart (default 2). The first error or
# HTTP 429 stops the script.
#
# Numbers are reported as measured. Nothing is tuned here. The derived connection uses append_deduped,
# the mode a view stream must use, so the memory includes the dedup of the previous view.
#
#   CLOUD_PROOF_WORK=$HOME/runnel-proof-work/run3 CLOUD_PROOF_BIN=$HOME/runnel-proof-bin/integration/runnel ./item5-rss.sh
set -euo pipefail

source "$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)/lib.sh"
cloud_proof_require_work
cloud_proof_require_binary
cloud_proof_require_cloud

BULK=runnel-e2e-pokemon-bulk
DERIVED=runnel-e2e-derived-rss
TARGET_OBJECTS="${CLOUD_PROOF_BULK_OBJECTS:-260}"
PACE="${CLOUD_PROOF_PACE_SECONDS:-2}"
BULK_CONFIG="$CLOUD_PROOF_WORK/configs/bulk/connection.yaml"
DERIVED_PROJECT="$CLOUD_PROOF_WORK/configs/derived-rss/runnel.yaml"
OUT="$CLOUD_PROOF_WORK/item5"
# The derived read of 260 objects needs the dedup spill directory (without it the run fails at about 29 s
# with execution_failed, at the in-memory dedup buffer) and run limits above the defaults (64 MiB of
# dedup bytes, 100,000 records). A view connection cannot set its limits, so the run takes them as flags.
export RUNNEL_DEDUP_SPILL_DIR="$CLOUD_PROOF_WORK/spill"
mkdir -p -- "$RUNNEL_DEDUP_SPILL_DIR"
DERIVED_LIMITS=()
mkdir -p -- "$OUT"

"$CLOUD_PROOF_SCRIPT_DIR/gen-configs.sh" >/dev/null
cloud_proof_require_fresh "$DERIVED"

# Objects of the bulk view, inline and in segments, from the pointer alone.
view_objects() {
    local pointer="$OUT/bulk-pointer.json"
    if ! cloud_proof_fetch_pointer "$BULK" "$pointer"; then
        echo 0
        return 0
    fi
    python3 -I "$CLOUD_PROOF_SCRIPT_DIR/helpers/pointer.py" shape "$pointer" |
        jq --arg k "$CLOUD_PROOF_STREAM_KEY" '.streams[$k] | .inline_objects + .segment_objects'
}

# One paced extract of the bulk origin. Stops the script on any error or any 429 in its log.
bulk_run() {
    local label="$1" status
    sleep "$PACE"
    set +e
    "$CLOUD_PROOF_BIN" run --connection "$BULK_CONFIG" --json >"$OUT/$label.stdout" 2>"$OUT/$label.stderr"
    status=$?
    set -e
    if cloud_proof_names_429 "$OUT/$label.stderr"; then
        tail -n 3 "$OUT/$label.stderr" >&2 || true
        cloud_proof_die "PokeAPI answered HTTP 429 in run $label; stopped, nothing retried"
    fi
    if [[ $status -ne 0 ]]; then
        tail -n 3 "$OUT/$label.stderr" >&2 || true
        cloud_proof_die "bulk origin run $label exited $status; stopped"
    fi
}

echo "proof: growing the bulk origin to $TARGET_OBJECTS objects, paced $PACE s" >&2
count="$(view_objects)"
extra_runs=0
while [[ "$count" -lt "$TARGET_OBJECTS" ]]; do
    extra_runs=$((extra_runs + 1))
    bulk_run "bulk-run"
    count="$(view_objects)"
    echo "proof: bulk objects=$count" >&2
done
cloud_proof_check "bulk origin view reached the target" "$([[ "$count" -ge "$TARGET_OBJECTS" ]] && echo 0 || echo 1)" "objects=$count target=$TARGET_OBJECTS"

cloud_proof_fetch_pointer "$BULK" "$OUT/bulk-pointer.json"
segments="$(python3 -I "$CLOUD_PROOF_SCRIPT_DIR/helpers/pointer.py" shape "$OUT/bulk-pointer.json" | jq --arg k "$CLOUD_PROOF_STREAM_KEY" '.streams[$k].segments')"
segment_objects="$(python3 -I "$CLOUD_PROOF_SCRIPT_DIR/helpers/pointer.py" shape "$OUT/bulk-pointer.json" | jq --arg k "$CLOUD_PROOF_STREAM_KEY" '.streams[$k].segment_objects')"
inline_objects="$(python3 -I "$CLOUD_PROOF_SCRIPT_DIR/helpers/pointer.py" shape "$OUT/bulk-pointer.json" | jq --arg k "$CLOUD_PROOF_STREAM_KEY" '.streams[$k].inline_objects')"
echo "proof: origin pointer: segments=$segments segment_objects=$segment_objects inline_objects=$inline_objects" >&2
cloud_proof_check "the origin view moved into segments" "$([[ "$segments" -ge 1 ]] && echo 0 || echo 1)" "segments=$segments segment_objects=$segment_objects"

# The origin's rows, from the Parquet itself: every object, digest-checked by cloud_proof_download_view.
cloud_proof_download_view "$OUT/bulk-pointer.json" pokemon "$OUT/origin"
origin_objects="$(wc -l <"$OUT/origin/files.txt" | tr -d ' ')"
origin_stats="$(cloud_proof_view_stats "$OUT/origin/files.txt")"
origin_rows="$(echo "$origin_stats" | jq '.rows')"
origin_distinct="$(echo "$origin_stats" | jq '.distinct_raw_ids')"
echo "proof: origin view objects=$origin_objects rows=$origin_rows distinct=$origin_distinct" >&2
cloud_proof_check "100k or more rows in the origin view" "$([[ "$origin_rows" -ge 100000 ]] && echo 0 || echo 1)" "rows=$origin_rows"

# Cold start: the offline validation of the derived project, measured on its own.
read -r cold_rss cold_wall < <(cloud_proof_measure "$CLOUD_PROOF_BIN" validate --project "$DERIVED_PROJECT" --json)
echo "proof: cold start validate max_rss_bytes=$cold_rss wall_seconds=$cold_wall" >&2

# Full read: a fresh derived connection reads the whole segmented origin view.
set +e
/usr/bin/time -l -o "$OUT/full-time.txt" "$CLOUD_PROOF_BIN" run --project "$DERIVED_PROJECT" "${DERIVED_LIMITS[@]}" --json \
    >"$OUT/full.stdout" 2>"$OUT/full.stderr"
full_status=$?
set -e
cloud_proof_check "full read run succeeds" "$([[ $full_status -eq 0 ]] && echo 0 || echo 1)" "exit=$full_status"
full_rss="$(awk '/maximum resident set size/ { print $1 }' "$OUT/full-time.txt")"
full_wall="$(awk '/ real/ { print $1 }' "$OUT/full-time.txt" | head -n 1)"
echo "proof: full read max_rss_bytes=${full_rss:-unknown} wall_seconds=${full_wall:-unknown}" >&2

cloud_proof_fetch_pointer "$DERIVED" "$OUT/derived-pointer-full.json"
cloud_proof_download_view "$OUT/derived-pointer-full.json" pokemon "$OUT/derived-full"
full_stats="$(cloud_proof_view_stats "$OUT/derived-full/files.txt")"
full_derived_rows="$(echo "$full_stats" | jq '.rows')"
full_derived_distinct="$(echo "$full_stats" | jq '.distinct_raw_ids')"
full_extra="$(cloud_proof_ids_only_in "$OUT/derived-full/files.txt" "$OUT/origin/files.txt")"
full_missing="$(cloud_proof_ids_only_in "$OUT/origin/files.txt" "$OUT/derived-full/files.txt")"
cloud_proof_check "full read: derived rows equal origin rows" "$([[ "$full_derived_rows" -eq "$origin_rows" ]] && echo 0 || echo 1)" "derived=$full_derived_rows origin=$origin_rows"
cloud_proof_check "full read: derived ids are distinct" "$([[ "$full_derived_distinct" -eq "$full_derived_rows" ]] && echo 0 || echo 1)" "distinct=$full_derived_distinct"
cloud_proof_check "full read: derived holds no id the origin does not" "$([[ "$full_extra" -eq 0 ]] && echo 0 || echo 1)" "derived-only=$full_extra"
cloud_proof_check "full read: derived holds every origin id" "$([[ "$full_missing" -eq 0 ]] && echo 0 || echo 1)" "origin-only=$full_missing"

# Incremental read: one more origin object, then the derived connection reads only what is new.
echo "proof: one more origin object, then the incremental read" >&2
bulk_run "bulk-extra"
cloud_proof_fetch_pointer "$BULK" "$OUT/bulk-pointer-extra.json"
cloud_proof_download_view "$OUT/bulk-pointer-extra.json" pokemon "$OUT/origin-extra"
extra_origin_stats="$(cloud_proof_view_stats "$OUT/origin-extra/files.txt")"
origin_rows_extra="$(echo "$extra_origin_stats" | jq '.rows')"
origin_distinct_extra="$(echo "$extra_origin_stats" | jq '.distinct_raw_ids')"
echo "proof: origin view after one more object rows=$origin_rows_extra distinct=$origin_distinct_extra" >&2

set +e
/usr/bin/time -l -o "$OUT/incremental-time.txt" "$CLOUD_PROOF_BIN" run --project "$DERIVED_PROJECT" "${DERIVED_LIMITS[@]}" --json \
    >"$OUT/incremental.stdout" 2>"$OUT/incremental.stderr"
incremental_status=$?
set -e
cloud_proof_check "incremental read succeeds" "$([[ $incremental_status -eq 0 ]] && echo 0 || echo 1)" "exit=$incremental_status"
incremental_rss="$(awk '/maximum resident set size/ { print $1 }' "$OUT/incremental-time.txt")"
incremental_wall="$(awk '/ real/ { print $1 }' "$OUT/incremental-time.txt" | head -n 1)"
echo "proof: incremental read max_rss_bytes=${incremental_rss:-unknown} wall_seconds=${incremental_wall:-unknown}" >&2

cloud_proof_fetch_pointer "$DERIVED" "$OUT/derived-pointer-incremental.json"
cloud_proof_download_view "$OUT/derived-pointer-incremental.json" pokemon "$OUT/derived-incremental"
inc_stats="$(cloud_proof_view_stats "$OUT/derived-incremental/files.txt")"
inc_derived_rows="$(echo "$inc_stats" | jq '.rows')"
inc_derived_distinct="$(echo "$inc_stats" | jq '.distinct_raw_ids')"
inc_extra="$(cloud_proof_ids_only_in "$OUT/derived-incremental/files.txt" "$OUT/origin-extra/files.txt")"
inc_missing="$(cloud_proof_ids_only_in "$OUT/origin-extra/files.txt" "$OUT/derived-incremental/files.txt")"
cloud_proof_check "incremental read: derived rows equal origin rows" "$([[ "$inc_derived_rows" -eq "$origin_rows_extra" ]] && echo 0 || echo 1)" "derived=$inc_derived_rows origin=$origin_rows_extra"
cloud_proof_check "incremental read: derived ids are distinct" "$([[ "$inc_derived_distinct" -eq "$inc_derived_rows" ]] && echo 0 || echo 1)" "distinct=$inc_derived_distinct"
cloud_proof_check "incremental read: derived holds no id the origin does not" "$([[ "$inc_extra" -eq 0 ]] && echo 0 || echo 1)" "derived-only=$inc_extra"
cloud_proof_check "incremental read: derived holds every origin id" "$([[ "$inc_missing" -eq 0 ]] && echo 0 || echo 1)" "origin-only=$inc_missing"

{
    echo "origin: objects=$origin_objects rows=$origin_rows distinct=$origin_distinct segments=$segments segment_objects=$segment_objects inline_objects=$inline_objects"
    echo "derived full read: rows=$full_derived_rows distinct=$full_derived_distinct max_rss_bytes=${full_rss:-unknown} wall_seconds=${full_wall:-unknown}"
    echo "cold start (validate, offline): max_rss_bytes=$cold_rss wall_seconds=$cold_wall"
    echo "origin after one more object: rows=$origin_rows_extra distinct=$origin_distinct_extra"
    echo "derived incremental read: rows=$inc_derived_rows distinct=$inc_derived_distinct max_rss_bytes=${incremental_rss:-unknown} wall_seconds=${incremental_wall:-unknown}"
    echo "extra_runs=$extra_runs pace_seconds=$PACE"
} | tee "$OUT/report.txt"

echo "proof: item 5 failures=$CLOUD_PROOF_FAILURES"
[[ $CLOUD_PROOF_FAILURES -eq 0 ]]
