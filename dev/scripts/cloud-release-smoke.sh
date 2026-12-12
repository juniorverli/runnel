#!/usr/bin/env bash
# Opt-in release smoke against a DISPOSABLE GCS bucket and BigQuery dataset.
#
#   RUNNEL_CLOUD_SMOKE=disposable-gcp-writes \
#   RUNNEL_SMOKE_PROJECT=... RUNNEL_SMOKE_LOCATION=US \
#   RUNNEL_SMOKE_BUCKET=runnel-smoke-... RUNNEL_SMOKE_DATASET=runnel_smoke_... \
#   RUNNEL_SMOKE_RESTRICTED_CREDENTIALS=/path/key.json \
#   dev/scripts/cloud-release-smoke.sh [--dry-run] [OUTPUT_DIR]
#
# It writes to GCP and is never run by CI. Without the opt-in value and every
# target it refuses (exit 64) before any cloud or CLI call. --dry-run checks
# the gates and prints the plan, again without any cloud call. See
# docs/operations/ci-and-release-smoke.md for prerequisites and scenarios.
set -euo pipefail

cd "$(dirname "$0")/../.."
refuse() { echo "cloud-release-smoke: refused: $*" >&2; exit 64; }

dry_run=0
out=target/cloud-release-smoke
positional=0
for argument in "$@"; do
  case $argument in
    --dry-run) dry_run=1 ;;
    -*) refuse "unknown option $argument" ;;
    *) ((positional++ == 0)) || refuse "more than one output directory"; out=$argument ;;
  esac
done

[[ ${RUNNEL_CLOUD_SMOKE:-} == disposable-gcp-writes ]] ||
  refuse "set RUNNEL_CLOUD_SMOKE=disposable-gcp-writes to allow writes to a disposable project"
for name in RUNNEL_SMOKE_PROJECT RUNNEL_SMOKE_LOCATION RUNNEL_SMOKE_BUCKET RUNNEL_SMOKE_DATASET; do
  [[ -n ${!name:-} ]] || refuse "$name is required"
done
project=$RUNNEL_SMOKE_PROJECT location=$RUNNEL_SMOKE_LOCATION
bucket=$RUNNEL_SMOKE_BUCKET dataset=$RUNNEL_SMOKE_DATASET
[[ $bucket == runnel-smoke-* ]] || refuse "bucket name must start with runnel-smoke-"
[[ $dataset == runnel_smoke_* ]] || refuse "dataset name must start with runnel_smoke_"
[[ $bucket =~ ^[a-z0-9][a-z0-9._-]{2,62}$ ]] || refuse "bucket name is not a plain GCS bucket name"
[[ $dataset =~ ^[A-Za-z0-9_]+$ ]] || refuse "dataset name is not a plain BigQuery dataset id"
[[ $project =~ ^[a-z][a-z0-9-]{4,28}[a-z0-9]$ ]] || refuse "project id is not a plain GCP project id"
[[ $location =~ ^[A-Za-z0-9-]+$ ]] || refuse "location is not a plain BigQuery location"
skip_iam=${RUNNEL_SMOKE_SKIP_IAM:-0}
restricted=${RUNNEL_SMOKE_RESTRICTED_CREDENTIALS:-}
if [[ $skip_iam != 1 ]]; then
  [[ -n $restricted ]] ||
    refuse "set RUNNEL_SMOKE_RESTRICTED_CREDENTIALS (an identity without dataset metadata access) or RUNNEL_SMOKE_SKIP_IAM=1"
  [[ $dry_run == 1 || -f $restricted ]] || refuse "restricted credentials file not found"
fi
bin=${RUNNEL_SMOKE_BIN:-target/debug/runnel}

run=${RUNNEL_SMOKE_RUN_ID:-$(openssl rand -hex 6)}
[[ $run =~ ^[0-9a-f]{12}$ ]] || refuse "RUNNEL_SMOKE_RUN_ID must be 12 lowercase hex characters"
owner="smoke-$run"
table_prefix="smoke_$run"
gcs_prefix="runnel-smoke/$owner/"

if ((dry_run)); then
  cat <<PLAN
cloud-release-smoke dry run (no cloud, no CLI call)
  project=$project location=$location
  bucket=gs://$bucket (must carry label runnel-smoke=disposable)
  dataset=$project:$dataset (must carry label runnel-smoke=disposable)
  owned objects: names containing $owner; owned tables: ${table_prefix}_* and ownership-labelled attempt stages
  scenarios: gcs-publish-and-reuse, gcs-status-after-publication, gcs-concurrent-conflict,
             bigquery-publish-and-reuse, bigquery-foreign-table-refused,
             bigquery-metadata-permission-denied$([[ $skip_iam == 1 ]] && echo " (SKIPPED: RUNNEL_SMOKE_SKIP_IAM=1)")
PLAN
  exit 0
fi

command -v gcloud >/dev/null || refuse "gcloud is required"
command -v bq >/dev/null || refuse "bq is required"
command -v openssl >/dev/null || refuse "openssl is required"
[[ -x $bin ]] || refuse "$bin not found; build a DEBUG binary (cargo build -p runnel --features bigquery): the loopback HTTPS source needs RUNNEL_TEST_CA_CERT, honored only in debug builds"

ci_bin=$(dev/scripts/runnel-ci.sh --print-path)

mkdir -p "$out"
out=$(cd "$out" && pwd)
work=$(mktemp -d)
evidence="$out/evidence.json"
: >"$work/results.jsonl"
server_pid=
failures=0
# Cloud cleanup is allowed only after the bucket and dataset were verified as
# disposable; a refused target is never mutated, whatever its name looks like.
targets_validated=0
cleanup_failures=0

json_get() { # file dotted.path -> value or empty
  "$ci_bin" json-get "$1" "$2" --optional
}
run_error_code() { # Lifecycle events precede the final error envelope on stderr.
  tail -n 1 "$1" | "$ci_bin" json-get - code --optional
}
record() { # scenario status detail
  "$ci_bin" smoke-record "$1" "$2" "$3" >>"$work/results.jsonl"
  echo "[$2] $1: $3" >&2
  [[ $2 == failed ]] && failures=$((failures + 1))
  return 0
}
expected_scenarios="preflight gcs-publish-and-reuse gcs-status-after-publication gcs-concurrent-conflict bigquery-publish-and-reuse bigquery-foreign-table-refused bigquery-metadata-permission-denied cleanup"
write_evidence() {
  "$ci_bin" smoke-evidence "$work/results.jsonl" "$evidence" "$owner" "$expected_scenarios"
}

owned_tables() { # [targets] -> sorted identities; any incomplete discovery fails closed
  "$ci_bin" smoke-owned-tables "$project" "$dataset" "$location" "$table_prefix" "$bucket" "$owner" "${1:-all}"
}
cleanup() {
  status=$?
  trap - EXIT
  [[ -z $server_pid ]] || { kill "$server_pid" 2>/dev/null || true; wait "$server_pid" 2>/dev/null || true; }
  if ((targets_validated)); then
    # Targets use the random token; stages require the exact scoped ownership label.
    if tables=$(owned_tables 2>/dev/null); then
      for table in $tables; do
        bq --project_id="$project" --location="$location" rm -f -t "$project:$dataset.$table" >/dev/null 2>&1 ||
          { echo "cleanup: could not delete table $table" >&2; cleanup_failures=$((cleanup_failures + 1)); }
      done
    else
      echo "cleanup: could not discover owned tables; targets or attempt stages may remain for $owner" >&2
      cleanup_failures=$((cleanup_failures + 1))
    fi
    if remaining_tables=$(owned_tables 2>/dev/null); then
      if [[ -n $remaining_tables ]]; then
        echo "cleanup: owned tables remain: $remaining_tables" >&2
        cleanup_failures=$((cleanup_failures + 1))
      fi
    else
      echo "cleanup: could not verify table removal for $owner" >&2
      cleanup_failures=$((cleanup_failures + 1))
    fi
    if gcloud storage ls --project="$project" "gs://$bucket/**" >"$work/objects.txt" 2>/dev/null; then
      # A path component is the owner token or "<token>-<suffix>"; a substring is not enough.
      grep -E "^gs://$bucket/(.*/)?$owner(-[a-z]+)?/" "$work/objects.txt" >"$work/owned.txt" || true
      if [[ -s $work/owned.txt ]]; then
        tr '\n' '\0' <"$work/owned.txt" | xargs -0 gcloud storage rm --project="$project" >/dev/null 2>&1 ||
          { echo "cleanup: could not delete every owned object (name contains $owner)" >&2; cleanup_failures=$((cleanup_failures + 1)); }
      fi
    else
      echo "cleanup: could not list bucket; owned objects (name contains $owner) may remain" >&2
      cleanup_failures=$((cleanup_failures + 1))
    fi
  fi
  if ((cleanup_failures)); then
    record cleanup failed "$cleanup_failures cleanup step(s) failed; resources named with $owner may remain"
  elif ((targets_validated)); then
    record cleanup passed "owned objects and tables removed"
  else
    record cleanup skipped "targets were not validated; nothing was deleted"
  fi
  write_evidence
  if ((failures)) && ((status == 0)); then status=1; fi
  rm -rf "$work"
  exit "$status"
}
trap cleanup EXIT

label_of() { # kind target -> label value
  case $1 in
    bucket) gcloud storage buckets describe "gs://$2" --project="$project" --format=json ;;
    dataset) bq --project_id="$project" show --format=json "$project:$2" ;;
  esac | "$ci_bin" json-get - labels.runnel-smoke --optional
}
[[ $(label_of bucket "$bucket") == disposable ]] ||
  { record preflight failed "bucket lacks label runnel-smoke=disposable"; exit 64; }
[[ $(label_of dataset "$dataset") == disposable ]] ||
  { record preflight failed "dataset lacks label runnel-smoke=disposable"; exit 64; }
targets_validated=1
record preflight passed "bucket and dataset carry the disposable label"

# Loopback HTTPS source: no provider API, no secrets.
cat >"$work/openssl.cnf" <<'CNF'
[req]
distinguished_name = dn
x509_extensions = ext
prompt = no
[dn]
CN = localhost
[ext]
subjectAltName = DNS:localhost
CNF
openssl req -x509 -newkey rsa:2048 -nodes -days 1 -config "$work/openssl.cnf" \
  -keyout "$work/key.pem" -out "$work/ca.pem" >/dev/null 2>&1
: >"$work/requests.log"
"$ci_bin" smoke-server "$work" &
server_pid=$!
for _ in $(seq 1 50); do [[ -s $work/port ]] && break; sleep 0.1; done
[[ -s $work/port ]] || { record preflight failed "loopback source did not start"; exit 1; }
port=$(<"$work/port")
export RUNNEL_TEST_CA_CERT="$work/ca.pem"

"$ci_bin" smoke-documents "$work" "$port" "$bucket" "$gcs_prefix" "$project" "$dataset" "$location" "$table_prefix"
sed -i.bak "s/OWNER/$owner/" "$work"/connection-*.json && rm -f "$work"/*.bak

"$bin" validate --source "$work/source.json" --connection "$work/connection-gcs.json" \
  --destination "$work/destination-gcs.json" >/dev/null 2>&1 || { record preflight failed "GCS documents do not validate"; exit 1; }
"$bin" validate --source "$work/source.json" --connection "$work/connection-bq.json" \
  --destination "$work/destination-bq.json" >/dev/null 2>&1 || { record preflight failed "BigQuery documents do not validate"; exit 1; }

requests() { wc -l <"$work/requests.log" | tr -d ' '; }
cli_run() { # name suffix key [extra env assignments...] ; sets rc, output file $work/NAME.json
  local name=$1 suffix=$2 key=$3
  shift 3
  set +e
  env "$@" RUNNEL_CONTROL_BUCKET="$bucket" "$bin" run --source "$work/source.json" \
    --connection "$work/connection-$suffix.json" --destination "$work/destination-${suffix/iam/bq}.json" \
    --idempotency-key "$key-$run" --json >"$work/$name.json" 2>"$work/$name.err"
  rc=$?
  set -e
}
table_rows() { # table -> row count
  bq --project_id="$project" --location="$location" query --nouse_legacy_sql --format=json \
    "SELECT COUNT(*) AS n FROM \`$project.$dataset.$1\`" | "$ci_bin" json-get - 0.n
}

# 1. GCS: publish, then the same idempotency key returns the stored outcome.
cli_run g1 gcs g1
first_rc=$rc
before=$(requests)
cli_run g1b gcs g1
if [[ $first_rc == 0 && $(json_get "$work/g1.json" status) == succeeded && $rc == 0 &&
  $(json_get "$work/g1b.json" reused) == true && $(requests) == "$before" ]]; then
  record gcs-publish-and-reuse passed "published once; reuse made no new source request"
else
  record gcs-publish-and-reuse failed "first rc=$first_rc status=$(json_get "$work/g1.json" status); second rc=$rc reused=$(json_get "$work/g1b.json" reused) requests $before->$(requests)"
fi

# 1b. The published run is readable from the commit pointer, read-only.
run_id=$(json_get "$work/g1.json" run_id)
if [[ -n $run_id ]] &&
  "$bin" status --run-id "$run_id" --connection "$work/connection-gcs.json" --json >"$work/status.json" 2>"$work/status.err" &&
  [[ $(json_get "$work/status.json" state) == succeeded ]]; then
  record gcs-status-after-publication passed "status reports the published run as succeeded"
else
  record gcs-status-after-publication failed "run_id='$run_id' state='$(json_get "$work/status.json" state)'"
fi

# 2. GCS: a second run on a connection with an active run is refused while the
# first one provably holds the lease (its source request arrived and is slow).
touch "$work/slow"
(cli_run g2a gcs g2a; echo "$rc" >"$work/g2a.rc") &
holder=$!
holding=0
for _ in $(seq 1 100); do
  if [[ $(requests) -gt $before ]]; then holding=1; break; fi
  sleep 0.2
done
cli_run g2b gcs g2b
refused_rc=$rc
wait "$holder" || true
rm -f "$work/slow"
if ((holding)) && [[ $(cat "$work/g2a.rc" 2>/dev/null) == 0 ]] && [[ $refused_rc != 0 ]] &&
  [[ $(run_error_code "$work/g2b.err") == connection_active ]]; then
  record gcs-concurrent-conflict passed "second run refused with connection_active while the first held the lease"
else
  record gcs-concurrent-conflict failed "holding=$holding holder_rc=$(cat "$work/g2a.rc" 2>/dev/null) second rc=$refused_rc code=$(run_error_code "$work/g2b.err")"
fi

# 3. BigQuery: publish, reuse, then refuse a table whose ownership label was removed.
cli_run b1 bq b1
first_rc=$rc
table=$(owned_tables targets | sed -n 1p)
if [[ $first_rc == 0 && -n $table && $(table_rows "$table") == 2 ]]; then
  cli_run b1b bq b1
  if [[ $rc == 0 && $(json_get "$work/b1b.json" reused) == true && $(table_rows "$table") == 2 ]]; then
    record bigquery-publish-and-reuse passed "2 rows; reuse added none"
  else
    record bigquery-publish-and-reuse failed "reuse rc=$rc"
  fi
  bq --project_id="$project" --location="$location" update --clear_label runnel-connection "$project:$dataset.$table" >/dev/null
  cli_run b2 bq b2
  if [[ $rc != 0 ]] && grep -q RNL-BIGQUERY-TABLE-NOT-OWNED "$work/b2.json" "$work/b2.err" && [[ $(table_rows "$table") == 2 ]]; then
    record bigquery-foreign-table-refused passed "unlabeled table refused; rows unchanged"
  else
    record bigquery-foreign-table-refused failed "rc=$rc or code missing or rows changed"
  fi
else
  record bigquery-publish-and-reuse failed "first run rc=$first_rc table='$table'"
  record bigquery-foreign-table-refused failed "not run: no published table"
fi

# 4. BigQuery: an identity without dataset metadata access is stopped before provider effects.
if [[ $skip_iam == 1 ]]; then
  record bigquery-metadata-permission-denied skipped "RUNNEL_SMOKE_SKIP_IAM=1"
else
  if tables_before=$(owned_tables); then
    cli_run i1 iam i1 GOOGLE_APPLICATION_CREDENTIALS="$restricted"
    if tables_after=$(owned_tables) && [[ $rc != 0 && $tables_after == "$tables_before" ]] &&
      grep -q RNL-BIGQUERY-TABLE-METADATA-PERMISSION-DENIED "$work/i1.json" "$work/i1.err"; then
      record bigquery-metadata-permission-denied passed "denied before any target or attempt staging table was created"
    else
      record bigquery-metadata-permission-denied failed "rc=$rc, code missing, table identities changed, or discovery incomplete"
    fi
  else
    record bigquery-metadata-permission-denied failed "could not discover owned tables before invocation; IAM run not attempted"
  fi
fi
