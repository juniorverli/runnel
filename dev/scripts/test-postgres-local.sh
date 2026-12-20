#!/usr/bin/env bash
# Counted correctness checks against an explicitly disposable loopback fixture.
# --external never provisions or calls Docker; no args provisions only on hosted Linux.
# --local-podman starts one disposable postgres:17 in rootless Podman for this run only, with a
# 512 MiB memory limit, published on a free loopback port, a password generated for the run and
# passed through the environment (never on a command line or in a file), and runs the destination
# and end-to-end tests. The source tests keep their fixed credentials and do not run in this mode.
set -euo pipefail
cd "$(dirname "$0")/../.."
source dev/scripts/ci-environment.sh
mode=${1:---hosted-container}
[[ $# -le 1 ]] || { echo 'usage: dev/scripts/test-postgres-local.sh [--external|--hosted-container|--local-podman]' >&2; exit 64; }
container_name=
container_tool=docker
test_log=
cleanup() {
  [[ -z $container_name ]] || ${container_tool:-docker} rm --force "$container_name" >/dev/null 2>&1 || true
  [[ -z $test_log ]] || rm -f "$test_log"
}
case "$mode" in
  --external)
    [[ ${RUNNEL_TEST_POSTGRES_DISPOSABLE:-} == 1 ]] || { echo '--external requires RUNNEL_TEST_POSTGRES_DISPOSABLE=1 for a disposable loopback fixture' >&2; exit 64; }
    port=${RUNNEL_TEST_POSTGRES_PORT:-}
    if ! [[ $port =~ ^[1-9][0-9]{0,4}$ ]] || ((port > 65535)); then
      echo '--external requires RUNNEL_TEST_POSTGRES_PORT in 1..65535' >&2
      exit 64
    fi
    ;;
  --hosted-container)
    runnel_require_hosted_linux
    ;;
  --local-podman)
    command -v podman >/dev/null || { echo '--local-podman needs podman' >&2; exit 69; }
    container_tool=podman
    ;;
  *) echo 'usage: dev/scripts/test-postgres-local.sh [--external|--hosted-container|--local-podman]' >&2; exit 64 ;;
esac
ci_bin=$(dev/scripts/runnel-ci.sh --print-path)
test_log=$(mktemp)
trap cleanup EXIT
if [[ $mode == --local-podman ]]; then
  container_name="runnel-postgres-test-${RANDOM}-${RANDOM}"
  # The password lives in this process's environment only; the container reads it by name.
  RUNNEL_TEST_POSTGRES_PASSWORD=$(head -c 24 /dev/urandom | base64 | tr -dc 'A-Za-z0-9' | head -c 24)
  export RUNNEL_TEST_POSTGRES_PASSWORD POSTGRES_PASSWORD=$RUNNEL_TEST_POSTGRES_PASSWORD
  podman run --detach --rm --name "$container_name" --memory 512m \
    --env POSTGRES_DB=runnel_test --env POSTGRES_USER=runnel_test --env POSTGRES_PASSWORD \
    --publish 127.0.0.1::5432 docker.io/library/postgres:17 -c max_connections=200 >/dev/null
  unset POSTGRES_PASSWORD
  port="$(podman port "$container_name" 5432/tcp | head -n 1 | sed 's/.*://')"
elif [[ $mode == --hosted-container ]]; then
  container_name="runnel-postgres-test-${RANDOM}-${RANDOM}"
  docker run --detach --rm --name "$container_name" \
    --env POSTGRES_DB=runnel_test --env POSTGRES_USER=runnel_test --env POSTGRES_PASSWORD=runnel-test \
    --publish 127.0.0.1::5432 postgres:17-alpine >/dev/null
  port="$(docker port "$container_name" 5432/tcp | sed 's/.*://')"
fi
ready=false
for _ in $(seq 1 60); do
  if [[ -z $container_name ]] || "$container_tool" exec "$container_name" pg_isready --username=runnel_test --dbname=runnel_test >/dev/null 2>&1; then
    if nc -z -w 1 127.0.0.1 "$port"; then ready=true; break; fi
  fi
  sleep 1
done
if [[ $ready != true ]]; then
  [[ -z $container_name ]] || "$container_tool" logs "$container_name" 2>&1 | sed 's/^/  /' >&2
  echo 'Disposable loopback PostgreSQL did not become ready.' >&2
  exit 1
fi
executed=0
failed=()
cargo_status=0
# check KIND TEST COMMAND...: run one ignored test and require that exactly one test ran and passed.
# A test that fails, or that does not run as exactly one passing test, is recorded and the run goes
# on, so one run shows every failure; the script fails at the end with the list.
check() {
  local kind=$1 test=$2 status=0
  shift 2
  "$@" | tee "$test_log" || status=$?
  if ((status != 0)); then
    echo "PostgreSQL gate: the $kind test $test failed (cargo exit status $status)." >&2
    failed+=("$kind: $test")
    ((cargo_status != 0)) || cargo_status=$status
  elif ! "$ci_bin" verify-harness "$test_log"; then
    echo "Disposable PostgreSQL gate must execute exactly one passing $kind test: $test." >&2
    failed+=("$kind: $test (did not run as exactly one passing test)")
  else
    executed=$((executed + 1))
  fi
}
tests=(
  tests::local_postgres_snapshot_and_incremental_resume
  tests::json_contract::local_postgres_json_values_and_rejections
  tests::json_contract::local_postgres_datetime_cursor_resumes_with_typed_bounds
  tests::json_contract::local_postgres_integer_cursor_boundaries
  tests::json_contract::local_postgres_json_row_batch_and_run_budgets
  tests::publication::local_postgres_json_committed_reads_and_retry
)
[[ $mode != --local-podman ]] || tests=()
for test in "${tests[@]}"; do
  check integration "$test" env RUNNEL_TEST_POSTGRES_DISPOSABLE=1 RUNNEL_TEST_POSTGRES_PORT="$port" cargo test --locked -p runnel-postgres "$test" -- --ignored --exact --nocapture
done
# The PostgreSQL destination: its adapter tests, then the binary end to end. Each is one ignored
# test run alone, so the harness check counts exactly one passing test per run.
destination_tests=(
  the_control_table_meets_the_store_contract
  racing_compare_and_swaps_have_exactly_one_winner
  thirty_concurrent_runs_produce_a_single_commit
  two_racing_runs_have_exactly_one_committer_in_each_of_thirty_rounds
  a_connection_killed_before_commit_leaves_no_rows_no_table_and_no_cursor
  a_connection_killed_after_commit_was_sent_is_recovered_by_the_run_key
  an_unknown_outcome_is_settled_by_the_next_attempt_without_duplicate_rows
  overwrite_replaces_the_table_with_exactly_the_last_run
  append_keeps_every_row_of_every_run
  overwrite_deduped_keeps_the_latest_row_of_each_key_in_the_run
  append_deduped_updates_by_key_and_lets_a_newer_cursor_win
  deduplicating_modes_refuse_a_record_with_a_null_or_missing_key
  every_type_round_trips_with_nulls_and_undeclared_fields
  hostile_column_names_are_quoted_and_never_executed
  schema_evolution_accepts_additive_changes_and_refuses_the_rest
  an_overwrite_never_retypes_a_column_and_says_so
  a_required_column_the_schema_lacks_is_refused_and_says_so
  duplicate_keys_already_in_the_table_refuse_a_deduplicating_mode_and_say_so
  a_value_a_column_cannot_take_is_refused_with_its_reason_and_publishes_nothing
  reject_empty_overwrite_keeps_the_table_when_a_run_reads_nothing
  a_table_the_destination_did_not_create_is_never_written_or_dropped
  the_control_table_is_created_once_and_a_foreign_one_is_kept
  conforms_to_output_contract
  a_table_without_the_contract_columns_is_refused
  an_additive_change_is_applied_by_default_and_refused_when_the_policy_says
  a_removed_field_keeps_its_column_with_nulls_or_is_refused_by_policy
  a_widening_is_refused_by_default_and_retypes_the_column_when_allowed
  a_breaking_change_is_refused_under_every_policy_and_names_the_types
  a_run_recovered_after_a_lost_commit_answer_has_the_raw_ids_of_a_clean_run
  a_second_run_whose_writer_is_killed_leaves_the_first_run_whole_and_its_retry_adds_it_once
  a_second_run_whose_commit_answer_is_lost_is_settled_by_its_key_without_duplicates
  a_second_run_with_a_changed_schema_is_judged_against_the_first_before_anything_is_written
  a_backfill_with_more_windows_than_the_partition_limit_finishes_over_chained_runs
  a_failure_in_a_later_chained_run_keeps_the_windows_of_the_runs_before_it
  the_migration_renames_the_payload_column_in_one_transaction_and_is_idempotent
  a_table_with_both_column_names_is_refused_and_no_table_changes
  the_winner_of_each_key_follows_the_shared_parity_fixture
)
for test in "${destination_tests[@]}"; do
  check destination "$test" env RUNNEL_TEST_POSTGRES_DISPOSABLE=1 RUNNEL_TEST_POSTGRES_PORT="$port" cargo test --locked -p runnel-postgres --features destination --test destination_db "$test" -- --ignored --exact --nocapture
done
for test in the_binary_writes_a_loopback_source_into_postgres_twice the_binary_names_the_refusal_of_a_table_it_does_not_own; do
  check end-to-end "$test" env RUNNEL_TEST_POSTGRES_DISPOSABLE=1 RUNNEL_TEST_POSTGRES_PORT="$port" cargo test --locked -p runnel --no-default-features --features http,postgres-destination --test postgres_destination "$test" -- --ignored --exact --nocapture
done
# A Runnel Transform stage and a Runnel Enrich stage write a table of their own on PostgreSQL. Both
# tests read the password of the hosted fixture through RUNNEL_TEST_PG_PASSWORD.
export RUNNEL_TEST_PG_PASSWORD=${RUNNEL_TEST_POSTGRES_PASSWORD:-runnel-test}
for stage in \
  'runnel-transform-cli table_destinations::a_stage_writes_its_own_postgres_table_and_a_replay_adds_no_row' \
  'runnel-enrich-cli table_destinations::a_stage_enriches_into_its_own_postgres_table'; do
  read -r package test <<<"$stage"
  check stage "$test" env RUNNEL_TEST_POSTGRES_DISPOSABLE=1 RUNNEL_TEST_POSTGRES_PORT="$port" cargo test --locked -p "$package" --features postgres-destination --test integration "$test" -- --ignored --exact --nocapture
done
# The logical-replication source test needs a second server, started with `wal_level=logical`, that
# the caller names; it runs only then. The full sweep starts one and requires this test in its log.
if [[ -n ${RUNNEL_TEST_PG_CDC_PORT:-} ]]; then
  [[ -n ${RUNNEL_TEST_PG_CDC_PASSWORD:-} ]] || { echo 'RUNNEL_TEST_PG_CDC_PORT also needs RUNNEL_TEST_PG_CDC_PASSWORD' >&2; exit 64; }
  test=cdc::tests::live_postgres_dynamic_discover_and_logical_replication_cdc
  check replication "$test" cargo test --locked -p runnel-postgres --lib "$test" -- --ignored --exact --nocapture
fi
# Each loop above passed only after the harness check saw exactly one passing test, so this counts
# tests that ran. It fails when none did, as an empty list or a mode that selects nothing would.
if ((${#failed[@]} > 0)); then
  echo "PostgreSQL gate: ${#failed[@]} of $((executed + ${#failed[@]})) tests failed:" >&2
  printf '  %s\n' "${failed[@]}" >&2
  # The exit status of the first failing cargo run is kept, as before; a test that ran but was not
  # exactly one passing test exits 1.
  exit "$((cargo_status != 0 ? cargo_status : 1))"
fi
echo "PostgreSQL gate: $executed tests ran, each checked to be exactly one passing test; none skipped."
if ((executed == 0)); then
  echo 'PostgreSQL gate: no test ran, so the run proves nothing.' >&2
  exit 1
fi
