#!/usr/bin/env bash
# Counted correctness checks of the MySQL destination against an explicitly disposable loopback
# fixture. --external never provisions or calls a container tool. --local-podman starts one
# disposable mysql:8.4 in rootless Podman for this run only, with a 768 MiB memory limit, published
# on a free loopback port, a root password generated for the run and passed through the environment
# (never on a command line or in a file), and removes it when the script ends.
set -euo pipefail
cd "$(dirname "$0")/../.."
usage='usage: dev/scripts/test-mysql-local.sh [--external|--local-podman]'
[[ $# -le 1 ]] || { echo "$usage" >&2; exit 64; }
mode=${1:---local-podman}
container_name=
test_log=
cleanup() {
  [[ -z $container_name ]] || podman rm --force "$container_name" >/dev/null 2>&1 || true
  [[ -z $test_log ]] || rm -f "$test_log"
}
case "$mode" in
  --external)
    [[ ${RUNNEL_TEST_MYSQL_DISPOSABLE:-} == 1 ]] || { echo '--external requires RUNNEL_TEST_MYSQL_DISPOSABLE=1 for a disposable loopback fixture' >&2; exit 64; }
    [[ -n ${RUNNEL_TEST_MYSQL_PASSWORD:-} ]] || { echo '--external requires RUNNEL_TEST_MYSQL_PASSWORD, the root password of the disposable server' >&2; exit 64; }
    port=${RUNNEL_TEST_MYSQL_PORT:-}
    if ! [[ $port =~ ^[1-9][0-9]{0,4}$ ]] || ((port > 65535)); then
      echo '--external requires RUNNEL_TEST_MYSQL_PORT in 1..65535' >&2
      exit 64
    fi
    ;;
  --local-podman)
    command -v podman >/dev/null || { echo '--local-podman needs podman' >&2; exit 69; }
    ;;
  *) echo "$usage" >&2; exit 64 ;;
esac
ci_bin=$(dev/scripts/runnel-ci.sh --print-path)
test_log=$(mktemp)
trap cleanup EXIT
if [[ $mode == --local-podman ]]; then
  container_name="runnel-mysql-test-${RANDOM}-${RANDOM}"
  # The password lives in this process's environment only; the container reads it by name.
  RUNNEL_TEST_MYSQL_PASSWORD=$(head -c 24 /dev/urandom | base64 | tr -dc 'A-Za-z0-9' | head -c 24)
  export RUNNEL_TEST_MYSQL_PASSWORD MYSQL_ROOT_PASSWORD=$RUNNEL_TEST_MYSQL_PASSWORD
  podman run --detach --rm --name "$container_name" --memory 768m \
    --env MYSQL_ROOT_PASSWORD --env MYSQL_DATABASE=runnel_test \
    --publish 127.0.0.1::3306 docker.io/library/mysql:8.4 \
    --max-connections=200 --performance-schema=OFF --innodb-buffer-pool-size=128M >/dev/null
  unset MYSQL_ROOT_PASSWORD
  port="$(podman port "$container_name" 3306/tcp | head -n 1 | sed 's/.*://')"
fi
ready=false
for _ in $(seq 1 90); do
  if [[ -z $container_name ]] || podman exec "$container_name" sh -c 'mysqladmin ping --silent --user=root --password="$MYSQL_ROOT_PASSWORD"' >/dev/null 2>&1; then
    if nc -z -w 1 127.0.0.1 "$port"; then ready=true; break; fi
  fi
  sleep 1
done
if [[ $ready != true ]]; then
  [[ -z $container_name ]] || podman logs "$container_name" 2>&1 | sed 's/^/  /' >&2
  echo 'Disposable loopback MySQL did not become ready.' >&2
  exit 1
fi
export RUNNEL_TEST_MYSQL_DISPOSABLE=1 RUNNEL_TEST_MYSQL_PORT="$port"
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
    echo "MySQL gate: the $kind test $test failed (cargo exit status $status)." >&2
    failed+=("$kind: $test")
    ((cargo_status != 0)) || cargo_status=$status
  elif ! "$ci_bin" verify-harness "$test_log"; then
    echo "Disposable MySQL gate must execute exactly one passing $kind test: $test." >&2
    failed+=("$kind: $test (did not run as exactly one passing test)")
  else
    executed=$((executed + 1))
  fi
}
# Each check is one ignored test run alone, so the harness check counts exactly one passing test.
adapter_unit_tests=(
  tests::the_control_table_meets_the_store_contract
  tests::racing_compare_and_swaps_have_exactly_one_winner
  tests::the_control_table_is_created_once_and_a_foreign_one_is_kept
  tests::thirty_concurrent_opens_create_the_control_table_once
  source::tests::mysql_source_reads_real_mysql_full_refresh_and_incremental
  cdc::tests::live_mysql_dynamic_discover_and_binlog_cdc
)
for test in "${adapter_unit_tests[@]}"; do
  check adapter "$test" cargo test --locked -p runnel-mysql --lib "$test" -- --ignored --exact --nocapture
done
destination_tests=(
  thirty_concurrent_runs_produce_a_single_commit
  two_racing_runs_have_exactly_one_committer_in_each_of_thirty_rounds
  two_pipelines_of_one_database_do_not_block_each_other
  a_connection_killed_before_commit_leaves_no_rows_and_no_cursor
  a_connection_killed_after_commit_was_sent_is_recovered_by_the_run_key
  an_unknown_outcome_is_settled_by_the_next_attempt_without_duplicate_rows
  an_overwrite_killed_before_commit_keeps_the_previous_rows_and_cursor
  an_overwrite_killed_after_commit_was_sent_is_recovered_by_the_run_key
  a_reader_of_an_overwrite_sees_the_old_state_or_the_new_state_never_a_mixture
  overwrite_replaces_the_table_with_exactly_the_last_run
  append_keeps_every_row_of_every_run
  overwrite_deduped_keeps_the_latest_row_of_each_key_in_the_run
  append_deduped_updates_by_key_and_lets_a_newer_cursor_win
  deduplicating_modes_refuse_a_record_with_a_null_or_missing_key
  every_type_round_trips_with_nulls_and_undeclared_fields
  a_decimal_that_would_lose_digits_is_refused_and_publishes_nothing
  hostile_column_names_are_quoted_and_never_executed
  a_hostile_stream_name_makes_a_quoted_table_and_nothing_else
  a_stream_that_would_take_the_control_table_name_or_overflow_a_name_is_refused
  schema_evolution_accepts_additive_changes_and_refuses_the_rest
  an_additive_change_is_applied_by_default_and_refused_when_the_policy_says
  a_removed_field_keeps_its_column_with_nulls_or_is_refused_by_policy
  a_widening_is_refused_by_default_and_retypes_the_column_when_allowed
  an_integer_that_becomes_text_keeps_its_digits_and_the_rows_stay
  an_overwrite_takes_an_approved_widening_and_holds_only_the_last_run
  a_widening_that_would_change_how_values_read_is_a_type_conflict_and_changes_nothing
  a_breaking_change_is_refused_under_every_policy_and_names_the_types
  an_overwrite_never_retypes_a_column_and_says_so
  a_table_built_for_another_key_policy_is_refused_and_says_so
  a_value_a_column_cannot_take_is_refused_with_its_reason_and_publishes_nothing
  reject_empty_overwrite_keeps_the_table_when_a_run_reads_nothing
  a_table_the_destination_did_not_create_is_never_written_or_dropped
  a_run_reports_its_table_and_record_count_in_the_manifest
  conforms_to_output_contract
  a_table_without_the_contract_columns_is_refused
  a_backfill_with_more_windows_than_the_partition_limit_finishes_over_chained_runs
  a_failure_in_a_later_chained_run_keeps_the_windows_of_the_runs_before_it
  the_migration_renames_the_payload_column_and_is_idempotent
  the_winner_of_each_key_follows_the_shared_parity_fixture
)
for test in "${destination_tests[@]}"; do
  check destination "$test" cargo test --locked -p runnel-mysql --test destination "$test" -- --ignored --exact --nocapture
done
for test in the_binary_writes_a_loopback_source_into_mysql_twice the_binary_names_the_refusal_of_a_table_it_does_not_own; do
  check end-to-end "$test" cargo test --locked -p runnel --no-default-features --features http,mysql --test mysql_destination "$test" -- --ignored --exact --nocapture
done
# The operator commands on a MySQL destination, through the destination contract. They name the
# database `runnel_test` (RUNNEL_TEST_MYSQL_DATABASE overrides it) and need it to exist: the service
# container of the hosted jobs creates it (MYSQL_DATABASE), and --local-podman does the same.
mysql_operator_tests=(
  'runnel serve_reports_ready_for_live_mysql --no-default-features --features http,localfs,mysql --test serve_every_destination'
  'runnel status_and_state_work_on_mysql_and_obey_lease --no-default-features --features http,localfs,mysql --test operator_control_stores'
  'runnel-ops history_every_destination::history_audit_and_index_work_on_mysql --features mysql --test integration'
)
for operator in "${mysql_operator_tests[@]}"; do
  read -r package test arguments <<<"$operator"
  # shellcheck disable=SC2086 # the cargo arguments are words by construction
  check operator "$test" cargo test --locked -p "$package" $arguments "$test" -- --ignored --exact --nocapture
done
# Each loop above passed only after the harness check saw exactly one passing test, so this counts
# tests that ran. It fails when none did, as an empty list or a mode that selects nothing would.
if ((${#failed[@]} > 0)); then
  echo "MySQL gate: ${#failed[@]} of $((executed + ${#failed[@]})) tests failed:" >&2
  printf '  %s\n' "${failed[@]}" >&2
  # The exit status of the first failing cargo run is kept, as before; a test that ran but was not
  # exactly one passing test exits 1.
  exit "$((cargo_status != 0 ? cargo_status : 1))"
fi
echo "MySQL gate: $executed tests ran, each checked to be exactly one passing test; none skipped."
if ((executed == 0)); then
  echo 'MySQL gate: no test ran, so the run proves nothing.' >&2
  exit 1
fi
