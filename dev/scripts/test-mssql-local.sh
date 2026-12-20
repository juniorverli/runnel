#!/usr/bin/env bash
# Counted correctness checks of the SQL Server destination against an explicitly disposable loopback
# fixture. --external never provisions or calls a container tool: it needs a SQL Server that you run
# (the `mssql` job of .github/workflows/gate.yml starts one as a service container) and that nothing
# else uses. The account is `sa` and the database is `master`; each test creates and drops its own
# database or schema.
#
#   RUNNEL_TEST_MSSQL_DISPOSABLE=1  the server is a throwaway one (required)
#   RUNNEL_TEST_MSSQL_PORT          its loopback port, 1..65535 (required)
#   RUNNEL_TEST_MSSQL_PASSWORD      the password of `sa`, letters, digits and . _ ~ - only (required)
#
# Each check is one ignored test run alone, so the harness check counts exactly one passing test. Every
# check runs even when an earlier one failed; the script ends by listing the failures, and by saying how
# many ran and failing when none did. The set of checks is the list of
# the `#[ignore]`d tests of the files named below: the test every_ignored_server_test_has_a_script
# (runnel/cli/tests/emulator_scripts_count.rs) fails when a test is added to one of those files and
# not to the list here.
set -euo pipefail
cd "$(dirname "$0")/../.."
usage='usage: dev/scripts/test-mssql-local.sh --external'
[[ $# -eq 1 && $1 == --external ]] || { echo "$usage" >&2; exit 64; }
[[ ${RUNNEL_TEST_MSSQL_DISPOSABLE:-} == 1 ]] || { echo '--external requires RUNNEL_TEST_MSSQL_DISPOSABLE=1 for a disposable loopback fixture' >&2; exit 64; }
[[ ${RUNNEL_TEST_MSSQL_PASSWORD:-} =~ ^[A-Za-z0-9._~-]+$ ]] || { echo '--external requires RUNNEL_TEST_MSSQL_PASSWORD, the sa password of the disposable server (letters, digits and . _ ~ - only)' >&2; exit 64; }
port=${RUNNEL_TEST_MSSQL_PORT:-}
if ! [[ $port =~ ^[1-9][0-9]{0,4}$ ]] || ((port > 65535)); then
  echo '--external requires RUNNEL_TEST_MSSQL_PORT in 1..65535' >&2
  exit 64
fi
ci_bin=$(dev/scripts/runnel-ci.sh --print-path)
test_log=$(mktemp)
trap 'rm -f "$test_log"' EXIT
ready=false
for _ in $(seq 1 60); do
  if (exec 3<>"/dev/tcp/127.0.0.1/$port") 2>/dev/null; then ready=true; break; fi
  sleep 1
done
if [[ $ready != true ]]; then
  echo 'Disposable loopback SQL Server did not answer on its port.' >&2
  exit 1
fi
export RUNNEL_TEST_MSSQL_DISPOSABLE=1 RUNNEL_TEST_MSSQL_PORT="$port"
# The adapter's own ignored tests read one URL instead: the same server, `sa`, plain loopback.
export RUNNEL_TEST_MSSQL_URL="mssql://sa:${RUNNEL_TEST_MSSQL_PASSWORD}@127.0.0.1:${port}/master?ssl_mode=disable"
executed=0
failed=()
cargo_status=0
# check KIND TEST CARGO_ARGS...: run one ignored test by its exact name and require that exactly one
# test ran and passed. A test that fails, or that does not run as exactly one passing test, is
# recorded and the run goes on, so one run shows every failure; the script fails at the end with the
# list.
check() {
  local kind=$1 test=$2 status=0
  shift 2
  cargo test --locked "$@" "$test" -- --ignored --exact --nocapture | tee "$test_log" || status=$?
  if ((status != 0)); then
    echo "SQL Server gate: the $kind test $test failed (cargo exit status $status)." >&2
    failed+=("$kind: $test")
    ((cargo_status != 0)) || cargo_status=$status
  elif ! "$ci_bin" verify-harness "$test_log"; then
    echo "Disposable SQL Server gate must execute exactly one passing $kind test: $test." >&2
    failed+=("$kind: $test (did not run as exactly one passing test)")
  else
    executed=$((executed + 1))
  fi
}
# adapters/mssql/src/staging_tests.rs: the publication path with a killed connection and two racers.
adapter_unit_tests=(
  staging::tests::all_modes_with_hostile_identifiers_and_exact_rows
  staging::tests::killed_before_commit_and_after_commit_before_batch_reply
  staging::tests::two_concurrent_publications_only_one_wins
)
for test in "${adapter_unit_tests[@]}"; do
  check adapter "$test" -p runnel-mssql --lib
done
# adapters/mssql/tests/destination.rs: the run-level destination suite.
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
  append_keeps_every_row_of_every_run_in_order
  overwrite_deduped_keeps_the_latest_row_of_each_key_in_the_run
  append_deduped_updates_by_key_and_lets_a_newer_cursor_win
  deduplicating_modes_refuse_a_record_with_a_null_or_missing_key
  no_mode_leaves_a_column_of_its_own_in_the_final_table
  a_text_key_matches_exactly_by_case_and_trailing_space
  a_backfill_with_more_windows_than_the_partition_limit_finishes_over_chained_runs
  a_failure_in_a_later_chained_run_keeps_the_windows_of_the_runs_before_it
  every_type_round_trips_with_nulls_and_undeclared_fields
  a_decimal_that_does_not_fit_is_refused_and_nothing_is_written
  hostile_column_and_stream_names_are_data_not_syntax
  a_column_named_like_a_control_column_is_refused_before_any_run
  an_overlong_table_name_is_refused_without_touching_the_database
  an_added_column_is_added_to_the_table_and_old_rows_hold_null
  a_column_whose_type_changes_is_refused_and_the_table_stays_as_it_was
  a_table_of_another_owner_is_refused_and_left_alone
  reject_empty_overwrite_keeps_the_previous_rows
  a_run_reports_its_table_and_record_count_in_the_manifest
  conforms_to_output_contract
  the_migration_renames_the_payload_column_and_is_idempotent
  the_winner_of_each_key_follows_the_shared_parity_fixture
)
for test in "${destination_tests[@]}"; do
  check destination "$test" -p runnel-mssql --test destination
done
# runnel/cli/tests/mssql_destination.rs: the binary end to end.
for test in the_binary_writes_a_loopback_source_into_sql_server_twice the_binary_names_the_refusal_of_a_table_it_does_not_own; do
  check end-to-end "$test" -p runnel --no-default-features --features http,mssql --test mssql_destination
done
# The operator commands on a SQL Server destination, through the destination contract.
check serve serve_reports_ready_for_live_mssql -p runnel --no-default-features --features http,localfs,mssql --test serve_every_destination
check status status_and_state_work_on_mssql_and_obey_lease -p runnel --no-default-features --features http,localfs,mssql --test operator_control_stores
check history history_every_destination::history_audit_and_index_work_on_mssql -p runnel-ops --features mssql --test integration
# Each loop above passed only after the harness check saw exactly one passing test, so this counts
# tests that ran. It fails when none did, as an empty list or a mode that selects nothing would.
if ((${#failed[@]} > 0)); then
  echo "SQL Server gate: ${#failed[@]} of $((executed + ${#failed[@]})) tests failed:" >&2
  printf '  %s\n' "${failed[@]}" >&2
  # The exit status of the first failing cargo run is kept, as before; a test that ran but was not
  # exactly one passing test exits 1.
  exit "$((cargo_status != 0 ? cargo_status : 1))"
fi
echo "SQL Server gate: $executed tests ran, each checked to be exactly one passing test; none skipped."
if ((executed == 0)); then
  echo 'SQL Server gate: no test ran, so the run proves nothing.' >&2
  exit 1
fi
