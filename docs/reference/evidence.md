# Evidence per destination

This page lists, for each destination type, the tests that exist for three things that go wrong in the
second run of a pipeline, after a first run has committed: the writer is killed, the acknowledgement of
a write is lost, and the schema of the source changes. It states what has a test and where. It does not
state that any test passed on any revision: no result is recorded here, and a test marked `(ignored)`
runs only when someone starts it against the service it names. Whether each one passed on the current
revision is unverified.

How to read a cell:

* An entry is `test name` in `file`, relative to the repository root. An entry without a mark runs in the
  default `cargo test` of its crate. An entry marked `(ignored)` carries `#[ignore]` and needs a service,
  an emulator or the full profile of the audit battery.
* `none` means that no test with that purpose is cited for the destination. It does not mean that none
  exists: it means the survey behind this page found none. It is a gap to close or to correct.
* `not applicable` gives the reason.
* The column "Runs against" names what the cited tests talk to. A fake or an emulator is a third-party
  or in-repository implementation of a protocol; a pass against it shows how Runnel behaves over that
  protocol and says nothing about the cloud service itself.
* The three scenarios are the ones of [delivery guarantees](delivery-guarantees.md): a writer killed at
  a point of the commit, an applied write whose acknowledgement does not arrive, and a schema change on
  a run after the first (the [schema drift](schema-drift.md) policies).

A test guards this page: `runnel/cli/tests/evidence_page.rs` reads the table below and fails when an entry
names a file or a test that does not exist, when the `(ignored)` mark disagrees with the `#[ignore]`
attribute, when a destination type of `destinations/` has no row, or when a cell is empty. Add a test, then
add its entry here in the same change.

<!-- evidence:begin -->
| Destination | Runs against | A killed writer | A lost acknowledgement | A schema change |
|---|---|---|---|---|
| `local` | a directory on the test machine; the binary, no service | `a_killed_run_leaves_the_old_view_under_its_lease_or_the_whole_commit` in `runnel/cli/tests/audit_regression/failures.rs`<br>`full_every_killed_run_recovers_after_the_lease_without_loss` in `runnel/cli/tests/audit_regression/failures.rs` (ignored) | not applicable: a directory has no acknowledgement to lose; the nearest case is the kill after the pointer file was renamed, in the first entry of the previous column | `an_additive_change_is_applied_by_default_and_reported_in_the_status_output` in `runnel/cli/tests/schema_drift_local.rs`<br>`a_breaking_change_is_refused_under_every_policy_with_what_to_do` in `runnel/cli/tests/schema_drift_local.rs` |
| `gcs` | a fake Cloud Storage server in the default tests; the floci-gcp emulator in the ignored ones; the operator smoke is documented in `docs/operations/ci-and-release-smoke.md` | `a_killed_run_leaves_the_old_view_under_its_lease_or_the_whole_commit` in `runnel/cli/tests/audit_regression/failures.rs`<br>`gcs_end_to_end_proof` in `runnel/cli/tests/object_store_emulators.rs` (ignored)<br>`a_run_that_dies_holding_the_lease_blocks_others_until_the_lease_and_skew_end` in `runnel/cli/tests/unit/commands/run/lease_clock.rs` | `a_lost_acknowledgement_of_an_applied_write_neither_loses_nor_repeats` in `runnel/cli/tests/audit_regression/failures.rs`<br>`cli_reports_unknown_publication_and_the_same_key_converges` in `runnel/cli/tests/audit_regression/failures.rs` | `gcs_schema_drift_proof` in `runnel/cli/tests/object_store_emulators/drift.rs` (ignored) |
| `s3` | the floci AWS emulator only (ignored tests) | `s3_end_to_end_proof` in `runnel/cli/tests/object_store_emulators.rs` (ignored) | none | `s3_schema_drift_proof` in `runnel/cli/tests/object_store_emulators/drift.rs` (ignored) |
| `azure_blob` | the floci-az emulator only (ignored tests) | `azure_end_to_end_proof` in `runnel/cli/tests/object_store_emulators.rs` (ignored) | none | `azure_schema_drift_proof` in `runnel/cli/tests/object_store_emulators/drift.rs` (ignored) |
| `bigquery` | an in-process transport double | none | `execute_staged_query_retries_cas_conflict_then_recovers_lost_response_and_cleanup_failure` in `providers/gcp/bigquery/tests/unit/bigquery_publication/tests.rs` | `a_breaking_change_is_refused_in_append_and_in_overwrite` in `providers/gcp/bigquery/tests/unit/bigquery_run/drift_tests.rs` |
| `duckdb` | a DuckDB file on the test machine | `duckdb_evolved_run_recovers_after_a_crash` in `adapters/duckdb/tests/run.rs` | `table_repair_resumes_after_lost_window_commit_acknowledgement` in `adapters/duckdb/tests/repair_resume.rs` | `duckdb_an_additive_change_is_applied_by_default_and_refused_when_the_policy_says` in `adapters/duckdb/tests/run.rs` |
| `postgres` | a disposable PostgreSQL 17 server on loopback (ignored tests) | `a_connection_killed_before_commit_leaves_no_rows_no_table_and_no_cursor` in `adapters/postgres/tests/destination_db.rs` (ignored)<br>`a_second_run_whose_writer_is_killed_leaves_the_first_run_whole_and_its_retry_adds_it_once` in `adapters/postgres/tests/destination_db.rs` (ignored) | `a_connection_killed_after_commit_was_sent_is_recovered_by_the_run_key` in `adapters/postgres/tests/destination_db.rs` (ignored)<br>`an_unknown_outcome_is_settled_by_the_next_attempt_without_duplicate_rows` in `adapters/postgres/tests/destination_db.rs` (ignored)<br>`a_second_run_whose_commit_answer_is_lost_is_settled_by_its_key_without_duplicates` in `adapters/postgres/tests/destination_db.rs` (ignored) | `schema_evolution_accepts_additive_changes_and_refuses_the_rest` in `adapters/postgres/tests/destination_db.rs` (ignored)<br>`a_second_run_with_a_changed_schema_is_judged_against_the_first_before_anything_is_written` in `adapters/postgres/tests/destination_db.rs` (ignored) |
| `mysql` | a disposable MySQL 8.4 server on loopback (ignored tests) | `a_connection_killed_before_commit_leaves_no_rows_and_no_cursor` in `adapters/mysql/tests/destination.rs` (ignored)<br>`an_overwrite_killed_before_commit_keeps_the_previous_rows_and_cursor` in `adapters/mysql/tests/destination.rs` (ignored) | `a_connection_killed_after_commit_was_sent_is_recovered_by_the_run_key` in `adapters/mysql/tests/destination.rs` (ignored)<br>`an_unknown_outcome_is_settled_by_the_next_attempt_without_duplicate_rows` in `adapters/mysql/tests/destination.rs` (ignored) | `schema_evolution_accepts_additive_changes_and_refuses_the_rest` in `adapters/mysql/tests/destination.rs` (ignored)<br>`a_breaking_change_is_refused_under_every_policy_and_names_the_types` in `adapters/mysql/tests/destination.rs` (ignored) |
| `mssql` | a disposable SQL Server 2019 engine (Azure SQL Edge) on loopback (ignored tests) | `a_connection_killed_before_commit_leaves_no_rows_and_no_cursor` in `adapters/mssql/tests/destination.rs` (ignored)<br>`an_overwrite_killed_before_commit_keeps_the_previous_rows_and_cursor` in `adapters/mssql/tests/destination.rs` (ignored) | `a_connection_killed_after_commit_was_sent_is_recovered_by_the_run_key` in `adapters/mssql/tests/destination.rs` (ignored)<br>`an_unknown_outcome_is_settled_by_the_next_attempt_without_duplicate_rows` in `adapters/mssql/tests/destination.rs` (ignored) | none |
| `databricks` | an in-process transport double | none | none | `a_widening_and_a_breaking_change_are_a_mismatch_and_change_nothing` in `adapters/databricks/tests/unit/planner.rs` |
| `clickhouse` | an in-process loopback HTTP server | none | `a_retry_after_a_lost_acknowledgement_confirms_the_rows_that_landed` in `adapters/clickhouse/tests/incremental_run.rs` | `statement_generation_and_schema_evolution` in `adapters/clickhouse/tests/clickhouse_tests.rs` |
| `snowflake` | a recording transport | none | `a_lost_answer_is_settled_by_the_receipt` in `adapters/snowflake/tests/integration.rs` | none |
| `redshift` | a recording transport | none | `a_lost_acknowledgement_is_settled_by_the_receipt_and_the_retry_publishes_nothing` in `adapters/redshift/tests/runs.rs` | none |
| `sheets` | an in-process transport double | none | `a_retry_after_a_lost_acknowledgement_writes_the_same_rows_again` in `adapters/sheets/tests/incremental_run.rs` | none |
| `pubsub` | an in-process transport double | none | `a_retry_after_a_lost_acknowledgement_publishes_the_same_rows_again` in `providers/gcp/pubsub/tests/incremental_run.rs` | none |
| `kafka` | a recording stand-in for the brokers | none | `a_retry_after_the_pointer_write_failed_sends_the_batches_again` in `adapters/kafka/tests/incremental_run.rs` | none |
| `devnull` | nothing is stored | none | not applicable: the destination discards every record | none |
<!-- evidence:end -->

## What the table does not show

* Real services. Of the seventeen destination types, the tests of `postgres`, `mysql` and `mssql` run
  against a disposable server of the engine on loopback, and `local` and `duckdb` against files on the test
  machine. `gcs`, `s3` and `azure_blob` run against a fake or an emulator. The rest run against a double
  of their transport. The [destination index](destinations/README.md) gives the status of each type; this
  page does not replace it.
* Whether every cited faulted run was a second run. The audit-battery tests and the `a_second_run_...`
  tests of `postgres` start from a committed first run; for the others it is as the test and its file say,
  and it is not checked here.
* Skipped cases. The emulator and server-backed scripts under `dev/scripts` print how many tests ran,
  were ignored or filtered out and skipped themselves, and fail when none ran; the counts are in their
  logs and not on this page.
* Wall-clock cases. One audit-battery test still waits for a 90 second lease on the wall clock
  (`full_every_killed_run_recovers_after_the_lease_without_loss`), and so do the checkpoint cases of
  `runnel/cli/tests/audit_regression/overwrite_and_checkpoint.rs`. The lease itself is tested on a
  controlled clock in `runnel/cli/tests/unit/commands/run/lease_clock.rs`, in memory and not on a
  destination.
