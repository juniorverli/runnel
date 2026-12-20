#![cfg(all(
    unix,
    feature = "http",
    any(feature = "duckdb", all(feature = "localfs", feature = "gcs"))
))]
#![allow(dead_code, unused_imports)]
//! The cross-destination write-mode conformance suite, step 1: the one contract of
//! `docs/reference/delivery-guarantees.md` ("Write modes: one contract"), stated once as a list of
//! scenarios and run through the real `runnel` binary against each destination.
//!
//! The scenarios, the model of what a reader sees and the harness trait are in
//! `dev/test-fixtures/src/write_modes.rs` (`suite`); `driver.rs` writes the documents and runs the
//! binary; each destination module implements `suite::Harness` and lists the scenarios it runs:
//!
//! | Module | Destination | Guarantee class | Runs |
//! | --- | --- | --- | --- |
//! | `local` | `local`, once for each format of its manifest | `Atomic` | the hosted gate (`localfs` and `gcs`); the resume after a crash waits for a lease and is the ignored `full_local_resumes_after_a_crash` |
//! | `duckdb` | `duckdb` | `Atomic` | the hosted gate (`duckdb`) |
//! | `gcs` | `gcs`, once for each format of its manifest, over the floci-gcp emulator | `Atomic` | the ignored tests of the `gcs-emulator` job of the gate and of `dev/scripts/test-gcs-emulator.sh`; the resume after a crash is the ignored `full_gcs_resumes_after_a_crash` |
//!
//! # Porting another destination
//!
//! `postgres`, `mysql`, `mssql`, `clickhouse`, `snowflake`, `redshift`, `databricks`, `bigquery`, `s3`,
//! `azure_blob`, `sheets`, `pubsub`, `kafka` and `devnull` are not ported yet. Each takes the same
//! four steps, which `docs/reference/delivery-guarantees.md` ("Cross-destination conformance
//! suite") also lists:
//!
//! 1. Write `<destination>.rs` with a struct that implements `suite::Harness`: the `type:` lines of
//!    the destination document (`fields`), `view` (read the committed rows back as `Seen`),
//!    `committed_cursors` (the `cursor_states` of the commit pointer, as the table destinations keep
//!    it in `runnel_control_objects`), and `stop_before_commit`.
//! 2. Declare the `GuaranteeClass` the destination really gives. A destination that is not atomic is
//!    `Stepped` (its steps are repeatable but a reader can see a middle state) or `AtLeastOnce`
//!    (a repeated run can add a row); the runner skips the scenarios the class does not state, and
//!    the module doc names the divergence it stands for (`W1`-`W11` in the delivery guarantees).
//! 3. List the scenario names with `scenario_tests!`. The guard test
//!    `every_scenario_of_the_suite_has_a_test_in_every_module` fails when a module leaves one out.
//! 4. For a server-backed destination, ignore each test with the reason its neighbours give
//!    (`requires a disposable server ...`), read the server address from the environment variables
//!    of its `destination` tests, and add the test names to its script in `dev/scripts/`, whose
//!    count `dev/tools/runnel-ci/tests/script_safety.rs` pins.
//!
//! The crash scenario uses the strongest stop the destination offers. `local` and the other object
//! destinations die after their first staged upload (`RUNNEL_TEST_ABORT_AT=after_upload`); a table
//! destination has no such point in the binary and ends the run at the source, which the module
//! doc of the destination says is the weaker proof.

/// One `#[test]` for each scenario name, and a guard that the list is the suite's whole list.
/// Defined before the modules, which expand it.
macro_rules! scenario_tests {
    ($($name:ident),+ $(,)?) => {
        $(
            #[test]
            fn $name() {
                run_named(stringify!($name));
            }
        )+

        /// The scenarios this module runs.
        const TESTED: &[&str] = &[$(stringify!($name)),+];

        #[test]
        fn every_scenario_of_the_suite_has_a_test_in_every_module() {
            assert_eq!(
                TESTED.to_vec(),
                crate::suite::scenario_names(),
                "list every scenario of dev/test-fixtures/src/write_modes.rs, in its order"
            );
        }
    };
}

#[path = "../support/document_args.rs"]
mod document_args;
mod driver;
#[path = "../../../../dev/test-fixtures/src/write_modes.rs"]
mod suite;

#[cfg(feature = "duckdb")]
mod duckdb;
#[cfg(feature = "gcs")]
mod gcs;
#[cfg(all(feature = "localfs", feature = "gcs"))]
mod local;
