//! `runnel run` as a child process against the `floci-gcp` emulator: the binary's own
//! composition binds the Cloud Storage client to `RUNNEL_GCS_LOOPBACK_ENDPOINT`, a loopback
//! source serves fictional records, and the `gcs` destination (staging layout) writes through the
//! real client to a server Runnel did not write. The published objects are read back through the
//! emulator and reconciled against what the source served.
//!
//! What a pass shows: the shipped binary, end to end over the real SDK, publishes a run once,
//! answers a repeated key from its record, publishes nothing for a run with nothing new, and
//! carries changed and new rows into the next view. It says nothing about Google's service.
//!
//! Ignored by default, and each test returns early with a printed reason unless
//! `RUNNEL_TEST_FLOCI_GCP` is set and the emulator answers its health check
//! (`RUNNEL_FLOCI_GCP_ENDPOINT` overrides `http://127.0.0.1:4588`):
//!
//! ```text
//! RUNNEL_TEST_FLOCI_GCP=1 cargo test -p runnel --test audit_regression -- --ignored emulator::
//! ```

use super::scenario::{Fixture, Scenario, emulator_request};
use super::source::Phase;

/// The endpoint of the emulator, or `None` after printing why the test is skipped.
fn emulator(test: &str) -> Option<String> {
    if std::env::var_os("RUNNEL_TEST_FLOCI_GCP").is_none() {
        eprintln!("{test}: skipped, RUNNEL_TEST_FLOCI_GCP is not set");
        return None;
    }
    let endpoint = std::env::var("RUNNEL_FLOCI_GCP_ENDPOINT")
        .unwrap_or_else(|_| "http://127.0.0.1:4588".to_owned());
    if !endpoint.starts_with("http://127.0.0.1:") {
        eprintln!(
            "{test}: skipped, {endpoint:?} is not a loopback endpoint of the form http://127.0.0.1:<port>"
        );
        return None;
    }
    match std::panic::catch_unwind(|| emulator_request(&endpoint, "GET", "/_floci/health", "")) {
        Ok(200) => Some(endpoint),
        _ => {
            eprintln!("{test}: skipped, {endpoint}/_floci/health does not answer");
            None
        }
    }
}

/// The published output objects of the destination (the staged Parquet files the view names),
/// without the control records, with their generations.
fn data_objects(scenario: &Scenario) -> Vec<(String, i64)> {
    scenario
        .store()
        .objects
        .iter()
        .filter(|(name, _)| !name.contains("/_runnel/control/"))
        .map(|(name, (generation, _))| (name.clone(), *generation))
        .collect()
}

#[test]
#[ignore = "needs the floci-gcp emulator"]
fn a_run_publishes_once_and_an_identical_second_run_publishes_nothing_new() {
    let Some(endpoint) = emulator("emulator_run_publishes_once") else {
        return;
    };
    let scenario = Scenario::on_emulator("emu-once", &endpoint, Fixture::Native);
    scenario.source.set_phase(Phase::A);

    let first = scenario.run_key("lote-1");
    first.assert_succeeded("the first run");
    assert!(!first.reused());
    assert_eq!(first.records(), 25);
    assert!(
        first.stderr.contains("runnel_gcs_loopback_endpoint_active"),
        "the binary reports that it runs against a loopback endpoint: {first:?}"
    );
    let recon = scenario.recon(Phase::A);
    recon.assert_no_loss("the first run");
    assert_eq!(
        (recon.rows, recon.excess_rows, recon.view_objects),
        (25, 0, 1)
    );
    assert_eq!(recon.cursor.as_deref(), Some("2026-01-26"));
    assert!(recon.orphans.is_empty() && !recon.active, "{recon:?}");
    let published = data_objects(&scenario);
    assert!(!published.is_empty());

    // The same key again is answered from the record of the first run.
    let replay = scenario.run_key("lote-1");
    assert_eq!(replay.exit, Some(0), "{replay:?}");
    assert!(replay.reused(), "{replay:?}");
    assert_eq!(data_objects(&scenario), published);

    // A new key with nothing new at the source reads, finds nothing, and writes no row or object.
    let requests = scenario.source.requests().len();
    let idle = scenario.run_key("lote-2");
    assert_eq!(idle.exit, Some(0), "{idle:?}");
    assert!(idle.idle(), "{idle:?}");
    assert!(
        scenario.source.requests().len() > requests,
        "the idle run still asked the source"
    );
    assert_eq!(
        data_objects(&scenario),
        published,
        "an idle run publishes nothing"
    );
    let recon = scenario.recon(Phase::A);
    recon.assert_no_loss("the idle run");
    assert_eq!(
        (recon.rows, recon.excess_rows, recon.view_objects),
        (25, 0, 1)
    );
    assert!(!recon.active && recon.orphans.is_empty(), "{recon:?}");
}

#[test]
#[ignore = "needs the floci-gcp emulator"]
fn changed_and_new_rows_reach_the_next_view_and_nothing_is_lost() {
    let Some(endpoint) = emulator("emulator_run_next_view") else {
        return;
    };
    let scenario = Scenario::on_emulator("emu-next", &endpoint, Fixture::Native);
    scenario.commit_phase_a_then_b();
    let second = scenario.run_key("lote-2");
    second.assert_succeeded("the run on the changed source");
    let recon = scenario.recon(Phase::B);
    recon.assert_no_loss("phase B");
    assert_eq!(recon.distinct_ids, 40, "{recon:?}");
    assert!(
        recon.stale.is_empty() && recon.missing.is_empty(),
        "{recon:?}"
    );
    assert!(!recon.active && recon.orphans.is_empty(), "{recon:?}");
}
