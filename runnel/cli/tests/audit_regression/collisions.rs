//! Collision and mutual exclusion: two runs on one pipeline
//! (the collision scenario).
//!
//! The lease is the `active_run` of the commit pointer, taken by a conditional write: 90 s,
//! renewed every 30 s, with 2 s of tolerated clock skew. The cases that need time to pass (a
//! writer suspended past its lease, a held pointer write, a run longer than the lease) run on a
//! controlled clock in `runnel/cli/tests/unit/commands/run/lease_clock.rs`.

use super::fake_gcs::{Action, Rule};
use super::scenario::{BACKENDS, Backend, Fixture, Outcome, Scenario, wait_until};
use super::source::Phase;
use std::time::Duration;

const POINT_TIMEOUT: Duration = Duration::from_secs(60);

/// The run was refused because another one holds the pipeline.
#[track_caller]
fn assert_refused_as_active(outcome: &Outcome, context: &str) {
    assert_eq!(outcome.exit, Some(75), "{context}: {outcome:?}");
    assert!(
        outcome.has_code("pipeline_active"),
        "{context}: {outcome:?}"
    );
    // Standard output holds the one error object, never a run result.
    assert!(
        !outcome.stdout.contains("\"status\""),
        "{context}: no result on stdout"
    );
}

/// Of two runs started together, exactly one executed and the other was refused.
#[track_caller]
fn assert_exactly_one_won(first: &Outcome, second: &Outcome, context: &str) {
    let (winner, loser) = if first.exit == Some(0) {
        (first, second)
    } else {
        (second, first)
    };
    winner.assert_succeeded(context);
    assert!(!winner.reused(), "{context}: {winner:?}");
    assert_refused_as_active(loser, context);
}

/// `c-simultaneo`: B starts while A extracts from a slow source. B is refused with
/// `pipeline_active` and A finishes: 25 rows, none repeated.
#[test]
fn a_run_started_while_another_extracts_is_refused() {
    for backend in BACKENDS {
        let scenario = Scenario::new("c-during", backend, Fixture::Native);
        let context = format!("{backend:?}");
        scenario.source.delay(1500);
        let first = scenario.spawn_key("a");
        assert!(
            wait_until(POINT_TIMEOUT, || scenario.source.request_count() > 0),
            "{context}: the first run extracts"
        );
        let second = scenario.run_key("b");
        scenario.source.delay(0);
        assert_refused_as_active(&second, &context);
        let first = first.finish();
        first.assert_succeeded(&context);
        assert_eq!(first.records(), 25, "{context}");
        let recon = scenario.recon(Phase::A);
        recon.assert_no_loss(&context);
        assert_eq!((recon.rows, recon.excess_rows), (25, 0), "{context}");
    }
}

/// `c-largada`: six simultaneous starts with different keys. In each round one run wins and
/// the other is refused; six commits leave fencing epoch 6 and no id missing.
#[test]
fn of_two_simultaneous_starts_exactly_one_wins_each_round() {
    for backend in BACKENDS {
        let scenario = Scenario::new("c-start", backend, Fixture::Native);
        scenario.source.delay(600);
        for round in 1..=6 {
            let context = format!("{backend:?} round {round}");
            let first = scenario.spawn_key(&format!("a{round}"));
            let second = scenario.spawn_key(&format!("b{round}"));
            let (first, second) = (first.finish(), second.finish());
            assert_exactly_one_won(&first, &second, &context);
        }
        let recon = scenario.recon(Phase::A);
        recon.assert_no_loss(&format!("{backend:?}"));
        assert_eq!(recon.fencing_epoch, Some(6), "{backend:?}: {recon:?}");
        // The five later runs find nothing new and write no row again.
        assert_eq!(
            (recon.rows, recon.excess_rows, recon.view_objects),
            (25, 0, 1),
            "{backend:?}: {recon:?}"
        );
        assert!(
            recon.orphans.is_empty() && !recon.active,
            "{backend:?}: {recon:?}"
        );
    }
}

/// `c-mesmachave`: a simultaneous start with the same idempotency key. One run executes, the
/// other is refused, and the rows are written once.
#[test]
fn of_two_simultaneous_starts_with_one_key_exactly_one_executes() {
    for backend in BACKENDS {
        let scenario = Scenario::new("c-same-key", backend, Fixture::Native);
        let context = format!("{backend:?}");
        scenario.source.delay(600);
        let first = scenario.spawn_key("k");
        let second = scenario.spawn_key("k");
        let (first, second) = (first.finish(), second.finish());
        assert_exactly_one_won(&first, &second, &context);
        let recon = scenario.recon(Phase::A);
        recon.assert_no_loss(&context);
        assert_eq!(
            (recon.rows, recon.excess_rows, recon.view_objects),
            (25, 0, 1),
            "{context}"
        );
    }
}

/// A run on `gcs` with slow verification still commits. Thirteen staged objects (2
/// records each) whose verification read takes 12 s each: today one verification batch shares
/// a bounded timeout with no renewal inside it, and the run fails after 30 s with
/// `RNL-COMMIT-STORE-FAILURE`.
#[test]
#[ignore = "slow verification reads of many staged objects fail the commit"]
fn open_a_slow_verification_of_many_objects_still_commits() {
    let scenario = Scenario::new("l-verify", Backend::Gcs, Fixture::Native);
    scenario.fake().rules(vec![
        Rule::new(
            "GET",
            format!("{}/_runnel/staging/", scenario.prefix()),
            Action::Delay(Duration::from_secs(12)),
        )
        .times(100_000),
    ]);
    let run = scenario.run(&["--idempotency-key", "v1", "--batch-records=2"]);
    run.assert_succeeded("slow verification");
    scenario.recon(Phase::A).assert_no_loss("slow verification");
}
