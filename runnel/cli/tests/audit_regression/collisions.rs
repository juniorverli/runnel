//! Collision and mutual exclusion: two runs on one connection
//! (the collision scenario), a writer that loses its lease while suspended and comes back after another
//! run took over and committed (the collision scenario, the zombie-writer scenario), and lease renewal in a run
//! longer than the lease (the lease-renewal scenario).
//!
//! The lease is the `active_run` of the commit pointer, taken by a conditional write: 90 s,
//! renewed every 30 s, with 2 s of tolerated clock skew.

use super::fake_gcs::{Action, Rule};
use super::scenario::{
    BACKENDS, Backend, Fixture, Outcome, Scenario, wait_lease_expiry, wait_until,
};
use super::source::{Fault, Phase};
use std::time::{Duration, Instant};

const POINT_TIMEOUT: Duration = Duration::from_secs(60);

/// The run was refused because another one holds the connection.
#[track_caller]
fn assert_refused_as_active(outcome: &Outcome, context: &str) {
    assert_eq!(outcome.exit, Some(3), "{context}: {outcome:?}");
    assert!(
        outcome.has_code("connection_active"),
        "{context}: {outcome:?}"
    );
    assert_eq!(outcome.stdout.trim(), "", "{context}: no result on stdout");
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
/// `connection_active` and A finishes: 25 rows, none repeated.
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

/// No two successful conditional writes of the commit pointer named the same generation.
#[track_caller]
fn assert_one_commit_per_pointer_generation(scenario: &Scenario) {
    let mut seen = std::collections::BTreeSet::new();
    for entry in scenario.fake().log() {
        if entry.method == "POST"
            && entry.object.ends_with("/commit-pointer.json")
            && entry.status == 200
            && let Some(generation) = entry.if_generation_match
        {
            assert!(
                seen.insert(generation),
                "two pointer writes on generation {generation}"
            );
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ZombiePoint {
    /// `z-extracao`: suspended while the source holds the second page.
    Extraction,
    /// `z-precommit`: suspended before the prepared record, with its part already verified.
    BeforeCommit,
}

/// A writer suspended (SIGSTOP) past the end of its lease; another run takes over and commits
/// set B; the zombie resumes and can commit nothing.
fn zombie_scenario(name: &str, backend: Backend, point: ZombiePoint, orphans: usize) {
    let scenario = Scenario::new(name, backend, Fixture::Native);
    let context = format!("{name} {backend:?}");
    scenario.commit_phase_a_then_b();
    let zombie = match point {
        ZombiePoint::Extraction => {
            scenario.source.fault(Fault::Hang { page: 2 });
            let zombie = scenario.spawn_key("zombie");
            assert!(scenario.source.wait_hung(POINT_TIMEOUT), "{context}");
            zombie.suspend();
            scenario.source.release();
            zombie
        }
        ZombiePoint::BeforeCommit => {
            scenario.fake().rules(vec![Rule::new(
                "POST",
                format!("{}/_runnel/control/commits/", scenario.prefix()),
                Action::Hang,
            )]);
            let zombie = scenario.spawn_key("zombie");
            assert!(
                scenario.fake().wait_held(POINT_TIMEOUT).is_some(),
                "{context}"
            );
            zombie.suspend();
            scenario.fake().rules(Vec::new());
            scenario.fake().release();
            zombie
        }
    };
    wait_lease_expiry(Instant::now());

    let takeover = scenario.run_key("lote-3");
    takeover.assert_succeeded(&context);
    assert_eq!(takeover.records(), 17, "{context}: {takeover:?}");
    let after_takeover = scenario.recon(Phase::B);
    after_takeover.assert_no_loss(&context);

    zombie.resume();
    let zombie = zombie.finish();
    assert_eq!(
        zombie.exit,
        Some(3),
        "{context}: the zombie fails: {zombie:?}"
    );
    let after_zombie = scenario.recon(Phase::B);
    after_zombie.assert_no_loss(&context);
    assert_eq!(
        (
            after_zombie.rows,
            after_zombie.view_objects,
            after_zombie.fencing_epoch
        ),
        (
            after_takeover.rows,
            after_takeover.view_objects,
            after_takeover.fencing_epoch
        ),
        "{context}: the zombie changed the view"
    );
    assert_eq!(after_zombie.excess_rows, 2, "{context}: {after_zombie:?}");

    scenario.run_key("lote-4").assert_succeeded(&context);
    let end = scenario.recon(Phase::B);
    end.assert_no_loss(&context);
    assert_eq!(end.excess_rows, 2, "{context}: {end:?}");
    assert!(end.orphans.len() <= orphans, "{context}: {end:?}");
    if backend == Backend::Gcs {
        assert_one_commit_per_pointer_generation(&scenario);
    }
}

/// The collision scenario, the three zombie writers: suspended during extraction (local and gcs) and
/// before the prepared record (gcs). The zombie exits 3 and the view does not change.
#[test]
#[ignore = "full profile: each zombie waits for its 90 s lease to expire"]
fn full_a_writer_suspended_past_its_lease_commits_nothing_when_it_resumes() {
    let cases = [
        ("z-extraction", Backend::Local, ZombiePoint::Extraction, 0),
        ("z-extraction", Backend::Gcs, ZombiePoint::Extraction, 0),
        ("z-precommit", Backend::Gcs, ZombiePoint::BeforeCommit, 1),
    ];
    let handles: Vec<_> = cases
        .into_iter()
        .map(|(name, backend, point, orphans)| {
            std::thread::spawn(move || zombie_scenario(name, backend, point, orphans))
        })
        .collect();
    for handle in handles {
        handle.join().expect("a zombie scenario");
    }
}

/// The zombie-writer scenario: the zombie's commit write of the pointer is held in the store past the
/// end of the lease. The client repeats the write and the repetition is applied inside the
/// lease; another run takes over after the lease and reads only what is new (phase C); the
/// held write, evaluated only then, fails its generation precondition.
#[test]
#[ignore = "full profile: waits for a 90 s lease to expire"]
fn full_a_pointer_write_held_past_the_lease_cannot_overwrite_a_later_commit() {
    let scenario = Scenario::new("z-cas", Backend::Gcs, Fixture::Native);
    scenario.commit_phase_a_then_b();
    // The pointer writes of the run: the claim, the record metadata reservation at the first
    // record, and the commit.
    scenario.fake().rules(vec![
        Rule::pointer_write(scenario.prefix(), Action::Hang).nth(3),
    ]);
    let zombie = scenario.spawn_key("zombie");
    assert!(scenario.fake().wait_held(POINT_TIMEOUT).is_some());
    scenario.fake().rules(Vec::new());
    wait_lease_expiry(Instant::now());

    scenario.source.set_phase(Phase::C);
    scenario.run_key("lote-3").assert_succeeded("the takeover");
    let after_takeover = scenario.recon(Phase::C);
    after_takeover.assert_no_loss("the takeover");
    assert_eq!(after_takeover.cursor.as_deref(), Some("2026-03-05"));

    scenario.fake().release();
    let zombie = zombie.finish();
    zombie.assert_succeeded("the zombie, whose repeated write was applied inside its lease");
    assert_eq!(zombie.records(), 17, "{zombie:?}");
    let after_zombie = scenario.recon(Phase::C);
    after_zombie.assert_no_loss("after the held write");
    assert_eq!(
        (
            after_zombie.rows,
            after_zombie.view_objects,
            after_zombie.fencing_epoch
        ),
        (
            after_takeover.rows,
            after_takeover.view_objects,
            after_takeover.fencing_epoch
        ),
        "the held write changed the view"
    );
    assert_eq!(after_zombie.excess_rows, 2, "{after_zombie:?}");
    assert_one_commit_per_pointer_generation(&scenario);

    scenario.run_key("lote-4").assert_succeeded("the end");
    scenario.recon(Phase::C).assert_no_loss("the end");
}

/// The lease-renewal scenario, part a: a run of about 130 s (13 pages at 10 s) outlives the 90 s lease by
/// renewing it. A concurrent run at 100 s is refused; the long run succeeds with 25 rows.
#[test]
#[ignore = "full profile: a run of about 130 s"]
fn full_a_run_longer_than_the_lease_renews_it_and_keeps_others_out() {
    let handles: Vec<_> = BACKENDS
        .into_iter()
        .map(|backend| {
            std::thread::spawn(move || {
                let scenario = Scenario::new("l-long", backend, Fixture::Native);
                let context = format!("{backend:?}");
                scenario.edit("connection.yaml", "page_size: 10", "page_size: 2");
                scenario.source.delay(10_000);
                let long = scenario.spawn(&["--idempotency-key", "long", "--max-pages=50"]);
                std::thread::sleep(Duration::from_secs(100));
                assert_refused_as_active(&scenario.run_key("other"), &context);
                let long = long.finish();
                long.assert_succeeded(&context);
                assert_eq!(long.records(), 25, "{context}");
                let recon = scenario.recon(Phase::A);
                recon.assert_no_loss(&context);
                assert_eq!((recon.rows, recon.excess_rows), (25, 0), "{context}");
                if backend == Backend::Gcs {
                    // The claim, a renewal about every 30 s, and the commit.
                    let writes: Vec<f64> = scenario
                        .fake()
                        .log()
                        .into_iter()
                        .filter(|entry| {
                            entry.method == "POST"
                                && entry.object.ends_with("/commit-pointer.json")
                                && entry.status == 200
                        })
                        .map(|entry| entry.at)
                        .collect();
                    assert!(writes.len() >= 6, "{context}: {writes:?}");
                    for pair in writes.windows(2) {
                        assert!(pair[1] - pair[0] < 45.0, "{context}: {writes:?}");
                    }
                    assert_one_commit_per_pointer_generation(&scenario);
                }
            })
        })
        .collect();
    for handle in handles {
        handle.join().expect("a long run");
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
