//! The failure and recovery matrix: failures without process death and
//! processes killed at observable points (the failure scenario), recovery after the lease
//! (the recovery scenario), verification before the commit (the verification scenario), and the
//! destination prefix.
//!
//! Every scenario starts with phase A committed (25 rows, cursor 2026-01-26); the source moves
//! to phase B (40 ids) and the fault hits the run with key `lote-2`. "Expected" is set B.

use super::fake_gcs::{Action, Rule};
use super::scenario::{BACKENDS, Backend, Fixture, Scenario, wait_lease_expiry, wait_until};
use super::source::{Fault, Phase};
use std::collections::BTreeSet;
use std::time::{Duration, Instant};

const POINT_TIMEOUT: Duration = Duration::from_secs(60);

/// The view and the cursor are still the ones of phase A.
#[track_caller]
fn assert_still_phase_a(scenario: &Scenario, context: &str) {
    let recon = scenario.recon(Phase::A);
    recon.assert_no_loss(context);
    assert_eq!(
        (recon.rows, recon.cursor.as_deref()),
        (25, Some("2026-01-26")),
        "{context}: {recon:?}"
    );
    scenario.recon(Phase::B).assert_sound(context);
}

/// Set B is complete, and the only repeated rows are the old versions of ids 3 and 7, which
/// `append` keeps: no run writes again a row it already published.
#[track_caller]
fn assert_phase_b(scenario: &Scenario, context: &str) {
    let recon = scenario.recon(Phase::B);
    recon.assert_no_loss(context);
    assert_eq!(
        (recon.distinct_ids, recon.cursor.as_deref()),
        (40, Some("2026-02-15")),
        "{context}: {recon:?}"
    );
    assert_eq!(recon.excess_rows, 2, "{context}: {recon:?}");
}

// ---------------------------------------------------------------------------------------------
// Failures without process death
// ---------------------------------------------------------------------------------------------

/// `f-fonte500`: the source answers 500 from the second page on. The run fails with exit 3,
/// the view and the cursor stay the ones of A, the lease is free, and the same key returns the
/// recorded failure without reading the source again.
#[test]
fn a_source_failure_keeps_the_view_and_the_same_key_returns_the_recorded_failure() {
    for backend in BACKENDS {
        let scenario = Scenario::new("f-source500", backend, Fixture::Native);
        scenario.commit_phase_a_then_b();
        scenario.source.fault(Fault::Status {
            page: 2,
            code: 500,
            times: 100,
        });
        let context = format!("{backend:?}");
        let failed = scenario.run(&["--idempotency-key", "lote-2", "--max-retries=2"]);
        failed.assert_failed_with("execution_failed", &context);
        assert!(!failed.reused(), "{context}");
        assert_eq!(failed.json()["http_error"]["status"], 500, "{context}");
        scenario.source.fault(Fault::None);
        assert_still_phase_a(&scenario, &context);
        let recon = scenario.recon(Phase::B);
        assert!(!recon.active, "{context}: the lease is free");
        assert!(recon.orphans.is_empty(), "{context}: {recon:?}");

        let requests = scenario.source.request_count();
        let again = scenario.run_key("lote-2");
        again.assert_failed_with("execution_failed", &context);
        assert!(again.reused(), "{context}: {again:?}");
        assert_eq!(scenario.source.request_count(), requests, "{context}");
        assert_still_phase_a(&scenario, &context);
    }
}

/// `f-put503`: the upload of the staged part answers 503. Same outcome as a source failure.
#[test]
fn a_refused_part_upload_fails_the_run_and_keeps_the_view() {
    let scenario = Scenario::new("f-put503", Backend::Gcs, Fixture::Native);
    scenario.commit_phase_a_then_b();
    scenario.fake().rules(vec![
        Rule::new(
            "POST",
            format!("{}/_runnel/staging/", scenario.prefix()),
            Action::Status(503),
        )
        .times(100_000),
    ]);
    let failed = scenario.run_key("lote-2");
    failed.assert_failed_with("execution_failed", "upload 503");
    scenario.fake().rules(Vec::new());
    assert_still_phase_a(&scenario, "upload 503");
    let recon = scenario.recon(Phase::B);
    assert!(!recon.active && recon.orphans.is_empty(), "{recon:?}");
    let again = scenario.run_key("lote-2");
    again.assert_failed_with("execution_failed", "upload 503, same key");
    assert!(again.reused(), "{again:?}");
}

/// `f-putack` and `f-casack`: a write is applied and its acknowledgement is lost (503). The
/// run succeeds, set B is complete with no extra row, and the same key is reused.
#[test]
fn a_lost_acknowledgement_of_an_applied_write_neither_loses_nor_repeats() {
    type RuleOf = fn(&Scenario) -> Rule;
    let cases: [(&str, RuleOf); 2] = [
        ("f-putack", |scenario| {
            Rule::new(
                "POST",
                format!("{}/_runnel/staging/", scenario.prefix()),
                Action::AppliedThenStatus(503),
            )
        }),
        ("f-casack", |scenario| {
            Rule::pointer_write(scenario.prefix(), Action::AppliedThenStatus(503)).nth(3)
        }),
    ];
    for (name, rule) in cases {
        let scenario = Scenario::new(name, Backend::Gcs, Fixture::Native);
        scenario.commit_phase_a_then_b();
        scenario.fake().rules(vec![rule(&scenario)]);
        let run = scenario.run_key("lote-2");
        run.assert_succeeded(name);
        assert_eq!(run.records(), 17, "{name}");
        scenario.fake().rules(Vec::new());
        assert_phase_b(&scenario, name);
        let recon = scenario.recon(Phase::B);
        assert!(
            !recon.active && recon.orphans.is_empty(),
            "{name}: {recon:?}"
        );
        let again = scenario.run_key("lote-2");
        again.assert_succeeded(name);
        assert!(again.reused(), "{name}: {again:?}");
        assert_phase_b(&scenario, name);
    }
}

/// The run with key `lote-2` whose every commit write of the pointer answers 503.
fn pointer_write_unavailable() -> (Scenario, super::scenario::Outcome, Instant) {
    let scenario = Scenario::new("f-cas503", Backend::Gcs, Fixture::Native);
    scenario.commit_phase_a_then_b();
    scenario.fake().rules(vec![
        // After the claim and the record metadata reservation at the first record.
        Rule::pointer_write(scenario.prefix(), Action::Status(503))
            .nth(3)
            .times(100_000),
    ]);
    let failed = scenario.run_key("lote-2");
    let ended = Instant::now();
    scenario.fake().rules(Vec::new());
    (scenario, failed, ended)
}

/// `f-cas503`: the commit write of the pointer answers 503 until the run gives up (about 50 s).
/// The run fails, the view and the cursor stay the ones of A, and after the lease a new key
/// completes set B.
#[test]
#[ignore = "full profile: 50 s of pointer write retries, then a lease wait"]
fn full_an_unavailable_pointer_write_fails_the_run_without_loss() {
    let (scenario, failed, ended) = pointer_write_unavailable();
    assert_eq!(failed.exit, Some(3), "{failed:?}");
    assert_still_phase_a(&scenario, "pointer 503");
    wait_lease_expiry(ended);
    scenario
        .run_key("lote-3")
        .assert_succeeded("after the lease");
    assert_phase_b(&scenario, "after the lease");
}

/// Both publication writes fail while the pointer remains at its original generation.
#[test]
fn open_an_unavailable_pointer_write_is_a_storage_failure_and_frees_the_lease() {
    let scenario = Scenario::new("f-cas-refused", Backend::Gcs, Fixture::Native);
    scenario.commit_phase_a_then_b();
    // Reject the two publication CAS requests without retrying at the HTTP layer.
    // The failed-run pointer write remains available so the lease can be released.
    scenario.fake().rules(vec![
        Rule::pointer_write(scenario.prefix(), Action::Status(403))
            .nth(3)
            .times(2),
    ]);
    let failed = scenario.run_key("lote-2");
    assert_eq!(failed.exit, Some(3), "{failed:?}");
    assert!(failed.has_code("RNL-COMMIT-STORE-FAILURE"), "{failed:?}");
    assert!(!failed.has_code("RNL-COMMIT-CONCURRENT-MODIFICATION"));
    assert_eq!(
        error_on_stderr(&failed, "RNL-COMMIT-STORE-FAILURE")["commit_outcome"],
        "not_applied"
    );
    assert_still_phase_a(&scenario, "pointer write refused");
    assert!(!scenario.recon(Phase::B).active, "the lease is released");
}

#[test]
fn cli_reports_unknown_publication_and_the_same_key_converges() {
    for json in [false, true] {
        let scenario = Scenario::new("f-cas-unknown", Backend::Gcs, Fixture::Native);
        scenario.commit_phase_a_then_b();
        scenario.fake().rules(vec![
            Rule::pointer_write(scenario.prefix(), Action::AppliedThenRejectReadback).nth(3),
        ]);
        let outcome = if json {
            scenario.run_key("lote-2")
        } else {
            scenario.exec(
                &[],
                &[
                    "run",
                    "--connection",
                    "connection.yaml",
                    "--idempotency-key",
                    "lote-2",
                ],
            )
        };
        assert_eq!(outcome.exit, Some(3), "{outcome:?}");
        if json {
            let error = error_on_stderr(&outcome, "commit_outcome_unknown");
            assert_eq!(error["commit_outcome"], "unknown");
            assert!(
                error["hint"]
                    .as_str()
                    .unwrap()
                    .contains("same idempotency key")
            );
        } else {
            assert!(
                outcome.stderr.contains("commit outcome is unknown"),
                "{outcome:?}"
            );
            assert!(
                outcome.stderr.contains("same idempotency key"),
                "{outcome:?}"
            );
        }
        scenario.fake().rules(Vec::new());
        let again = scenario.run_key("lote-2");
        again.assert_succeeded("same key after unknown commit");
        assert!(again.reused(), "{again:?}");
        assert_phase_b(&scenario, "same key after unknown commit");
    }
}

fn error_on_stderr(outcome: &super::scenario::Outcome, code: &str) -> serde_json::Value {
    outcome
        .stderr
        .lines()
        .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
        .find(|value| value["code"] == code)
        .unwrap_or_else(|| panic!("missing {code}: {outcome:?}"))
}

// ---------------------------------------------------------------------------------------------
// Process killed at an observable point
// ---------------------------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum KillPoint {
    /// `k-extracao`: the source holds the second page; SIGKILL.
    Extraction,
    /// `k-upload`: `RUNNEL_TEST_ABORT_AT=after_upload`, the process aborts itself.
    AfterUpload,
    /// `k-precommit`: the store holds the prepared record; SIGKILL.
    BeforeCommit,
    /// `k-poscommit-gcs`: the store applies the commit write of the pointer and holds the
    /// answer; SIGKILL.
    AfterCommit,
    /// `k-poscommit-local` and `k-poscommit3-local`: SIGSTOP when this many new files are in
    /// the local store, then SIGKILL.
    LocalFiles(usize),
}

/// What a kill left durable.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Durable {
    /// The pointer of A with the dead run's lease.
    LeaseHeld,
    /// The commit of set B.
    Committed,
}

/// Kill the run with key `lote-2` at `point` and check what is durable at once: either the
/// view and cursor of A under the dead run's lease, where a new attempt is refused with
/// `connection_active`, or set B complete, where the same key is reused. Nothing in between.
fn kill_at(name: &str, backend: Backend, point: KillPoint) -> (Scenario, Instant, Durable) {
    let scenario = Scenario::new(name, backend, Fixture::Native);
    scenario.commit_phase_a_then_b();
    let context = format!("{name} {backend:?}");
    let killed_at = match point {
        KillPoint::Extraction => {
            scenario.source.fault(Fault::Hang { page: 2 });
            let mut run = scenario.spawn_key("lote-2");
            assert!(scenario.source.wait_hung(POINT_TIMEOUT), "{context}");
            run.kill();
            scenario.source.release();
            run.killed_at.unwrap()
        }
        KillPoint::AfterUpload => {
            let run = scenario.run_env(
                &[("RUNNEL_TEST_ABORT_AT", "after_upload")],
                &["--idempotency-key", "lote-2"],
            );
            assert_eq!(run.exit, None, "{context}: the process aborts: {run:?}");
            Instant::now()
        }
        KillPoint::BeforeCommit | KillPoint::AfterCommit => {
            let rule = if point == KillPoint::BeforeCommit {
                Rule::new(
                    "POST",
                    format!("{}/_runnel/control/commits/", scenario.prefix()),
                    Action::Hang,
                )
            } else {
                Rule::pointer_write(scenario.prefix(), Action::HangAfterApply).nth(3)
            };
            scenario.fake().rules(vec![rule]);
            let mut run = scenario.spawn_key("lote-2");
            let held = scenario.fake().wait_held(POINT_TIMEOUT);
            assert!(held.is_some(), "{context}: the run reached the point");
            run.kill();
            scenario.fake().rules(Vec::new());
            scenario.fake().release();
            run.killed_at.unwrap()
        }
        KillPoint::LocalFiles(count) => {
            let objects = scenario.local_store().join("objects");
            let names = || -> BTreeSet<String> {
                std::fs::read_dir(&objects)
                    .unwrap()
                    .flatten()
                    .map(|entry| entry.file_name().to_string_lossy().into_owned())
                    .filter(|name| !name.starts_with('.') && !name.contains(".tmp"))
                    .collect()
            };
            let before = names();
            let mut run = scenario.spawn_key("lote-2");
            let reached = wait_until(POINT_TIMEOUT, || {
                names().difference(&before).count() >= count
            });
            if reached && !run.ended() {
                run.suspend();
            }
            run.kill();
            run.killed_at.unwrap()
        }
    };

    let recon = scenario.recon(Phase::B);
    recon.assert_sound(&context);
    let durable = if recon.cursor.as_deref() == Some("2026-01-26") {
        assert_still_phase_a(&scenario, &context);
        Durable::LeaseHeld
    } else {
        assert_phase_b(&scenario, &context);
        Durable::Committed
    };
    let again = scenario.run_key("lote-2");
    match durable {
        Durable::LeaseHeld if recon.active => {
            again.assert_failed_with("connection_active", &context);
            assert_still_phase_a(&scenario, &context);
        }
        // Killed before the claim: the new attempt runs.
        Durable::LeaseHeld => {
            again.assert_succeeded(&context);
            assert_phase_b(&scenario, &context);
        }
        Durable::Committed => {
            again.assert_succeeded(&context);
            assert!(again.reused(), "{context}: {again:?}");
            assert_phase_b(&scenario, &context);
        }
    }
    (scenario, killed_at, durable)
}

/// The kill points that the fake can reach, with what each leaves durable and
/// how many staged objects nothing references afterwards (each one is a defect).
const KILLS: [(&str, Backend, KillPoint, Durable, usize); 8] = [
    (
        "k-extraction",
        Backend::Local,
        KillPoint::Extraction,
        Durable::LeaseHeld,
        0,
    ),
    (
        "k-extraction",
        Backend::Gcs,
        KillPoint::Extraction,
        Durable::LeaseHeld,
        0,
    ),
    (
        "k-upload",
        Backend::Local,
        KillPoint::AfterUpload,
        Durable::LeaseHeld,
        1,
    ),
    (
        "k-upload",
        Backend::Gcs,
        KillPoint::AfterUpload,
        Durable::LeaseHeld,
        1,
    ),
    (
        "k-precommit",
        Backend::Gcs,
        KillPoint::BeforeCommit,
        Durable::LeaseHeld,
        1,
    ),
    (
        "k-postcommit",
        Backend::Gcs,
        KillPoint::AfterCommit,
        Durable::Committed,
        0,
    ),
    // On disk the window between the prepared record and the pointer swap is narrow, so these
    // two accept either durable state; `kill_at` checks that it is one of the two.
    (
        "k-postcommit-2",
        Backend::Local,
        KillPoint::LocalFiles(2),
        Durable::LeaseHeld,
        1,
    ),
    (
        "k-postcommit-3",
        Backend::Local,
        KillPoint::LocalFiles(3),
        Durable::Committed,
        1,
    ),
];

/// The instant of the kill and the immediate new attempt: a killed run leaves
/// either the view of A under its lease or the whole commit of B, and never a cursor past the
/// data.
#[test]
fn a_killed_run_leaves_the_old_view_under_its_lease_or_the_whole_commit() {
    for (name, backend, point, expected, orphans) in KILLS {
        let (scenario, _, durable) = kill_at(name, backend, point);
        if !matches!(point, KillPoint::LocalFiles(_)) {
            assert_eq!(durable, expected, "{name} {backend:?}");
        }
        let recon = scenario.recon(Phase::B);
        assert!(
            recon.orphans.len() <= orphans,
            "{name} {backend:?}: {recon:?}"
        );
    }
}

/// After the lease of the dead run: the same key completes set B (or is reused when the commit
/// was already durable), and two more runs with new keys lose nothing.
fn recover_after_the_lease(
    scenario: &Scenario,
    killed_at: Instant,
    durable: Durable,
    context: &str,
) {
    wait_lease_expiry(killed_at);
    let same_key = scenario.run_key("lote-2");
    same_key.assert_succeeded(context);
    assert_eq!(same_key.records(), 17, "{context}: {same_key:?}");
    if durable == Durable::Committed {
        assert!(same_key.reused(), "{context}: {same_key:?}");
    }
    assert_phase_b(scenario, context);
    scenario.run_key("lote-3").assert_succeeded(context);
    assert_phase_b(scenario, context);
    scenario.run_key("lote-4").assert_succeeded(context);
    assert_phase_b(scenario, context);
    assert!(!scenario.recon(Phase::B).active, "{context}");
}

/// The recovery scenario: every kill point, then the normal restart after the lease.
#[test]
#[ignore = "full profile: waits for the 90 s lease of each killed run"]
fn full_every_killed_run_recovers_after_the_lease_without_loss() {
    let handles: Vec<_> = KILLS
        .into_iter()
        .map(|(name, backend, point, _, orphans)| {
            std::thread::spawn(move || {
                let context = format!("{name} {backend:?}");
                let (scenario, killed_at, durable) = kill_at(name, backend, point);
                recover_after_the_lease(&scenario, killed_at, durable, &context);
                let recon = scenario.recon(Phase::B);
                assert!(recon.orphans.len() <= orphans, "{context}: {recon:?}");
            })
        })
        .collect();
    for handle in handles {
        handle.join().expect("a kill scenario");
    }
}

/// `k-precommit2`: the recovery itself is interrupted. After the lease of the first dead run,
/// the new run is killed at its first pointer write, applied by the store. That write records
/// the failure of the old attempt and frees the lease, so the next attempt runs at once and
/// completes set B.
#[test]
#[ignore = "full profile: waits for the 90 s lease of the killed run"]
fn full_an_interrupted_recovery_recovers_without_loss() {
    let (scenario, killed_at, _) = kill_at("k-precommit2", Backend::Gcs, KillPoint::BeforeCommit);
    wait_lease_expiry(killed_at);
    scenario.fake().rules(vec![Rule::pointer_write(
        scenario.prefix(),
        Action::HangAfterApply,
    )]);
    let mut recovery = scenario.spawn_key("lote-2");
    assert!(scenario.fake().wait_held(POINT_TIMEOUT).is_some());
    recovery.kill();
    scenario.fake().rules(Vec::new());
    scenario.fake().release();
    assert_still_phase_a(&scenario, "recovery killed");

    let run = scenario.run_key("lote-2");
    run.assert_succeeded("after the killed recovery");
    assert_eq!((run.reused(), run.records()), (false, 17), "{run:?}");
    assert_phase_b(&scenario, "after the killed recovery");
    scenario.run_key("lote-3").assert_succeeded("new key");
    scenario.run_key("lote-4").assert_succeeded("new key again");
    assert_phase_b(&scenario, "the end");
}

/// after the recovery of a run killed after its upload, no
/// staged object is left without a reference.
#[test]
#[ignore = "staged objects of interrupted attempts are never removed"]
fn open_recovery_leaves_no_orphan_in_staging() {
    for (name, backend, point) in [
        ("k-upload", Backend::Local, KillPoint::AfterUpload),
        ("k-upload", Backend::Gcs, KillPoint::AfterUpload),
        ("k-precommit", Backend::Gcs, KillPoint::BeforeCommit),
    ] {
        let context = format!("{name} {backend:?}");
        let (scenario, killed_at, durable) = kill_at(name, backend, point);
        recover_after_the_lease(&scenario, killed_at, durable, &context);
        let recon = scenario.recon(Phase::B);
        assert!(recon.orphans.is_empty(), "{context}: {recon:?}");
    }
}

// ---------------------------------------------------------------------------------------------
// Verification before the commit
// ---------------------------------------------------------------------------------------------

/// The verification scenario: the staged object disappears, or one byte of it changes with the same
/// generation, after the upload and before the commit. The commit fails with
/// `RNL-COMMIT-INVALID-PREPARED-OUTPUT`, the view and the cursor do not change, and a run with a
/// new key completes set B.
#[test]
fn a_staged_object_removed_or_corrupted_before_the_commit_fails_closed() {
    for corrupt in [false, true] {
        let name = if corrupt { "v-corrupt" } else { "v-delete" };
        let scenario = Scenario::new(name, Backend::Gcs, Fixture::Native);
        scenario.commit_phase_a_then_b();
        scenario.fake().rules(vec![Rule::new(
            "GET",
            format!("{}/_runnel/staging/", scenario.prefix()),
            Action::Hang,
        )]);
        let run = scenario.spawn_key("lote-2");
        let held = scenario
            .fake()
            .wait_held(POINT_TIMEOUT)
            .expect("the verification read");
        let object = held.strip_prefix("GET ").expect("a GET").to_owned();
        let touched = if corrupt {
            scenario.fake().corrupt_matching(|name| name == object)
        } else {
            scenario.fake().delete_matching(|name| name == object)
        };
        assert_eq!(touched, 1, "{name}");
        scenario.fake().rules(Vec::new());
        scenario.fake().release();
        let failed = run.finish();
        failed.assert_failed_with("RNL-COMMIT-INVALID-PREPARED-OUTPUT", name);
        assert!(failed.has_code("commit_failed"), "{name}: {failed:?}");
        assert_still_phase_a(&scenario, name);
        let recon = scenario.recon(Phase::B);
        assert!(!recon.active, "{name}: the lease is free");
        assert!(
            recon.orphans.len() <= usize::from(corrupt),
            "{name}: {recon:?}"
        );

        scenario.run_key("lote-3").assert_succeeded(name);
        assert_phase_b(&scenario, name);
    }
}

/// The verification scenario, last step: a committed object corrupted later is not noticed by the
/// next `append` run, which does not read old objects; the SHA-256 in the pointer lets a reader
/// find it.
#[test]
fn the_pointer_sha256_exposes_a_committed_object_corrupted_later() {
    let scenario = Scenario::new("v-committed", Backend::Gcs, Fixture::Native);
    scenario.commit_phase_a_then_b();
    assert_eq!(
        scenario
            .fake()
            .corrupt_matching(|name| name.ends_with("part-00000.parquet")),
        1
    );
    scenario
        .run_key("lote-2")
        .assert_succeeded("after corruption");
    let recon = scenario.recon(Phase::B);
    // Every finding is about the one corrupted object, and its digest is among them. The object
    // may also no longer decode, depending on where the corruption fell.
    let objects: BTreeSet<&str> = recon
        .integrity
        .iter()
        .filter_map(|item| item.split_once(": ").map(|(path, _)| path))
        .collect();
    assert_eq!(objects.len(), 1, "{recon:?}");
    assert!(
        objects
            .iter()
            .all(|path| path.ends_with("part-00000.parquet")),
        "{recon:?}"
    );
    assert!(
        recon
            .integrity
            .iter()
            .any(|item| item.ends_with(": sha256 differs")),
        "{recon:?}"
    );
}

// ---------------------------------------------------------------------------------------------
// The destination prefix
// ---------------------------------------------------------------------------------------------

/// A destination pointed at a new prefix starts from zero there, and the old
/// prefix stays as it was (a notice is wanted too; the data behaviour is this one).
#[test]
fn a_new_destination_prefix_starts_from_zero_and_leaves_the_old_one_intact() {
    let mut scenario = Scenario::new("p-prefix", Backend::Gcs, Fixture::Native);
    scenario.run_key("p1").assert_succeeded("first prefix");
    scenario.set_prefix("p-prefix-new");
    let validate = scenario.exec(&[], &["validate", "--connection", "connection.yaml"]);
    assert_eq!(validate.exit, Some(0), "{validate:?}");
    let run = scenario.run_key("p2");
    run.assert_succeeded("new prefix");
    assert_eq!(run.records(), 25);
    let recon = scenario.recon(Phase::A);
    recon.assert_no_loss("new prefix");
    assert_eq!((recon.rows, recon.history), (25, 1), "{recon:?}");
    scenario.set_prefix("p-prefix");
    let old = scenario.recon(Phase::A);
    old.assert_no_loss("old prefix");
    assert_eq!((old.rows, old.history), (25, 1), "{old:?}");
}

/// the commit pointer has one path, under the destination prefix. A
/// run touches no object outside its prefix.
#[test]
fn a_run_reads_nothing_outside_the_destination_prefix() {
    let scenario = Scenario::new("p-probe", Backend::Gcs, Fixture::Native);
    scenario.run_key("p1").assert_succeeded("first run");
    let prefix = format!("{}/", scenario.prefix());
    let outside: Vec<String> = scenario
        .fake()
        .log()
        .into_iter()
        .filter(|entry| !entry.object.starts_with(&prefix))
        .map(|entry| format!("{} {}", entry.method, entry.object))
        .collect();
    assert!(outside.is_empty(), "{outside:?}");
}

/// A deployment that grants access under the destination prefix
/// only answers 403 at the bucket root. The first run of a connection still succeeds: before it
/// takes the lease it reads its commit pointer at its one path, finds none, and probes no other
/// object name.
#[test]
fn the_first_run_reads_only_its_own_pointer_before_it_takes_the_lease() {
    let scenario = Scenario::new("p-403", Backend::Gcs, Fixture::Native);
    scenario.fake().rules(vec![
        Rule::new("GET", "connections/", Action::Status(403)).times(100_000),
    ]);
    scenario.run_key("p1").assert_succeeded("first run");
    let log = scenario.fake().log();
    let pointer = |entry: &super::fake_gcs::Logged| entry.object.ends_with("/commit-pointer.json");
    let first_write = log
        .iter()
        .position(|entry| entry.method == "POST" && pointer(entry))
        .expect("the run writes its pointer");
    let reads: BTreeSet<(&str, u16)> = log[..first_write]
        .iter()
        .filter(|entry| entry.method == "GET")
        .map(|entry| (entry.object.as_str(), entry.status))
        .collect();
    let control = format!("{}/_runnel/control/connections/", scenario.prefix());
    let reads: Vec<_> = reads.into_iter().collect();
    assert!(
        matches!(reads.as_slice(), [(object, 404)] if object.starts_with(&control) && object.ends_with("/commit-pointer.json")),
        "{reads:?}"
    );
}
