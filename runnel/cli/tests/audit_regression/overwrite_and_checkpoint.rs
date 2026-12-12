//! `full_refresh` with `overwrite` and an empty source answer (the overwrite scenario)
//! and commits in the middle of a run with `commit_granularity: window`
//! (the checkpoint scenario).

use super::scenario::{BACKENDS, Backend, Fixture, Scenario, wait_lease_expiry};
use super::source::{BEARER_TOKEN, Fault, Phase};
use std::time::{Duration, Instant};

const POINT_TIMEOUT: Duration = Duration::from_secs(60);
const SECRET: [(&str, &str); 1] = [("FASE1_SECRET", BEARER_TOKEN)];

// ---------------------------------------------------------------------------------------------
// Overwrite
// ---------------------------------------------------------------------------------------------

/// The view is exactly the rows of `phase`, in one object, with no repeated row.
#[track_caller]
fn assert_view_is(scenario: &Scenario, phase: Phase, rows: usize, context: &str) {
    let recon = scenario.recon(phase);
    recon.assert_no_loss(context);
    assert_eq!(
        (recon.view_objects, recon.rows, recon.excess_rows),
        (1, rows, 0),
        "{context}: {recon:?}"
    );
}

/// Steps 1 to 4 of `o-<backend>`: A, A again, B failing on its third page, B dying after its
/// upload. Each overwrite replaces the view; neither failure touches the view of A.
fn overwrite_until_the_kill(backend: Backend) -> (Scenario, Instant) {
    let scenario = Scenario::new("o", backend, Fixture::Bearer);
    let context = format!("{backend:?}");
    scenario.run_env(&SECRET, &[]).assert_succeeded(&context);
    assert_view_is(&scenario, Phase::A, 25, &context);
    scenario.run_env(&SECRET, &[]).assert_succeeded(&context);
    assert_view_is(&scenario, Phase::A, 25, &context);

    scenario.source.set_phase(Phase::B);
    scenario.source.fault(Fault::Status {
        page: 3,
        code: 500,
        times: 100,
    });
    scenario
        .run_env(&SECRET, &["--max-retries=1"])
        .assert_failed_with("execution_failed", &context);
    scenario.source.fault(Fault::None);
    assert_view_is(&scenario, Phase::A, 25, &context);

    let mut envs = SECRET.to_vec();
    envs.push(("RUNNEL_TEST_ABORT_AT", "after_upload"));
    let aborted = scenario.run_env(&envs, &[]);
    assert_eq!(aborted.exit, None, "{context}: the process aborts");
    let killed_at = Instant::now();
    assert_view_is(&scenario, Phase::A, 25, &context);
    let recon = scenario.recon(Phase::A);
    assert!(recon.active, "{context}: the dead run holds the lease");
    assert!(recon.orphans.len() <= 1, "{context}: {recon:?}");
    (scenario, killed_at)
}

/// The overwrite scenario, steps 1 to 4: the previous view survives a source failure and a death
/// after the upload.
#[test]
fn an_overwrite_replaces_the_view_and_a_failed_one_keeps_the_previous_view() {
    for backend in BACKENDS {
        overwrite_until_the_kill(backend);
    }
}

/// The overwrite scenario, steps 5 and 6: after the lease of the dead run, B replaces the view with
/// 40 rows and no repetition, twice.
#[test]
#[ignore = "full profile: waits for the 90 s lease of the killed run"]
fn full_an_overwrite_after_a_killed_one_replaces_the_view() {
    let handles: Vec<_> = BACKENDS
        .into_iter()
        .map(|backend| {
            std::thread::spawn(move || {
                let context = format!("{backend:?}");
                let (scenario, killed_at) = overwrite_until_the_kill(backend);
                wait_lease_expiry(killed_at);
                for _ in 0..2 {
                    let run = scenario.run_env(&SECRET, &[]);
                    run.assert_succeeded(&context);
                    assert_eq!(run.records(), 40, "{context}");
                    assert_view_is(&scenario, Phase::B, 40, &context);
                }
            })
        })
        .collect();
    for handle in handles {
        handle.join().expect("an overwrite scenario");
    }
}

/// With `reject_empty_overwrite: true`, an empty source answer fails the run
/// with `empty_overwrite_rejected` and the view of A stays.
#[test]
fn an_empty_answer_is_refused_when_the_destination_rejects_empty_overwrites() {
    for backend in BACKENDS {
        let scenario = Scenario::with_destination(
            "o-empty-reject",
            backend,
            Fixture::Bearer,
            &["reject_empty_overwrite: true"],
        );
        let context = format!("{backend:?}");
        scenario.run_env(&SECRET, &[]).assert_succeeded(&context);
        scenario.source.set_phase(Phase::Empty);
        scenario
            .run_env(&SECRET, &[])
            .assert_failed_with("empty_overwrite_rejected", &context);
        assert_view_is(&scenario, Phase::A, 25, &context);
    }
}

/// Overwrite with an empty answer, on `local` and `gcs`: both end with
/// `empty_overwrite_rejected` by default and the previous view stays.
#[test]
fn open_an_empty_answer_is_refused_by_default() {
    for backend in BACKENDS {
        let scenario = Scenario::new("o-empty", backend, Fixture::Bearer);
        let context = format!("{backend:?}");
        scenario.run_env(&SECRET, &[]).assert_succeeded(&context);
        scenario.source.set_phase(Phase::Empty);
        scenario
            .run_env(&SECRET, &[])
            .assert_failed_with("empty_overwrite_rejected", &context);
        assert_view_is(&scenario, Phase::A, 25, &context);
    }
}

#[test]
fn an_empty_answer_replaces_the_view_when_explicitly_allowed() {
    for backend in BACKENDS {
        let scenario = Scenario::with_destination(
            "o-empty-allowed",
            backend,
            Fixture::Bearer,
            &["reject_empty_overwrite: false"],
        );
        let context = format!("{backend:?}");
        scenario.run_env(&SECRET, &[]).assert_succeeded(&context);
        scenario.source.set_phase(Phase::Empty);
        scenario.run_env(&SECRET, &[]).assert_succeeded(&context);
        let recon = scenario.recon(Phase::Empty);
        assert_eq!(
            (recon.view_objects, recon.rows),
            (0, 0),
            "{context}: {recon:?}"
        );
    }
}

// ---------------------------------------------------------------------------------------------
// Checkpoint granularity
// ---------------------------------------------------------------------------------------------

/// The native connection with `commit_granularity: window`, ten-day windows with an end
/// parameter, and the source in phase C (45 ids, January to March 2026, out of cursor order
/// inside a page).
fn checkpoint_scenario(name: &str, backend: Backend) -> Scenario {
    let scenario = Scenario::new(name, backend, Fixture::Native);
    scenario.edit(
        "manifest.yaml",
        "      start_param: updated_since\n",
        "      start_param: updated_since\n      end_param: updated_until\n      step: P10D\n      granularity: P1D\n",
    );
    scenario.edit(
        "connection.yaml",
        "streams:\n",
        "commit_granularity: window\nstreams:\n",
    );
    scenario.source.set_phase(Phase::C);
    scenario
}

/// The whole of set C, once: 45 rows for 45 ids in the 7 windows that hold data. The cursor is
/// the end of the last window, which is the clock of the run.
#[track_caller]
fn assert_all_of_phase_c_once(scenario: &Scenario, context: &str) {
    let recon = scenario.recon(Phase::C);
    recon.assert_no_loss(context);
    assert_eq!(
        (recon.rows, recon.distinct_ids, recon.excess_rows),
        (45, 45, 0),
        "{context}: {recon:?}"
    );
    assert!(
        recon.cursor.as_deref() >= Some("2026-03-05"),
        "{context}: {recon:?}"
    );
    assert!(
        recon.orphans.is_empty() && !recon.active,
        "{context}: {recon:?}"
    );
}

/// The two checkpoints committed before the fourth data request: 17 rows, cursor 2026-01-20,
/// and no expected row below that cursor missing.
#[track_caller]
fn assert_two_checkpoints(scenario: &Scenario, context: &str) {
    let recon = scenario.recon(Phase::C);
    recon.assert_sound(context);
    assert_eq!(
        (
            recon.rows,
            recon.excess_rows,
            recon.view_objects,
            recon.cursor.as_deref()
        ),
        (17, 0, 2, Some("2026-01-20")),
        "{context}: {recon:?}"
    );
}

/// `ck-base-gcs` and `ck-local`: a full load commits window by window; the two runs after it
/// read nothing new and do not repeat the row at the cursor value.
#[test]
fn checkpoint_commits_load_everything_once_and_later_runs_repeat_nothing() {
    for backend in BACKENDS {
        let scenario = checkpoint_scenario("ck-base", backend);
        let context = format!("{backend:?}");
        let validate = scenario.exec(&[], &["validate", "--connection", "connection.yaml"]);
        assert_eq!(validate.exit, Some(0), "{context}: {validate:?}");
        let first = scenario.run_key("c1");
        first.assert_succeeded(&context);
        assert_eq!(
            first.json()["checkpoint_outputs"].as_array().map(Vec::len),
            Some(7),
            "{context}: {first:?}"
        );
        assert_all_of_phase_c_once(&scenario, &context);
        assert_eq!(scenario.recon(Phase::C).view_objects, 7, "{context}");
        for key in ["c2", "c3"] {
            scenario.run_key(key).assert_succeeded(&context);
            assert_all_of_phase_c_once(&scenario, &context);
            assert_eq!(scenario.recon(Phase::C).view_objects, 7, "{context}");
        }
    }
}

/// `ck-falha-gcs`: the source fails on the fourth request, after two checkpoints. The run
/// fails, what was committed stays, and a new key completes the set with no repetition.
#[test]
fn a_source_failure_after_checkpoints_keeps_them_and_a_new_key_completes() {
    let scenario = checkpoint_scenario("ck-fail", Backend::Gcs);
    scenario.source.fault(Fault::Status {
        page: 4,
        code: 500,
        times: 100,
    });
    scenario
        .run(&["--idempotency-key", "c1", "--max-retries=1"])
        .assert_failed_with("execution_failed", "the failed run");
    scenario.source.fault(Fault::None);
    assert_two_checkpoints(&scenario, "after the failure");
    assert!(!scenario.recon(Phase::C).active, "the lease is free");
    for key in ["c2", "c3"] {
        scenario.run_key(key).assert_succeeded(key);
        assert_all_of_phase_c_once(&scenario, key);
    }
}

/// Kill the checkpoint run with key `c1` while the source holds its fourth data request.
fn kill_on_the_fourth_request(name: &str, ignore_until: bool) -> (Scenario, Instant) {
    let scenario = checkpoint_scenario(name, Backend::Gcs);
    scenario.source.ignore_until(ignore_until);
    scenario.source.fault(Fault::Hang { page: 4 });
    let mut run = scenario.spawn_key("c1");
    assert!(scenario.source.wait_hung(POINT_TIMEOUT), "{name}");
    run.kill();
    scenario.source.release();
    (scenario, run.killed_at.unwrap())
}

/// `ck-morto-gcs`, the instant of the kill: two checkpoints are durable and the checkpoint is
/// not past the data.
#[test]
fn a_run_killed_after_checkpoints_keeps_them_and_no_cursor_past_the_data() {
    let (scenario, _) = kill_on_the_fourth_request("ck-kill", false);
    assert_two_checkpoints(&scenario, "after the kill");
    assert!(
        scenario.recon(Phase::C).active,
        "the dead run holds the lease"
    );
}

/// `ck-morto-gcs`, after the lease: the same key continues from the checkpoint and reaches the
/// 45 rows with no repetition.
#[test]
#[ignore = "full profile: waits for the 90 s lease of the killed run"]
fn full_a_run_killed_after_checkpoints_continues_from_them_after_the_lease() {
    let (scenario, killed_at) = kill_on_the_fourth_request("ck-kill", false);
    wait_lease_expiry(killed_at);
    for key in ["c1", "c2"] {
        scenario.run_key(key).assert_succeeded(key);
        assert_all_of_phase_c_once(&scenario, key);
    }
}

/// `ck-ignora-fim-gcs`: a source that ignores the end of the window returns rows past the
/// candidate checkpoint. Killed on the fourth request, no checkpoint was committed.
#[test]
fn a_source_that_ignores_the_window_end_gets_no_checkpoint_committed() {
    let (scenario, _) = kill_on_the_fourth_request("ck-ignore-end", true);
    let recon = scenario.recon(Phase::C);
    recon.assert_sound("after the kill");
    assert_eq!(
        (recon.rows, recon.cursor.as_deref()),
        (0, None),
        "{recon:?}"
    );
}

/// `ck-ignora-fim-gcs`, after the lease: the run completes and no id is missing. The source
/// returns the same rows in several windows, so rows repeat; that is a property of the source.
#[test]
#[ignore = "full profile: waits for the 90 s lease of the killed run"]
fn full_a_source_that_ignores_the_window_end_loses_nothing_after_the_lease() {
    let (scenario, killed_at) = kill_on_the_fourth_request("ck-ignore-end", true);
    wait_lease_expiry(killed_at);
    scenario.source.ignore_until(true);
    for key in ["c1", "c2"] {
        scenario.run_key(key).assert_succeeded(key);
        let recon = scenario.recon(Phase::C);
        recon.assert_no_loss(key);
        assert_eq!(recon.distinct_ids, 45, "{key}: {recon:?}");
    }
}

fn ignore_not_found(scenario: &Scenario) {
    scenario.edit(
        "manifest.yaml",
        "    method: GET\n",
        "    method: GET\n    retry:\n      rules:\n        - {action: ignore, http_codes: [404]}\n",
    );
}

#[test]
fn data_integrity_ignored_later_page_keeps_the_complete_overwrite_view() {
    for backend in BACKENDS {
        let scenario = Scenario::new("o-ignore", backend, Fixture::Bearer);
        let context = format!("{backend:?}");
        ignore_not_found(&scenario);
        scenario.run_env(&SECRET, &[]).assert_succeeded(&context);
        scenario.source.set_phase(Phase::B);
        scenario.source.fault(Fault::Status {
            page: 2,
            code: 404,
            times: 1,
        });
        scenario
            .run_env(&SECRET, &[])
            .assert_failed_with("execution_failed", &context);
        assert_view_is(&scenario, Phase::A, 25, &context);
    }
}

#[test]
fn data_integrity_ignored_later_page_cannot_checkpoint_a_window() {
    for backend in BACKENDS {
        let scenario = checkpoint_scenario("ck-ignore-page", backend);
        scenario.edit("connection.yaml", "page_size: 10", "page_size: 2");
        let context = format!("{backend:?}");
        ignore_not_found(&scenario);
        scenario.source.fault(Fault::Status {
            page: 2,
            code: 404,
            times: 1,
        });
        scenario
            .run_key("failed")
            .assert_failed_with("execution_failed", &context);
        let recon = scenario.recon(Phase::C);
        assert_eq!((recon.rows, recon.cursor), (0, None), "{context}");
        scenario.run_key("retry").assert_succeeded(&context);
        assert_all_of_phase_c_once(&scenario, &context);
    }
}

#[test]
fn data_integrity_overwrite_limits_leave_the_previous_view_intact() {
    for backend in BACKENDS {
        let scenario = Scenario::new("o-budget", backend, Fixture::Bearer);
        for limit in ["--max-requests=2", "--max-pages=1", "--max-records=12"] {
            let context = format!("{backend:?} {limit}");
            scenario.source.set_phase(Phase::A);
            scenario.run_env(&SECRET, &[]).assert_succeeded(&context);
            scenario.source.set_phase(Phase::B);
            let result = scenario.run_env(&SECRET, &[limit]);
            result.assert_failed_with("execution_failed", &context);
            assert_eq!(result.exit, Some(3), "{context}");
            assert_view_is(&scenario, Phase::A, 25, &context);
        }
    }
}
