//! Data-quality checks (`docs/reference/quality-checks.md`) through the `runnel` binary: a check
//! passes, fails or warns, a failed check leaves the committed result and the cursor as they
//! were, and an empty full refresh with `min_records` ends with the quality code.

use super::scenario::{BACKENDS, Backend, Fixture, Scenario};
use super::source::{BEARER_TOKEN, Phase};
use serde_json::Value;

const SECRET: [(&str, &str); 1] = [("FASE1_SECRET", BEARER_TOKEN)];
const FULL_REFRESH: &str = "    sync_mode: full_refresh\n";
const INCREMENTAL: &str = "    sync_mode: incremental\n";
const FAILED: &str = "RNL-QUALITY-CHECK-FAILED";

/// The `quality` block of the stream, indented for the Connection fixtures.
fn block(checks: &str) -> String {
    let mut text = String::from("    quality:\n");
    for line in checks.lines() {
        text.push_str("      ");
        text.push_str(line);
        text.push('\n');
    }
    text
}

fn declare(scenario: &Scenario, sync_mode: &str, checks: &str) {
    scenario.edit(
        "connection.yaml",
        sync_mode,
        &format!("{sync_mode}{}", block(checks)),
    );
}

/// The results of a run: in the result of a run that committed, in the `runnel_quality_checks`
/// event of a run a check stopped.
fn results(run: &super::scenario::Outcome) -> Vec<(String, String)> {
    let event = run
        .stderr
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .find(|event| event["event"] == "runnel_quality_checks")
        .map_or(Value::Null, |event| event["quality"].clone());
    let quality = if run.exit == Some(0) {
        run.json()["quality"].clone()
    } else {
        event
    };
    quality["results"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|result| {
            (
                result["check"].as_str().unwrap_or("").to_owned(),
                result["status"].as_str().unwrap_or("").to_owned(),
            )
        })
        .collect()
}

fn pair(check: &str, status: &str) -> (String, String) {
    (check.to_owned(), status.to_owned())
}

#[track_caller]
fn assert_view_is_a(scenario: &Scenario, context: &str) {
    let recon = scenario.recon(Phase::A);
    recon.assert_no_loss(context);
    assert_eq!(
        (recon.view_objects, recon.rows, recon.excess_rows),
        (1, 25, 0),
        "{context}: {recon:?}"
    );
}

/// Each check passes on rows that meet it, and the run reports it.
#[test]
fn each_check_passes_on_data_that_meets_it() {
    for backend in BACKENDS {
        let scenario = Scenario::new("q-pass", backend, Fixture::Bearer);
        let context = format!("{backend:?}");
        declare(
            &scenario,
            FULL_REFRESH,
            "min_records:\n  count: 25\nnot_null:\n  fields: [id, name]\nfreshness:\n  field: updated_at\n  max_age: P3660D",
        );
        let run = scenario.run_env(&SECRET, &[]);
        run.assert_succeeded(&context);
        assert_eq!(
            results(&run),
            [
                pair("min_records", "pass"),
                pair("not_null", "pass"),
                pair("freshness", "pass")
            ],
            "{context}: {run:?}"
        );
        assert_view_is_a(&scenario, &context);
    }
}

/// A failed check stops the run with the quality code and the committed view stays.
#[test]
fn a_failed_check_stops_the_run_and_the_previous_result_stays() {
    let cases = [
        ("min_records:\n  count: 26", "min_records"),
        ("not_null:\n  fields: [missing_column]", "not_null"),
        (
            "freshness:\n  field: updated_at\n  max_age: PT1H",
            "freshness",
        ),
    ];
    for backend in BACKENDS {
        for (checks, name) in cases {
            let scenario = Scenario::new("q-fail", backend, Fixture::Bearer);
            let context = format!("{backend:?} {name}");
            scenario.run_env(&SECRET, &[]).assert_succeeded(&context);
            declare(&scenario, FULL_REFRESH, checks);
            let run = scenario.run_env(&SECRET, &[]);
            run.assert_failed_with(FAILED, &context);
            assert_eq!(results(&run), [pair(name, "fail")], "{context}: {run:?}");
            assert_view_is_a(&scenario, &context);
        }
    }
}

/// With `on_fail: warn` the failure is in the results and the commit goes on.
#[test]
fn a_warning_is_recorded_and_the_commit_goes_on() {
    for backend in BACKENDS {
        let scenario = Scenario::new("q-warn", backend, Fixture::Bearer);
        let context = format!("{backend:?}");
        declare(
            &scenario,
            FULL_REFRESH,
            "min_records:\n  count: 30\n  on_fail: warn\nnot_null:\n  fields: [id]",
        );
        let run = scenario.run_env(&SECRET, &[]);
        run.assert_succeeded(&context);
        assert_eq!(
            results(&run),
            [pair("min_records", "warn"), pair("not_null", "pass")],
            "{context}: {run:?}"
        );
        assert_view_is_a(&scenario, &context);
    }
}

/// A full refresh that read nothing fails on `min_records` with the quality code, before the
/// destination refuses the empty overwrite on its own; the previous view stays.
#[test]
fn an_empty_full_refresh_fails_on_min_records_before_the_empty_overwrite_refusal() {
    for backend in BACKENDS {
        let scenario = Scenario::new("q-empty", backend, Fixture::Bearer);
        let context = format!("{backend:?}");
        scenario.run_env(&SECRET, &[]).assert_succeeded(&context);
        declare(&scenario, FULL_REFRESH, "min_records:\n  count: 1");
        scenario.source.set_phase(Phase::Empty);
        let run = scenario.run_env(&SECRET, &[]);
        run.assert_failed_with(FAILED, &context);
        assert!(
            !run.has_code("empty_overwrite_rejected"),
            "{context}: {run:?}"
        );
        assert_view_is_a(&scenario, &context);
    }
}

/// A failed check of an incremental run leaves the cursor and the committed rows as they were,
/// and the same run goes through once the check is lifted.
#[test]
fn a_failed_check_leaves_the_cursor_and_the_previous_result_untouched() {
    for backend in BACKENDS {
        let scenario = Scenario::new("q-cursor", backend, Fixture::Native);
        let context = format!("{backend:?}");
        scenario.run_key("lote-1").assert_succeeded(&context);
        let before = scenario.recon(Phase::A);
        before.assert_no_loss(&context);
        assert_eq!(before.rows, 25, "{context}: {before:?}");
        assert!(before.cursor.is_some(), "{context}: {before:?}");

        scenario.source.set_phase(Phase::B);
        declare(&scenario, INCREMENTAL, "min_records:\n  count: 100");
        let failed = scenario.run_key("lote-2");
        failed.assert_failed_with(FAILED, &context);
        let after = scenario.recon(Phase::A);
        after.assert_no_loss(&context);
        assert_eq!(
            (after.cursor.clone(), after.rows, after.history),
            (before.cursor.clone(), 25, before.history),
            "{context}: {after:?}"
        );

        scenario.edit("connection.yaml", &block("min_records:\n  count: 100"), "");
        scenario.run_key("lote-3").assert_succeeded(&context);
        let moved = scenario.recon(Phase::B);
        moved.assert_no_loss(&context);
        assert_ne!(moved.cursor, before.cursor, "{context}: {moved:?}");
    }
}

/// The configured checks show in `inspect`, and the result of the last run in `status`.
#[test]
fn inspect_and_status_show_the_checks_and_the_last_result() {
    let scenario = Scenario::new("q-show", Backend::Local, Fixture::Bearer);
    declare(
        &scenario,
        FULL_REFRESH,
        "min_records:\n  count: 26\nnot_null:\n  fields: [id]",
    );
    let inspect = scenario.exec(&[], &["inspect", "--file", "connection.yaml", "--json"]);
    assert_eq!(inspect.exit, Some(0), "{inspect:?}");
    let quality: Value = inspect.json()["quality"].clone();
    assert_eq!(
        quality["[null,\"items\"]"]["min_records"]["count"], 26,
        "{inspect:?}"
    );
    let run = scenario.run_env(&SECRET, &[]);
    run.assert_failed_with(FAILED, "show");
    let run_id = run
        .stderr
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .find(|event| event["event"] == "runnel_quality_checks")
        .and_then(|event| event["run_id"].as_str().map(str::to_owned))
        .expect("the quality event names the run");
    let status = scenario.exec(
        &SECRET,
        &[
            "status",
            "--connection",
            "connection.yaml",
            "--run-id",
            &run_id,
            "--json",
        ],
    );
    let status_json = status.json();
    assert_eq!(
        status_json["quality"]["result"]["outcome"], "stopped",
        "{status:?}"
    );
    assert_eq!(
        status_json["quality"]["configured"]["[null,\"items\"]"]["not_null"]["fields"][0], "id",
        "{status:?}"
    );
}

/// A check of the manifest's stream is the default of every Connection that selects it, and a
/// check of the Connection replaces the default of the same name.
#[test]
fn a_manifest_default_applies_until_the_connection_replaces_it() {
    for backend in BACKENDS {
        let scenario = Scenario::new("q-default", backend, Fixture::Native);
        let context = format!("{backend:?}");
        scenario.edit(
            "manifest.yaml",
            "  - name: items\n",
            "  - name: items\n    quality:\n      min_records:\n        count: 26\n",
        );
        let run = scenario.run_key("lote-1");
        run.assert_failed_with(FAILED, &context);
        assert_eq!(
            results(&run),
            [pair("min_records", "fail")],
            "{context}: {run:?}"
        );

        declare(
            &scenario,
            INCREMENTAL,
            "min_records:\n  count: 25\nnot_null:\n  fields: [id]",
        );
        let run = scenario.run_key("lote-2");
        run.assert_succeeded(&context);
        assert_eq!(
            results(&run),
            [pair("min_records", "pass"), pair("not_null", "pass")],
            "{context}: {run:?}"
        );
    }
}
