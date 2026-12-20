//! The tools that validate, read and run a Pipeline, and the state tools: their real results
//! against the output schemas the server lists, from the loopback source of the stdio tests and a
//! `local` destination in the working directory.
//!
//! `status` and `state_show` are not here: the server refuses a `local` destination for both, and
//! the cloud and DuckDB stores they read are not on this machine. `iceberg_maintain` needs a
//! build feature. Their recorded results are validated by the unit test of
//! `src/tools/output.rs` (`runnel/mcp/tests/fixtures/results/`).

use serde_json::json;

use super::super::{BEARER_TOKEN, MockSource, Session, install, manifest_file, scenario_dir};
use super::Shapes;

/// The tools whose result a test of this file takes from the real command.
pub(super) const CHECKED: &[&str] = &[
    "validate",
    "explain",
    "discover",
    "dry_run",
    "check",
    "read",
    "state_reset",
    "run",
    "inspect",
];

#[test]
fn the_results_of_the_read_tools_match_their_output_schemas() {
    let dir = scenario_dir("shapes-read");
    let source = MockSource::start();
    install(&dir.join("work"), "bearer", &source);
    let mut session = Session::start(
        &dir,
        &["--secret-env", "FASE1_SECRET"],
        &[("FASE1_SECRET", BEARER_TOKEN)],
    );
    let shapes = Shapes::of(&mut session);
    let pipeline = json!({"pipeline": "pipelines/pipeline.yaml"});

    let validated = session.call("validate", pipeline.clone());
    shapes.assert_success(CHECKED, "validate", &validated);
    assert_eq!(
        validated["structuredContent"]["output"]["selected_streams"],
        1
    );

    let discovered = session.call("discover", pipeline.clone());
    shapes.assert_success(CHECKED, "discover", &discovered);
    assert_eq!(
        discovered["structuredContent"]["output"]["streams"][0]["name"],
        "items"
    );

    let sampled = session.call("dry_run", pipeline.clone());
    shapes.assert_success(CHECKED, "dry_run", &sampled);
    assert_eq!(sampled["structuredContent"]["output"]["records"], 10);

    let read = session.call(
        "read",
        json!({"pipeline": "pipelines/pipeline.yaml", "max_returned_records": 3}),
    );
    shapes.assert_success(CHECKED, "read", &read);
    assert_eq!(read["structuredContent"]["records_read"], 25);

    let explained = session.call("explain", json!({"code": "RNL-SYNC-MODE-INVALID"}));
    shapes.assert_success(CHECKED, "explain", &explained);

    // A Pipeline is summarized, and any other document is printed as it is.
    let summary = session.call("inspect", json!({"file": "pipelines/pipeline.yaml"}));
    shapes.assert_success(CHECKED, "inspect", &summary);
    assert_eq!(summary["structuredContent"]["output"]["kind"], "pipeline");
    let manifest = session.call("inspect", json!({"file": manifest_file("bearer")}));
    shapes.assert_success(CHECKED, "inspect", &manifest);
    assert_eq!(manifest["structuredContent"]["output"]["kind"], "manifest");
    session.finish();
}

#[test]
fn the_result_of_check_matches_its_output_schema() {
    let dir = scenario_dir("shapes-check");
    let source = MockSource::start();
    install(&dir.join("work"), "native", &source);
    let mut session = Session::start(&dir, &[], &[]);
    let shapes = Shapes::of(&mut session);
    let checked = session.call("check", json!({"pipeline": "pipelines/pipeline.yaml"}));
    shapes.assert_success(CHECKED, "check", &checked);
    assert_eq!(checked["structuredContent"]["output"]["checked_streams"], 1);
    session.finish();
}

#[test]
fn the_results_of_run_and_state_reset_match_their_output_schemas() {
    let dir = scenario_dir("shapes-run");
    let source = MockSource::start();
    install(&dir.join("work"), "bearer", &source);
    let mut session = Session::start(
        &dir,
        &[
            "--allow-effects",
            "--max-destructive-calls",
            "1",
            "--secret-env",
            "FASE1_SECRET",
        ],
        &[("FASE1_SECRET", BEARER_TOKEN)],
    );
    let shapes = Shapes::of(&mut session);

    let ran = session.call("run", json!({"pipeline": "pipelines/pipeline.yaml"}));
    shapes.assert_success(CHECKED, "run", &ran);
    let outcome = &ran["structuredContent"]["output"];
    assert_eq!(outcome["status"], "succeeded", "{outcome}");
    assert_eq!(outcome["outputs"][0]["records"], 25, "{outcome}");

    // The run left a commit pointer in the `local` destination, so the stream can be reset.
    let reset = session.call(
        "state_reset",
        json!({
            "pipeline": "pipelines/pipeline.yaml",
            "stream": "items",
            "confirm": "fase1-bearer:state_reset:items"
        }),
    );
    shapes.assert_success(CHECKED, "state_reset", &reset);
    assert!(
        reset["structuredContent"]["output"]
            .as_str()
            .is_some_and(|text| text.starts_with("Cursor reset committed")),
        "{reset}"
    );
    session.finish();
}
