//! The tools of Runnel Transform: their real results against the output schemas the server
//! lists, from a transform project over the local directory the bearer Pipeline of the stdio tests
//! commits.
//!
//! `transform_develop` is not here: it needs a table of the Pipeline to build its input from, and
//! the tool prints a text table, not a document. Its recorded result is validated by the unit
//! test of `src/tools/output.rs` (`runnel/mcp/tests/fixtures/results/`).

use serde_json::json;

use super::super::{
    BEARER_TOKEN, LOCAL_DESTINATION, MockSource, Session, companion_binary, install, scenario_dir,
    write_transform_project,
};
use super::Shapes;

/// The tools whose result a test of this file takes from the real command.
pub(super) const CHECKED: &[&str] = &["transform_run", "transform_validate", "transform_describe"];

#[test]
fn the_results_of_the_transform_tools_match_their_output_schemas() {
    let dir = scenario_dir("shapes-transform");
    let work = dir.join("work");
    let source = MockSource::start();
    install(&work, "bearer", &source);
    let transform = companion_binary("runnel-transform");
    let envs = [
        ("FASE1_SECRET", BEARER_TOKEN),
        ("RUNNEL_TRANSFORM_BIN", transform.to_str().unwrap()),
    ];
    let mut session = Session::start(
        &dir,
        &["--allow-effects", "--secret-env", "FASE1_SECRET"],
        &envs,
    );
    // The bearer Pipeline commits its stream to the local directory `data` of the working
    // directory, the table the transform project reads.
    let committed = session.call("run", json!({"pipeline": "pipelines/pipeline.yaml"}));
    assert_eq!(committed["isError"], false, "{committed}");
    write_transform_project(
        &work,
        &work.join("pipelines/data"),
        "transform/item_count.sql",
        "view",
        LOCAL_DESTINATION,
    );
    let shapes = Shapes::of(&mut session);
    let pipeline = json!({"pipeline": "pipelines/transform-pipeline.yaml"});

    let validated = session.call("transform_validate", pipeline.clone());
    shapes.assert_success(CHECKED, "transform_validate", &validated);

    let described = session.call("transform_describe", pipeline.clone());
    shapes.assert_success(CHECKED, "transform_describe", &described);

    let ran = session.call("transform_run", pipeline);
    shapes.assert_success(CHECKED, "transform_run", &ran);
    assert_eq!(
        ran["structuredContent"]["output"]["status"], "succeeded",
        "{ran}"
    );
    session.finish();
}
