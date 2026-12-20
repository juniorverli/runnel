//! The result shapes of the manifest, source, destination and Pipeline tools, against the real
//! command. The tools of the group that are not here need a service or a result this machine
//! cannot make with certainty, so a recorded result stands for them in
//! `runnel/mcp/tests/fixtures/results/`: `source_pull` (the public repository),
//! `destination_check` (a probe of the store) and `manifest_infer_schema` and
//! `manifest_detect_pagination` (the loopback source answers them with a refusal or a manifest
//! depending on its pages: `the_manifest_tools_return_what_the_commands_print` accepts both).

use serde_json::json;

use super::super::{ORDERS_OPENAPI, Session, scenario_dir, write};
use super::Shapes;

/// The tools whose result is taken from the real command below.
pub(super) const CHECKED: &[&str] = &[
    "source_list",
    "source_describe",
    "destination_list",
    "destination_describe",
    "pipeline_list",
    "manifest_create",
    "manifest_import",
    "pipeline_create",
    "pipeline_add",
];

#[test]
fn the_read_tools_of_the_bundle_and_the_catalogs_match_their_result_shapes() {
    let dir = scenario_dir("shapes-authoring-read");
    let work = dir.join("work");
    write(
        &work,
        "pipelines/pokemon/pipeline.yaml",
        "api_version: runnel/v1\nkind: pipeline\nid: pokemon\nsource:\n  manifest: pokeapi\ndestination:\n  manifest: local\nstreams:\n  - name: pokemon\n",
    );
    write(&work, "orders-openapi.json", ORDERS_OPENAPI);
    let mut session = Session::start(&dir, &[], &[]);
    let shapes = Shapes::of(&mut session);
    let calls = [
        ("source_list", json!({"dir": "."})),
        ("source_describe", json!({"id": "pokeapi"})),
        ("destination_list", json!({})),
        ("destination_describe", json!({"id": "local"})),
        ("pipeline_list", json!({"dir": "."})),
        (
            "manifest_create",
            json!({
                "id": "orders-api",
                "base_url": "https://api.example.test/v1/",
                "stream": ["orders=orders"],
                "records_path": ["orders=data.items"],
                "primary_key": ["orders=order_id"],
                "auth": "bearer",
                "documentation": ["https://docs.example.test/orders-api"],
            }),
        ),
        (
            "manifest_import",
            json!({"from": "openapi", "input": "orders-openapi.json", "id": "orders-api"}),
        ),
    ];
    for (tool, arguments) in calls {
        let result = session.call(tool, arguments);
        shapes.assert_success(CHECKED, tool, &result);
    }
    session.finish();
}

#[test]
fn the_tools_that_create_a_pipeline_and_add_a_stage_match_their_result_shapes() {
    let dir = scenario_dir("shapes-authoring-write");
    let work = dir.join("work");
    let mut session = Session::start(&dir, &["--allow-effects"], &[]);
    let shapes = Shapes::of(&mut session);
    let created = session.call(
        "pipeline_create",
        json!({
            "pipeline": "pokemon",
            "source": "pokeapi",
            "destination": "local",
            "destination_value": [format!("path={}", work.join("data").display()), "format=parquet"],
        }),
    );
    shapes.assert_success(CHECKED, "pipeline_create", &created);
    let added = session.call(
        "pipeline_add",
        json!({"pipeline": "pipelines/pokemon/pipeline.yaml", "with": "transform"}),
    );
    shapes.assert_success(CHECKED, "pipeline_add", &added);
    session.finish();
}
