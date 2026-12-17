//! `resume_full_refresh` is opt-in, and a selection a continuation cannot serve is refused
//! offline, before any source request or bucket write.
#[path = "../../../dev/test-fixtures/src/pipeline.rs"]
mod fixture_pipeline;

mod common;

use std::path::PathBuf;

fn project(name: &str) -> PathBuf {
    common::register_objects();
    let dir = std::env::temp_dir().join(format!("runnel-resume-{}-{name}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

const TOKEN_SOURCE: &str = r#"
api_version: runnel/v1
kind: manifest
id: items-source
version: 0.1.0
base_url: https://example.invalid/
check: {stream_names: [items]}
streams:
  - name: items
    path: items
    schema: {type: object, properties: {id: {type: integer}}, required: [id]}
"#;

const PIPELINE: &str = "id: conn\nstreams:\n  - {name: items, sync_mode: full_refresh}\n";

#[test]
fn a_registered_destination_does_not_accept_the_settings() {
    // BigQuery and DuckDB declare their own fields: an unknown one is refused by name.
    let dir = project("other");
    let destination = "type: duckdb\npath: out.duckdb\nresume_full_refresh: true\n";
    std::fs::write(dir.join("source.yaml"), TOKEN_SOURCE).unwrap();
    std::fs::write(dir.join("pipeline.yaml"), PIPELINE).unwrap();
    std::fs::write(dir.join("destination.yaml"), destination).unwrap();
    let result = fixture_pipeline::load(
        &dir.join("source.yaml"),
        &dir.join("pipeline.yaml"),
        &dir.join("destination.yaml"),
    );
    assert!(result.is_err());
}
