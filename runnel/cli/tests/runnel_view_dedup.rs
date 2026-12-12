//! The `runnel-view` deduplication rule: a runnel-view connection writes its stream deduplicated on
//! `_runnel_raw_id`, or validation refuses the connection. Each case validates a project directory
//! through the CLI.
#![cfg(all(feature = "view", feature = "gcs"))]

use serde_json::Value;
use std::{
    fs,
    path::PathBuf,
    process::Output,
    sync::atomic::{AtomicUsize, Ordering},
};

#[path = "support/project_args.rs"]
mod project_args;
static NEXT_DIR: AtomicUsize = AtomicUsize::new(0);

const DEDUPLICATION_CODE: &str = "RNL-SOURCE-DEDUPLICATION-REQUIRED";
const DEDUPLICATION_MESSAGE: &str = "This source can deliver a record again, so each stream must write a deduplicating mode with its record column as the only primary key.";

const ORIGIN: &str = "api_version: runnel/v1\nkind: runnel-view\norigin:\n  connection_id: herbarium-memos\n  bucket: raw-bucket\n  format: parquet\nstreams:\n  - name: surveys\n";

/// An Iceberg derived table with the given `write_mode`.
fn destination(write_mode: &str) -> String {
    format!(
        "type: gcs\nbucket: derived-bucket\nprefix: derived/\nformat: parquet\nwrite_mode: {write_mode}\ntable: iceberg\nschema:\n  type: object\n  properties:\n    value: {{type: integer}}\niceberg:\n  catalog:\n    type: biglake\n    uri: https://biglake.googleapis.com/iceberg/v1/restcatalog\n    warehouse: bl://projects/PROJECT/catalogs/CATALOG\n  namespace: derived\n  table: calls\n"
    )
}

struct Project(PathBuf);

impl Project {
    /// A project directory whose destination writes with `write_mode`.
    fn new(write_mode: &str) -> Self {
        Self::with(ORIGIN.to_owned(), destination(write_mode))
    }

    /// A bundle: a `runnel-view` manifest and the Connection whose blocks name it and hold the
    /// destination values. The fields of `destination` that belong to the connection move to its
    /// `output` block.
    fn with(origin: String, destination: String) -> Self {
        let serial = NEXT_DIR.fetch_add(1, Ordering::Relaxed);
        let path =
            std::env::temp_dir().join(format!("runnel-view-dedup-{}-{serial}", std::process::id()));
        fs::create_dir_all(path.join("manifests/origin")).expect("create fixture directory");
        fs::create_dir_all(path.join("connections")).expect("create fixture directory");
        let mut destination: Value = serde_saphyr::from_str(&destination).expect("destination");
        let object = destination.as_object_mut().expect("destination object");
        let mut output = serde_json::Map::new();
        for key in ["write_mode", "schema", "prefix"] {
            if let Some(value) = object.remove(key) {
                output.insert(key.to_owned(), value);
            }
        }
        let manifest = object.remove("type").unwrap_or(Value::Null);
        let connection = serde_json::json!({
            "api_version": "runnel/v1",
            "kind": "connection",
            "id": "derived-surveys",
            "source": {"manifest": "origin"},
            "destination": {"manifest": manifest, "config": destination},
            "streams": [{"name": "surveys", "sync_mode": "incremental"}],
            "output": Value::Object(output),
        });
        for (name, bytes) in [
            ("manifests/origin/manifest.yaml", origin),
            (
                "connections/connection.yaml",
                serde_json::to_string_pretty(&connection).expect("connection"),
            ),
        ] {
            fs::write(path.join(name), bytes).expect("write fixture");
        }
        Self(path)
    }

    fn validate(&self) -> Output {
        project_args::command(&[
            "validate",
            "--connection",
            self.0.join("connections/connection.yaml").to_str().unwrap(),
            "--json",
        ])
        .output()
        .expect("run the Runnel CLI")
    }
}

impl Drop for Project {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[test]
fn a_deduplicated_stream_is_accepted() {
    let project = Project::new("append_deduped");
    let output = project.validate();
    assert_eq!(output.status.code(), Some(0), "{output:?}");
}

#[test]
fn an_appending_stream_is_refused_with_the_deduplication_code() {
    let project = Project::new("append");
    let output = project.validate();
    assert_eq!(output.status.code(), Some(2), "{output:?}");
    let diagnostics: Vec<Value> = serde_json::from_slice(&output.stderr).unwrap();
    let refused = diagnostics
        .iter()
        .find(|error| error["code"] == DEDUPLICATION_CODE)
        .unwrap_or_else(|| panic!("the deduplication rule refuses the append: {diagnostics:?}"));
    assert_eq!(refused["path"], "/output/write_mode");
    assert_eq!(refused["message"], DEDUPLICATION_MESSAGE);
    assert_eq!(
        diagnostics.len(),
        1,
        "the refusal is the only error: {diagnostics:?}"
    );
}

#[test]
fn an_overwriting_stream_is_refused_with_the_deduplication_code() {
    // A runnel-view stream is incremental, so overwrite would be refused as a mode pair too. The
    // deduplication rule runs first and names the requirement.
    let project = Project::new("overwrite");
    let output = project.validate();
    let diagnostics: Vec<Value> = serde_json::from_slice(&output.stderr).unwrap();
    assert!(
        diagnostics
            .iter()
            .any(|error| error["code"] == DEDUPLICATION_CODE),
        "{diagnostics:?}"
    );
}

/// The origin document no longer declares how the origin writes: every connection writes the
/// same control columns, so the two removed options are refused as fields the document does not
/// have.
#[test]
fn the_removed_origin_options_are_refused() {
    for (option, path) in [
        ("column_profile: runnel", "/origin/column_profile"),
        ("record_layout: direct", "/origin/record_layout"),
    ] {
        let origin = ORIGIN.replace(
            "  format: parquet\n",
            &format!("  format: parquet\n  {option}\n"),
        );
        let project = Project::with(origin, destination("append_deduped"));
        let output = project.validate();
        assert_eq!(output.status.code(), Some(2), "{output:?}");
        let diagnostics: Vec<Value> = serde_json::from_slice(&output.stderr).unwrap();
        assert!(
            diagnostics.iter().any(|error| error["path"] == path),
            "{diagnostics:?}"
        );
    }
}
