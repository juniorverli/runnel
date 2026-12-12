//! Runs `runnel validate` over every complete Connection that a page under `docs/` shows, offline.
//!
//! The pages show the Connection and name its source manifest, which lives in another file. For
//! each block this test writes a bundle: the Connection as the page shows it, and a stand-in
//! manifest of the HTTP kind that declares the `config` and `secrets` keys the Connection gives
//! and the streams it selects, so what is checked is the Connection: its blocks, its `network`, its
//! `budget_group`, its `output` and the settings of its destination. A destination or a source type
//! that this build does not compile in is refused with a `NOT-COMPILED` code, and the block then
//! counts as checked against the JSON Schema only (`runnel/core/tests/documentation_blocks.rs`).
//! A Connection with a `runnel-transform` or an `enrich` block belongs to the companion tests.
#![cfg(all(unix, feature = "http", feature = "localfs"))]

use serde_json::{Value, json};
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

/// Source manifests that are not of the HTTP kind, so no HTTP stand-in is written for them.
const NOT_HTTP: &[&str] = &["orders-db"];

fn repository_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn pages() -> Vec<PathBuf> {
    fn walk(directory: &Path, found: &mut Vec<PathBuf>) {
        for entry in fs::read_dir(directory).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                if path.file_name().is_some_and(|name| name == "archive") {
                    continue;
                }
                walk(&path, found);
            } else if path.extension().is_some_and(|extension| extension == "md") {
                found.push(path);
            }
        }
    }
    let mut found = Vec::new();
    walk(&repository_root().join("docs"), &mut found);
    found.sort();
    found
}

/// The Connection documents of a page, each with the line of its fence.
fn connections(text: &str) -> Vec<(usize, Value)> {
    let mut found = Vec::new();
    let mut open: Option<(usize, String)> = None;
    for (index, line) in text.lines().enumerate() {
        match &mut open {
            None if line.trim_end() == "```yaml" => open = Some((index + 1, String::new())),
            Some(_) if line.trim_end() == "```" => {
                let (line, body) = open.take().unwrap();
                if body.contains("kind: connection\n") {
                    let document: Value = serde_saphyr::from_str(&body)
                        .unwrap_or_else(|error| panic!("line {line} does not parse: {error}"));
                    if document.get("kind") == Some(&json!("connection")) {
                        found.push((line, document));
                    }
                }
            }
            Some((_, body)) => {
                body.push_str(line);
                body.push('\n');
            }
            None => {}
        }
    }
    found
}

fn keys(block: Option<&Value>) -> Vec<String> {
    block
        .and_then(Value::as_object)
        .map(|map| map.keys().cloned().collect())
        .unwrap_or_default()
}

/// A manifest of the HTTP kind that fits the Connection: the config and secret keys it gives, the
/// streams it selects, and a base URL on the first host the `network` block allows.
fn stand_in_manifest(connection: &Value) -> Value {
    let source = &connection["source"];
    let mut properties = serde_json::Map::new();
    for key in keys(source.get("config")) {
        properties.insert(
            key,
            json!({"type": ["string", "number", "integer", "boolean", "array", "object"]}),
        );
    }
    for key in keys(source.get("secrets")) {
        properties.insert(key, json!({"type": "string", "secret": true}));
    }
    let network = &source["network"];
    let host = network["allow_hosts"][0]
        .as_str()
        .map_or("stub.example.com", |host| host.trim_start_matches("*."));
    let insecure = network["insecure_http_hosts"]
        .as_array()
        .is_some_and(|hosts| hosts.iter().any(|candidate| candidate == host));
    let streams: Vec<Value> = connection["streams"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|stream| {
            let mut declared = json!({
                "name": stream["name"],
                "path": stream["name"],
                "method": "GET",
                "records_path": ["data"],
                "primary_key": ["id"],
                "schema": {"type": "object", "properties": {
                    "id": {"type": "string"},
                    "updated_at": {"type": "string"},
                }},
            });
            if stream["sync_mode"] == "incremental" {
                declared["incremental"] = json!({
                    "cursor_field": "updated_at",
                    "format": "%Y-%m-%dT%H:%M:%SZ",
                    "start": "2026-01-01T00:00:00Z",
                });
            }
            declared
        })
        .collect();
    let mut manifest = json!({
        "api_version": "runnel/v1",
        "kind": "manifest",
        "id": source["manifest"],
        "version": "0.1.0",
        "config_schema": {"type": "object", "additionalProperties": false, "properties": properties},
        "base_url": format!("{}://{host}/", if insecure { "http" } else { "https" }),
        "auth": {"type": "none"},
        "streams": streams,
    });
    // A request budget group shares the window of the manifest's `api_budget`.
    if source.get("budget_group").is_some() {
        manifest["api_budget"] = json!({"max_requests": 60, "window_seconds": 60});
    }
    manifest
}

#[derive(Default)]
struct Outcome {
    validated: Vec<String>,
    schema_only: Vec<String>,
}

fn check(page: &str, line: usize, connection: &Value, outcome: &mut Outcome) {
    let label = format!("{page}:{line} ({})", connection["id"]);
    let source_manifest = connection["source"]["manifest"].as_str().unwrap();
    if connection.get("transform").is_some() || connection.get("enrich").is_some() {
        return;
    }
    if NOT_HTTP.contains(&source_manifest) {
        outcome.schema_only.push(label);
        return;
    }
    let bundle = std::env::temp_dir().join(format!("runnel-doc-block-{}", uuid::Uuid::new_v4()));
    let id = connection["id"].as_str().unwrap();
    let folder = bundle.join("connections").join(id);
    fs::create_dir_all(&folder).unwrap();
    fs::create_dir_all(bundle.join("manifests").join(source_manifest)).unwrap();
    fs::write(
        folder.join("connection.yaml"),
        serde_json::to_vec(connection).unwrap(),
    )
    .unwrap();
    fs::write(
        bundle
            .join("manifests")
            .join(source_manifest)
            .join("manifest.yaml"),
        serde_json::to_vec(&stand_in_manifest(connection)).unwrap(),
    )
    .unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_runnel"))
        .current_dir(&bundle)
        .args(["validate", "--connection"])
        .arg(format!("connections/{id}/connection.yaml"))
        .output()
        .unwrap();
    let text = format!(
        "{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let _ = fs::remove_dir_all(&bundle);
    if output.status.success() {
        outcome.validated.push(label);
    } else if text.contains("NOT-COMPILED") {
        outcome.schema_only.push(label);
    } else {
        panic!("{label} is refused by `runnel validate`:\n{text}");
    }
}

#[test]
fn every_connection_the_pages_show_validates_offline() {
    let root = repository_root();
    let mut outcome = Outcome::default();
    for page in pages() {
        let text = fs::read_to_string(&page).unwrap();
        let name = page.strip_prefix(&root).unwrap().display().to_string();
        for (line, connection) in connections(&text) {
            check(&name, line, &connection, &mut outcome);
        }
    }
    eprintln!("validated offline: {:#?}", outcome.validated);
    eprintln!(
        "checked against the schema only: {:#?}",
        outcome.schema_only
    );
    assert!(
        outcome.validated.len() >= 5,
        "only {} Connection blocks validated offline",
        outcome.validated.len()
    );
}
