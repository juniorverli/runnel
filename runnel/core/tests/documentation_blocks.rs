//! Every Connection, `files` and `view` document that a page under `docs/` shows as a complete
//! document is accepted by the JSON Schema of its kind, and no page shows the retired separate
//! Source and Destination documents.
//!
//! The schema checks the shape only; the `destination` block of each Connection is also checked
//! against the `config_schema` of its destination type, which every build can read.
//! `runnel/cli/tests/documentation_blocks.rs` runs `runnel validate` over each Connection block, on
//! the features the build has, and `transform/cli/tests/documentation_blocks.rs` checks the bundle of
//! the Runnel Transform page.
mod common;

use serde_json::Value;
use std::path::{Path, PathBuf};

fn repo_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn schema(name: &str) -> jsonschema::Validator {
    let path = repo_root().join("schemas").join(name);
    let text = std::fs::read_to_string(&path)
        .unwrap_or_else(|error| panic!("{}: {error}", path.display()));
    common::compile_schema(&serde_json::from_str(&text).unwrap())
}

/// The Markdown pages under `docs/`, except the archive of retired material.
fn pages() -> Vec<PathBuf> {
    fn walk(directory: &Path, found: &mut Vec<PathBuf>) {
        for entry in std::fs::read_dir(directory).unwrap() {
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
    walk(&repo_root().join("docs"), &mut found);
    found.sort();
    found
}

/// The `yaml` fenced blocks of a page, each with the line of its opening fence.
fn yaml_blocks(text: &str) -> Vec<(usize, String)> {
    let mut found = Vec::new();
    let mut open: Option<(usize, String)> = None;
    for (index, line) in text.lines().enumerate() {
        match &mut open {
            None if line.trim_end() == "```yaml" => open = Some((index + 1, String::new())),
            Some(_) if line.trim_end() == "```" => found.push(open.take().unwrap()),
            Some((_, body)) => {
                body.push_str(line);
                body.push('\n');
            }
            None => {}
        }
    }
    found
}

/// The YAML blocks of every page whose document has `kind`, parsed.
fn documents_of_kind(kind: &str) -> Vec<(String, usize, Value)> {
    let root = repo_root();
    let mut found = Vec::new();
    for page in pages() {
        let text = std::fs::read_to_string(&page).unwrap();
        let name = page.strip_prefix(&root).unwrap().display().to_string();
        for (line, body) in yaml_blocks(&text) {
            let wanted = format!("kind: {kind}\n");
            if !body.contains(&wanted) {
                continue;
            }
            let document: Value = serde_saphyr::from_str(&body)
                .unwrap_or_else(|error| panic!("{name}:{line} does not parse: {error}"));
            if document.get("kind").and_then(Value::as_str) == Some(kind) {
                found.push((name.clone(), line, document));
            }
        }
    }
    found
}

fn assert_valid(validator: &jsonschema::Validator, kind: &str, minimum: usize) {
    let documents = documents_of_kind(kind);
    assert!(
        documents.len() >= minimum,
        "{} `kind: {kind}` blocks found, expected at least {minimum}",
        documents.len()
    );
    for (page, line, document) in documents {
        let errors: Vec<String> = validator
            .iter_errors(&document)
            .map(|error| format!("{} at {}", error, error.instance_path()))
            .collect();
        assert!(
            errors.is_empty(),
            "{page}:{line} is not a valid {kind} document: {errors:?}"
        );
    }
}

#[test]
fn the_connections_the_pages_show_are_valid() {
    assert_valid(&schema("runnel-connection.schema.json"), "connection", 12);
}

/// The `config` and `secrets` of each destination block are accepted by the `config_schema` of the
/// destination type's file under `destinations/`, which every build can read whether or not it
/// compiles that destination in.
#[test]
fn the_destination_blocks_the_pages_show_fit_the_destination_types() {
    let root = repo_root();
    let mut checked = 0;
    for (page, line, connection) in documents_of_kind("connection") {
        let destination = &connection["destination"];
        let id = destination["manifest"].as_str().unwrap();
        let path = root.join("destinations").join(id).join("manifest.yaml");
        let text = std::fs::read_to_string(&path).unwrap_or_else(|error| {
            panic!("{page}:{line} names {id}: {}: {error}", path.display())
        });
        let manifest: Value = serde_saphyr::from_str(&text).unwrap();
        let validator = jsonschema::validator_for(&manifest["config_schema"]).unwrap();
        let mut settings = destination
            .get("config")
            .cloned()
            .unwrap_or_else(|| serde_json::json!({}));
        if let Some(secrets) = destination.get("secrets").and_then(Value::as_object) {
            for (key, value) in secrets {
                settings[key] = value.clone();
            }
        }
        let errors: Vec<String> = validator
            .iter_errors(&settings)
            .map(|error| format!("{} at {}", error, error.instance_path()))
            .collect();
        assert!(
            errors.is_empty(),
            "{page}:{line}: the {id} destination block is refused by its config_schema: {errors:?}"
        );
        checked += 1;
    }
    assert!(checked >= 12, "{checked} destination blocks found");
}

#[test]
fn the_files_documents_the_pages_show_are_valid() {
    assert_valid(&schema("runnel-files.schema.json"), "files", 2);
}

#[test]
fn the_view_documents_the_pages_show_are_valid() {
    assert_valid(&schema("runnel-view.schema.json"), "runnel-view", 2);
}

#[test]
fn no_page_shows_the_retired_source_and_destination_documents() {
    let root = repo_root();
    for page in pages() {
        let text = std::fs::read_to_string(&page).unwrap();
        let name = page.strip_prefix(&root).unwrap().display().to_string();
        for (number, line) in text.lines().enumerate() {
            let line = line.trim();
            assert!(
                line != "kind: source" && line != "kind: destination",
                "{name}:{} shows a retired document kind",
                number + 1
            );
            assert!(
                !line.to_lowercase().contains("three documents"),
                "{name}:{} says a connection has three documents",
                number + 1
            );
        }
    }
}
