//! Shared fixtures: the example of the design, read from `enrich/examples/herbarium-memos`.
#![allow(dead_code)]

pub mod fake;

use serde_json::Value;
use std::path::PathBuf;

pub fn example_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../examples/herbarium-memos")
}

pub fn yaml_file(relative: &str) -> Value {
    let path = example_dir().join(relative);
    let text = std::fs::read_to_string(&path)
        .unwrap_or_else(|error| panic!("{}: {error}", path.display()));
    serde_saphyr::from_str(&text).unwrap_or_else(|error| panic!("{}: {error}", path.display()))
}

/// The example Connection document.
pub fn connection() -> Value {
    yaml_file("connections/herbarium-memos-enriched.yaml")
}

/// The Connection document after `edit` changed it, addressed with JSON pointers.
pub fn edited(edit: impl FnOnce(&mut Value)) -> Value {
    let mut connection = connection();
    edit(&mut connection);
    connection
}

pub fn enrich_of(connection: &Value) -> &Value {
    &connection["enrich"]
}

/// The `(code, path)` pairs of the diagnostics.
pub fn found(diagnostics: &[runnel_enrich::Diagnostic]) -> Vec<(&'static str, String)> {
    diagnostics
        .iter()
        .map(|d| (d.code, d.path.clone()))
        .collect()
}
