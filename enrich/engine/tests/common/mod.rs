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

/// The id of the stage the example Pipeline document holds.
pub const STAGE: &str = "herbarium-memos-enriched";

/// The example Pipeline document, as it is written: `enrich` is a map of one stage.
pub fn document() -> Value {
    yaml_file("pipelines/herbarium-memos-enriched.yaml")
}

/// The example Pipeline document after `edit` changed it, addressed with JSON pointers.
pub fn edited_document(edit: impl FnOnce(&mut Value)) -> Value {
    let mut document = document();
    edit(&mut document);
    document
}

/// The Pipeline a companion reads, rebuilt from the stage of `document`: `enrich` is the tool's own
/// block (the stage without `input` and `output`, with `stream` and its tables without `schema`), and
/// `output.stream_schemas` holds the schema of each table. The document holds one stage.
pub fn rebuilt(document: &Value) -> Value {
    let mut pipeline = document.clone();
    let id = document["enrich"]
        .as_object()
        .unwrap()
        .keys()
        .next()
        .unwrap()
        .clone();
    let mut stage = pipeline["enrich"][&id].take();
    let stream = stage["input"]["stream"].clone();
    let placement = stage.as_object_mut().unwrap().remove("output");
    stage.as_object_mut().unwrap().remove("input");
    stage["stream"] = stream;
    let mut schemas = serde_json::Map::new();
    for (table, output) in stage["outputs"].as_object_mut().unwrap() {
        schemas.insert(
            table.clone(),
            output.as_object_mut().unwrap().remove("schema").unwrap(),
        );
    }
    let mut output = placement.unwrap_or_else(|| serde_json::json!({}));
    output["write_mode"] = serde_json::json!("append_deduped");
    output["schema"] = serde_json::json!({"type": "object"});
    output["stream_schemas"] = Value::Object(schemas);
    pipeline["enrich"] = stage;
    pipeline["output"] = output;
    pipeline
}

/// The Pipeline the engine parses: the example, rebuilt from its stage.
pub fn pipeline() -> Value {
    rebuilt(&document())
}

/// The Pipeline the engine parses after `edit` changed it, addressed with JSON pointers.
pub fn edited(edit: impl FnOnce(&mut Value)) -> Value {
    let mut pipeline = pipeline();
    edit(&mut pipeline);
    pipeline
}

pub fn enrich_of(pipeline: &Value) -> &Value {
    &pipeline["enrich"]
}

/// The `(code, path)` pairs of the diagnostics.
pub fn found(diagnostics: &[runnel_enrich::Diagnostic]) -> Vec<(&'static str, String)> {
    diagnostics
        .iter()
        .map(|d| (d.code, d.path.clone()))
        .collect()
}

/// An example Pipeline document of `pipelines/`, rebuilt from its one stage as the engine parses it.
pub fn rebuilt_file(relative: &str) -> Value {
    rebuilt(&yaml_file(relative))
}
