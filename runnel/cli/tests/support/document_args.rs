//! Test-only: compose the Pipeline bundle a test spells as three separate settings files.
//!
//! `--source <manifest> --pipeline <settings> --destination <settings>` becomes a private bundle:
//! the manifest under `manifests/<id>/manifest.yaml` and one Pipeline document whose `source` and
//! `destination` blocks hold the values of the two settings files. An invocation without a
//! destination gets a stand-in one, for the commands that read a source and never write.

// Integration test binaries each use a subset of these helpers.
#![allow(dead_code)]

use std::cell::RefCell;
use std::path::{Path, PathBuf};

use serde_json::{Map, Value, json};

thread_local! {
    /// The documents the last conversion wrote, so a test can hash what the CLI was given.
    static LAST_DOCUMENTS: RefCell<Option<(PathBuf, PathBuf)>> = const { RefCell::new(None) };
}

/// The `(manifest, pipeline)` documents the last [`expand`] wrote, when it composed one.
pub(crate) fn last_documents() -> Option<(PathBuf, PathBuf)> {
    LAST_DOCUMENTS.with(|slot| slot.borrow().clone())
}

const OUTPUT_FIELDS: [&str; 7] = [
    "write_mode",
    "schema",
    "date_partitioning",
    "prefix",
    "table_prefix",
    "raw_path",
    "schema_drift",
];
/// The fields of the settings that belong to the `source` block; the rest stay on the Pipeline.
const SOURCE_FIELDS: [&str; 4] = ["config", "secrets", "budget_group", "network"];

pub(crate) fn command(args: &[&str]) -> std::process::Command {
    let mut command = std::process::Command::new(env!("CARGO_BIN_EXE_runnel"));
    command.args(expand_str(args));
    command
}

pub(crate) fn expand_str(args: &[&str]) -> Vec<String> {
    expand(
        &args
            .iter()
            .map(|argument| (*argument).to_owned())
            .collect::<Vec<_>>(),
    )
}

pub(crate) fn expand(args: &[String]) -> Vec<String> {
    expand_in(args, Path::new("."))
}

/// [`expand`] with the input paths resolved against `base`: a test that runs the binary from
/// another directory still names readable files.
///
/// Every command that loads a pipeline takes `--pipeline` alone, so a `--source` on such a
/// command is always rewritten; `manifest infer-schema` and `manifest detect-pagination` are two of
/// them, and annotate the manifest their Pipeline names. `pipeline` takes a source id under
/// `--source` itself, and the other `manifest` commands take no Pipeline: both are left as written.
pub(crate) fn expand_in(args: &[String], base: &Path) -> Vec<String> {
    let first = args.first().map(String::as_str).unwrap_or("");
    let second = args.get(1).map(String::as_str).unwrap_or("");
    if first == "pipeline"
        || (first == "manifest" && !matches!(second, "infer-schema" | "detect-pagination"))
    {
        return args.to_vec();
    }
    let (source, pipeline, destination, mut rest) = split(args);
    let resolve = |path: Option<String>| path.map(|path| resolve_path(base, &path));
    let (source, pipeline, destination) =
        (resolve(source), resolve(pipeline), resolve(destination));
    // A Pipeline document alone is already the form the product keeps.
    let Some(source) = source else {
        return args.to_vec();
    };
    let Some(pipeline) = pipeline else {
        panic!("document args: --source without --pipeline is not a form the product keeps");
    };
    // A pipeline that cannot be read or parsed reaches the product as it is, so the product
    // reports the diagnostic.
    if read(&pipeline).is_err() {
        rest.push("--pipeline".into());
        rest.push(pipeline);
        return rest;
    }
    let document = pipeline_document(&source, &pipeline, destination.as_deref())
        .unwrap_or_else(|error| panic!("document args: {error}"));
    rest.push("--pipeline".into());
    rest.push(document.to_string_lossy().into_owned());
    rest
}

fn resolve_path(base: &Path, path: &str) -> String {
    let path = Path::new(path);
    if path.is_absolute() {
        return path.to_string_lossy().into_owned();
    }
    base.join(path).to_string_lossy().into_owned()
}

fn split(args: &[String]) -> (Option<String>, Option<String>, Option<String>, Vec<String>) {
    let mut rest = Vec::new();
    let (mut source, mut pipeline, mut destination) = (None, None, None);
    let mut index = 0;
    while index < args.len() {
        let argument = &args[index];
        let mut consume = |slot: &mut Option<String>| {
            *slot = args.get(index + 1).cloned();
            index += 2;
        };
        if argument == "--source" {
            consume(&mut source);
            continue;
        }
        if argument == "--pipeline" {
            consume(&mut pipeline);
            continue;
        }
        if argument == "--destination" {
            consume(&mut destination);
            continue;
        }
        if let Some(value) = argument.strip_prefix("--source=") {
            source = Some(value.to_owned());
        } else if let Some(value) = argument.strip_prefix("--pipeline=") {
            pipeline = Some(value.to_owned());
        } else if let Some(value) = argument.strip_prefix("--destination=") {
            destination = Some(value.to_owned());
        } else {
            rest.push(argument.clone());
        }
        index += 1;
    }
    (source, pipeline, destination, rest)
}

fn read(path: &str) -> Result<Value, String> {
    let bytes = std::fs::read(path).map_err(|error| format!("read {path}: {error}"))?;
    serde_saphyr::from_slice(&bytes).map_err(|error| format!("parse {path}: {error}"))
}

fn write(path: &Path, value: &Value) -> Result<(), String> {
    std::fs::create_dir_all(path.parent().expect("the document has a directory"))
        .map_err(|error| format!("create {}: {error}", path.display()))?;
    std::fs::write(
        path,
        serde_json::to_vec_pretty(value).map_err(|_| "serialize the document")?,
    )
    .map_err(|error| format!("write {}: {error}", path.display()))
}

fn bundle() -> PathBuf {
    let dir = std::env::temp_dir().join(format!("runnel-documents-{}", uuid::Uuid::new_v4()));
    let _ = std::fs::create_dir_all(dir.join("pipelines"));
    let _ = std::fs::create_dir_all(dir.join("control"));
    dir
}

/// The destination settings a command that never writes is given when the test names none: the
/// local directory destination when it is compiled, else the GCS one.
fn stand_in_destination(dir: &Path) -> Value {
    let output =
        json!({"write_mode": "append", "schema": {"type": "object", "additionalProperties": true}});
    let mut destination = if cfg!(feature = "localfs") {
        json!({"type": "local", "path": dir.join("data"), "format": "parquet"})
    } else {
        json!({"type": "gcs", "bucket": "example-bucket", "format": "parquet"})
    };
    if let (Some(destination), Some(output)) = (destination.as_object_mut(), output.as_object()) {
        destination.extend(output.clone());
    }
    destination
}

fn pipeline_document(
    source: &str,
    pipeline: &str,
    destination: Option<&str>,
) -> Result<PathBuf, String> {
    let dir = bundle();
    let source_value = read(source).ok();
    let pipeline_value = read(pipeline)?;
    if pipeline_value.get("kind").and_then(Value::as_str) == Some("pipeline") {
        return Err("the pipeline already is a Pipeline document".into());
    }
    let destination_value = match destination {
        Some(path) => read(path).unwrap_or_else(|_| json!({})),
        None => stand_in_destination(&dir),
    };

    // The manifest, byte for byte, under the id its file name gives.
    let source_id = identifier(
        Path::new(source)
            .file_stem()
            .and_then(|name| name.to_str())
            .unwrap_or("source"),
    );
    let manifest = dir.join("manifests").join(&source_id).join("manifest.yaml");
    std::fs::create_dir_all(manifest.parent().expect("the manifest has a directory"))
        .map_err(|error| format!("create {}: {error}", manifest.display()))?;
    std::fs::copy(source, &manifest).map_err(|error| format!("copy {source}: {error}"))?;

    let mut source_block = Map::new();
    source_block.insert("manifest".into(), json!(source_id));
    for field in SOURCE_FIELDS {
        if let Some(value) = pipeline_value.get(field) {
            source_block.insert(field.to_owned(), value.clone());
        }
    }
    if source_value.is_some()
        && pipeline_value.get("id").is_none()
        && pipeline_value.get("config").is_none()
    {
        // A bare configuration object: the whole value is the source configuration.
        source_block.insert("config".into(), pipeline_value.clone());
    }

    let (mut config, mut secrets, mut output) = (Map::new(), Map::new(), Map::new());
    let mut destination_block = Map::new();
    for (field, value) in destination_value.as_object().into_iter().flatten() {
        match field.as_str() {
            "api_version" | "kind" | "id" => {}
            "type" => {
                destination_block.insert("manifest".into(), value.clone());
            }
            field if OUTPUT_FIELDS.contains(&field) => {
                output.insert(field.to_owned(), value.clone());
            }
            // A reference goes under `secrets`: a field named `..._secret`, and the Azure Blob
            // `secret` (the account key or the signature), which the specification marks secret.
            field if field == "secret" || field.ends_with("_secret") => {
                secrets.insert(field.to_owned(), value.clone());
            }
            field => {
                config.insert(field.to_owned(), value.clone());
            }
        }
    }
    if !config.is_empty() {
        destination_block.insert("config".into(), Value::Object(config));
    }
    if !secrets.is_empty() {
        destination_block.insert("secrets".into(), Value::Object(secrets));
    }

    let mut pipeline_doc: Map<String, Value> = pipeline_value
        .as_object()
        .cloned()
        .unwrap_or_default()
        .into_iter()
        .filter(|(key, _)| !SOURCE_FIELDS.contains(&key.as_str()))
        .filter(|(key, _)| !matches!(key.as_str(), "source" | "destination" | "output"))
        .collect();
    if pipeline_value.get("id").is_none() && pipeline_value.get("streams").is_none() {
        // A bare configuration object holds no field of the Pipeline.
        pipeline_doc.clear();
    }
    pipeline_doc.insert("api_version".into(), json!("runnel/v1"));
    pipeline_doc.insert("kind".into(), json!("pipeline"));
    pipeline_doc.insert(
        "id".into(),
        json!(
            pipeline_value
                .get("id")
                .and_then(Value::as_str)
                .map(identifier)
                .unwrap_or_else(|| identifier(&format!("{source_id}-pipeline")))
        ),
    );
    pipeline_doc.insert("source".into(), Value::Object(source_block));
    pipeline_doc.insert("destination".into(), Value::Object(destination_block));
    if !output.is_empty() {
        pipeline_doc.insert("output".into(), Value::Object(output));
    }
    let path = dir.join("pipelines").join("pipeline.yaml");
    write(&path, &Value::Object(pipeline_doc))?;
    LAST_DOCUMENTS.with(|slot| {
        *slot.borrow_mut() = Some((manifest, path.clone()));
    });
    Ok(path)
}

fn identifier(text: &str) -> String {
    let mut out = String::new();
    for character in text.chars() {
        let character = character.to_ascii_lowercase();
        if character.is_ascii_lowercase()
            || character.is_ascii_digit()
            || matches!(character, '-' | '_')
        {
            out.push(character);
        } else {
            out.push('-');
        }
    }
    let mut out = out.trim_matches('-').to_owned();
    if out.is_empty() {
        out.push_str("pipeline");
    }
    if !out
        .chars()
        .next()
        .is_some_and(|character| character.is_ascii_lowercase())
    {
        out.insert(0, 'c');
    }
    out.truncate(64);
    out
}
