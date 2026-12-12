//! Test-only: compose the Connection bundle a test spells as three separate settings files.
//!
//! `--source <manifest> --connection <settings> --destination <settings>` becomes a private bundle:
//! the manifest under `manifests/<id>/manifest.yaml` and one Connection document whose `source` and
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

/// The `(manifest, connection)` documents the last [`expand`] wrote, when it composed one.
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
/// The fields of the settings that belong to the `source` block; the rest stay on the Connection.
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
/// Every command that loads a connection takes `--connection` alone, so a `--source` on such a
/// command is always rewritten; `manifest infer-schema` and `manifest detect-pagination` are two of
/// them, and annotate the manifest their Connection names. `connection` takes a source id under
/// `--source` itself, and the other `manifest` commands take no Connection: both are left as written.
pub(crate) fn expand_in(args: &[String], base: &Path) -> Vec<String> {
    let first = args.first().map(String::as_str).unwrap_or("");
    let second = args.get(1).map(String::as_str).unwrap_or("");
    if first == "connection"
        || (first == "manifest" && !matches!(second, "infer-schema" | "detect-pagination"))
    {
        return args.to_vec();
    }
    let (source, connection, destination, mut rest) = split(args);
    let resolve = |path: Option<String>| path.map(|path| resolve_path(base, &path));
    let (source, connection, destination) =
        (resolve(source), resolve(connection), resolve(destination));
    // A Connection document alone is already the form the product keeps.
    let Some(source) = source else {
        return args.to_vec();
    };
    let Some(connection) = connection else {
        panic!("legacy args: --source without --connection is not a form the product keeps");
    };
    // A connection that cannot be read or parsed reaches the product as it is, so the product
    // reports the diagnostic.
    if read(&connection).is_err() {
        rest.push("--connection".into());
        rest.push(connection);
        return rest;
    }
    let document = connection_document(&source, &connection, destination.as_deref())
        .unwrap_or_else(|error| panic!("legacy args: {error}"));
    rest.push("--connection".into());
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
    let (mut source, mut connection, mut destination) = (None, None, None);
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
        if argument == "--connection" {
            consume(&mut connection);
            continue;
        }
        if argument == "--destination" {
            consume(&mut destination);
            continue;
        }
        if let Some(value) = argument.strip_prefix("--source=") {
            source = Some(value.to_owned());
        } else if let Some(value) = argument.strip_prefix("--connection=") {
            connection = Some(value.to_owned());
        } else if let Some(value) = argument.strip_prefix("--destination=") {
            destination = Some(value.to_owned());
        } else {
            rest.push(argument.clone());
        }
        index += 1;
    }
    (source, connection, destination, rest)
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
    let dir = std::env::temp_dir().join(format!("runnel-legacy-{}", uuid::Uuid::new_v4()));
    let _ = std::fs::create_dir_all(dir.join("connections"));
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

fn connection_document(
    source: &str,
    connection: &str,
    destination: Option<&str>,
) -> Result<PathBuf, String> {
    let dir = bundle();
    let source_value = read(source).ok();
    let connection_value = read(connection)?;
    if connection_value.get("kind").and_then(Value::as_str) == Some("connection") {
        return Err("the connection already is a Connection document".into());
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
        if let Some(value) = connection_value.get(field) {
            source_block.insert(field.to_owned(), value.clone());
        }
    }
    if source_value.is_some()
        && connection_value.get("id").is_none()
        && connection_value.get("config").is_none()
    {
        // A bare configuration object: the whole value is the source configuration.
        source_block.insert("config".into(), connection_value.clone());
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
            field if field.ends_with("_secret") => {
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

    let mut connection_doc: Map<String, Value> = connection_value
        .as_object()
        .cloned()
        .unwrap_or_default()
        .into_iter()
        .filter(|(key, _)| !SOURCE_FIELDS.contains(&key.as_str()))
        .filter(|(key, _)| !matches!(key.as_str(), "source" | "destination" | "output"))
        .collect();
    if connection_value.get("id").is_none() && connection_value.get("streams").is_none() {
        // A bare configuration object holds no field of the Connection.
        connection_doc.clear();
    }
    connection_doc.insert("api_version".into(), json!("runnel/v1"));
    connection_doc.insert("kind".into(), json!("connection"));
    connection_doc.insert(
        "id".into(),
        json!(
            connection_value
                .get("id")
                .and_then(Value::as_str)
                .map(identifier)
                .unwrap_or_else(|| identifier(&format!("{source_id}-connection")))
        ),
    );
    connection_doc.insert("source".into(), Value::Object(source_block));
    connection_doc.insert("destination".into(), Value::Object(destination_block));
    if !output.is_empty() {
        connection_doc.insert("output".into(), Value::Object(output));
    }
    let path = dir.join("connections").join("connection.yaml");
    write(&path, &Value::Object(connection_doc))?;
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
        out.push_str("connection");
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
