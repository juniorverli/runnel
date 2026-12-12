//! `runnel source list` and `runnel source describe`: read the source manifests of a bundle and the
//! ones this binary ships. Both read files only and write nothing.
use super::values::{Role, text_of, values_of};
use clap::Subcommand;
use runnel_core::digest::sha256_hex;
use runnel_runtime::exit::{EXIT_NOT_STARTED, EXIT_SUCCESS};
use serde_json::{Value, json};
use std::{
    path::{Path, PathBuf},
    process::ExitCode,
};

#[derive(clap::Args)]
#[command(disable_help_subcommand = true, arg_required_else_help = true)]
pub(crate) struct SourceArgs {
    #[command(subcommand)]
    command: SourceCommand,
}

#[derive(Subcommand)]
enum SourceCommand {
    /// List the manifests this binary ships and the ones under the bundle's manifests folder.
    List {
        /// The bundle: the directory that holds `manifests/` and `connections/`.
        #[arg(long, default_value = ".")]
        dir: PathBuf,
    },
    /// Describe one manifest: its streams and every value its config_schema asks for.
    Describe {
        /// A manifest id `source list` shows.
        #[arg(value_name = "ID")]
        id: String,
        /// The bundle: the directory that holds `manifests/` and `connections/`.
        #[arg(long, default_value = ".")]
        dir: PathBuf,
    },
}

/// A source manifest, shipped with the binary or found in the bundle.
pub(crate) struct SourceManifest {
    pub(crate) id: String,
    pub(crate) bytes: Vec<u8>,
    /// Relative to the bundle; `None` for a shipped manifest.
    pub(crate) path: Option<String>,
    pub(crate) shadows_shipped: bool,
}

impl SourceManifest {
    pub(crate) fn origin(&self) -> &'static str {
        if self.path.is_some() {
            "local"
        } else {
            "shipped"
        }
    }

    pub(crate) fn document(&self) -> Option<Value> {
        runnel_core::parse_config_yaml(&self.bytes).ok()
    }

    fn version(&self) -> Option<String> {
        self.document()?
            .get("version")
            .and_then(Value::as_str)
            .map(str::to_owned)
    }

    fn kind(&self) -> String {
        match self.document() {
            None => "unreadable".to_owned(),
            Some(document) => match document.get("kind").and_then(Value::as_str) {
                Some(kind) => kind.to_owned(),
                None => foreign_kind(&document),
            },
        }
    }
}

/// The kind `source list` shows for a document that declares none: Runnel runs Runnel manifests
/// only, so a document without a kind (in the format `manifest import` converts, or any other) is
/// not one.
fn foreign_kind(_document: &Value) -> String {
    "unsupported".to_owned()
}

/// The shipped manifest with `id`, as bytes.
pub(crate) fn shipped(id: &str) -> Option<&'static [u8]> {
    super::assets::CATALOG
        .iter()
        .find(|(known, _, _)| *known == id)
        .map(|(_, _, bytes)| *bytes)
}

/// Every source manifest of the bundle and every shipped one, sorted by id. A local manifest under
/// a shipped id is listed once, as local; it shadows the shipped one when its bytes differ.
pub(crate) fn collect(dir: &Path) -> Result<Vec<SourceManifest>, String> {
    let mut found: Vec<SourceManifest> = Vec::new();
    let folder = dir.join("manifests");
    if folder.is_dir() {
        let entries =
            std::fs::read_dir(&folder).map_err(|_| "the manifests folder could not be read")?;
        for entry in entries.flatten() {
            let Some(id) = entry.file_name().to_str().map(str::to_owned) else {
                continue;
            };
            let file = entry.path().join("manifest.yaml");
            if !std::fs::metadata(&file).is_ok_and(|metadata| metadata.is_file()) {
                continue;
            }
            let Ok(bytes) = std::fs::read(&file) else {
                continue;
            };
            let shadows_shipped =
                shipped(&id).is_some_and(|shipped| sha256_hex(shipped) != sha256_hex(&bytes));
            found.push(SourceManifest {
                path: Some(format!("manifests/{id}/manifest.yaml")),
                id,
                bytes,
                shadows_shipped,
            });
        }
    }
    for (id, _, bytes) in super::assets::CATALOG {
        if found.iter().all(|local| local.id != *id) {
            found.push(SourceManifest {
                id: (*id).to_owned(),
                bytes: bytes.to_vec(),
                path: None,
                shadows_shipped: false,
            });
        }
    }
    found.sort_by(|left, right| left.id.cmp(&right.id));
    Ok(found)
}

pub(crate) fn run(args: SourceArgs, json: bool) -> ExitCode {
    let result = match args.command {
        SourceCommand::List { dir } => list(&dir, json),
        SourceCommand::Describe { id, dir } => describe(&id, &dir, json),
    };
    match result {
        Ok(()) => ExitCode::from(EXIT_SUCCESS),
        Err(line) => {
            eprintln!("{line}");
            ExitCode::from(EXIT_NOT_STARTED)
        }
    }
}

fn list(dir: &Path, json: bool) -> Result<(), String> {
    let sources = collect(dir)?;
    if json {
        let sources: Vec<Value> = sources
            .iter()
            .map(|source| {
                json!({
                    "id": source.id,
                    "version": source.version(),
                    "kind": source.kind(),
                    "origin": source.origin(),
                    "path": source.path,
                    "shadows_shipped": source.shadows_shipped,
                })
            })
            .collect();
        println!(
            "{}",
            serde_json::to_string_pretty(&json!({"schema_version": 1, "sources": sources}))
                .expect("a source list serializes")
        );
        return Ok(());
    }
    println!("ID\tVERSION\tKIND\tORIGIN\tPATH");
    for source in &sources {
        let origin = if source.shadows_shipped {
            "local (shadows shipped)"
        } else {
            source.origin()
        };
        println!(
            "{}\t{}\t{}\t{origin}\t{}",
            source.id,
            source.version().unwrap_or_else(|| "-".to_owned()),
            source.kind(),
            source.path.as_deref().unwrap_or("-")
        );
    }
    Ok(())
}

/// The `config_schema` of a source document. A document of a Runnel kind (`manifest`, or a built-in
/// source kind such as `postgres`) carries its own `config_schema`, or needs no value (an empty
/// object). Any other document is not one Runnel runs: it is refused with the diagnostic of the
/// loader, which names the import command for a document in another manifest format.
pub(crate) fn schema_of(document: &Value) -> Result<Value, String> {
    let runnel_kind = document.get("api_version").and_then(Value::as_str) == Some("runnel/v1")
        && document.get("kind").and_then(Value::as_str).is_some();
    if runnel_kind {
        return Ok(match document.get("config_schema") {
            Some(schema) if schema.is_object() => schema.clone(),
            _ => json!({}),
        });
    }
    let refusal = runnel_core::adapters::require_runnel_manifest(document)
        .err()
        .unwrap_or_else(|| {
            runnel_core::diagnostic(
                "RNL-MANIFEST-INVALID",
                "source",
                "",
                "The manifest is not a Runnel manifest.",
            )
        });
    Err(runnel_core::ValidationFailure(vec![refusal])
        .to_string()
        .trim_end()
        .to_owned())
}

/// The streams a manifest declares, as `source describe` lists them.
pub(crate) fn streams_of(document: &Value) -> Vec<Value> {
    let key_text = |key: &Value| -> Option<String> {
        match key {
            Value::String(text) => Some(text.clone()),
            Value::Array(parts) => Some(
                parts
                    .iter()
                    .filter_map(Value::as_str)
                    .collect::<Vec<_>>()
                    .join("."),
            ),
            _ => None,
        }
    };
    document
        .get("streams")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|stream| {
            let name = stream.get("name").and_then(Value::as_str)?;
            let cursor = stream
                .pointer("/incremental/cursor_field")
                .or_else(|| stream.get("cursor_field"))
                .and_then(key_text);
            let mut modes = vec!["full_refresh"];
            if stream.get("incremental").is_some() || cursor.is_some() {
                modes.push("incremental");
            }
            let primary_key: Vec<String> = match stream.get("primary_key") {
                Some(Value::Array(keys)) => keys.iter().filter_map(key_text).collect(),
                Some(single) => key_text(single).into_iter().collect(),
                None => Vec::new(),
            };
            Some(json!({
                "name": name,
                "namespace": stream.get("namespace").and_then(Value::as_str),
                "sync_modes": modes,
                "primary_key": primary_key,
                "cursor_field": cursor,
                "schema_declared": stream.get("schema").is_some_and(Value::is_object)
                    || stream.get("json_schema").is_some_and(Value::is_object),
            }))
        })
        .collect()
}

fn describe(id: &str, dir: &Path, json: bool) -> Result<(), String> {
    let manifest = collect(dir)?
        .into_iter()
        .find(|manifest| manifest.id == id)
        .ok_or_else(|| {
            runnel_core::diagnostic_text_line(
                "RNL-MANIFEST-NOT-FOUND",
                "source",
                "No manifest has this id: run `runnel source list` to see the ids.",
                "",
            )
        })?;
    let document = manifest.document().ok_or_else(|| {
        runnel_core::diagnostic_text_line(
            "RNL-MANIFEST-INVALID",
            "source",
            "The manifest is not a readable document.",
            "",
        )
    })?;
    let schema = schema_of(&document)?;
    let values = values_of(&schema, Role::Source);
    let streams = streams_of(&document);
    if json {
        let described = json!({
            "schema_version": 1,
            "role": "source",
            "id": manifest.id,
            "version": manifest.version(),
            "kind": manifest.kind(),
            "origin": manifest.origin(),
            "path": manifest.path,
            "streams": streams,
            "values": values.iter().map(|value| value.to_json()).collect::<Vec<_>>(),
        });
        println!(
            "{}",
            serde_json::to_string_pretty(&described).expect("a source description serializes")
        );
        return Ok(());
    }
    println!(
        "source {} (version {}, kind {}, {})",
        manifest.id,
        manifest.version().unwrap_or_else(|| "-".to_owned()),
        manifest.kind(),
        match &manifest.path {
            Some(path) => format!("local {path}"),
            None => "shipped".to_owned(),
        }
    );
    println!("\nstreams:");
    for stream in &streams {
        let list = |key: &str| {
            let items: Vec<&str> = stream[key]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
                .collect();
            if items.is_empty() {
                "-".to_owned()
            } else {
                items.join(", ")
            }
        };
        println!(
            "  {}  sync modes: {}  primary key: {}  cursor field: {}  schema: {}",
            stream["name"].as_str().unwrap_or("-"),
            list("sync_modes"),
            list("primary_key"),
            stream["cursor_field"].as_str().unwrap_or("-"),
            if stream["schema_declared"] == json!(true) {
                "declared"
            } else {
                "not declared"
            }
        );
    }
    println!("\nvalues:");
    if values.is_empty() {
        println!("  none: the manifest asks for no value");
    }
    for value in &values {
        print!("{}", text_of(value));
    }
    Ok(())
}
