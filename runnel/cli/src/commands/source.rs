//! `runnel source list`, `runnel source describe` and `runnel source pull`: read the source manifests
//! of a bundle and the ones this binary ships, and download a published version of an official one.
//! `list` and `describe` read files only and write nothing; `pull` writes one manifest.
use super::source_index::Index;
#[cfg(feature = "http")]
use super::source_pull;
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

impl SourceArgs {
    /// Whether the command starts its own telemetry (`source pull`), so the process must not
    /// start the log export a second time.
    pub(crate) fn starts_telemetry(&self) -> bool {
        cfg!(feature = "http") && matches!(self.command, SourceCommand::Pull { .. })
    }
}

#[derive(Subcommand)]
enum SourceCommand {
    /// List the manifests this binary ships and the ones under the bundle's manifests folder.
    List {
        /// The bundle: the directory that holds `manifests/` and `pipelines/`.
        #[arg(long, default_value = ".")]
        dir: PathBuf,
    },
    /// Describe one manifest: its streams and every value its config_schema asks for.
    Describe {
        /// A manifest id `source list` shows.
        #[arg(value_name = "ID")]
        id: String,
        /// The bundle: the directory that holds `manifests/` and `pipelines/`.
        #[arg(long, default_value = ".")]
        dir: PathBuf,
    },
    /// Download one published version of an official manifest into the bundle's manifests folder.
    ///
    /// `ID` alone takes the newest version this binary supports; `ID@VERSION` takes that version.
    /// The file is checked against the SHA-256 of the index before it is written, and a manifest
    /// that is already there is replaced only with `--replace`. Stored cursors are kept.
    /// `RUNNEL_SOURCES_URL` points the command at a mirror of the `sources` folder.
    Pull {
        /// A manifest id `source list` shows, optionally followed by `@` and a version: `pokeapi@0.1.0`.
        #[arg(value_name = "ID[@VERSION]")]
        id: String,
        /// The bundle: the directory that holds `manifests/` and `pipelines/`.
        #[arg(long, default_value = ".")]
        dir: PathBuf,
        /// Replace the manifest of the bundle when it differs from the one pulled.
        #[arg(long)]
        replace: bool,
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
/// only, so a document without a kind is not one.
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
        #[cfg(feature = "http")]
        SourceCommand::Pull { id, dir, replace } => pull_traced(&id, &dir, replace, json),
        #[cfg(not(feature = "http"))]
        SourceCommand::Pull { .. } => {
            return runnel_runtime::exit::command_not_compiled(
                runnel_core::product::binary::CLI,
                "source pull",
                "http",
                json,
            );
        }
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
    let index = Index::embedded();
    let running = super::source_index::Version::running();
    if json {
        let sources: Vec<Value> = sources
            .iter()
            .map(|source| {
                let versions: Vec<Value> = index
                    .versions(&source.id)
                    .iter()
                    .map(|entry| {
                        json!({
                            "version": entry.version,
                            "min_runnel": entry.min_runnel,
                            "date": entry.date,
                            "supported": entry.supported_by(running),
                        })
                    })
                    .collect();
                json!({
                    "id": source.id,
                    "version": source.version(),
                    "kind": source.kind(),
                    "origin": source.origin(),
                    "path": source.path,
                    "shadows_shipped": source.shadows_shipped,
                    "versions": versions,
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
    println!("ID\tVERSION\tKIND\tORIGIN\tPATH\tAVAILABLE");
    for source in &sources {
        let origin = if source.shadows_shipped {
            "local (shadows shipped)"
        } else {
            source.origin()
        };
        let available: Vec<&str> = index
            .versions(&source.id)
            .iter()
            .map(|entry| entry.version.as_str())
            .collect();
        println!(
            "{}\t{}\t{}\t{origin}\t{}\t{}",
            source.id,
            source.version().unwrap_or_else(|| "-".to_owned()),
            source.kind(),
            source.path.as_deref().unwrap_or("-"),
            if available.is_empty() {
                "-".to_owned()
            } else {
                available.join(",")
            }
        );
    }
    Ok(())
}

/// The `config_schema` of a source document. A document of a Runnel kind (`manifest`, or a built-in
/// source kind such as `postgres`) carries its own `config_schema`, or needs no value (an empty
/// object). Any other document is not one Runnel runs: it is refused with the diagnostic of the
/// loader, which names the import command for a document in another manifest format.
pub(crate) fn schema_of(document: &Value) -> Result<Value, String> {
    let runnel_kind = document.get("api_version").and_then(Value::as_str)
        == Some(runnel_core::product::document::API_VERSION)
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

/// `runnel source pull` under the span `runnel.source.pull`, with the process telemetry the other
/// one-shot commands use (`runnel repair`): the exporters start only when an endpoint is set. A
/// pull that fails ends the span as failed with the diagnostic code, counts one start failure of
/// its closed class, and writes the `runnel_source_pull_failed` event inside the span.
#[cfg(feature = "http")]
fn pull_traced(argument: &str, dir: &Path, replace: bool, json: bool) -> Result<(), String> {
    use runnel_runtime::telemetry::{Operation, ProcessTelemetry, record_start_failure};
    let _telemetry = ProcessTelemetry::from_environment(
        runnel_core::product::binary::CLI,
        env!("CARGO_PKG_VERSION"),
    );
    let operation = Operation::start("runnel.source.pull", &[]);
    match pull(argument, dir, replace, json) {
        Ok(()) => {
            operation.finish("succeeded");
            Ok(())
        }
        Err(refusal) => {
            operation.finish_with("failed", &[("code", refusal.code)]);
            record_start_failure(refusal.class());
            Err(refusal.line())
        }
    }
}

/// `runnel source pull`: see [`source_pull`]. A failure is a [`source_pull::Refusal`], which the
/// caller prints as one diagnostic line on standard error with exit code 2.
#[cfg(feature = "http")]
fn pull(argument: &str, dir: &Path, replace: bool, json: bool) -> Result<(), source_pull::Refusal> {
    let fail = |request: Option<&source_pull::Request>, refusal: source_pull::Refusal| {
        runnel_runtime::log::emit(&source_pull::failure_event(request, &refusal));
        refusal
    };
    let request = source_pull::Request::parse(argument).map_err(|refusal| fail(None, refusal))?;
    let environment = std::env::var(source_pull::SOURCES_URL).ok();
    let base = source_pull::base_url(environment.as_deref());
    let fetch = |url: &str, limit: usize| {
        let custom = environment
            .as_deref()
            .is_some_and(|value| !value.trim().is_empty());
        source_pull::download(url, limit, custom)
    };
    let pulled = source_pull::pull(
        &request,
        dir,
        replace,
        &base,
        super::source_index::Version::running(),
        &fetch,
    )
    .map_err(|refusal| fail(Some(&request), refusal))?;
    if json {
        println!(
            "{}",
            serde_json::to_string_pretty(&pulled.to_json()).expect("a pull report serializes")
        );
    } else {
        println!("{}", pulled.text());
    }
    Ok(())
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
