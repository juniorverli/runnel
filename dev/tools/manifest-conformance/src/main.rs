//! Maintainer tool: run `runnel validate` over real Airbyte manifests and count how many it
//! accepts. The manifests are ELv2 and are read from the cache `airbyte-usage fetch` fills
//! (`target/airbyte-usage/manifests`), never copied into the repository. The report keeps only
//! connector names, the diagnostic code, the CDK type of the component it points at, and the
//! first three segments of its path.
//!
//! ```sh
//! cargo build -p runnel --features http,duckdb
//! cargo run -p manifest-conformance -- --manifests dev/corpus/airbyte-format/manifests --report target/conformance.json
//! cargo run -p manifest-conformance -- --execute   # also run each accepted manifest, in process
//! ```
mod execute;
mod gate;
mod generate;
mod replay;

use clap::{Parser, ValueEnum};
use runnel_core::ManifestPolicy;
use runnel_core::digest::sha256_hex;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    io::Read,
    path::{Path, PathBuf},
    process::{Command, ExitCode},
};

#[derive(Clone, Copy, Debug, Default, ValueEnum)]
enum Policy {
    #[default]
    Strict,
    AllowAdaptations,
}
impl Policy {
    /// The core policy this flag spells: kebab-case flag names map to snake_case core names.
    fn core(self) -> ManifestPolicy {
        ManifestPolicy::parse(
            &self
                .to_possible_value()
                .unwrap()
                .get_name()
                .replace('-', "_"),
        )
        .unwrap()
    }
}
#[derive(Parser)]
struct Args {
    /// The `runnel` binary built with the `http` feature. Default: `debug/runnel` under
    /// `CARGO_TARGET_DIR`, or under `target` when that variable is not set.
    #[arg(long, default_value_os_t = default_runnel(std::env::var_os("CARGO_TARGET_DIR")))]
    runnel: PathBuf,
    /// Directory of `source-<name>.yaml` manifests.
    #[arg(long, default_value = "target/airbyte-usage/manifests")]
    manifests: PathBuf,
    /// Write the report here.
    #[arg(long)]
    report: Option<PathBuf>,
    /// Only these connectors (`source-` prefix optional).
    #[arg(long)]
    only: Vec<String>,
    /// Print the manifest text each refusal points at. Local triage only: it is manifest content,
    /// so it goes to the terminal and never into the report.
    #[arg(long)]
    explain: bool,
    /// Keep the generated bundle (manifests and Connection documents) and print where it is,
    /// to reduce a refused manifest by hand.
    #[arg(long)]
    keep: bool,
    /// Run each accepted manifest in process against a stand-in transport and report what stops it.
    #[arg(long)]
    execute: bool,
    /// Run only the checked-in independent request/record/state replays, without an external corpus.
    #[arg(long, conflicts_with_all = ["execute", "baseline", "write_baseline"])]
    replay_only: bool,
    /// Compare to a reviewed v2 report; fail on coverage or execution regressions.
    #[arg(long, conflicts_with = "write_baseline")]
    baseline: Option<PathBuf>,
    /// Deliberately create a baseline from a complete executed corpus for review.
    #[arg(long)]
    write_baseline: Option<PathBuf>,
    /// Strict originals by default; adaptations must be explicitly enabled.
    #[arg(long, value_enum, default_value_t = Policy::Strict)]
    manifest_policy: Policy,
    /// Read digest-bound JSON patches from this external directory.
    #[arg(long, conflicts_with = "replay_only")]
    overlay_dir: Option<PathBuf>,
    /// Optional JSON corpus provisioning/fetch provenance file.
    #[arg(long)]
    corpus_provenance: Option<PathBuf>,
    /// Every n-th connector, for a quick sample.
    #[arg(long, default_value_t = 1)]
    every: usize,
}

/// Where Cargo puts the debug `runnel` binary: under `target_dir` (the value of
/// `CARGO_TARGET_DIR`), or under `target` when it is absent or empty.
fn default_runnel(target_dir: Option<std::ffi::OsString>) -> PathBuf {
    target_dir
        .filter(|directory| !directory.is_empty())
        .map_or_else(|| PathBuf::from("target"), PathBuf::from)
        .join("debug")
        .join("runnel")
}

struct Outcome {
    connector: String,
    code: Option<String>,
    path: String,
    message: String,
    /// What a smoke run of an accepted manifest ended with (`--execute`): `ok` or the error.
    executed: Option<execute::SmokeResult>,
    config_sha256: Option<String>,
    selected_stream: Option<String>,
    /// How many declared streams run and how many were left out (a Custom component, a validation or compile failure).
    streams: Option<StreamCounts>,
}

#[derive(Clone, Copy, Debug, serde::Serialize)]
struct StreamCounts {
    supported: usize,
    ignored: usize,
}
type ConformanceRow = (
    Outcome,
    String,
    String,
    Option<runnel_core::OverlayMetadata>,
    Option<runnel_core::OverlayMetadata>,
);

impl Outcome {
    fn failed(connector: &str, code: &str) -> Self {
        Self {
            connector: connector.into(),
            code: Some(code.into()),
            path: String::new(),
            message: code.into(),
            executed: None,
            config_sha256: None,
            selected_stream: None,
            streams: None,
        }
    }

    fn accepted(connector: &str) -> Self {
        Self {
            connector: connector.into(),
            code: None,
            path: String::new(),
            message: "accepted".into(),
            executed: None,
            config_sha256: None,
            selected_stream: None,
            streams: None,
        }
    }
}

fn parse(text: &str) -> Result<Value, String> {
    // The tool only follows references with this copy; whether a repeated key is acceptable is
    // the validator's call, so a repeat must not hide the validator's own verdict.
    serde_saphyr::from_str::<Value>(text)
        .or_else(|_| {
            let mut options = serde_saphyr::Options::default();
            options.duplicate_keys = serde_saphyr::DuplicateKeyPolicy::FirstWins;
            serde_saphyr::from_str_with_options::<Value>(text, options)
        })
        .map_err(|error| error.to_string())
}

/// `/definitions/streams/x/retriever` becomes `/definitions/streams`: where, not what.
fn coarse(path: &str) -> String {
    path.split('/').take(3).collect::<Vec<_>>().join("/")
}

/// Follow a `$ref` object or a `#/...` pointer string to what it names.
fn follow(manifest: &Value, node: &Value) -> Value {
    let mut node = node.clone();
    for _ in 0..16 {
        let Some(pointer) = node
            .get("$ref")
            .and_then(Value::as_str)
            .or_else(|| node.as_str())
            .and_then(|text| text.strip_prefix("#/"))
        else {
            break;
        };
        let mut current = Some(manifest);
        for key in pointer.split('/') {
            current = current.and_then(|value| value.get(key));
        }
        match current {
            Some(next) => node = next.clone(),
            None => break,
        }
    }
    node
}

/// The node a diagnostic path points at, following references on the way.
fn node_at(manifest: &Value, path: &str) -> Value {
    let mut node = manifest.clone();
    for segment in path.split('/').filter(|s| !s.is_empty()) {
        node = follow(manifest, &node);
        node = match &node {
            Value::Array(items) => segment.parse::<usize>().ok().and_then(|i| items.get(i)),
            other => other.get(segment),
        }
        .cloned()
        .unwrap_or(Value::Null);
    }
    follow(manifest, &node)
}

/// The `type` of the component a diagnostic path points at: the name of a CDK definition, never
/// manifest content.
fn component_at(manifest: &Value, path: &str) -> String {
    node_at(manifest, path)
        .get("type")
        .and_then(Value::as_str)
        .unwrap_or("(none)")
        .to_owned()
}

/// Sets `additionalProperties: false` on every object schema that leaves it open.
fn close_objects(schema: &mut Value) {
    match schema {
        Value::Object(object) => {
            let is_object_schema =
                object.get("type") == Some(&json!("object")) || object.contains_key("properties");
            if is_object_schema
                && object.get("additionalProperties") != Some(&json!(false))
                && !object
                    .get("additionalProperties")
                    .is_some_and(Value::is_object)
            {
                object.insert("additionalProperties".into(), json!(false));
            }
            object.values_mut().for_each(close_objects);
        }
        Value::Array(items) => items.iter_mut().for_each(close_objects),
        _ => {}
    }
}

/// A corpus document converted by the importer: the native manifest as a value, and written to a
/// file the loader reads. The corpus is in the Airbyte declarative format; Runnel runs manifests of
/// its own, so what the tool validates and runs is what `runnel manifest import --from airbyte`
/// writes for the document. The fixture generator keeps reading the Airbyte-format document, which
/// holds the spec, the schemas and the response shapes it derives its stand-ins from.
struct Converted {
    manifest: Value,
    /// The converted manifest, written for the loader.
    path: PathBuf,
    /// The document in the corpus it was converted from.
    original: PathBuf,
}

/// Converts `manifest` (the document at `source`) with the importer, the code `runnel manifest
/// import --from airbyte` runs, and writes the result under `scratch/native/<name>.yaml` (JSON,
/// which is YAML). A conversion the importer refuses is reported with its first diagnostic.
fn convert(
    scratch: &Path,
    name: &str,
    source: &Path,
    manifest: &Value,
) -> Result<Converted, Box<Outcome>> {
    let refused = |code: &str, message: String| {
        let mut outcome = Outcome::failed(name, code);
        outcome.message = message;
        Box::new(outcome)
    };
    let native = runnel_core::native_manifest::import_airbyte(manifest.clone(), name, Some(source))
        .map_err(|failure| {
            let first = failure.0.first();
            let code = first.map_or("TOOL-IMPORT", |diagnostic| diagnostic.code);
            let path = first.map_or("", |diagnostic| diagnostic.path.as_str());
            let mut outcome = Outcome::failed(name, code);
            outcome.path = path.to_owned();
            outcome.message = format!("{code} at {path} (import)");
            Box::new(outcome)
        })?;
    let mut native = native;
    // A Runnel `config_schema` closes every object; the specification of the declarative format
    // leaves them open. The corpus is measured with them closed, as an author closes them.
    if let Some(schema) = native.get_mut("config_schema") {
        close_objects(schema);
    }
    let directory = scratch.join("native");
    let path = directory.join(format!("{name}.yaml"));
    std::fs::create_dir_all(&directory)
        .and_then(|()| {
            std::fs::write(
                &path,
                serde_json::to_vec_pretty(&native).unwrap_or_default(),
            )
        })
        .map_err(|_| refused("TOOL-WRITE", "TOOL-WRITE".to_owned()))?;
    Ok(Converted {
        manifest: native,
        path,
        original: source.to_owned(),
    })
}

fn validate(
    args: &Args,
    scratch: &Path,
    name: &str,
    manifest: &Value,
    text: &str,
    adapted: bool,
    native: &Converted,
) -> Outcome {
    // The streams that run, and the ones the loader leaves out (a Custom component, a validation
    // failure or a compile failure). The connection fixture over every stream supplies the config
    // that picks a selective authenticator and that the passes read.
    let every = generate::documents_for(name, manifest, text, None);
    let support = runnel_core::stream_support(&native.manifest, &every.connection).ok();
    let counts = support.as_ref().map(|support| StreamCounts {
        supported: if support.shared.is_some() {
            0
        } else {
            support.supported.len()
        },
        ignored: support
            .ignored
            .iter()
            .filter(|ignored| ignored.kind != runnel_core::IgnoredKind::Validation)
            .count(),
    });
    let partial = support
        .as_ref()
        .filter(|support| support.pruned && counts.is_some_and(|counts| counts.ignored > 0));
    let allowed: Option<std::collections::BTreeSet<String>> =
        partial.map(|support| support.supported.iter().cloned().collect());
    let documents = match &allowed {
        Some(allowed) => generate::documents_for(name, manifest, text, Some(allowed)),
        None => every,
    };
    let config_sha256 = sha256_hex(serde_json::to_vec(&documents.connection).expect("serializes"));
    let selected_stream = documents
        .connection
        .pointer("/streams/0/name")
        .and_then(Value::as_str)
        .map(str::to_owned);
    // A connection the manifest's own spec refuses is a problem of the generated fixture, not a
    // refusal by Runnel: it is reported on its own, with the option's pointer and no value.
    if let Some(pointer) = generate::config_problem(manifest, &documents.connection) {
        let mut outcome = Outcome::failed(name, "FIXTURE-CONFIG-INVALID");
        outcome.message = format!("FIXTURE-CONFIG-INVALID at {pointer}");
        outcome.config_sha256 = Some(config_sha256);
        outcome.selected_stream = selected_stream;
        outcome.streams = counts;
        return outcome;
    }
    if args.keep {
        // The manifest as JSON, to cut a refused one down with `jq` and `runnel validate`.
        let _ = std::fs::write(
            scratch.join(format!("{name}.manifest.json")),
            serde_json::to_vec(manifest).unwrap_or_default(),
        );
    }
    // The CLI resolves `source.manifest` to `<bundle>/manifests/<id>/manifest.yaml`, where the
    // bundle is the parent of the nearest `connections` directory above the Connection file.
    let manifest_dir = scratch.join("manifests").join(name);
    let connection_dir = scratch.join("connections").join(name);
    let connection = connection_dir.join("connection.json");
    let document = generate::connection_document(name, &documents);
    if std::fs::create_dir_all(&manifest_dir)
        .and_then(|()| std::fs::create_dir_all(&connection_dir))
        .and_then(|()| std::fs::copy(&native.path, manifest_dir.join("manifest.yaml")).map(|_| ()))
        .and_then(|()| {
            std::fs::write(
                &connection,
                serde_json::to_vec(&document).expect("serializes"),
            )
        })
        .is_err()
    {
        return Outcome::failed(name, "TOOL-WRITE");
    }
    let validation = if adapted {
        // Only this process has the supplied overlays. Compile the original input here so
        // the loader can apply the patch after checking it against the original digest.
        runnel_secret_manager::register_secret_syntax();
        runnel_core::load_source_execution(&native.original, documents.connection.clone())
            .map_err(|error| {
                let diagnostic = error.0.first();
                let code = diagnostic.map_or("UNKNOWN", |diagnostic| diagnostic.code);
                let path = diagnostic.map_or("", |diagnostic| diagnostic.path.as_str());
                (
                    code.to_owned(),
                    path.to_owned(),
                    format!("{code} at {path}"),
                )
            })
            .map(|_| ())
    } else {
        validate_with_cli(&args.runnel, &connection)
    };
    let Err((code, path, message)) = validation else {
        let mut outcome = Outcome::accepted(name);
        outcome.config_sha256 = Some(config_sha256);
        outcome.selected_stream = selected_stream;
        outcome.streams = counts;
        if args.execute {
            outcome.executed = Some(match &allowed {
                // A partial manifest: every supported stream runs, in its own smoke.
                Some(allowed) => {
                    let plan: Vec<execute::StreamPlan> = generate::named_streams(manifest)
                        .into_iter()
                        .filter(|(stream, _)| allowed.contains(stream))
                        .map(|(name, incremental)| execute::StreamPlan { name, incremental })
                        .collect();
                    execute::smoke_streams(&native.path, manifest, &documents.connection, &plan)
                }
                None => execute::smoke(&native.path, manifest, &documents.connection),
            });
        }
        return outcome;
    };
    Outcome {
        connector: name.into(),
        code: Some(code),
        path,
        message,
        executed: None,
        config_sha256: Some(config_sha256),
        selected_stream,
        streams: counts,
    }
}

fn validate_with_cli(runnel: &Path, connection: &Path) -> Result<(), (String, String, String)> {
    let output = Command::new(runnel)
        .args(["validate", "--connection"])
        .arg(connection)
        .output()
        .map_err(|_| ("TOOL-SPAWN".into(), String::new(), "TOOL-SPAWN".into()))?;
    let all = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    if output.status.success()
        && all
            .lines()
            .any(|line| line.starts_with("Connection is valid"))
    {
        return Ok(());
    }
    let first = all
        .lines()
        .find(|line| line.starts_with("RNL-"))
        .unwrap_or("UNKNOWN");
    let code = first.split_whitespace().next().unwrap_or("UNKNOWN");
    let path = first.split_once(" at ").map_or("", |(_, path)| path);
    Err((code.to_owned(), path.to_owned(), first.to_owned()))
}

fn file_digest(path: &Path) -> Option<String> {
    let mut file = std::fs::File::open(path).ok()?;
    let mut hash = Sha256::new();
    let mut chunk = [0; 64 * 1024];
    loop {
        let count = file.read(&mut chunk).ok()?;
        if count == 0 {
            break;
        }
        hash.update(&chunk[..count]);
    }
    Some(hex::encode(hash.finalize()))
}
fn git_output(args: &[&str]) -> Option<String> {
    let output = Command::new("git").args(args).output().ok()?;
    output
        .status
        .success()
        .then(|| String::from_utf8_lossy(&output.stdout).trim().to_owned())
}
fn resolve_executable(path: &Path, search_path: Option<&std::ffi::OsStr>) -> Option<PathBuf> {
    let executable = |candidate: &Path| {
        if !candidate.is_file() {
            return false;
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            candidate
                .metadata()
                .is_ok_and(|metadata| metadata.permissions().mode() & 0o111 != 0)
        }
        #[cfg(not(unix))]
        {
            true
        }
    };
    if path.components().count() > 1 || path.is_absolute() {
        return executable(path).then(|| path.canonicalize().ok()).flatten();
    }
    std::env::split_paths(search_path?)
        .map(|directory| directory.join(path))
        .find(|candidate| executable(candidate))?
        .canonicalize()
        .ok()
}

fn smoke_overrides(mut get: impl FnMut(&str) -> Option<String>) -> Value {
    ["SMOKE_MODE", "SMOKE_RECORDS", "SMOKE_SCHEMA"]
        .into_iter()
        .filter_map(|name| get(name).map(|value| (name.to_owned(), Value::String(value))))
        .collect::<serde_json::Map<_, _>>()
        .into()
}

fn baseline_options_valid(args: &Args, overrides: &Value) -> bool {
    args.execute
        && args.only.is_empty()
        && args.every == 1
        && overrides
            .as_object()
            .is_some_and(|options| options.is_empty())
}

fn tooling_failure(code: Option<&str>) -> bool {
    matches!(code, Some("TOOL-SPAWN" | "TOOL-WRITE" | "UNKNOWN"))
}

fn provenance(runnel: Option<&Path>) -> Value {
    json!({
        "observed_workspace_commit": git_output(&["rev-parse", "HEAD"]),
        "observed_workspace_dirty": git_output(&["status", "--porcelain"]).map(|status| !status.is_empty()),
        "runnel_binary_sha256": runnel.and_then(file_digest),
        "conformance_binary_sha256": std::env::current_exe().ok().and_then(|path| file_digest(&path)),
    })
}

fn main() -> ExitCode {
    let mut args = Args::parse();
    if let Some(directory) = &args.overlay_dir {
        match runnel_airbyte::OverlaySet::from_directory(directory) {
            Ok(overlays) => {
                assert!(runnel_core::register_manifest_adaptation(
                    std::sync::Arc::new(overlays)
                ));
            }
            Err(error) => {
                eprintln!("cannot load overlays: {error}");
                return ExitCode::from(2);
            }
        }
    }
    if args.replay_only {
        let suite = replay::run();
        let passed = suite.passed;
        let body = json!({"format":"runnel-independent-replay-report/1",
            "note":"Exact hand-authored component fixtures; no broad corpus/CDK parity claim. Upstream Python is not executed.",
            "implementation":provenance(None), "independent_replays":suite});
        let bytes = serde_json::to_vec_pretty(&body).expect("replay report serializes");
        if let Some(path) = &args.report {
            if std::fs::write(path, bytes).is_err() {
                eprintln!("cannot write replay report {}", path.display());
                return ExitCode::from(2);
            }
        } else {
            println!("{}", String::from_utf8(bytes).expect("JSON is UTF-8"));
        }
        return ExitCode::from(if passed { 0 } else { 1 });
    }
    let runnel_path = resolve_executable(&args.runnel, std::env::var_os("PATH").as_deref());
    if let Some(path) = &runnel_path {
        args.runnel = path.clone();
    }
    let overrides = smoke_overrides(|name| {
        std::env::var_os(name).map(|value| value.to_string_lossy().into_owned())
    });
    let gating = args.baseline.is_some() || args.write_baseline.is_some();
    if gating && !baseline_options_valid(&args, &overrides) {
        eprintln!(
            "baseline operations require --execute, full corpus, --every 1 and no SMOKE_MODE/SMOKE_RECORDS/SMOKE_SCHEMA overrides"
        );
        return ExitCode::from(2);
    }
    let upstream = match &args.corpus_provenance {
        Some(path) => match std::fs::read(path)
            .ok()
            .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok())
        {
            Some(value) => value,
            None => {
                eprintln!("cannot read corpus provenance {}", path.display());
                return ExitCode::from(2);
            }
        },
        None => Value::Null,
    };
    let Ok(entries) = std::fs::read_dir(&args.manifests) else {
        eprintln!(
            "no manifests at {}: run `cargo run -p airbyte-usage -- fetch` first",
            args.manifests.display()
        );
        return ExitCode::from(2);
    };
    let mut names: Vec<String> = entries
        .filter_map(Result::ok)
        .filter_map(|entry| {
            entry
                .file_name()
                .to_str()?
                .strip_suffix(".yaml")
                .map(str::to_owned)
        })
        .filter(|name| name.starts_with("source-"))
        .collect();
    names.sort();
    if !args.only.is_empty() {
        names.retain(|name| {
            args.only
                .iter()
                .any(|only| name == only || name == &format!("source-{only}"))
        });
    }
    let names: Vec<String> = names.into_iter().step_by(args.every.max(1)).collect();
    let scratch = std::env::temp_dir().join(format!("manifest-conformance-{}", std::process::id()));
    if std::fs::create_dir_all(&scratch).is_err() {
        return ExitCode::from(2);
    }
    let mut rows: Vec<ConformanceRow> = Vec::new();
    for name in &names {
        let source = args.manifests.join(format!("{name}.yaml"));
        let bytes = match std::fs::read(&source) {
            Ok(bytes) => bytes,
            Err(_) => {
                eprintln!("unreadable corpus member {name}");
                return ExitCode::from(2);
            }
        };
        let hash = sha256_hex(&bytes);
        let text = String::from_utf8_lossy(&bytes).into_owned();
        let candidate_overlay = runnel_core::overlay_metadata(&bytes);
        let mut applied_overlay = None;
        let (outcome, component) = match parse(&text) {
            Ok(mut manifest) => {
                // The connection is generated from the manifest as Runnel reads it.
                let published = manifest.clone();
                match runnel_core::apply_manifest_overlay(
                    &bytes,
                    &mut manifest,
                    args.manifest_policy.core(),
                ) {
                    Ok(metadata) => applied_overlay = metadata,
                    Err(error) => {
                        let outcome = Outcome::failed(name, error.code);
                        rows.push((outcome, String::new(), hash, candidate_overlay, None));
                        continue;
                    }
                }
                // The text the fixture generator reads keys from is the patched manifest's.
                let patched = (manifest != published)
                    .then(|| serde_json::to_string(&manifest).unwrap_or_default());
                let read = patched.as_deref().unwrap_or(&text);
                let outcome = match convert(&scratch, name, &source, &manifest) {
                    Ok(native) => args.manifest_policy.core().scoped(|| {
                        validate(
                            &args,
                            &scratch,
                            name,
                            &manifest,
                            read,
                            applied_overlay.is_some(),
                            &native,
                        )
                    }),
                    Err(outcome) => *outcome,
                };
                let component = if outcome.code.is_some() {
                    component_at(&manifest, &outcome.path)
                } else {
                    String::new()
                };
                (outcome, component)
            }
            Err(_) => (Outcome::failed(name, "TOOL-YAML"), String::new()),
        };
        let shown = &outcome.message;
        println!("{name:<44} {component:<26} {shown}");
        if args.explain
            && outcome.code.as_deref() == Some("FIXTURE-CONFIG-INVALID")
            && let Ok(manifest) = parse(&text)
        {
            let pointer = outcome.message.rsplit(' ').next().unwrap_or_default();
            println!("    SPEC {}", generate::spec_fragment(&manifest, pointer));
        }
        if args.explain
            && outcome.code.is_some()
            && !outcome.path.is_empty()
            && let Ok(manifest) = parse(&text)
        {
            let node = node_at(&manifest, &outcome.path).to_string();
            println!("    EXPLAIN {}", node.chars().take(700).collect::<String>());
        }
        rows.push((outcome, component, hash, candidate_overlay, applied_overlay));
    }
    if args.keep {
        println!("kept: {}", scratch.display());
    } else {
        let _ = std::fs::remove_dir_all(&scratch);
    }
    let accepted = rows.iter().filter(|(o, ..)| o.code.is_none()).count();
    let mut by_code: BTreeMap<&str, usize> = BTreeMap::new();
    for code in rows.iter().filter_map(|(o, ..)| o.code.as_deref()) {
        *by_code.entry(code).or_default() += 1;
    }
    println!("\naccepted {accepted} of {}", rows.len());
    if args.execute {
        let mut ran: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
        for (outcome, ..) in &rows {
            if let Some(result) = &outcome.executed {
                let classification = result.error.as_deref().unwrap_or(&result.status);
                ran.entry(classification)
                    .or_default()
                    .push(outcome.connector.as_str());
            }
        }
        let ok = ran.get("ok").map_or(0, Vec::len);
        println!("ran {ok} of {accepted} accepted manifests through a request pipeline");
        let (mut supported, mut ignored, mut partial_manifests) = (0, 0, 0);
        let (mut run, mut run_ok) = (0, 0);
        for (outcome, ..) in &rows {
            if let Some(counts) = outcome.streams
                && counts.ignored > 0
            {
                partial_manifests += 1;
                supported += counts.supported;
                ignored += counts.ignored;
                if let Some(result) = &outcome.executed {
                    run += result.streams_run.unwrap_or(0);
                    run_ok += result.streams_ok.unwrap_or(0);
                }
            }
        }
        println!(
            "{partial_manifests} manifests have streams left out (a Custom component, a validation or a compile failure): {supported} streams supported, {ignored} ignored; the smoke ran {run} of them, {run_ok} ok"
        );
        println!(
            "{} of them were read a second time from the state their first run committed",
            execute::FROM_STATE_RUNS.load(std::sync::atomic::Ordering::Relaxed)
        );
        for (result, names) in ran.iter().filter(|(result, _)| **result != "ok") {
            let shown: Vec<&str> = names.iter().take(6).copied().collect();
            println!("  {:>4}  {result}: {}", names.len(), shown.join(", "));
        }
    }
    for (code, count) in &by_code {
        println!("  {count:>4}  {code}");
    }
    let connectors: Vec<Value> = rows.iter().map(|(o, component, hash, candidate, applied)| {
        json!({
            "connector":o.connector, "manifest_sha256":hash,
            "accepted":o.code.is_none(), "code":o.code, "component":component, "where":coarse(&o.path),
            "config_sha256":o.config_sha256, "selected_stream":o.selected_stream,
            "streams":o.streams,
            "candidate_overlay":candidate, "applied_overlay":applied,
            "smoke":o.executed, "semantic_parity":"unmeasured",
        })
    }).collect();
    let identity: Vec<Value> = connectors
        .iter()
        .map(|row| json!([row["connector"], row["manifest_sha256"]]))
        .collect();
    let smoke_ok = connectors
        .iter()
        .filter(|row| row["smoke"]["status"] == "ok")
        .count();
    let independent_replays = args.execute.then(replay::run);
    let replay_failed = independent_replays
        .as_ref()
        .is_some_and(|suite| !suite.passed);
    let mut body = json!({
        "format":"runnel-manifest-conformance/2",
        "note":"Acceptance and manifest-generated smoke evidence are separate; neither establishes CDK semantic parity. Adapted inputs use source-only validation in process.",
        "semantic_parity":"unmeasured", "evidence_level":"manifest_generated_smoke",
        "manifest_policy":args.manifest_policy.core().as_str(),
        "smoke_mode": std::env::var("SMOKE_MODE").unwrap_or_else(|_| "extract".into()),
        "smoke_overrides":overrides,
        "implementation":provenance(runnel_path.as_deref()),
        "cdk":{"version":runnel_core::PINNED_AIRBYTE_CDK_VERSION, "schema_sha256":runnel_core::pinned_schema_sha256()},
        "corpus":{"sha256":sha256_hex(serde_json::to_vec(&identity).expect("serializes")), "provenance":upstream},
        "total":rows.len(), "accepted":accepted, "refused":rows.len()-accepted,
        "smoke":{"requested":args.execute,"ok":smoke_ok,"failed":if args.execute {accepted-smoke_ok} else {0}},
        "independent_replays":independent_replays,
        "connectors":connectors,
    });
    let tool_failed = rows
        .iter()
        .any(|(outcome, ..)| tooling_failure(outcome.code.as_deref()));
    let mut invalid_input = rows.is_empty() || tool_failed;
    let mut violations = match &args.baseline {
        Some(path) => match std::fs::read(path)
            .ok()
            .and_then(|bytes| serde_json::from_slice(&bytes).ok())
        {
            Some(baseline) => {
                let invalid = gate::violations(&baseline, &baseline);
                if invalid.is_empty() {
                    gate::violations(&baseline, &body)
                } else {
                    invalid_input = true;
                    invalid
                        .into_iter()
                        .map(|message| format!("invalid baseline: {message}"))
                        .collect()
                }
            }
            None => {
                invalid_input = true;
                vec![format!("cannot read baseline {}", path.display())]
            }
        },
        None => Vec::new(),
    };
    if rows.is_empty() {
        violations.push("empty manifest corpus: no selected source-*.yaml inputs".into());
    }
    if tool_failed {
        violations.push("conformance tooling failed; inspect connector diagnostic codes".into());
    }
    if replay_failed {
        violations.push(
            "independent semantic replay failed; inspect independent_replays case evidence".into(),
        );
    }
    if args.write_baseline.is_some() {
        let invalid = gate::violations(&body, &body);
        invalid_input |= !invalid.is_empty();
        violations.extend(invalid);
    }
    body["gate"] = json!({"enabled":args.baseline.is_some(),"passed":violations.is_empty(),"violations":violations});
    for path in args
        .report
        .iter()
        .chain(args.write_baseline.iter().filter(|_| violations.is_empty()))
    {
        if std::fs::write(path, serde_json::to_vec_pretty(&body).expect("serializes")).is_err() {
            eprintln!("cannot write report {}", path.display());
            return ExitCode::from(2);
        }
    }
    if !violations.is_empty() {
        for violation in &violations {
            eprintln!("baseline: {violation}");
        }
        return ExitCode::from(if invalid_input { 2 } else { 1 });
    }
    ExitCode::SUCCESS
}

#[cfg(test)]
#[path = "../tests/unit/tests.rs"]
mod tests;
