//! `runnel manifest`: import a manifest, print its `config_schema`, and bootstrap helpers.
mod create;
pub(crate) mod detect_pagination;
mod import;
pub(crate) mod infer_schema;
mod openapi;

use runnel_runtime::exit::{EXIT_NOT_STARTED, EXIT_SUCCESS};
use std::path::Path;
use std::process::ExitCode;
use std::time::Duration;

use runnel_core::execution::{ExecutionError, HttpPort, HttpRequest, HttpResponse, Limits};
use serde_json::Value;

#[derive(clap::Args)]
#[command(disable_help_subcommand = true, arg_required_else_help = true)]
pub(crate) struct ManifestArgs {
    #[command(subcommand)]
    pub(crate) command: ManifestCommand,
}

#[derive(clap::Subcommand)]
pub(crate) enum ManifestCommand {
    /// Write a minimal manifest from flags, offline: base URL, streams and authentication.
    Create(create::CreateArgs),
    /// Convert a manifest written in another format to a Runnel manifest.
    Import(import::ImportArgs),
    /// Removed: `runnel source describe <id>` prints the values a manifest asks for.
    #[command(hide = true, disable_help_flag = true)]
    ConfigSchema {
        #[arg(trailing_var_arg = true, allow_hyphen_values = true)]
        args: Vec<String>,
    },
    /// Infer each stream's JSON Schema from a bounded sample read and write it to the manifest.
    InferSchema(infer_schema::InferSchemaArgs),
    /// Detect a stream's pagination from bounded GET-only probes and write it to the manifest.
    DetectPagination(detect_pagination::DetectPaginationArgs),
}

pub(crate) fn run(args: ManifestArgs) -> ExitCode {
    let result = match args.command {
        ManifestCommand::Create(inner) => create::run(inner),
        ManifestCommand::Import(inner) => import::run(inner),
        ManifestCommand::ConfigSchema { .. } => {
            return super::moved("manifest config-schema", "runnel source describe <id>");
        }
        ManifestCommand::InferSchema(inner) => infer_schema::run(inner),
        ManifestCommand::DetectPagination(inner) => detect_pagination::run(inner),
    };
    match result {
        Ok(()) => ExitCode::from(EXIT_SUCCESS),
        Err(message) => {
            eprintln!("{message}");
            ExitCode::from(EXIT_NOT_STARTED)
        }
    }
}

/// The source side of the Connection a manifest command was given: the manifest file it names
/// (`manifests/<id>/manifest.yaml` of its bundle) and the merged connection the source loader takes.
/// The Connection is read as `validate` reads it, so a value a `config_schema` refuses stops the
/// command before anything is contacted.
pub(super) fn connection_manifest(
    connection: &Path,
) -> Result<(std::path::PathBuf, Value), String> {
    crate::register_for_validation().map_err(|failure| failure.to_string())?;
    runnel_core::read_connection_source(connection).map_err(|failure| failure.to_string())
}

/// Validate a serialized source manifest offline against the merged connection before writing or
/// printing.
pub(super) fn validate_manifest_offline(yaml_text: &str, connection: &Value) -> Result<(), String> {
    let temp_dir =
        std::env::temp_dir().join(format!("runnel-manifest-val-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&temp_dir).map_err(|_| {
        "RNL-MANIFEST-VALIDATE-IO: unable to prepare offline validation directory.".to_owned()
    })?;
    let temp_manifest = temp_dir.join("manifest.yaml");
    let write_res = std::fs::write(&temp_manifest, yaml_text.as_bytes());
    let validation_res = if write_res.is_ok() {
        let mut http = OfflineHttpPort;
        let mut secrets = OfflineSecretPort;
        let mut clock = runnel_core::execution::SystemClock::default();
        let limits = Limits::default();
        runnel_core::load_source_read_with_ports(
            &temp_manifest,
            connection.clone(),
            &mut http,
            &mut secrets,
            &mut clock,
            &limits,
        )
        .map(|_| ())
        .map_err(|failure| format!("RNL-MANIFEST-INVALID: {failure}"))
    } else {
        Err(
            "RNL-MANIFEST-VALIDATE-IO: unable to write temporary manifest for validation."
                .to_owned(),
        )
    };
    let _ = std::fs::remove_dir_all(&temp_dir);
    validation_res
}

/// Write the updated manifest atomically to the Connection's manifest (`--write`), `--output`, or stdout.
pub(super) fn write_or_print_manifest(
    source_path: &Path,
    output: Option<&Path>,
    write_in_place: bool,
    yaml_text: &str,
) -> Result<(), String> {
    let target = if write_in_place {
        Some(source_path)
    } else {
        output
    };
    let Some(target_path) = target else {
        print!("{yaml_text}");
        return Ok(());
    };
    let temp_path = stage_manifest(target_path, yaml_text)?;
    if std::fs::rename(&temp_path, target_path).is_err() {
        let _ = std::fs::remove_file(&temp_path);
        return Err("RNL-MANIFEST-WRITE-FAILED: unable to replace target manifest.".to_owned());
    }
    Ok(())
}

/// Why a manifest was not published to a path that must not be replaced.
pub(super) enum PublishFailure {
    /// Something already holds the path; nothing was written.
    Exists,
    /// The write failed, with its diagnostic.
    Failed(String),
}

/// Publish `yaml_text` at `target_path` unless something holds the path, in one step that fails
/// when the path is taken: a caller that races another, or an editor that created the file in the
/// meantime, is refused and never replaced. The content is complete before it appears.
pub(super) fn publish_manifest_without_replacing(
    target_path: &Path,
    yaml_text: &str,
) -> Result<(), PublishFailure> {
    let temp_path = stage_manifest(target_path, yaml_text).map_err(PublishFailure::Failed)?;
    // A hard link is created only when the path is free, and the content is whole at once.
    let linked = std::fs::hard_link(&temp_path, target_path);
    let _ = std::fs::remove_file(&temp_path);
    match linked {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
            Err(PublishFailure::Exists)
        }
        // A file system without hard links: create the file exclusively and write it.
        Err(_) => {
            use std::io::Write;
            let mut file = std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(target_path)
                .map_err(|error| {
                    if error.kind() == std::io::ErrorKind::AlreadyExists {
                        PublishFailure::Exists
                    } else {
                        PublishFailure::Failed(
                            "RNL-MANIFEST-WRITE-FAILED: unable to create the manifest.".to_owned(),
                        )
                    }
                })?;
            if file.write_all(yaml_text.as_bytes()).is_err() {
                drop(file);
                let _ = std::fs::remove_file(target_path);
                return Err(PublishFailure::Failed(
                    "RNL-MANIFEST-WRITE-FAILED: unable to write the manifest.".to_owned(),
                ));
            }
            Ok(())
        }
    }
}

/// The directory of `target_path` created, and the manifest written beside it as a temporary file.
fn stage_manifest(target_path: &Path, yaml_text: &str) -> Result<std::path::PathBuf, String> {
    let parent = target_path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    std::fs::create_dir_all(parent)
        .map_err(|_| "RNL-MANIFEST-WRITE-FAILED: unable to create output directory.".to_owned())?;
    let temp_path = parent.join(format!(".runnel-manifest-{}.tmp", uuid::Uuid::new_v4()));
    std::fs::write(&temp_path, yaml_text.as_bytes())
        .map_err(|_| "RNL-MANIFEST-WRITE-FAILED: unable to write temporary manifest.".to_owned())?;
    Ok(temp_path)
}

/// Serialize a `serde_json::Value` to YAML without `serde_json`'s `arbitrary_precision`
/// `$serde_json::private::Number` wrapper.
pub(super) fn serialize_yaml_clean(value: &Value) -> Result<String, String> {
    serde_saphyr::to_string(&CleanYamlValue(value))
        .map_err(|_| "RNL-MANIFEST-SERIALIZE-FAILED: unable to serialize manifest.".to_owned())
}

struct CleanYamlValue<'a>(&'a Value);

impl serde::Serialize for CleanYamlValue<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::{SerializeMap, SerializeSeq};
        match self.0 {
            Value::Null => serializer.serialize_unit(),
            Value::Bool(b) => serializer.serialize_bool(*b),
            Value::Number(n) => {
                if let Some(u) = n.as_u64() {
                    serializer.serialize_u64(u)
                } else if let Some(i) = n.as_i64() {
                    serializer.serialize_i64(i)
                } else if let Some(f) = n.as_f64() {
                    serializer.serialize_f64(f)
                } else {
                    serializer.serialize_str(&n.to_string())
                }
            }
            Value::String(s) => serializer.serialize_str(s),
            Value::Array(arr) => {
                let mut seq = serializer.serialize_seq(Some(arr.len()))?;
                for item in arr {
                    seq.serialize_element(&CleanYamlValue(item))?;
                }
                seq.end()
            }
            Value::Object(map) => {
                let mut m = serializer.serialize_map(Some(map.len()))?;
                for (k, v) in map {
                    m.serialize_entry(k, &CleanYamlValue(v))?;
                }
                m.end()
            }
        }
    }
}

/// A declared stream: its namespace, its name and its position in `streams`.
pub(super) type DeclaredStream = (Option<String>, String, usize);

/// The declared streams `target` names: `NAME`, or `NAMESPACE/NAME` as `runnel read --stream`
/// writes it. Each is its namespace, its name and its position in `streams`. A name that streams
/// of several namespaces share names all of them.
pub(super) fn locate_streams(
    manifest: &Value,
    target: &str,
) -> Result<Vec<DeclaredStream>, String> {
    let streams = manifest
        .get("streams")
        .and_then(Value::as_array)
        .ok_or_else(|| "RNL-MANIFEST-INVALID: manifest must contain a streams array.".to_owned())?;
    let declared = |namespace: Option<&str>, name: &str| {
        streams
            .iter()
            .enumerate()
            .filter_map(|(position, stream)| {
                let stream = resolve_local_ref(manifest, stream);
                let own = stream.get("namespace").and_then(Value::as_str);
                (stream.get("name").and_then(Value::as_str) == Some(name)
                    && namespace.is_none_or(|wanted| own == Some(wanted)))
                .then(|| (own.map(str::to_owned), name.to_owned(), position))
            })
            .collect::<Vec<_>>()
    };
    let mut found = declared(None, target);
    if found.is_empty()
        && let Some((namespace, name)) = target.split_once('/')
    {
        found = declared(Some(namespace), name);
    }
    if found.is_empty() {
        return Err(format!(
            "RNL-MANIFEST-STREAM-NOT-FOUND: stream '{target}' is not declared in the manifest."
        ));
    }
    Ok(found)
}

/// The one declared stream `target` names, or why it is none or several.
pub(super) fn locate_stream(manifest: &Value, target: &str) -> Result<DeclaredStream, String> {
    let mut found = locate_streams(manifest, target)?;
    if found.len() > 1 {
        return Err(format!(
            "RNL-MANIFEST-STREAM-AMBIGUOUS: stream '{target}' is declared in several namespaces; name one as NAMESPACE/NAME."
        ));
    }
    Ok(found.remove(0))
}

/// Resolve a local `#/definitions/<name>` reference inside a manifest JSON value.
pub(super) fn resolve_local_ref<'a>(root: &'a Value, node: &'a Value) -> &'a Value {
    let mut current = node;
    for _ in 0..16 {
        let Some(ref_str) = current.get("$ref").and_then(Value::as_str) else {
            return current;
        };
        let Some(pointer) = ref_str.strip_prefix('#') else {
            return current;
        };
        let Some(target) = root.pointer(pointer) else {
            return current;
        };
        current = target;
    }
    current
}

struct OfflineHttpPort;

impl HttpPort for OfflineHttpPort {
    fn send(
        &mut self,
        _request: &HttpRequest,
        _max_bytes: usize,
        _timeout: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        Err(ExecutionError::Http)
    }
}

struct OfflineSecretPort;

impl runnel_core::execution::SecretPort for OfflineSecretPort {
    fn access(
        &mut self,
        _reference: &str,
        _timeout: Duration,
    ) -> Result<runnel_core::execution::SecretValue, ExecutionError> {
        Err(ExecutionError::Configuration)
    }
}
