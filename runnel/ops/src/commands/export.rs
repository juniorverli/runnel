//! `runnel-ops export`: read-only export of the committed parts or decoded rows a pipeline's
//! commit pointer references. Takes no lease, lists no staging prefixes, and changes no state
//! in the destination store.
use runnel_runtime::exit::operator_commit_error;
use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::process::ExitCode;

#[cfg(any(feature = "local", feature = "gcs"))]
use std::fs::{self, OpenOptions};
#[cfg(any(feature = "local", feature = "gcs"))]
use std::io::{self, BufWriter, Write as _};
#[cfg(any(feature = "local", feature = "gcs"))]
use std::path::Path;
#[cfg(any(feature = "local", feature = "gcs"))]
use std::time::Duration;

#[cfg(any(feature = "local", feature = "gcs"))]
use runnel_core::commit::{
    CommitControlPort, CommitError, MAX_OBJECT_BYTES, MAX_OBJECT_RECORDS, ObjectRef, StreamView,
    parse_pointer_object, pointer_path, read_schema_document, stream_key_of_label, stream_label,
    valid_digest, valid_identity, view_objects,
};
use runnel_core::diagnostic_registry::with_hint;
#[cfg(any(feature = "local", feature = "gcs"))]
use runnel_core::execution::{DestinationConfig, DestinationFormat, ExecutionError};
#[cfg(any(feature = "local", feature = "gcs"))]
use runnel_runtime::exit::{EXIT_FAILURE, EXIT_SUCCESS, EXIT_USAGE};
use runnel_runtime::exit::{EXIT_NOT_STARTED, Exit};

/// Default maximum number of records printed in `--jsonl` mode.
pub(crate) const DEFAULT_MAX_RECORDS: usize = 100;

#[cfg(any(feature = "local", feature = "gcs"))]
const READ_TIMEOUT: Duration = Duration::from_secs(60);
#[cfg(any(feature = "local", feature = "gcs"))]
const EXPORT_MEMORY_BUDGET_BYTES: usize = 128 * 1024 * 1024;
#[cfg(any(feature = "local", feature = "gcs"))]
const PIPELINE_NOT_FOUND: &str = "pipeline_not_found";
#[cfg(any(feature = "local", feature = "gcs"))]
const JSONL_BATCH_SIZE: usize = 256;

#[derive(clap::Args)]
pub(crate) struct ExportArgs {
    /// The Pipeline document, as `run` takes it.
    #[arg(long, value_name = "PATH")]
    pipeline: PathBuf,
    /// Limit the export to one committed stream: its name, `namespace/name`, or raw stream key.
    #[arg(long, value_name = "STREAM")]
    stream: Option<String>,
    /// Write each committed part as a plain Parquet, Avro, CSV, ORC or JSON Lines file under this directory,
    /// grouped in one folder per stream. Refuses to overwrite an existing file.
    #[arg(
        long,
        value_name = "DIR",
        conflicts_with = "jsonl",
        required_unless_present = "jsonl"
    )]
    out: Option<PathBuf>,
    /// Decode committed records and print them as JSON Lines on standard output.
    #[arg(long, conflicts_with = "out", required_unless_present = "out")]
    jsonl: bool,
    /// Maximum number of JSON Lines records to print with `--jsonl` (default: 100).
    #[arg(long, value_name = "N", requires = "jsonl", conflicts_with = "out")]
    max_records: Option<NonZeroUsize>,
}

pub(crate) fn export(args: ExportArgs, json: bool) -> ExitCode {
    run_export(&args, json).unwrap_or_else(|exit| exit.0)
}

fn emit_error(
    args: &ExportArgs,
    json: bool,
    exit_code: u8,
    code: &str,
    message: Option<&str>,
) -> Exit {
    let mut payload = serde_json::json!({ "code": code });
    if let Some(message) = message {
        payload["message"] = serde_json::Value::String(message.to_owned());
    }
    if json && !args.jsonl {
        // The document is the result on stdout; the diagnostic and its code are on stderr.
        eprintln!("Export failed: {code}");
        println!("{}", with_hint(payload));
    } else if json && args.jsonl {
        eprintln!("{}", with_hint(payload));
    } else {
        let first = match message {
            Some(message) => format!("Export failed: {code}\n{message}"),
            None => format!("Export failed: {code}"),
        };
        super::eprint_failure(first, code, &[]);
    }
    Exit::code(exit_code)
}

#[cfg(any(feature = "local", feature = "gcs"))]
fn fail_with_diagnostics(
    args: &ExportArgs,
    json: bool,
    code: &str,
    diagnostics: &[runnel_core::Diagnostic],
) -> Exit {
    if json {
        let listed = diagnostics
            .iter()
            .map(|diagnostic| {
                with_hint(serde_json::json!({
                    "code": diagnostic.code,
                    "document": diagnostic.document,
                    "path": diagnostic.path,
                    "message": diagnostic.message,
                }))
            })
            .collect::<Vec<_>>();
        let payload = with_hint(serde_json::json!({ "code": code, "diagnostics": listed }));
        if args.jsonl {
            eprintln!("{payload}");
        } else {
            eprintln!("Export failed: {code}");
            println!("{payload}");
        }
    } else {
        super::eprint_failure(format!("Export failed: {code}"), code, diagnostics);
    }
    Exit::code(EXIT_NOT_STARTED)
}

#[cfg(not(any(feature = "local", feature = "gcs")))]
fn run_export(args: &ExportArgs, json: bool) -> Result<ExitCode, Exit> {
    Err(emit_error(
        args,
        json,
        EXIT_NOT_STARTED,
        "RNL-COMMAND-NOT-COMPILED",
        Some("Export requires the local or gcs build feature."),
    ))
}

#[cfg(any(feature = "local", feature = "gcs"))]
fn supported_destination_types() -> &'static [&'static str] {
    &[
        #[cfg(feature = "local")]
        runnel_local::LOCAL_DESTINATION_TYPE,
        #[cfg(feature = "gcs")]
        runnel_gcs::GCS_DESTINATION_TYPE,
    ]
}

#[cfg(any(feature = "local", feature = "gcs"))]
fn run_export(args: &ExportArgs, json: bool) -> Result<ExitCode, Exit> {
    let loaded = super::load_pipeline(Some(&args.pipeline)).map_err(|failure| {
        let code = runnel_runtime::load::operator_configuration_code(&failure);
        fail_with_diagnostics(args, json, code, &failure.0)
    })?;

    #[cfg(feature = "local")]
    if loaded.destination_type == runnel_local::LOCAL_DESTINATION_TYPE {
        let destination = loaded.plan.destination().ok_or_else(|| {
            emit_error(
                args,
                json,
                EXIT_NOT_STARTED,
                "RNL-CONFIGURATION-INVALID",
                Some("The local destination document is incomplete."),
            )
        })?;
        let root = PathBuf::from(&destination.bucket);
        if !root.exists() {
            let message = format!(
                "No commit found for pipeline '{}' (store directory {} does not exist yet).",
                loaded.pipeline_id,
                root.display()
            );
            return Err(emit_error(
                args,
                json,
                EXIT_FAILURE,
                PIPELINE_NOT_FOUND,
                Some(&message),
            ));
        }
        if !root.is_dir() {
            let message = format!(
                "Local destination path {} is not a directory.",
                root.display()
            );
            return Err(emit_error(
                args,
                json,
                EXIT_NOT_STARTED,
                "storage_failed",
                Some(&message),
            ));
        }
        let mut store = runnel_local::LocalObjectStore::open_existing(root).map_err(|error| {
            emit_error(
                args,
                json,
                EXIT_NOT_STARTED,
                operator_commit_error(&error),
                None,
            )
        })?;
        return export_from_store(&mut store, &loaded, destination, args, json);
    }

    #[cfg(feature = "gcs")]
    if loaded.destination_type == runnel_gcs::GCS_DESTINATION_TYPE {
        let destination = loaded.plan.destination().ok_or_else(|| {
            emit_error(
                args,
                json,
                EXIT_NOT_STARTED,
                "RNL-CONFIGURATION-INVALID",
                Some("The GCS destination document is incomplete."),
            )
        })?;
        let mut store = runnel_gcs::GcsObjectStore::new(
            destination.bucket.clone(),
            runnel_gcs_client::GoogleStorageClient::default(),
        )
        .in_prefix(&destination.prefix);
        return export_from_store(&mut store, &loaded, destination, args, json);
    }

    Err(unsupported_destination(
        args,
        json,
        &loaded.destination_type,
    ))
}

#[cfg(any(feature = "local", feature = "gcs"))]
fn unsupported_destination(args: &ExportArgs, json: bool, kind: &str) -> Exit {
    let supported = supported_destination_types().join(", ");
    let message = format!(
        "Destination type '{kind}' does not support export (supported types: {supported})."
    );
    emit_error(
        args,
        json,
        EXIT_NOT_STARTED,
        runnel_core::destinations::OPERATION_UNSUPPORTED,
        Some(&message),
    )
}

#[cfg(any(feature = "local", feature = "gcs"))]
struct SelectedStream {
    key: String,
    label: String,
    view: StreamView,
    objects: Vec<ObjectRef>,
}

#[cfg(any(feature = "local", feature = "gcs"))]
fn export_from_store<S: CommitControlPort>(
    store: &mut S,
    loaded: &runnel_core::ValidatedConfiguration,
    destination: &DestinationConfig,
    args: &ExportArgs,
    json: bool,
) -> Result<ExitCode, Exit> {
    let pointer_object = store
        .read(&pointer_path(&loaded.pipeline_id), READ_TIMEOUT)
        .map_err(|error| {
            emit_error(
                args,
                json,
                EXIT_NOT_STARTED,
                operator_commit_error(&error),
                None,
            )
        })?
        .ok_or_else(|| {
            let message = format!("No commit found for pipeline '{}'.", loaded.pipeline_id);
            emit_error(args, json, EXIT_FAILURE, PIPELINE_NOT_FOUND, Some(&message))
        })?;
    let pointer = parse_pointer_object(&pointer_object).map_err(|error| {
        emit_error(
            args,
            json,
            EXIT_FAILURE,
            operator_commit_error(&error),
            None,
        )
    })?;
    if pointer.streams.is_empty() {
        let message = format!("No commit found for pipeline '{}'.", loaded.pipeline_id);
        return Err(emit_error(
            args,
            json,
            EXIT_FAILURE,
            PIPELINE_NOT_FOUND,
            Some(&message),
        ));
    }
    let mut available: Vec<(String, String)> = pointer
        .streams
        .keys()
        .map(|key| (stream_label(key), key.clone()))
        .collect();
    available.sort();

    let chosen_keys: Vec<(String, String)> = if let Some(requested) = args.stream.as_deref() {
        let matched = if pointer.streams.contains_key(requested) {
            Some((stream_label(requested), requested.to_owned()))
        } else {
            let by_label = stream_key_of_label(requested);
            pointer
                .streams
                .contains_key(&by_label)
                .then(|| (stream_label(&by_label), by_label))
        };
        match matched {
            Some(found) => vec![found],
            None => {
                let existing = available
                    .iter()
                    .map(|(label, _)| label.as_str())
                    .collect::<Vec<_>>()
                    .join(", ");
                let message =
                    format!("Unknown stream '{requested}'. Committed streams: {existing}.");
                return Err(emit_error(
                    args,
                    json,
                    EXIT_USAGE,
                    "export_stream_unknown",
                    Some(&message),
                ));
            }
        }
    } else {
        available
    };

    let mut selected = Vec::with_capacity(chosen_keys.len());
    for (label, key) in chosen_keys {
        let view = pointer
            .streams
            .get(&key)
            .expect("selected key comes from pointer.streams")
            .clone();
        if !valid_identity(&view.identity) {
            return Err(emit_error(
                args,
                json,
                EXIT_FAILURE,
                "control_state_invalid",
                Some("Committed stream view carries an invalid output identity."),
            ));
        }
        let objects = view_objects(store, &loaded.pipeline_id, &key, &view, READ_TIMEOUT).map_err(
            |error| {
                emit_error(
                    args,
                    json,
                    EXIT_FAILURE,
                    operator_commit_error(&error),
                    None,
                )
            },
        )?;
        for object in &objects {
            if object.generation == 0
                || !valid_digest(&object.sha256)
                || object.path.is_empty()
                || object.path.contains('\0')
            {
                return Err(emit_error(
                    args,
                    json,
                    EXIT_FAILURE,
                    "control_state_invalid",
                    Some("Committed stream view contains an invalid object reference."),
                ));
            }
        }
        selected.push(SelectedStream {
            key,
            label,
            view,
            objects,
        });
    }

    if let Some(out) = args.out.as_deref() {
        let local_root =
            (loaded.destination_type == "local").then(|| Path::new(&destination.bucket));
        export_to_directory(store, destination, &selected, out, local_root, args, json)
    } else {
        let max_records = args
            .max_records
            .map_or(DEFAULT_MAX_RECORDS, NonZeroUsize::get);
        export_to_jsonl(
            store,
            loaded,
            destination,
            &selected,
            max_records,
            args,
            json,
        )
    }
}

#[cfg(any(feature = "local", feature = "gcs"))]
fn part_format(object_path: &str, default_format: DestinationFormat) -> DestinationFormat {
    if object_path.ends_with(".parquet") {
        DestinationFormat::Parquet
    } else if object_path.ends_with(".avro") {
        DestinationFormat::Avro
    } else if object_path.ends_with(".csv") {
        DestinationFormat::Csv
    } else if object_path.ends_with(".orc") {
        DestinationFormat::Orc
    } else if object_path.ends_with(".jsonl") {
        DestinationFormat::Jsonl
    } else {
        default_format
    }
}

#[cfg(any(feature = "local", feature = "gcs"))]
fn format_extension(format: DestinationFormat) -> &'static str {
    match format {
        DestinationFormat::Parquet => "parquet",
        DestinationFormat::Avro => "avro",
        DestinationFormat::Csv => "csv",
        DestinationFormat::Orc => "orc",
        DestinationFormat::Jsonl => "jsonl",
    }
}

#[cfg(any(feature = "local", feature = "gcs"))]
fn safe_path_segment(segment: &str) -> bool {
    !segment.is_empty()
        && segment != "."
        && segment != ".."
        && !segment.contains(['/', '\\', ':', '\0'])
        && !segment.chars().any(char::is_control)
}

#[cfg(any(feature = "local", feature = "gcs"))]
fn stream_output_dir(out: &Path, stream_key: &str) -> Option<PathBuf> {
    let (namespace, name) = serde_json::from_str::<(Option<String>, String)>(stream_key).ok()?;
    if !safe_path_segment(&name) {
        return None;
    }
    match namespace {
        Some(namespace) => {
            if !safe_path_segment(&namespace) {
                return None;
            }
            Some(out.join(namespace).join(name))
        }
        None => Some(out.join(name)),
    }
}

/// Check existing ancestors even when the requested directory does not exist yet.
#[cfg(any(feature = "local", feature = "gcs"))]
fn check_output_directory(
    out: &Path,
    directory: &Path,
    local_root: Option<&Path>,
) -> io::Result<()> {
    for ancestor in directory.ancestors() {
        let path = if ancestor.as_os_str().is_empty() {
            Path::new(".")
        } else {
            ancestor
        };
        match fs::symlink_metadata(path) {
            Ok(metadata) => {
                if ancestor.starts_with(out) && !metadata.is_dir() {
                    return Err(io::Error::other(format!(
                        "{} is not a plain directory.",
                        path.display()
                    )));
                }
                if let Some(root) = local_root
                    && path.canonicalize()?.starts_with(root)
                {
                    return Err(io::Error::other(format!(
                        "Output directory {} is inside the local store.",
                        directory.display()
                    )));
                }
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
    }
    Ok(())
}

#[cfg(any(feature = "local", feature = "gcs"))]
fn read_verified_part<S: CommitControlPort>(
    store: &mut S,
    object: &ObjectRef,
    args: &ExportArgs,
    json: bool,
) -> Result<Vec<u8>, Exit> {
    store
        .read_output(object, MAX_OBJECT_BYTES, READ_TIMEOUT)
        .map_err(|error| match error {
            CommitError::InvalidPreparedOutput => emit_error(
                args,
                json,
                EXIT_FAILURE,
                "export_object_corrupt",
                Some("A committed part failed size, generation, or SHA-256 verification."),
            ),
            other => emit_error(
                args,
                json,
                EXIT_FAILURE,
                operator_commit_error(&other),
                None,
            ),
        })
}

#[cfg(any(feature = "local", feature = "gcs"))]
struct PlannedPart<'a> {
    object: &'a ObjectRef,
    target: PathBuf,
    format: DestinationFormat,
}

#[cfg(any(feature = "local", feature = "gcs"))]
struct PlannedStream<'a> {
    stream: &'a SelectedStream,
    directory: PathBuf,
    parts: Vec<PlannedPart<'a>>,
}

#[cfg(any(feature = "local", feature = "gcs"))]
fn export_to_directory<S: CommitControlPort>(
    store: &mut S,
    destination: &DestinationConfig,
    selected: &[SelectedStream],
    out: &Path,
    local_root: Option<&Path>,
    args: &ExportArgs,
    json: bool,
) -> Result<ExitCode, Exit> {
    if let Ok(meta) = fs::symlink_metadata(out)
        && !meta.is_dir()
    {
        let message = format!(
            "Output path {} already exists and is not a directory.",
            out.display()
        );
        return Err(emit_error(
            args,
            json,
            EXIT_NOT_STARTED,
            "export_output_failed",
            Some(&message),
        ));
    }

    let local_root = local_root
        .map(fs::canonicalize)
        .transpose()
        .map_err(|error| {
            emit_error(
                args,
                json,
                EXIT_NOT_STARTED,
                "export_output_path_invalid",
                Some(&error.to_string()),
            )
        })?;

    let mut plan = Vec::with_capacity(selected.len());
    for stream in selected {
        let directory = stream_output_dir(out, &stream.key).ok_or_else(|| {
            let message = format!(
                "Stream '{}' cannot be mapped to a safe folder.",
                stream.label
            );
            emit_error(
                args,
                json,
                EXIT_NOT_STARTED,
                "export_output_path_invalid",
                Some(&message),
            )
        })?;
        if let Err(error) = check_output_directory(out, &directory, local_root.as_deref()) {
            return Err(emit_error(
                args,
                json,
                EXIT_NOT_STARTED,
                "export_output_path_invalid",
                Some(&error.to_string()),
            ));
        }
        let mut parts = Vec::with_capacity(stream.objects.len());
        for (index, object) in stream.objects.iter().enumerate() {
            let format = part_format(&object.path, destination.format);
            let ext = format_extension(format);
            let target = directory.join(format!("part-{index:08}.{ext}"));
            if fs::symlink_metadata(&target).is_ok() {
                let message = format!("Refusing to overwrite existing file {}.", target.display());
                return Err(emit_error(
                    args,
                    json,
                    EXIT_NOT_STARTED,
                    "export_output_exists",
                    Some(&message),
                ));
            }
            parts.push(PlannedPart {
                object,
                target,
                format,
            });
        }
        plan.push(PlannedStream {
            stream,
            directory,
            parts,
        });
    }

    let mut created_files: Vec<PathBuf> = Vec::new();
    let cleanup = |files: &[PathBuf]| {
        for path in files {
            let _ = fs::remove_file(path);
        }
    };

    let mut stream_reports = Vec::with_capacity(plan.len());
    let mut total_parts: u64 = 0;
    let mut total_bytes: u64 = 0;
    let mut total_records: u64 = 0;

    for planned in &plan {
        let mut stream_parts: u64 = 0;
        let mut stream_bytes: u64 = 0;
        let mut stream_records: u64 = 0;
        let mut written_paths: Vec<String> = Vec::with_capacity(planned.parts.len());

        for part in &planned.parts {
            let bytes = match read_verified_part(store, part.object, args, json) {
                Ok(bytes) => bytes,
                Err(exit) => {
                    cleanup(&created_files);
                    return Err(exit);
                }
            };
            if let Err(error) = fs::create_dir_all(&planned.directory) {
                cleanup(&created_files);
                let message = format!(
                    "Could not create directory {}: {error}.",
                    planned.directory.display()
                );
                return Err(emit_error(
                    args,
                    json,
                    EXIT_FAILURE,
                    "export_output_failed",
                    Some(&message),
                ));
            }
            let mut file = match OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&part.target)
            {
                Ok(file) => file,
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                    cleanup(&created_files);
                    let message = format!(
                        "Refusing to overwrite existing file {}.",
                        part.target.display()
                    );
                    return Err(emit_error(
                        args,
                        json,
                        EXIT_NOT_STARTED,
                        "export_output_exists",
                        Some(&message),
                    ));
                }
                Err(error) => {
                    cleanup(&created_files);
                    let message =
                        format!("Could not create file {}: {error}.", part.target.display());
                    return Err(emit_error(
                        args,
                        json,
                        EXIT_FAILURE,
                        "export_output_failed",
                        Some(&message),
                    ));
                }
            };
            created_files.push(part.target.clone());
            if let Err(error) = file.write_all(&bytes).and_then(|()| file.flush()) {
                cleanup(&created_files);
                let message = format!("Could not write file {}: {error}.", part.target.display());
                return Err(emit_error(
                    args,
                    json,
                    EXIT_FAILURE,
                    "export_output_failed",
                    Some(&message),
                ));
            }
            stream_parts += 1;
            stream_bytes = stream_bytes.saturating_add(bytes.len() as u64);
            stream_records = stream_records.saturating_add(part.object.records);
            written_paths.push(part.target.display().to_string());
        }

        total_parts += stream_parts;
        total_bytes = total_bytes.saturating_add(stream_bytes);
        total_records = total_records.saturating_add(stream_records);
        let stream_format = planned
            .parts
            .first()
            .map_or(destination.format, |part| part.format);
        stream_reports.push(serde_json::json!({
            "stream": planned.stream.label,
            "stream_key": planned.stream.key,
            "directory": planned.directory.display().to_string(),
            "format": format_extension(stream_format),
            "parts": stream_parts,
            "bytes": stream_bytes,
            "records": stream_records,
            "files": written_paths,
        }));
    }

    if json {
        println!(
            "{}",
            serde_json::json!({
                "out": out.display().to_string(),
                "streams": stream_reports,
                "totals": {
                    "streams": plan.len(),
                    "parts": total_parts,
                    "bytes": total_bytes,
                    "records": total_records,
                },
            })
        );
    } else {
        for report in &stream_reports {
            println!(
                "Stream {}: {} part(s), {} bytes, {} record(s) -> {}",
                report["stream"].as_str().unwrap_or_default(),
                report["parts"],
                report["bytes"],
                report["records"],
                report["directory"].as_str().unwrap_or_default(),
            );
        }
        println!(
            "Exported {} stream(s), {} part(s), {} bytes, {} record(s) to {}.",
            plan.len(),
            total_parts,
            total_bytes,
            total_records,
            out.display(),
        );
    }

    Ok(ExitCode::from(EXIT_SUCCESS))
}

#[cfg(any(feature = "local", feature = "gcs"))]
fn resolve_schema_document<S: CommitControlPort>(
    store: &mut S,
    loaded: &runnel_core::ValidatedConfiguration,
    stream: &SelectedStream,
    args: &ExportArgs,
    json: bool,
) -> Result<serde_json::Value, Exit> {
    if let Some(document) = read_schema_document(
        store,
        &loaded.pipeline_id,
        &stream.view.identity.schema,
        READ_TIMEOUT,
    )
    .map_err(|error| {
        emit_error(
            args,
            json,
            EXIT_FAILURE,
            operator_commit_error(&error),
            None,
        )
    })? {
        return Ok(document);
    }
    for descriptor in loaded.plan.selected_stream_descriptors() {
        if descriptor.stream_key == stream.key
            && let Some(mapper) = loaded.plan.mapper_of(descriptor.source_index)
            && mapper.identity() == stream.view.identity
        {
            return Ok(mapper.identity_document().clone());
        }
    }
    let message = format!(
        "Committed schema document for stream '{}' was not found in the store.",
        stream.label
    );
    Err(emit_error(
        args,
        json,
        EXIT_FAILURE,
        "export_schema_unavailable",
        Some(&message),
    ))
}

#[cfg(any(feature = "local", feature = "gcs"))]
fn export_to_jsonl<S: CommitControlPort>(
    store: &mut S,
    loaded: &runnel_core::ValidatedConfiguration,
    destination: &DestinationConfig,
    selected: &[SelectedStream],
    max_records: usize,
    args: &ExportArgs,
    json: bool,
) -> Result<ExitCode, Exit> {
    let mut stdout = BufWriter::new(io::stdout().lock());
    let mut emitted: usize = 0;

    'streams: for stream in selected {
        if emitted >= max_records {
            break;
        }
        if stream.objects.is_empty() {
            continue;
        }
        let schema_document = resolve_schema_document(store, loaded, stream, args, json)?;
        for object in &stream.objects {
            if emitted >= max_records {
                break 'streams;
            }
            let bytes = read_verified_part(store, object, args, json)?;
            if object.records > MAX_OBJECT_RECORDS as u64 {
                return Err(emit_error(
                    args,
                    json,
                    EXIT_FAILURE,
                    "export_decode_failed",
                    Some("A committed part exceeds the single-object record limit."),
                ));
            }
            let format = part_format(&object.path, destination.format);
            let object_max_records = usize::try_from(object.records)
                .unwrap_or(MAX_OBJECT_RECORDS)
                .clamp(1, MAX_OBJECT_RECORDS);
            let remaining = max_records - emitted;
            let batch_size = remaining.min(JSONL_BATCH_SIZE);
            let mut decoded_in_object: u64 = 0;
            let mut reached_limit = false;
            let mut write_failed = false;

            let decode = runnel_formats::decode_committed_records_batched(
                format,
                &bytes,
                &schema_document,
                &stream.view.identity,
                MAX_OBJECT_BYTES,
                object_max_records,
                EXPORT_MEMORY_BUDGET_BYTES,
                batch_size,
                |batch| {
                    for record in batch {
                        decoded_in_object += 1;
                        if emitted < max_records {
                            if serde_json::to_writer(&mut stdout, record).is_err()
                                || writeln!(&mut stdout).is_err()
                            {
                                write_failed = true;
                                return Err(ExecutionError::Sink);
                            }
                            emitted += 1;
                            if emitted == max_records {
                                reached_limit = true;
                                return Err(ExecutionError::Cancelled);
                            }
                        }
                    }
                    Ok(())
                },
            );

            match decode {
                Ok(()) => {
                    if decoded_in_object != object.records {
                        return Err(emit_error(
                            args,
                            json,
                            EXIT_FAILURE,
                            "export_object_corrupt",
                            Some(
                                "Decoded row count disagreed with the committed part's declared count.",
                            ),
                        ));
                    }
                }
                Err(ExecutionError::Cancelled) if reached_limit => {
                    break 'streams;
                }
                Err(_) if write_failed => {
                    return Err(emit_error(
                        args,
                        json,
                        EXIT_FAILURE,
                        "export_output_failed",
                        Some("Could not write JSON Lines to standard output."),
                    ));
                }
                Err(_) => {
                    return Err(emit_error(
                        args,
                        json,
                        EXIT_FAILURE,
                        "export_decode_failed",
                        Some("A committed part could not be decoded against its committed schema."),
                    ));
                }
            }
        }
    }

    if stdout.flush().is_err() {
        return Err(emit_error(
            args,
            json,
            EXIT_FAILURE,
            "export_output_failed",
            Some("Could not flush standard output."),
        ));
    }

    Ok(ExitCode::from(EXIT_SUCCESS))
}
