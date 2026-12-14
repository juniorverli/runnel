//! `runnel state`: show the committed state of a pipeline, reset the state of one stream, or import a
//! state exported from another format.
use runnel_runtime::exit::{EXIT_NOT_STARTED, EXIT_SUCCESS, Exit};
use std::{borrow::Cow, fs::File, io::Read, path::PathBuf, process::ExitCode};

use clap::Subcommand;
#[cfg(feature = "airbyte-import")]
use runnel_airbyte::state_import::{Envelope, parse_stream_states};
#[cfg(feature = "airbyte-import")]
use runnel_core::execution::StateEnvelope;
use std::time::Duration;
use uuid::Uuid;

#[derive(clap::Args)]
#[command(disable_help_subcommand = true, arg_required_else_help = true)]
pub(crate) struct StateArgs {
    #[command(subcommand)]
    pub(crate) command: StateCommand,
}

#[derive(Subcommand)]
pub(crate) enum StateCommand {
    /// Show the committed state of every stream of a pipeline: cursor, output schema, last committed run.
    Show(super::state_show::ShowStateArgs),
    /// Clear the state of exactly one stream and release its committed identity.
    Reset(ResetStateArgs),
    /// Validate a state exported from another format and import it into a pipeline.
    Import(ImportStateArgs),
}

/// The formats `state import` reads.
#[derive(Clone, clap::ValueEnum)]
enum StateFormat {
    Airbyte,
}

#[derive(clap::Args)]
pub(crate) struct ImportStateArgs {
    /// Format of the state file.
    #[arg(long, value_enum)]
    from: StateFormat,
    /// The exported state, a JSON file.
    #[arg(long)]
    state_file: PathBuf,
    /// Pipeline document; it names its source and destination.
    #[arg(long)]
    pipeline: Option<PathBuf>,
    /// Validate locally without contacting the configured control store.
    #[arg(long)]
    dry_run: bool,
    /// Replace the state that imported streams already have.
    #[arg(long)]
    replace: bool,
    #[arg(long)]
    json: bool,
}

#[derive(clap::Args)]
pub(crate) struct ResetStateArgs {
    /// The Pipeline document whose destination holds the commit pointer.
    #[arg(long)]
    pipeline: PathBuf,
    /// The stream to reset: its name, or `namespace/name` for a stream with a namespace.
    #[arg(long)]
    stream_key: String,
    /// Must exactly match --stream-key to confirm this reset.
    #[arg(long)]
    confirm: Option<String>,
}

pub(crate) fn reset_state(args: ResetStateArgs) -> ExitCode {
    let result = reset_state_with(&args, || {
        use runnel_core::commit::CommitControlPort;
        use runnel_core::destinations::{ControlAccess, ControlOpenError, ControlRequest};

        let loaded = super::load_pipeline(Some(args.pipeline.as_path())).map_err(|failure| {
            let code = runnel_runtime::load::operator_configuration_code(&failure);
            if let Some(diagnostic) = failure.0.iter().find(|diagnostic| diagnostic.code == code) {
                return Cow::Owned(format!("{code}: {}", diagnostic.message));
            }
            Cow::Borrowed(code)
        })?;
        let mut secrets = runnel_runtime::composition::LazySecrets::default();
        let request = ControlRequest {
            loaded: &loaded,
            secrets: &mut secrets,
            configured_bucket: std::env::var("RUNNEL_CONTROL_BUCKET").ok(),
            access: ControlAccess::ReadWrite,
        };
        let mut control = match runnel_core::destinations::open_control(request) {
            Ok(Some(control)) => control,
            Ok(None) => {
                return Err(
                    "pipeline_not_found: no commit pointer in the destination control store".into(),
                );
            }
            Err(ControlOpenError::Unsupported) => {
                return Err(format!(
                    "{} for destination type {}",
                    runnel_core::destinations::OPERATION_UNSUPPORTED,
                    loaded.destination_type
                )
                .into());
            }
            Err(ControlOpenError::Invalid(code)) => return Err(code.into()),
            Err(ControlOpenError::Unavailable) => return Err("storage_failed".into()),
        };
        let pointer = runnel_core::commit::pointer_path(&loaded.pipeline_id);
        match control.read(&pointer, Duration::from_secs(10)) {
            Ok(Some(_)) => {}
            Ok(None) => {
                return Err(
                    "pipeline_not_found: no commit pointer in the destination control store".into(),
                );
            }
            Err(_) => return Err("storage_failed".into()),
        }
        let reset_id = Uuid::new_v4().to_string();
        runnel_core::commit::reset_stream_state(
            &mut control,
            &loaded.pipeline_id,
            &runnel_core::commit::stream_key_of_label(&args.stream_key),
            &reset_id,
            chrono::Utc::now(),
            Duration::from_secs(10),
        )
        .map_err(|error| state_commit_error(&error))
    });
    match result {
        Ok(receipt) => {
            eprintln!(
                "Warning: source data may replay until a complete selected-stream commit advances state."
            );
            for line in reset_report(&receipt) {
                println!("{line}");
            }
            ExitCode::from(EXIT_SUCCESS)
        }
        Err(error) => {
            eprintln!("State reset failed: {error}");
            ExitCode::from(EXIT_NOT_STARTED)
        }
    }
}

/// The lines a reset prints for audit: the receipt, then what the reset cleared for the stream.
fn reset_report(receipt: &runnel_core::commit::StateResetReceipt) -> Vec<String> {
    let yes_no = |value: bool| if value { "yes" } else { "no" };
    let mut lines = vec![format!(
        "Cursor reset committed at pointer generation {} (audit ID: {}).",
        receipt.pointer_generation, receipt.audit.reset_id
    )];
    match &receipt.cleared {
        Some(cleared) => {
            lines.push(format!(
                "Cleared cursor checkpoint: {}.",
                yes_no(cleared.cursor)
            ));
            lines.push(format!(
                "Cleared external table reference: {}.",
                yes_no(cleared.external_table)
            ));
            lines.push(match &cleared.identity {
                Some(identity) => format!(
                    "Released stream identity: schema {}, format {}. The next commit adopts a successor identity only when its columns are unchanged.",
                    identity.schema, identity.format
                ),
                None => "Released stream identity: none (the stream has no committed view).".to_owned(),
            });
        }
        None => lines.push(
            "Reset was already applied under this audit ID; no clearing to report.".to_owned(),
        ),
    }
    lines
}

fn state_import_fail(code: &str) -> Exit {
    eprintln!("State import failed: {code}");
    Exit::code(EXIT_NOT_STARTED)
}

/// This build leaves the importer out: the format is refused before any file is read.
#[cfg(not(feature = "airbyte-import"))]
fn validate_imported_state(
    _format: &StateFormat,
    _plan: &runnel_core::execution::ExecutionPlan,
    _state: &serde_json::Value,
) -> Result<
    (
        std::collections::BTreeMap<usize, serde_json::Value>,
        serde_json::Value,
    ),
    &'static str,
> {
    Err("RNL-TYPE-NOT-COMPILED")
}

#[cfg(feature = "airbyte-import")]
fn validate_imported_state(
    format: &StateFormat,
    plan: &runnel_core::execution::ExecutionPlan,
    state: &serde_json::Value,
) -> Result<
    (
        std::collections::BTreeMap<usize, serde_json::Value>,
        serde_json::Value,
    ),
    &'static str,
> {
    // One format so far; the match makes a second one a compile error here.
    match format {
        StateFormat::Airbyte => {}
    }
    let envelope = match plan.state_envelope() {
        StateEnvelope::Protocol => Envelope::Protocol,
        StateEnvelope::Family => Envelope::Family,
    };
    let imported = parse_stream_states(state, envelope, false)
        .and_then(|inputs| plan.import_stream_states(&inputs, false))
        .map_err(|error| match error {
            runnel_core::execution::ExecutionError::Unsupported => {
                "RNL-STATE-IMPORT-FORMAT-UNSUPPORTED"
            }
            runnel_core::execution::ExecutionError::Response => "RNL-STATE-IMPORT-CURSOR-INVALID",
            _ => "RNL-STATE-IMPORT-EQUIVALENCE-FAILED",
        })?;
    let selected = plan.selected_stream_descriptors();
    let cursors = imported
        .iter()
        .map(|(index, cursor_value)| {
            let partition_count = cursor_value.as_object().map(serde_json::Map::len);
            serde_json::json!({
                "stream_key": selected
                    .iter()
                    .find(|stream| stream.source_index == *index)
                    .map(|stream| stream.stream_key.clone())
                    .unwrap_or_else(|| format!("stream-index-{index}")),
                "cursor_value": cursor_value,
                "partition_count": partition_count,
                "checks": {
                    "descriptor_exists": true,
                    "datetime_cursor": true,
                    "key_matches_cursor_field": true,
                    "value_parses": true
                }
            })
        })
        .collect::<Vec<_>>();
    let source_partition_check_required = plan.imported_state_needs_partition_resolution(&imported);
    Ok((
        imported,
        serde_json::json!({
            "valid":true,
            "source_partition_check_required":source_partition_check_required,
            "cursors":cursors
        }),
    ))
}

pub(crate) fn import_state(args: ImportStateArgs) -> ExitCode {
    match checked_import_state(args) {
        Ok(()) => ExitCode::from(EXIT_SUCCESS),
        Err(exit) => exit.0,
    }
}

fn checked_import_state(args: ImportStateArgs) -> Result<(), Exit> {
    if !cfg!(feature = "airbyte-import") {
        eprintln!(
            "The Airbyte state importer is not compiled into this build. Rebuild with the airbyte-import feature."
        );
        return Err(state_import_fail("RNL-TYPE-NOT-COMPILED"));
    }
    const MAX_STATE_BYTES: u64 = 1_048_576;
    let loaded = super::load_pipeline(args.pipeline.as_deref()).map_err(|failure| {
        if let Some(diagnostic) = failure.0.iter().find(|d| d.code == "RNL-TYPE-NOT-COMPILED") {
            eprintln!("{}", diagnostic.message);
            state_import_fail(diagnostic.code)
        } else {
            state_import_fail("RNL-STATE-IMPORT-CONFIGURATION-INVALID")
        }
    })?;
    // A write needs the destination's control store, so a type whose contract opens none is
    // refused before the state file is read; a dry run writes nothing and is still checked.
    if !args.dry_run && !runnel_core::destinations::supports_control_store(&loaded.destination_type)
    {
        eprintln!(
            "{}",
            runnel_core::diagnostic_registry::with_hint(super::destination_type_refusal(
                &loaded.destination_type
            ))
        );
        return Err(Exit::code(EXIT_NOT_STARTED));
    }
    let mut file = File::open(&args.state_file)
        .map_err(|_| state_import_fail("RNL-STATE-IMPORT-INPUT-INVALID"))?;
    let mut bytes = Vec::new();
    if file
        .by_ref()
        .take(MAX_STATE_BYTES + 1)
        .read_to_end(&mut bytes)
        .is_err()
        || bytes.len() as u64 > MAX_STATE_BYTES
    {
        return Err(state_import_fail("RNL-STATE-IMPORT-INPUT-INVALID"));
    }
    let state: serde_json::Value = serde_json::from_slice(&bytes)
        .map_err(|_| state_import_fail("RNL-STATE-IMPORT-INPUT-INVALID"))?;
    let (imported, report) =
        validate_imported_state(&args.from, &loaded.plan, &state).map_err(state_import_fail)?;
    if args.dry_run {
        if args.json {
            println!("{}", serde_json::to_string_pretty(&report).unwrap());
        } else {
            println!("State is valid for import (dry run; nothing written).");
            if report["source_partition_check_required"] == true {
                println!(
                    "Parent-derived partition membership will be checked against the source before import."
                );
            }
            for cursor in report["cursors"].as_array().unwrap() {
                let stream = runnel_core::commit::stream_label(
                    cursor["stream_key"].as_str().unwrap_or_default(),
                );
                if let Some(partition_count) = cursor["partition_count"].as_u64() {
                    println!("{stream}: {partition_count} partition cursor(s)");
                } else {
                    println!("{stream}: {}", cursor["cursor_value"]);
                }
            }
        }
        return Ok(());
    }

    import_to_control(args, loaded, imported, state)
}

fn import_to_control(
    args: ImportStateArgs,
    mut loaded: runnel_core::ValidatedConfiguration,
    mut imported: std::collections::BTreeMap<usize, serde_json::Value>,
    state: serde_json::Value,
) -> Result<(), Exit> {
    use runnel_core::destinations::{ControlAccess, ControlOpenError, ControlRequest};

    if loaded
        .plan
        .imported_state_needs_partition_resolution(&imported)
    {
        let mut http = super::source_client(super::egress::transport_from_loaded(&loaded))
            .map_err(|_| state_import_fail("RNL-STATE-IMPORT-PARTITION-CHECK-FAILED"))?;
        let mut secrets = super::composition::secrets()
            .map_err(|_| state_import_fail("RNL-SECRET-BACKEND-UNAVAILABLE"))?;
        let mut clock = runnel_core::execution::SystemClock::default();
        let limits = runnel_core::execution::Limits::default();
        loaded = super::load_executable_pipeline_with_ports(
            args.pipeline.as_deref(),
            runnel_core::LoadScope::All,
            &mut http,
            &mut secrets,
            &mut clock,
            &limits,
        )
        .map_err(|_| state_import_fail("RNL-STATE-IMPORT-PARTITION-CHECK-FAILED"))?;
        imported = validate_imported_state(&args.from, &loaded.plan, &state)
            .map_err(state_import_fail)?
            .0;
        loaded
            .plan
            .validate_imported_partitions(
                &imported,
                &mut http,
                &mut secrets,
                &mut clock,
                &mut runnel_core::execution::DiscardSink,
                &loaded.remaining_execution_limits(&limits),
                &loaded.resolver_secret_pins,
            )
            .map_err(|error| {
                state_import_fail(match error {
                    runnel_core::execution::ExecutionError::Configuration => {
                        "RNL-STATE-IMPORT-PARTITION-MISMATCH"
                    }
                    _ => "RNL-STATE-IMPORT-PARTITION-CHECK-FAILED",
                })
            })?;
    }

    let selected = loaded.plan.selected_stream_descriptors();
    let mut cursor_values = std::collections::BTreeMap::new();
    let mut cursor_identities = std::collections::BTreeMap::new();
    for (index, value) in imported {
        let stream = selected
            .iter()
            .find(|stream| stream.source_index == index)
            .ok_or_else(|| state_import_fail("RNL-STATE-IMPORT-EQUIVALENCE-FAILED"))?;
        let identity = loaded
            .plan
            .cursor_identity_of(index)
            .cloned()
            .ok_or_else(|| state_import_fail("RNL-STATE-IMPORT-CURSOR-IDENTITY-MISSING"))?;
        cursor_identities.insert(stream.stream_key.clone(), identity);
        cursor_values.insert(stream.stream_key.clone(), value);
    }
    let configured_bucket = std::env::var("RUNNEL_CONTROL_BUCKET").ok();
    let mut secrets = runnel_runtime::composition::LazySecrets::default();
    let request = ControlRequest {
        loaded: &loaded,
        secrets: &mut secrets,
        configured_bucket,
        access: ControlAccess::CreateOrWrite,
    };
    let mut control = match runnel_core::destinations::open_control(request) {
        Ok(Some(control)) => control,
        Ok(None) => return Err(state_import_fail("storage_failed")),
        Err(ControlOpenError::Unsupported) => {
            eprintln!(
                "{}",
                runnel_core::diagnostic_registry::with_hint(super::destination_type_refusal(
                    &loaded.destination_type
                ))
            );
            return Err(Exit::code(EXIT_NOT_STARTED));
        }
        Err(ControlOpenError::Invalid("control_bucket_invalid" | "control_bucket_required")) => {
            return Err(state_import_fail("RNL-CONFIGURATION-INVALID"));
        }
        Err(ControlOpenError::Invalid(code)) => return Err(state_import_fail(code)),
        Err(ControlOpenError::Unavailable) => return Err(state_import_fail("storage_failed")),
    };
    let import_id = Uuid::new_v4().to_string();
    match runnel_core::commit::import_stream_cursor_states_by_identity(
        &mut control,
        &loaded.pipeline_id,
        &import_id,
        chrono::Utc::now(),
        &cursor_identities,
        &cursor_values,
        args.replace,
        Duration::from_secs(10),
    ) {
        Ok(receipt) => {
            println!(
                "Cursor import committed at pointer generation {} (audit ID: {}).",
                receipt.pointer_generation, receipt.audit.import_id
            );
            Ok(())
        }
        Err(error) => {
            eprintln!("State import failed: {}", state_commit_error(&error));
            Err(Exit::code(EXIT_NOT_STARTED))
        }
    }
}

/// The safe state operation failure: the stable commit-error code, or, for a pipeline
/// whose run state belongs to a destination this build left out, the message
/// naming the missing feature.
fn state_commit_error(error: &runnel_core::commit::CommitError) -> Cow<'static, str> {
    match error {
        runnel_core::commit::CommitError::AdapterNotCompiled(message) => {
            format!("RNL-TYPE-NOT-COMPILED: {message}").into()
        }
        _ => runnel_runtime::exit::operator_commit_error(error).into(),
    }
}

fn reset_state_with(
    args: &ResetStateArgs,
    reset: impl FnOnce() -> Result<runnel_core::commit::StateResetReceipt, Cow<'static, str>>,
) -> Result<runnel_core::commit::StateResetReceipt, Cow<'static, str>> {
    if args.pipeline.as_os_str().is_empty() || args.stream_key.is_empty() {
        return Err("RNL-STATE-RESET-SCOPE-INVALID".into());
    }
    if args.confirm.as_deref() != Some(args.stream_key.as_str()) {
        return Err("RNL-STATE-RESET-CONFIRMATION-REQUIRED".into());
    }
    reset()
}

#[cfg(test)]
#[path = "../../tests/unit/commands/state/tests.rs"]
mod tests;
