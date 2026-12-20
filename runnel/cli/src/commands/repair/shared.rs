//! What the four repair commands share: refusals, the pipeline a command was given, the control
//! store behind the destination's port, and the arguments of `repair run` that `plan` prints.
use std::path::PathBuf;
use std::time::Duration;

use chrono::{DateTime, SecondsFormat, Utc};
use runnel_core::ValidatedConfiguration;
use runnel_core::commit::RepairDedup;
use runnel_core::destinations::{
    ControlAccess, ControlHandle, ControlOpenError, ControlRequest, DestinationRuntime,
    REPAIR_DESTINATION_UNSUPPORTED,
};
use runnel_runtime::exit::EXIT_NOT_STARTED;
use runnel_runtime::result::Console;
use serde_json::{Value, json};

use crate::commands::open::OpenFailure;

/// How long one read of the commit pointer may take.
pub(super) const READ_TIMEOUT: Duration = Duration::from_secs(10);

/// How often a chain of repair runs looks again while it waits for a live run it yielded to.
pub(super) const YIELD_POLL: Duration = Duration::from_secs(2);

/// An instant as RFC 3339 in UTC, the form every repair output prints.
pub(super) fn rfc(at: DateTime<Utc>) -> String {
    at.to_rfc3339_opts(SecondsFormat::AutoSi, true)
}

/// `argument` as a shell word: bare when it needs no quoting, else in single quotes.
pub(super) fn quote(argument: &str) -> String {
    let plain = !argument.is_empty()
        && argument
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || "_./:@%+=,-".contains(c));
    if plain {
        argument.to_owned()
    } else {
        format!("'{}'", argument.replace('\'', "'\\''"))
    }
}

/// Print a refusal and return `2`: the command could not start. Text prints `CODE: detail`, JSON
/// one object with `code` and `message` on standard error.
pub(super) fn refuse(console: &mut dyn Console, json: bool, code: &str, detail: &str) -> u8 {
    if json {
        let mut value = json!({ "code": code });
        if !detail.is_empty() {
            value["message"] = json!(detail);
        }
        console.err(&value.to_string());
    } else if detail.is_empty() {
        console.err(code);
    } else {
        console.err(&format!("{code}: {detail}"));
    }
    EXIT_NOT_STARTED
}

/// Print why the load stopped and return `2`.
pub(super) fn open_failed(console: &mut dyn Console, json: bool, failure: OpenFailure) -> u8 {
    match failure {
        OpenFailure::Start { code, details } => {
            runnel_runtime::result::start_failed(console, json, None, None, &code, details)
        }
        OpenFailure::Resources(resources) => {
            runnel_runtime::result::resources_invalid(console, json, &resources)
        }
        OpenFailure::Refused { code, detail } => refuse(console, json, code, &detail),
    }
}

/// The pipeline file a command works from: a selector is resolved and a remote document is
/// snapshotted, as `runnel run` does. The returned snapshot keeps the local copy alive.
pub(super) fn snapshot_pipeline(
    pipeline: &mut Option<PathBuf>,
) -> Result<
    Option<crate::commands::config_snapshot::Snapshot>,
    crate::commands::config_snapshot::Refusal,
> {
    if let Some(path) = pipeline.as_deref() {
        *pipeline = Some(crate::commands::config_dir::resolve_pipeline(path));
    }
    let snapshot = pipeline
        .as_deref()
        .map(crate::commands::config_snapshot::load)
        .transpose()?
        .flatten();
    if let Some(snapshot) = &snapshot {
        *pipeline = Some(snapshot.pipeline.clone());
    }
    Ok(snapshot)
}

/// The store the destination keeps its commit state in, opened through the destination contract
/// that `status` and `state` use, or the code that says it takes no part in a repair or has no
/// commit pointer yet. Nothing is read here.
///
/// `plan` and `list` ask for [`ControlAccess::ReadOnly`]; `abandon` and `run` write the pointer
/// and ask for [`ControlAccess::ReadWrite`], which creates nothing.
pub(super) fn open_store(
    runtime: &dyn DestinationRuntime,
    loaded: &ValidatedConfiguration,
    access: ControlAccess,
) -> Result<ControlHandle, &'static str> {
    manifest_allows_repair(&loaded.destination_type, None)?;
    runtime.repair_support(loaded)?;
    let mut secrets = runnel_runtime::composition::LazySecrets::default();
    match runnel_core::destinations::open_control(ControlRequest {
        loaded,
        secrets: &mut secrets,
        configured_bucket: std::env::var(runnel_core::product::env::CONTROL_BUCKET).ok(),
        access,
    }) {
        Ok(Some(store)) => Ok(store),
        Ok(None) => Err("pipeline_not_found"),
        Err(ControlOpenError::Unsupported) => Err(REPAIR_DESTINATION_UNSUPPORTED),
        Err(ControlOpenError::Invalid(code)) => Err(code),
        Err(ControlOpenError::Unavailable) => Err("storage_failed"),
    }
}

/// The sentence that goes with a refusal of [`open_store`]: the destination's type for a destination
/// that takes no part in a repair, nothing for the other codes.
pub(super) fn open_refusal_detail(code: &str, loaded: &ValidatedConfiguration) -> String {
    if code == REPAIR_DESTINATION_UNSUPPORTED || code == "RNL-REPAIR-WRITE-MODE-UNSUPPORTED" {
        crate::commands::open::repair_refusal_detail(code, &loaded.destination_type)
    } else {
        String::new()
    }
}

/// The arguments of `repair run` that name one repair, as `plan` resolves them.
pub(super) struct RunArguments {
    pub pipeline: String,
    pub stream: String,
    pub from: DateTime<Utc>,
    pub to: DateTime<Utc>,
    pub dedup: RepairDedup,
    pub step: String,
    pub allow_before_start_date: bool,
    /// The API sends no window bound the repair could rely on: each partition is read to the
    /// present in one window and keeps the rows of the range.
    pub client_side_range: bool,
}

impl RunArguments {
    /// The `run_arguments` object of the JSON output.
    pub(super) fn value(&self) -> Value {
        let mut value = json!({
            "pipeline": self.pipeline,
            "stream": self.stream,
            "from": rfc(self.from),
            "to": rfc(self.to),
            "step": self.step,
            "allow_before_start_date": self.allow_before_start_date,
        });
        // A stream that merges by its own rule takes no `--dedup`, and the arguments leave it out.
        if self.dedup != RepairDedup::Merge {
            value["dedup"] = json!(self.dedup.as_str());
        }
        // Named only when the repair needs it, so a plan that does not is unchanged.
        if self.client_side_range {
            value["client_side_range"] = json!(true);
        }
        value
    }

    /// The command that runs this repair, ready to copy.
    pub(super) fn command(&self) -> String {
        let dedup = if self.dedup == RepairDedup::Merge {
            String::new()
        } else {
            format!(" --dedup {}", self.dedup.as_str())
        };
        let mut line = format!(
            "runnel repair run --pipeline {} --stream {} \\\n    --from {} --to {}{} --step {}",
            quote(&self.pipeline),
            quote(&self.stream),
            rfc(self.from),
            rfc(self.to),
            dedup,
            quote(&self.step),
        );
        if self.allow_before_start_date {
            line.push_str(" --allow-before-start-date");
        }
        if self.client_side_range {
            line.push_str(" --client-side-range");
        }
        line
    }
}

/// Whether the destination type's manifest declares a repair, and, when `dedup` is given, that
/// deduplication mode: the refusal code otherwise. The manifest is read before the destination's
/// runtime is asked anything.
pub(super) fn manifest_allows_repair(
    destination_type: &str,
    dedup: Option<RepairDedup>,
) -> Result<(), &'static str> {
    let Some(declared) = runnel_core::destinations::repair_dedup_declared(destination_type) else {
        return Err(REPAIR_DESTINATION_UNSUPPORTED);
    };
    match dedup {
        Some(dedup) if !declared.iter().any(|mode| mode == dedup.as_str()) => {
            Err(REPAIR_DESTINATION_UNSUPPORTED)
        }
        _ => Ok(()),
    }
}

/// The destination's answer to whether a repair of `dedup` can be written for this stream.
pub(super) fn dedup_supported(
    runtime: &dyn DestinationRuntime,
    loaded: &ValidatedConfiguration,
    dedup: RepairDedup,
    cursor_field: &str,
    primary_key: &[Vec<String>],
) -> Result<(), &'static str> {
    // A stream that merges by its own rule has no row filter for the manifest to declare.
    manifest_allows_repair(
        &loaded.destination_type,
        (dedup != RepairDedup::Merge).then_some(dedup),
    )?;
    runtime.repair_dedup_support(loaded, dedup, cursor_field, primary_key)
}

/// Whether the table's cursor column holds every bound of the repair's windows, for the repairs that
/// replace a period by those bounds (`--dedup replace`): the refusal otherwise. `plan` and `run` call it
/// before they claim, request or write anything, so both refuse the same range.
///
/// A repair that is already complete answers without a run and is not checked; a repair that only
/// compares keys deletes nothing by period and is not checked either.
pub(super) fn bounds_supported(
    runtime: &dyn DestinationRuntime,
    loaded: &ValidatedConfiguration,
    resolution: &runnel_core::execution::RepairResolution,
) -> Result<(), runnel_core::execution::RepairRefusal> {
    if resolution.dedup != RepairDedup::Replace
        || matches!(
            resolution.disposition,
            runnel_core::execution::RepairDisposition::Complete { .. }
        )
    {
        return Ok(());
    }
    match runtime.repair_cursor_column(loaded, resolution.cursor_field()) {
        Some(column) => resolution.check_bounds_representable(&column),
        None => Ok(()),
    }
}

/// The `--dedup` a repair takes when the flag is left out, and why: an `append_deduped` stream
/// merges by its own rule (`Merge`, which is no value of the flag), a stream with a primary key
/// skips the rows its folder already holds, and a stream without one replaces its period.
pub(super) fn default_dedup(
    write_mode: runnel_core::commit::WriteMode,
    no_primary_key: bool,
) -> (RepairDedup, &'static str) {
    if write_mode == runnel_core::commit::WriteMode::AppendDeduped {
        (RepairDedup::Merge, "write_mode_append_deduped")
    } else if no_primary_key {
        (RepairDedup::Replace, "no_primary_key")
    } else {
        (RepairDedup::SkipExisting, "primary_key")
    }
}

/// The sentence that goes with a refusal of `repair_dedup_support`.
pub(super) fn dedup_refusal_detail(code: &str, dedup: RepairDedup) -> String {
    match code {
        "RNL-REPAIR-CURSOR-COLUMN-TYPE" => format!(
            "--dedup {} replaces the rows of each window by the cursor column, and the table's cursor column is not a date or a timestamp; use --dedup skip_existing or --dedup when_changed on a stream with a primary key",
            dedup.as_str()
        ),
        "RNL-REPAIR-KEY-COLUMN" => format!(
            "--dedup {} compares the primary key in the table, and a key path is not a declared column of it; use --dedup replace",
            dedup.as_str()
        ),
        REPAIR_DESTINATION_UNSUPPORTED => format!(
            "this destination type does not take --dedup {} in a repair; its manifest names the modes it takes",
            dedup.as_str()
        ),
        _ => String::new(),
    }
}
