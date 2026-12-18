//! `runnel state show`: the committed state of every stream of a pipeline, read from its commit
//! pointer. It reads and writes nothing else, and it takes no lease.
use runnel_runtime::exit::{EXIT_NOT_STARTED, EXIT_SUCCESS};
use std::{path::PathBuf, process::ExitCode, time::Duration};

use super::status::{missing_pointer, open_read_only, print_failure, status_error};

#[derive(clap::Args)]
pub(crate) struct ShowStateArgs {
    /// The Pipeline document whose destination holds the commit pointer.
    #[arg(long)]
    pipeline: PathBuf,
    /// Leave out the cursor values: show each cursor's kind, mode and partition count only.
    #[arg(long)]
    redact_cursors: bool,
    #[arg(long)]
    json: bool,
}

pub(crate) fn show_state(args: ShowStateArgs) -> ExitCode {
    if super::cancellation::HistoryCancellation::install().is_err() {
        let value = serde_json::json!({"code": "RNL-STATUS-UNAVAILABLE"});
        return print_failure(args.json, EXIT_NOT_STARTED, &value);
    }
    let cancellation = super::cancellation::HistoryCancellation;
    let (exit_code, value) = match open_read_only(&args.pipeline) {
        Err(refusal) => refusal,
        Ok((loaded, mut control)) => {
            let location = control.location().to_owned();
            state_of_existing(
                &mut control,
                &location,
                &loaded.pipeline_id,
                args.redact_cursors,
                &cancellation,
            )
        }
    };
    if exit_code != EXIT_SUCCESS {
        return print_failure(args.json, exit_code, &value);
    }
    if args.json {
        println!(
            "{}",
            serde_json::to_string(&value).expect("state serializes")
        );
    } else {
        for line in state_lines(&value) {
            println!("{line}");
        }
    }
    ExitCode::from(EXIT_SUCCESS)
}

/// The committed state of a pipeline that must already exist under `location`, as JSON and an
/// exit code. Cursor values are removed first when `redact` is set, so they never reach the value.
fn state_of_existing(
    control: &mut impl runnel_core::commit::CommitControlPort,
    location: &str,
    pipeline_id: &str,
    redact: bool,
    cancellation: &impl runnel_core::execution::CancellationPort,
) -> (u8, serde_json::Value) {
    if let Err(message) = crate::register_destinations() {
        return (
            EXIT_NOT_STARTED,
            serde_json::json!({"code": crate::ADAPTER_REGISTRATION_FAILED, "message": message}),
        );
    }
    // A pointer read, and an archive read for a stream the inline history does not name.
    let mut history =
        runnel_core::commit::HistoryReadContext::new(Duration::from_secs(60), Some(cancellation));
    match runnel_core::commit::inspect_pipeline_state(
        control,
        pipeline_id,
        Duration::from_secs(10),
        &mut history,
    ) {
        Ok(Some(mut view)) => {
            if redact {
                view.redact_cursor_values();
            }
            (
                EXIT_SUCCESS,
                serde_json::to_value(&view).expect("state view serializes"),
            )
        }
        Ok(None) => missing_pointer(pipeline_id, location),
        Err(error) => status_error(error),
    }
}

/// The first twelve characters of a digest: enough to tell two identities apart in text.
fn short(digest: Option<&serde_json::Value>) -> &str {
    let text = digest.and_then(serde_json::Value::as_str).unwrap_or("-");
    text.get(..12).unwrap_or(text)
}

/// A text field of a serialized object; empty when the object lacks it.
fn text<'a>(object: &'a serde_json::Map<String, serde_json::Value>, key: &str) -> &'a str {
    object
        .get(key)
        .and_then(serde_json::Value::as_str)
        .unwrap_or_default()
}

/// A boolean field of a serialized object; false when the object lacks it.
fn flag(object: &serde_json::Map<String, serde_json::Value>, key: &str) -> bool {
    object.get(key).and_then(serde_json::Value::as_bool) == Some(true)
}

/// The line for the cursor a changed cursor replaced: its kind, manifest and definition, and its
/// value unless it was hidden, partitioned, or too large to keep.
fn previous_cursor_line(previous: &serde_json::Map<String, serde_json::Value>) -> String {
    let what = if flag(previous, "redacted") {
        "value hidden by --redact-cursors".to_owned()
    } else if !flag(previous, "value_kept") {
        "value not kept: it was too large".to_owned()
    } else if let Some(partitions) = previous
        .get("partitions")
        .and_then(serde_json::Value::as_u64)
    {
        format!("{partitions} partition cursor(s); --json shows the values")
    } else {
        format!(
            "value {}",
            previous.get("value").unwrap_or(&serde_json::Value::Null)
        )
    };
    format!(
        "  Previous cursor (kept when the cursor changed): {}, manifest {}, definition {}; {what}",
        text(previous, "kind"),
        text(previous, "manifest_version"),
        text(previous, "definition"),
    )
}

/// The text of a state view: a header, the run that holds the lease, then each stream.
fn state_lines(value: &serde_json::Value) -> Vec<String> {
    let streams = value["streams"].as_array().map_or(&[][..], Vec::as_slice);
    let mut lines = vec![format!(
        "State of {} (pointer generation {}, schema version {}): {} stream(s)",
        value["pipeline_id"].as_str().unwrap_or_default(),
        value["pointer_generation"],
        value["pointer_schema_version"],
        streams.len()
    )];
    if let Some(active) = value["active_run"].as_object() {
        lines.push(format!(
            "Running now: {} since {}",
            active
                .get("run_id")
                .and_then(serde_json::Value::as_str)
                .unwrap_or_default(),
            active
                .get("started_at")
                .and_then(serde_json::Value::as_str)
                .unwrap_or("-"),
        ));
    }
    for stream in streams {
        lines.push(format!(
            "Stream {}",
            stream["stream"].as_str().unwrap_or_default()
        ));
        match stream["last_commit"].as_object() {
            Some(commit) => lines.push(format!(
                "  Last committed run: {} (attempt {}, {} write, {} read{})",
                text(commit, "run_id"),
                text(commit, "attempt_id"),
                text(commit, "write_mode"),
                text(commit, "source_mode"),
                commit
                    .get("repair_id")
                    .and_then(serde_json::Value::as_str)
                    .map(|id| format!(", repair {id}"))
                    .unwrap_or_default(),
            )),
            None => lines.push("  Last committed run: none".to_owned()),
        }
        match stream["output"].as_object() {
            Some(output) => {
                let table = output
                    .get("table")
                    .and_then(serde_json::Value::as_str)
                    .map(|table| format!(", table {table}"))
                    .unwrap_or_default();
                let reset = if flag(output, "identity_reset") {
                    ", identity released by a state reset"
                } else {
                    ""
                };
                lines.push(format!(
                    "  Output schema {}, format {}{table}{reset}",
                    short(output.get("schema")),
                    short(output.get("format")),
                ));
            }
            None => lines.push("  Output: no committed view".to_owned()),
        }
        match stream["cursor"].as_object() {
            Some(cursor) => {
                let what = if flag(cursor, "redacted") {
                    "value hidden by --redact-cursors".to_owned()
                } else if let Some(partitions) =
                    cursor.get("partitions").and_then(serde_json::Value::as_u64)
                {
                    format!("{partitions} partition cursor(s); --json shows the values")
                } else {
                    format!(
                        "value {}",
                        cursor.get("value").unwrap_or(&serde_json::Value::Null)
                    )
                };
                lines.push(format!(
                    "  Cursor: {}, saved by a {} run under manifest {}; {what}",
                    text(cursor, "kind"),
                    text(cursor, "sync_mode"),
                    text(cursor, "manifest_version"),
                ));
                if let Some(previous) = cursor
                    .get("previous")
                    .and_then(serde_json::Value::as_object)
                {
                    lines.push(previous_cursor_line(previous));
                }
            }
            None => lines.push("  Cursor: none".to_owned()),
        }
    }
    lines
}

#[cfg(test)]
#[path = "../../tests/unit/commands/state_show/tests.rs"]
mod tests;
