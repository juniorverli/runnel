//! `runnel repair list`: the open and complete repairs of a pipeline, with their progress.
use std::process::ExitCode;

use runnel_core::commit::{
    CommitPointer, RepairEntry, RepairStatus, read_pointer_snapshot, safe_commit_error,
    stream_label,
};
use runnel_runtime::exit::EXIT_SUCCESS;
use runnel_runtime::result::{Console, Process};
use serde_json::{Value, json};

use super::PipelineArgs;
use super::shared::{
    READ_TIMEOUT, open_refusal_detail, open_store, refuse, rfc, snapshot_pipeline,
};
use runnel_core::destinations::ControlAccess;

#[derive(clap::Args)]
pub(crate) struct ListArgs {
    #[command(flatten)]
    target: PipelineArgs,
    #[arg(long)]
    json: bool,
}

pub(crate) fn run(args: ListArgs) -> ExitCode {
    ExitCode::from(execute(args, &mut Process))
}

fn execute(mut args: ListArgs, console: &mut dyn Console) -> u8 {
    let json = args.json;
    let _snapshot = match snapshot_pipeline(&mut args.target.pipeline) {
        Ok(snapshot) => snapshot,
        Err(error) => {
            console.err(&format!("runnel repair list configuration: {error}"));
            return runnel_runtime::exit::EXIT_NOT_STARTED;
        }
    };
    // Offline: listing reads the commit pointer and the compiled plan, never the source.
    let loaded = match crate::commands::load_selected_pipeline(args.target.pipeline.as_deref()) {
        Ok(loaded) => loaded,
        Err(failure) => {
            return runnel_runtime::result::start_failed(
                console,
                json,
                None,
                None,
                "configuration_invalid",
                Some(failure),
            );
        }
    };
    let Some(runtime) = runnel_core::destinations::runtime(&loaded.destination_type) else {
        return refuse(console, json, "destination_adapter_unavailable", "");
    };
    let mut store = match open_store(&*runtime, &loaded, ControlAccess::ReadOnly) {
        Ok(store) => store,
        Err(code) => {
            return refuse(console, json, code, &open_refusal_detail(code, &loaded));
        }
    };
    let pointer = match read_pointer_snapshot(&mut store, &loaded.pipeline_id, READ_TIMEOUT) {
        Ok(Some(pointer)) => pointer,
        Ok(None) => return refuse(console, json, "pipeline_not_found", ""),
        Err(error) => return refuse(console, json, safe_commit_error(&error), ""),
    };
    let entries: Vec<&RepairEntry> = pointer
        .repairs
        .as_ref()
        .map(|repairs| repairs.entries.values().collect())
        .unwrap_or_default();
    let active = pointer.active_repair().map(|entry| entry.id.clone());
    let windows_total = |entry: &RepairEntry| {
        loaded
            .plan
            .repair_window_count(&entry.stream, entry.from, entry.to, &entry.last_step)
    };
    if json {
        console.out(
            &list_value(
                &loaded.pipeline_id,
                &pointer,
                &entries,
                active.as_deref(),
                &windows_total,
            )
            .to_string(),
        );
    } else {
        for line in list_lines(
            &loaded.pipeline_id,
            &entries,
            active.as_deref(),
            &windows_total,
        ) {
            console.out(&line);
        }
    }
    EXIT_SUCCESS
}

fn status_text(status: RepairStatus) -> &'static str {
    match status {
        RepairStatus::Open => "open",
        RepairStatus::Complete => "complete",
    }
}

fn list_value(
    pipeline_id: &str,
    _pointer: &CommitPointer,
    entries: &[&RepairEntry],
    active: Option<&str>,
    windows_total: &dyn Fn(&RepairEntry) -> Option<u64>,
) -> Value {
    let repairs = entries
        .iter()
        .map(|entry| {
            // The fields of the state contract's entry, less what only the claim reads.
            let mut item = serde_json::to_value(entry).unwrap_or(Value::Null);
            if let Some(object) = item.as_object_mut() {
                object.remove("key");
                object.remove("live_cursor_at_creation");
                object.insert("stream".to_owned(), json!(stream_label(&entry.stream)));
                object.insert("windows_total".to_owned(), json!(windows_total(entry)));
                object.insert(
                    "active".to_owned(),
                    json!(active == Some(entry.id.as_str())),
                );
            }
            item
        })
        .collect::<Vec<_>>();
    json!({
        "pipeline_id": pipeline_id,
        "active_repair_id": active,
        "repairs": repairs,
    })
}

fn list_lines(
    pipeline_id: &str,
    entries: &[&RepairEntry],
    active: Option<&str>,
    windows_total: &dyn Fn(&RepairEntry) -> Option<u64>,
) -> Vec<String> {
    let mut lines = vec![match active {
        Some(id) => format!(
            "Repairs of {pipeline_id}: {} (running now: {id})",
            entries.len()
        ),
        None => format!("Repairs of {pipeline_id}: {}", entries.len()),
    }];
    for entry in entries {
        let total = windows_total(entry).map_or_else(|| "?".to_owned(), |total| total.to_string());
        lines.push(format!(
            "  {}  {}  {}  {} to {}  done through {}  windows {} of {} (step {})  rows written {}",
            entry.id,
            stream_label(&entry.stream),
            status_text(entry.status),
            rfc(entry.from),
            rfc(entry.to),
            rfc(entry.done_through),
            entry.windows_committed,
            total,
            entry.last_step,
            entry.counts.rows_written,
        ));
        if let Some(progress) = &entry.partition_progress {
            lines.push(format!(
                "      partitions: at {}, through {}",
                progress.partition.get(..12).unwrap_or(&progress.partition),
                rfc(progress.done_through),
            ));
        }
    }
    lines
}
