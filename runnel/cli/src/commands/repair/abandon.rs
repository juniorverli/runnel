//! `runnel repair abandon`: end a repair. Its committed windows stay committed; its range no longer
//! blocks an overlapping repair.
use std::process::ExitCode;

use runnel_core::commit::{
    CommitError, abandon_repair_cleaning, read_pointer_snapshot, safe_commit_error, stream_label,
};
use runnel_runtime::exit::{EXIT_FAILURE, EXIT_RUN_FAILED, EXIT_SUCCESS};
use runnel_runtime::result::{Console, Process};
use serde_json::json;

use super::PipelineArgs;
use super::shared::{
    READ_TIMEOUT, open_refusal_detail, open_store, refuse, rfc, snapshot_pipeline,
};
use runnel_core::destinations::ControlAccess;

#[derive(clap::Args)]
pub(crate) struct AbandonArgs {
    #[command(flatten)]
    target: PipelineArgs,
    /// The repair's ID, as `repair list` prints it.
    id: String,
    #[arg(long)]
    json: bool,
}

pub(crate) fn run(args: AbandonArgs) -> ExitCode {
    ExitCode::from(execute(args, &mut Process))
}

fn execute(mut args: AbandonArgs, console: &mut dyn Console) -> u8 {
    let json = args.json;
    let _snapshot = match snapshot_pipeline(&mut args.target.pipeline) {
        Ok(snapshot) => snapshot,
        Err(error) => {
            console.err(&format!("runnel repair abandon configuration: {error}"));
            return runnel_runtime::exit::EXIT_NOT_STARTED;
        }
    };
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
    let mut store = match open_store(&*runtime, &loaded, ControlAccess::ReadWrite) {
        Ok(store) => store,
        Err(code) => {
            return refuse(console, json, code, &open_refusal_detail(code, &loaded));
        }
    };
    // What the entry held when it was ended, for the report.
    let entry = read_pointer_snapshot(&mut store, &loaded.pipeline_id, READ_TIMEOUT)
        .ok()
        .flatten()
        .and_then(|pointer| pointer.repairs)
        .and_then(|repairs| repairs.entries.get(&args.id).cloned());
    match abandon_repair_cleaning(&mut store, &loaded.pipeline_id, &args.id, READ_TIMEOUT) {
        Ok(abandoned) => {
            let Some(entry) = entry else {
                // The swap landed, so the entry existed; the report has only the ID.
                console.out(&format!("Abandoned repair {}.", args.id));
                return EXIT_SUCCESS;
            };
            if json {
                console.out(
                    &json!({
                        "repair_id": entry.id,
                        "previous_status": match entry.status {
                            runnel_core::commit::RepairStatus::Open => "open",
                            runnel_core::commit::RepairStatus::Complete => "complete",
                        },
                        "done_through": rfc(entry.done_through),
                        "windows_committed": entry.windows_committed,
                        "rows_written": entry.counts.rows_written,
                        "superseded_deleted": abandoned.superseded.deleted,
                        "orphan_parts_deleted": abandoned.orphans.deleted,
                        "cleanup_failed": abandoned.orphans.failed,
                        "run_id": null,
                    })
                    .to_string(),
                );
            } else {
                console.out(&format!(
                    "Abandoned repair {} ({}): {} windows committed, {} rows written. They stay in the view.",
                    entry.id,
                    stream_label(&entry.stream),
                    entry.windows_committed,
                    entry.counts.rows_written
                ));
                let deleted = abandoned.superseded.deleted + abandoned.orphans.deleted;
                if deleted > 0 || abandoned.orphans.failed > 0 {
                    console.out(&format!(
                        "Deleted {} superseded objects and {} staged parts of windows that never committed; {} could not be cleaned up.",
                        abandoned.superseded.deleted, abandoned.orphans.deleted, abandoned.orphans.failed
                    ));
                }
            }
            EXIT_SUCCESS
        }
        Err(error) => {
            let code = safe_commit_error(&error);
            if json {
                console.err(&json!({ "code": code }).to_string());
            } else {
                console.err(code);
            }
            match error {
                CommitError::RepairNotFound => EXIT_FAILURE,
                _ => EXIT_RUN_FAILED,
            }
        }
    }
}
