//! `runnel-ops gc` for a local destination. It collects the staged objects under
//! `_runnel/staging/<connection>/` that no committed view or history references and that no live
//! run owns (`LocalObjectStore::collect_staging_garbage`), and with `--files` also the landed raw
//! files under `<path>/raw/<raw_path>/_files/<raw_name>/` that no committed row references
//! (`runnel_local::files_gc`). Without `--delete` both are only listed.
use runnel_runtime::exit::operator_commit_error;
use runnel_runtime::exit::{EXIT_FAILURE, EXIT_SUCCESS, Exit};
use std::{process::ExitCode, time::Duration};

use runnel_core::commit::{CommitControlPort, CommitError, StagedListing, pointer_path};
use runnel_local::files_gc::{
    LocalFile, LocalFileStream, LocalFilesGarbage, LocalFilesGcOptions, LocalFilesTarget,
};
use runnel_local::{LocalObjectStore, LocalStagingGarbage, LocalStagingGcOptions};

use super::{GcArgs, fail};

const POINTER_READ_TIMEOUT: Duration = Duration::from_secs(30);
const SECONDS_PER_HOUR: u64 = 3600;
const CONNECTION_NOT_FOUND: &str = "connection_not_found";

/// The object names the file columns of one committed part reference; an unreadable part is an error.
fn file_paths(name: &str, bytes: &[u8]) -> Result<Vec<String>, ()> {
    runnel_formats::file_reference_values(name, bytes).map_err(|_| ())
}

fn code_of(error: &CommitError) -> &'static str {
    operator_commit_error(error)
}

pub(super) fn gc_local(
    args: &GcArgs,
    loaded: &runnel_core::ValidatedConfiguration,
) -> Result<ExitCode, Exit> {
    let root = loaded
        .plan
        .destination()
        .map(|destination| std::path::PathBuf::from(&destination.bucket))
        .ok_or_else(|| fail(args.json, "RNL-CONFIGURATION-INVALID"))?;
    let file_streams = if args.files {
        let streams = loaded
            .file_raw_names()
            .into_iter()
            .map(|(key, dir)| LocalFileStream { key, dir })
            .collect::<Vec<_>>();
        if streams.is_empty() {
            return Err(fail(args.json, "files_not_configured"));
        }
        streams
    } else {
        Vec::new()
    };
    if crate::cancellation::HistoryCancellation::install().is_err() {
        return Err(fail(args.json, "gc_unavailable"));
    }
    let not_found = || {
        eprintln!(
            "{CONNECTION_NOT_FOUND}: no commit pointer for this connection under {}; check the destination path",
            root.display()
        );
        fail(args.json, CONNECTION_NOT_FOUND)
    };
    // A listing only reads. A deletion needs a store opened for writing, and neither creates
    // anything in a directory that holds no store.
    let mut store = if args.delete {
        LocalObjectStore::open_existing_writable(root.clone())
            .map_err(|error| fail(args.json, code_of(&error)))?
            .ok_or_else(not_found)?
    } else {
        LocalObjectStore::open_existing(root.clone())
            .map_err(|error| fail(args.json, code_of(&error)))?
    };
    // Collecting for a connection this directory does not hold would find nothing to keep.
    match store.read(&pointer_path(&loaded.connection_id), POINTER_READ_TIMEOUT) {
        Ok(Some(_)) => {}
        Ok(None) => return Err(not_found()),
        Err(error) => return Err(fail(args.json, code_of(&error))),
    }
    let now = chrono::Utc::now();
    let min_age = Duration::from_secs(args.min_age_hours * SECONDS_PER_HOUR);
    let timeout = Duration::from_secs(args.timeout_seconds);
    let staging = match store.collect_staging_garbage(
        &loaded.connection_id,
        now,
        &LocalStagingGcOptions {
            min_age,
            delete: args.delete,
            timeout,
            max_listed_objects: args.max_objects,
            cancellation: Some(&crate::cancellation::HistoryCancellation),
        },
    ) {
        Ok(report) => report,
        Err(error) => {
            if error == CommitError::ConcurrentModification {
                eprintln!(
                    "the connection published or resumed a run while collection read its commit pointer; nothing was deleted. Run the command again."
                );
            }
            return Err(fail(args.json, code_of(&error)));
        }
    };
    let files = if args.files {
        let selected = loaded.raw_names().into_keys().collect::<Vec<_>>();
        let raw_path = loaded.raw_path();
        let options = LocalFilesGcOptions {
            min_age,
            delete: args.delete,
            timeout,
            max_listed_files: args.max_objects,
            cancellation: Some(&crate::cancellation::HistoryCancellation),
            read_paths: &file_paths,
        };
        let target = LocalFilesTarget {
            connection_id: &loaded.connection_id,
            raw_path: &raw_path,
            file_streams: &file_streams,
            selected_keys: &selected,
        };
        Some(
            store
                .collect_file_garbage(target, now, &options)
                .map_err(|error| fail(args.json, code_of(&error)))?,
        )
    } else {
        None
    };
    let stopped = |diagnostic: Option<runnel_core::commit::HistoryReadDiagnostic>| {
        diagnostic.map(|diagnostic| operator_commit_error(&CommitError::HistoryRead(diagnostic)))
    };
    let staging_stopped = stopped(staging.stopped);
    let files_stopped = files.as_ref().and_then(|report| stopped(report.stopped));
    print_report(
        args.json,
        &root,
        &Report {
            staging: &staging,
            staging_stopped,
            files: files.as_ref(),
            files_stopped,
        },
    );
    let failed = !staging.failed.is_empty()
        || staging_stopped.is_some()
        || files_stopped.is_some()
        || files
            .as_ref()
            .is_some_and(|report| !report.failed.is_empty());
    Ok(if failed {
        ExitCode::from(EXIT_FAILURE)
    } else {
        ExitCode::from(EXIT_SUCCESS)
    })
}

/// What one collection did, with the reason class of an early stop of each part.
struct Report<'a> {
    staging: &'a LocalStagingGarbage,
    staging_stopped: Option<&'static str>,
    files: Option<&'a LocalFilesGarbage>,
    files_stopped: Option<&'static str>,
}

fn listed_objects(objects: &[StagedListing]) -> Vec<serde_json::Value> {
    objects
        .iter()
        .map(|object| {
            serde_json::json!({
                "path": object.path,
                "generation": object.generation,
                "updated_at": object.updated_at.to_rfc3339(),
            })
        })
        .collect()
}

fn listed(files: &[LocalFile]) -> Vec<serde_json::Value> {
    files
        .iter()
        .map(|file| {
            serde_json::json!({
                "path": file.path.display().to_string(),
                "bytes": file.bytes,
                "modified": file.modified.to_rfc3339(),
            })
        })
        .collect()
}

fn print_report(json: bool, root: &std::path::Path, report: &Report<'_>) {
    let staging = report.staging;
    if json {
        println!(
            "{}",
            serde_json::json!({
                "path": root.display().to_string(),
                "staging": {
                    "listed": staging.listed,
                    "found": listed_objects(&staging.found),
                    "deleted": listed_objects(&staging.deleted),
                    "skipped": listed_objects(&staging.skipped),
                    "failed": listed_objects(&staging.failed),
                    "not_attempted": listed_objects(&staging.not_attempted),
                    "stopped": report.staging_stopped,
                },
                "files": report.files.map(|files| serde_json::json!({
                    "listed": files.listed,
                    "found": listed(&files.found),
                    "deleted": listed(&files.deleted),
                    "skipped": listed(&files.skipped),
                    "failed": listed(&files.failed),
                    "not_attempted": listed(&files.not_attempted),
                    "stopped": report.files_stopped,
                })),
            })
        );
        return;
    }
    for (label, objects) in [
        ("unreferenced staged object", &staging.found),
        ("deleted staged object", &staging.deleted),
        ("skipped staged object", &staging.skipped),
        ("failed staged object", &staging.failed),
        ("staged object not attempted", &staging.not_attempted),
    ] {
        for object in objects {
            println!("{label} {}", object.path);
        }
    }
    println!(
        "{} staged objects listed, {} unreferenced, {} deleted, {} skipped (gone or rewritten), {} failed.",
        staging.listed,
        staging.found.len(),
        staging.deleted.len(),
        staging.skipped.len(),
        staging.failed.len()
    );
    if let Some(code) = report.staging_stopped {
        println!(
            "Stopped before deleting {} staged objects: {code}. Run again to continue.",
            staging.not_attempted.len()
        );
    }
    let Some(files) = report.files else {
        return;
    };
    for (label, items) in [
        ("unreferenced file", &files.found),
        ("deleted file", &files.deleted),
        ("skipped file", &files.skipped),
        ("failed file", &files.failed),
        ("file not attempted", &files.not_attempted),
    ] {
        for file in items {
            println!("{label} {}", file.path.display());
        }
    }
    println!(
        "{} files listed, {} unreferenced, {} deleted, {} skipped (gone or changed), {} failed.",
        files.listed,
        files.found.len(),
        files.deleted.len(),
        files.skipped.len(),
        files.failed.len()
    );
    if let Some(code) = report.files_stopped {
        println!(
            "Stopped before deleting {} files: {code}. Run again to continue.",
            files.not_attempted.len()
        );
    }
}
