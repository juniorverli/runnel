//! `runnel-ops gc`: find, and with `--delete` remove, staged GCS or local objects of one pipeline that no
//! committed view or history references (parts of runs that failed or were superseded before
//! publishing them). With `--files` it also collects the pipeline's landed raw files that no
//! committed row references and that were last updated at least seven days ago.
#[cfg(feature = "gcs")]
use runnel_runtime::exit::{EXIT_FAILURE, EXIT_SUCCESS};
use runnel_runtime::exit::{EXIT_NOT_STARTED, Exit};
#[cfg(feature = "gcs")]
use std::time::Duration;
use std::{path::PathBuf, process::ExitCode};

use runnel_core::diagnostic_registry::with_hint;

#[derive(clap::Args)]
pub(crate) struct GcArgs {
    /// The Pipeline document, as `run` takes it: the pipeline ID, bucket and prefix
    /// collected come from it and the documents it links.
    #[arg(long)]
    pipeline: Option<PathBuf>,
    /// Only objects last written at least this many hours ago are considered (1 to 8760).
    #[arg(long, default_value_t = 24)]
    min_age_hours: u64,
    /// The longest the whole collection may take: the listing, the history reads and every
    /// deletion share this one budget (1 to 86400). Interrupting stops it before the next call.
    #[arg(long, default_value_t = 900)]
    timeout_seconds: u64,
    /// The most staged objects one run may list (1 to 5000000); more fails before any
    /// deletion, because the unused ones could not be told apart. Each listing costs about
    /// 250 bytes of memory.
    #[arg(long, default_value_t = 200_000)]
    max_objects: usize,
    /// Also collect landed raw files (`raw/<raw_path>/_files/`) that no committed row of the
    /// pipeline references. Only files last updated at least 7 days ago (or `--min-age-hours`
    /// when that is longer) are considered, and nothing is deleted unless every committed part
    /// was read to the end. Without `--delete` the files are only listed.
    #[arg(long)]
    files: bool,
    /// Delete the objects found; without it they are only listed.
    #[arg(long)]
    delete: bool,
    #[arg(long)]
    json: bool,
}

const MAX_OBJECTS_LIMIT: usize = 5_000_000;

fn fail(json: bool, code: &str) -> Exit {
    // The diagnostic with its code is on stderr in both modes; with `--json` stdout also holds the
    // document.
    eprintln!("Garbage collection failed: {code}");
    if json {
        println!("{}", with_hint(serde_json::json!({ "code": code })));
    }
    Exit::code(EXIT_NOT_STARTED)
}

pub(crate) fn gc(args: GcArgs) -> ExitCode {
    checked_gc(args).unwrap_or_else(|exit| exit.0)
}

fn checked_gc(args: GcArgs) -> Result<ExitCode, Exit> {
    if !(1..=8760).contains(&args.min_age_hours)
        || !(1..=86_400).contains(&args.timeout_seconds)
        || !(1..=MAX_OBJECTS_LIMIT).contains(&args.max_objects)
    {
        return Err(fail(args.json, "gc_scope_invalid"));
    }
    gc_backend(args)
}

#[cfg(not(any(feature = "gcs", feature = "local")))]
fn gc_backend(args: GcArgs) -> Result<ExitCode, Exit> {
    Err(fail(args.json, "RNL-COMMAND-NOT-COMPILED"))
}

#[cfg(any(feature = "gcs", feature = "local"))]
fn gc_backend(args: GcArgs) -> Result<ExitCode, Exit> {
    let loaded = super::load_pipeline(args.pipeline.as_deref()).map_err(|failure| {
        fail(
            args.json,
            runnel_runtime::load::operator_configuration_code(&failure),
        )
    })?;
    #[cfg(feature = "local")]
    if loaded.destination_type == runnel_local::LOCAL_DESTINATION_TYPE {
        return local::gc_local(&args, &loaded);
    }
    gc_gcs(args, &loaded)
}

#[cfg(all(feature = "local", not(feature = "gcs")))]
fn gc_gcs(args: GcArgs, loaded: &runnel_core::ValidatedConfiguration) -> Result<ExitCode, Exit> {
    Err(super::refuse_destination_type(
        args.json,
        &loaded.destination_type,
    ))
}

#[cfg(feature = "gcs")]
fn gc_gcs(args: GcArgs, loaded: &runnel_core::ValidatedConfiguration) -> Result<ExitCode, Exit> {
    if loaded.destination_type != runnel_gcs::GCS_DESTINATION_TYPE {
        return Err(super::refuse_destination_type(
            args.json,
            &loaded.destination_type,
        ));
    }
    let destination = loaded
        .plan
        .destination()
        .ok_or_else(|| fail(args.json, "RNL-CONFIGURATION-INVALID"))?;
    let (bucket, prefix) = (destination.bucket.clone(), destination.prefix.clone());
    if crate::cancellation::HistoryCancellation::install().is_err() {
        return Err(fail(args.json, "gc_unavailable"));
    }
    let client = runnel_runtime::composition::gcs_client().map_err(|code| fail(args.json, code))?;
    let mut store = runnel_gcs::GcsObjectStore::new(bucket.clone(), client).in_prefix(&prefix);
    {
        // Collecting for a pipeline that is not under this prefix would find nothing to keep.
        let location = store.control_location();
        runnel_gcs::require_pipeline(
            &mut store,
            &location,
            &loaded.pipeline_id,
            Duration::from_secs(30),
        )
        .map_err(|missing| {
            eprintln!("{missing}");
            fail(args.json, runnel_gcs::PIPELINE_NOT_FOUND)
        })?;
    }
    let options = runnel_gcs::StagingGcOptions {
        min_age: Duration::from_secs(args.min_age_hours * 3600),
        delete: args.delete,
        timeout: Duration::from_secs(args.timeout_seconds),
        max_listed_objects: args.max_objects,
        cancellation: Some(&crate::cancellation::HistoryCancellation),
    };
    let report = match store.collect_staging_garbage(
        &loaded.pipeline_id,
        &prefix,
        chrono::Utc::now(),
        &options,
    ) {
        Ok(report) => report,
        Err(error) => {
            if error == runnel_core::commit::CommitError::ConcurrentModification {
                eprintln!(
                    "the pipeline published or resumed a run while collection read its commit pointer; nothing was deleted. Run the command again."
                );
            }
            return Err(fail(
                args.json,
                runnel_runtime::exit::operator_commit_error(&error),
            ));
        }
    };
    let files = if args.files {
        Some(
            collect_files(&mut store, loaded, &prefix, &args)
                .map_err(|code| fail(args.json, code))?,
        )
    } else {
        None
    };
    let listed = |objects: &[runnel_core::commit::StagedListing]| {
        objects
            .iter()
            .map(|object| {
                serde_json::json!({
                    "path": object.path,
                    "generation": object.generation,
                    "updated_at": object.updated_at.to_rfc3339(),
                })
            })
            .collect::<Vec<_>>()
    };
    let stopped = report.stopped.map(|diagnostic| {
        runnel_runtime::exit::operator_commit_error(&runnel_core::commit::CommitError::HistoryRead(
            diagnostic,
        ))
    });
    if args.json {
        println!(
            "{}",
            serde_json::json!({
                "bucket": bucket,
                "found": listed(&report.found),
                "deleted": listed(&report.deleted),
                "skipped": listed(&report.skipped),
                "failed": listed(&report.failed),
                "not_attempted": listed(&report.not_attempted),
                "stopped": stopped,
                "stopped_progress": report.stopped,
                "files": files.as_ref().map(|files| serde_json::json!({
                    "listed": files.report.listed,
                    "found": listed(&files.report.found),
                    "deleted": listed(&files.report.deleted),
                    "skipped": listed(&files.report.skipped),
                    "failed": listed(&files.report.failed),
                    "not_attempted": listed(&files.report.not_attempted),
                    "stopped": files.stopped,
                })),
            })
        );
    } else {
        for (label, objects) in [
            ("unreferenced", &report.found),
            ("deleted", &report.deleted),
            ("skipped", &report.skipped),
            ("failed", &report.failed),
            ("not attempted", &report.not_attempted),
        ] {
            for object in objects {
                println!(
                    "{label} gs://{bucket}/{}#{}",
                    object.path, object.generation
                );
            }
        }
        println!(
            "{} unreferenced, {} deleted, {} skipped (gone or rewritten), {} failed.",
            report.found.len(),
            report.deleted.len(),
            report.skipped.len(),
            report.failed.len()
        );
        if let Some(code) = stopped {
            println!(
                "Stopped before deleting {} objects: {code}. Run again to continue.",
                report.not_attempted.len()
            );
        }
        if let Some(files) = &files {
            for (label, objects) in [
                ("unreferenced file", &files.report.found),
                ("deleted file", &files.report.deleted),
                ("skipped file", &files.report.skipped),
                ("failed file", &files.report.failed),
                ("file not attempted", &files.report.not_attempted),
            ] {
                for object in objects {
                    println!(
                        "{label} gs://{bucket}/{}#{}",
                        object.path, object.generation
                    );
                }
            }
            println!(
                "{} files listed, {} unreferenced, {} deleted, {} skipped (gone or rewritten), {} failed.",
                files.report.listed,
                files.report.found.len(),
                files.report.deleted.len(),
                files.report.skipped.len(),
                files.report.failed.len()
            );
            if let Some(code) = files.stopped {
                println!(
                    "Stopped before deleting {} files: {code}. Run again to continue.",
                    files.report.not_attempted.len()
                );
            }
        }
    }
    let files_failed = files
        .as_ref()
        .is_some_and(|files| !files.report.failed.is_empty() || files.stopped.is_some());
    if !report.failed.is_empty() || stopped.is_some() || files_failed {
        return Ok(ExitCode::from(EXIT_FAILURE));
    }
    Ok(ExitCode::from(EXIT_SUCCESS))
}

/// What the files collector did, with the reason class of an early stop.
#[cfg(feature = "gcs")]
struct FilesOutcome {
    report: runnel_gcs::files_gc::FilesGarbage,
    stopped: Option<&'static str>,
}

/// The `_runnel_file_path` values of one committed part; an unreadable part is an error.
#[cfg(feature = "gcs")]
fn file_paths(name: &str, bytes: &[u8]) -> Result<Vec<String>, ()> {
    runnel_formats::file_reference_values(name, bytes).map_err(|_| ())
}

#[cfg(feature = "gcs")]
fn collect_files(
    store: &mut runnel_gcs::GcsObjectStore,
    loaded: &runnel_core::ValidatedConfiguration,
    prefix: &str,
    args: &GcArgs,
) -> Result<FilesOutcome, &'static str> {
    let file_streams = loaded
        .file_raw_names()
        .into_iter()
        .map(|(key, dir)| runnel_gcs::flat_parts::FlatStream {
            key,
            dir,
            empty_part: None,
        })
        .collect::<Vec<_>>();
    if file_streams.is_empty() {
        return Err("files_not_configured");
    }
    let selected = loaded.raw_names().into_keys().collect::<Vec<_>>();
    let raw_path = loaded.raw_path();
    let options = runnel_gcs::files_gc::FilesGcOptions {
        min_age: Duration::from_secs(args.min_age_hours * 3600),
        delete: args.delete,
        timeout: Duration::from_secs(args.timeout_seconds),
        max_listed_objects: args.max_objects,
        cancellation: Some(&crate::cancellation::HistoryCancellation),
        read_paths: &file_paths,
    };
    let target = runnel_gcs::files_gc::FilesTarget {
        pipeline_id: &loaded.pipeline_id,
        prefix,
        raw_path: &raw_path,
        file_streams: &file_streams,
        selected_keys: &selected,
    };
    use runnel_gcs::files_gc::FileGarbageCollection as _;
    let report = store
        .collect_file_garbage(target, chrono::Utc::now(), &options)
        .map_err(|error| runnel_runtime::exit::operator_commit_error(&error))?;
    let stopped = report.stopped.map(|diagnostic| {
        runnel_runtime::exit::operator_commit_error(&runnel_core::commit::CommitError::HistoryRead(
            diagnostic,
        ))
    });
    Ok(FilesOutcome { report, stopped })
}

#[cfg(feature = "local")]
mod local;
