//! `runnel-enrich cache prune`: the field entries of the analysis kind that no pipeline references any more.
//!
//! A field's entry is the archive of a paid answer, so a removed field keeps its entries: nothing is
//! deleted by a run. The prune is plan-first. It reads the pipelines given, computes the digest of
//! every analysis field they name, lists the entries of the destination's result cache and reports
//! the entries whose digest none of them names. Only with `--delete` does it remove the unreferenced
//! entries stored before the retention (`--retention-days`, 30 by default).

use runnel_runtime::exit::{EXIT_NOT_STARTED, EXIT_SUCCESS};
use std::collections::BTreeSet;
use std::path::PathBuf;
use std::process::ExitCode;

use chrono::Utc;
use runnel_enrich::{CachedResult, OperationKind, PruneEntry};
use runnel_runtime::result::{Console, Process};
use serde_json::{Value, json};

use crate::notice::{self, Stop};
use crate::store::{ProcessStores, ResultStore};
use crate::validate::{self, ValidateArgs};

/// The cache scope of the field entries, under the destination's cache (see `store.rs`).
const FIELD_CACHE: &str = "enrich/shared/cache/analysis-field/";
/// The retention when `--retention-days` is not given.
const DEFAULT_RETENTION_DAYS: u32 = 30;

#[derive(clap::Subcommand)]
pub enum CacheCommand {
    /// List the analysis field entries that no pipeline references, and with `--delete`, remove the
    /// unreferenced ones stored before the retention. Nothing is deleted without the flag.
    Prune(PruneArgs),
}

#[derive(clap::Args, Clone, Default)]
pub struct PruneArgs {
    /// A pipeline whose analysis fields keep their entries. Repeat it for each pipeline.
    #[arg(long = "pipeline", value_name = "PATH", required = true)]
    pub pipelines: Vec<PathBuf>,
    /// Remove the unreferenced entries stored before the retention.
    #[arg(long)]
    pub delete: bool,
    /// Days an unreferenced entry is kept before it may be deleted.
    #[arg(long, default_value_t = DEFAULT_RETENTION_DAYS)]
    pub retention_days: u32,
    /// Print the plan as JSON.
    #[arg(long)]
    pub json: bool,
}

/// The process entry of `runnel-enrich cache`.
pub fn cache(command: &CacheCommand) -> ExitCode {
    match command {
        CacheCommand::Prune(args) => ExitCode::from(prune(args, &mut Process)),
    }
}

/// The digests of every analysis field the pipelines name, and the destination of the first.
fn live_digests(args: &PruneArgs) -> Result<(BTreeSet<String>, validate::Valid), String> {
    let mut live = BTreeSet::new();
    let mut first = None;
    for pipeline in &args.pipelines {
        let valid = validate::check(&ValidateArgs {
            pipeline: Some(pipeline.clone()),
            stage: None,
            json: false,
        })
        .map_err(|_| format!("the pipeline {} is not valid", pipeline.display()))?;
        for output in &valid.block.outputs {
            for operation in &output.operations {
                if matches!(operation.kind, OperationKind::Analysis(_)) {
                    let units = runnel_enrich::analysis_units(&valid.block.model, operation)
                        .map_err(|path| format!("the instruction file {path} is not read"))?;
                    live.extend(units.into_iter().map(|unit| unit.digest));
                }
            }
        }
        first.get_or_insert(valid);
    }
    first
        .map(|valid| (live, valid))
        .ok_or_else(|| "no pipeline given".to_owned())
}

/// Runs the prune and returns its exit code: 0 with a plan (or a deletion), 2 when it cannot run.
pub fn prune(args: &PruneArgs, console: &mut dyn Console) -> u8 {
    let (live, valid) = match live_digests(args) {
        Ok(found) => found,
        Err(_) => {
            notice::stopped(Stop::NOT_STARTED, None, Some("pipeline"));
            return EXIT_NOT_STARTED;
        }
    };
    let loaded = &valid.loaded;
    notice::begin(&loaded.pipeline_id, None);
    let (bucket, prefix) = loaded
        .plan
        .destination()
        .map(|destination| (destination.bucket.clone(), destination.prefix.clone()))
        .unwrap_or_default();
    let store = match ProcessStores::open(loaded, &bucket, &prefix) {
        Ok(store) => ResultStore::for_process(store, &prefix),
        Err(_) => {
            notice::stopped(Stop::NOT_STARTED, None, Some("destination"));
            return EXIT_NOT_STARTED;
        }
    };
    let paths = match store.list_objects(FIELD_CACHE) {
        Ok(paths) => paths,
        Err(_) => {
            notice::stopped(Stop::NOT_STARTED, None, Some("list_cache"));
            return EXIT_NOT_STARTED;
        }
    };
    let mut entries = Vec::with_capacity(paths.len());
    for path in &paths {
        let Ok(Some(text)) = store.read_object(path) else {
            continue;
        };
        let Some(result) = serde_json::from_str::<Value>(&text)
            .ok()
            .and_then(|value| CachedResult::from_json(&value))
        else {
            continue;
        };
        let Some(digest) = result.output.get("digest").and_then(Value::as_str) else {
            continue;
        };
        let stored_at = result
            .output
            .get("stored_at")
            .and_then(Value::as_str)
            .unwrap_or_default();
        entries.push(PruneEntry {
            key: path.clone(),
            digest: digest.to_owned(),
            stored_at: stored_at.to_owned(),
            bytes: text.len() as u64,
        });
    }
    let plan = runnel_enrich::prune_plan(&entries, &live, Utc::now(), args.retention_days);
    let mut deleted = 0u64;
    if args.delete {
        for path in &plan.deletable {
            match store.delete_object(path) {
                Ok(true) => deleted += 1,
                Ok(false) => {}
                Err(_) => {
                    notice::stopped(Stop::NOT_STARTED, None, Some("delete_cache"));
                    return EXIT_NOT_STARTED;
                }
            }
        }
    }
    let summary = json!({
        "pipeline": loaded.pipeline_id,
        "entries": entries.len(),
        "live_digests": live.len(),
        "unreferenced": plan.unreferenced,
        "unreferenced_bytes": plan.unreferenced_bytes,
        "retention_days": args.retention_days,
        "deletable": plan.deletable.len(),
        "deleted": deleted,
        "deleting": args.delete,
    });
    if args.json {
        console.out(&summary.to_string());
    } else {
        console.out(&format!(
            "Cache of {}: {} field entries, {} unreferenced ({} bytes), {} older than {} days{}.",
            loaded.pipeline_id,
            entries.len(),
            plan.unreferenced,
            plan.unreferenced_bytes,
            plan.deletable.len(),
            args.retention_days,
            if args.delete {
                format!(", {deleted} deleted")
            } else {
                ": nothing deleted without --delete".to_owned()
            }
        ));
    }
    EXIT_SUCCESS
}
