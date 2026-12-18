//! `runnel-enrich taxonomy propose`: a draft taxonomy from a sample of the texts a classification reads.
//!
//! In order: the pipeline is checked offline; the classification is selected; the name and the
//! version of the draft are settled (the next one after the approved file, or 1); the draft's object
//! in the store is read, and when it is there the command stops without a call (create-only); the
//! texts are read from the input and the result cache; a deterministic sample is taken; the engine
//! maps it in chunks and merges the candidates with one reduce call; and the draft is written
//! create-only to `enrich/<pipeline>/taxonomies/<name>/v<N>.draft.yaml` in the destination's
//! store, and optionally as a file in `--out-dir`.

use runnel_runtime::exit::EXIT_SUCCESS;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use runnel_enrich::{
    CreateOutcome, DEFAULT_CHUNK_TOKENS, Diagnostic, MIN_CHUNK_TOKENS, ProposeRequest, Reason,
    TaxonomyLockStore,
};
use runnel_runtime::limits;
use runnel_runtime::result::{Console, start_failed};
use serde_json::{Value, json};

use super::{Documents, Target, failed, file_stem, refuse, select};
use crate::models;
use crate::store::{ProcessStores, ResultStore};
use crate::validate::{self, Failure};

/// The sample size when neither the flag nor the `propose` block gives one.
const DEFAULT_SAMPLE_SIZE: u32 = 300;
/// The most labels when neither the flag nor the `propose` block gives a number.
const DEFAULT_MAX_LABELS: u32 = 20;
const DEFAULT_SEED: u64 = 0;
const SAMPLE_EMPTY: &str = "ENR-TAXONOMY-SAMPLE-EMPTY";

#[derive(clap::Args, Clone)]
pub struct ProposeArgs {
    #[command(flatten)]
    pub documents: Documents,
    /// The classification to propose for, when the pipeline has several with a taxonomy file.
    #[arg(long)]
    pub operation: Option<String>,
    /// The taxonomy's name. Default: the name in the approved file, else the file's name.
    #[arg(long)]
    pub name: Option<String>,
    /// The version of the draft. Default: the approved file's version plus one, or 1.
    #[arg(long, value_parser = clap::value_parser!(u32).range(1..))]
    pub version: Option<u32>,
    /// How many texts to sample. Default: `propose.sample_size` of the stage, else 300.
    #[arg(long, value_parser = clap::value_parser!(u32).range(1..=100_000))]
    pub sample_size: Option<u32>,
    /// The seed of the sample. Default: `propose.seed` of the stage, else 0.
    #[arg(long)]
    pub seed: Option<u64>,
    /// The most labels of the draft. Default: `propose.max_labels` of the stage, else 20.
    #[arg(long, value_parser = clap::value_parser!(u32).range(2..=128))]
    pub max_labels: Option<u32>,
    /// The most input tokens of one model call: the sample is split into chunks that fit.
    #[arg(
        long,
        default_value_t = DEFAULT_CHUNK_TOKENS,
        value_parser = clap::value_parser!(u64).range(MIN_CHUNK_TOKENS..)
    )]
    pub chunk_tokens: u64,
    /// Also write `v<N>.draft.yaml` into this directory (created if needed), unless it is there.
    #[arg(long, value_name = "DIR")]
    pub out_dir: Option<PathBuf>,
    /// Print the result as JSON.
    #[arg(long)]
    pub json: bool,
}

fn now() -> String {
    chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
}

/// Writes `text` as `<dir>/v<version>.draft.yaml` unless the file is there. The path, and whether
/// this call wrote it.
fn write_copy(dir: &Path, version: u32, text: &str) -> Result<(PathBuf, bool), String> {
    use std::io::Write;
    std::fs::create_dir_all(dir).map_err(|e| format!("{}: {}", dir.display(), e.kind()))?;
    let path = dir.join(format!("v{version}.draft.yaml"));
    match std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&path)
    {
        Ok(mut file) => {
            file.write_all(text.as_bytes())
                .map_err(|e| format!("{}: {}", path.display(), e.kind()))?;
            Ok((path, true))
        }
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => Ok((path, false)),
        Err(e) => Err(format!("{}: {}", path.display(), e.kind())),
    }
}

fn write_failed(detail: impl Into<String>) -> Diagnostic {
    Diagnostic::new(
        "ENR-TAXONOMY-WRITE-FAILED",
        "taxonomy",
        "",
        "A taxonomy or backfill file could not be written.",
    )
    .with_detail(detail)
}

/// The settings of the sample: the flags over the stage's `propose`, over the defaults.
fn settings(args: &ProposeArgs, target: &Target<'_>) -> (u32, u32, u64) {
    let block = target.classification.propose;
    (
        args.sample_size
            .or(block.map(|p| p.sample_size))
            .unwrap_or(DEFAULT_SAMPLE_SIZE),
        args.max_labels
            .or(block.map(|p| p.max_labels))
            .unwrap_or(DEFAULT_MAX_LABELS),
        args.seed.or(block.map(|p| p.seed)).unwrap_or(DEFAULT_SEED),
    )
}

/// The name and version of the draft, and the version it derives from.
fn identity(
    args: &ProposeArgs,
    target: &Target<'_>,
    approved: Option<&runnel_enrich::Taxonomy>,
) -> Result<(String, u32, Option<u32>), Failure> {
    let name = args
        .name
        .clone()
        .or_else(|| approved.map(|t| t.name.clone()))
        .unwrap_or_else(|| file_stem(target.file).to_owned());
    if !runnel_enrich::is_taxonomy_name(&name) {
        return Err(Failure(vec![
            Diagnostic::new(
                "ENR-FIELD-INVALID",
                "pipeline",
                format!(
                    "/enrich/outputs/{}/operations/{}/taxonomy/file",
                    target.table, target.operation.name
                ),
                "Expected a taxonomy name of lower-case letters, digits, hyphens and underscores: pass --name.",
            )
            .with_detail(name),
        ]));
    }
    let next = approved.map_or(1, |t| t.version.saturating_add(1));
    let version = args.version.unwrap_or(next);
    if let Some(approved) = approved
        && version <= approved.version
    {
        return Err(Failure(vec![
            Diagnostic::new(
                "ENR-TAXONOMY-VERSION-NOT-NEWER",
                "taxonomy",
                "/version",
                "The approved taxonomy file already holds this version or a newer one.",
            )
            .with_detail(format!(
                "{name}@{version}, the file has {}",
                approved.version
            )),
        ]));
    }
    Ok((name, version, approved.map(|t| t.version)))
}

/// Runs the command on `console` and returns its exit code. See the module documentation.
pub fn execute(args: &ProposeArgs, console: &mut dyn Console) -> u8 {
    let json = args.json;
    let valid = match validate::check(&args.documents.validate_args()) {
        Ok(valid) => valid,
        Err(failure) => return refuse(console, json, &failure),
    };
    crate::validate::warn_if_unpriced(&valid, console);
    let loaded = &valid.loaded;
    crate::notice::begin(&loaded.pipeline_id, None);
    let target = match select(
        &valid.block,
        args.operation.as_deref(),
        args.name.as_deref(),
    ) {
        Ok(target) => target,
        Err(failure) => return refuse(console, json, &failure),
    };
    let approved = valid
        .files
        .taxonomies
        .get(&(target.table.to_owned(), target.operation.name.clone()));
    let (name, version, parent) = match identity(args, &target, approved) {
        Ok(found) => found,
        Err(failure) => return refuse(console, json, &failure),
    };
    let (sample_size, max_labels, seed) = settings(args, &target);
    let limits = limits::run_limits(&runnel_core::read_pipeline_limits(
        args.documents.pipeline.as_deref(),
    ));
    let (bucket, prefix) = loaded
        .plan
        .destination()
        .map(|destination| (destination.bucket.clone(), destination.prefix.clone()))
        .unwrap_or_default();
    crate::store::remember_prefix(loaded, &prefix);
    let results = match ProcessStores::open(loaded, &bucket, &prefix) {
        Ok(store) => Arc::new(ResultStore::for_process(store, &prefix)),
        Err(code) => return start_failed(console, json, None, None, code, None),
    };
    let path = runnel_enrich::draft_path(&loaded.pipeline_id, &name, version);
    let mut result = json!({
        "pipeline": loaded.pipeline_id,
        "operation": target.operation.name,
        "name": name,
        "version": version,
        "store_object": path,
    });

    // Create-only: a draft that is there is the answer, and nothing is read or paid for.
    match TaxonomyLockStore::read(&*results, &path) {
        Err(error) => {
            return failed(console, json, write_failed(error.message));
        }
        Ok(Some(text)) => {
            result["status"] = json!("exists");
            result["calls"] = json!(0);
            return finish(console, args, result, Some(&text));
        }
        Ok(None) => {}
    }

    let candidates = match super::candidates::collect(
        &valid,
        target.table,
        &target.operation.name,
        results.clone(),
        &limits,
        loaded
            .pipeline_dir
            .as_deref()
            .or_else(|| {
                args.documents
                    .pipeline
                    .as_deref()
                    .and_then(std::path::Path::parent)
            })
            .unwrap_or(std::path::Path::new(".")),
    ) {
        Ok(candidates) => candidates,
        Err(code) => return start_failed(console, json, None, None, code, None),
    };
    let texts_found = candidates.len();
    let sample = runnel_enrich::sample(candidates, seed, sample_size as usize);

    let block = &valid.block;
    let factory = match models::factory(block) {
        Ok(factory) => factory,
        Err(_) => {
            return refuse(
                console,
                json,
                &Failure(vec![Diagnostic::new(
                    "ENR-FIELD-INVALID",
                    "pipeline",
                    "/enrich/model",
                    "The model settings do not give a Vertex endpoint: check the project, the location, the name and the endpoint.",
                )]),
            );
        }
    };
    let at = now();
    let request = ProposeRequest {
        name: &name,
        version,
        parent_version: parent,
        reason: Reason::Initial,
        max_labels,
        chunk_tokens: args.chunk_tokens,
        pipeline: &loaded.pipeline_id,
        model: target.operation.model_name(&block.model),
        thinking_budget: block.model.thinking_budget.unwrap_or(0),
        at: &at,
    };
    // The proposal spends tokens like a run does: it counts against the three limits.
    let global = match crate::ledger::open_from_env() {
        Ok(global) => global,
        Err(refusal) => {
            return refuse(
                console,
                json,
                &Failure(vec![
                    Diagnostic::new(
                        refusal.code,
                        "pipeline",
                        "",
                        "The installation's token limit cannot be applied.",
                    )
                    .with_detail(&refusal.message),
                ]),
            );
        }
    };
    let today = chrono::Utc::now().date_naive();
    let prior_tokens = match crate::spend::spent_in(
        &results,
        &loaded.pipeline_id,
        block.budget.as_ref().and_then(|budget| budget.period),
        today,
    ) {
        Ok((_, tokens)) => tokens,
        Err(detail) => return failed(console, json, write_failed(detail)),
    };
    let meter = Arc::new(runnel_enrich::Meter::new(
        block.budget.as_ref(),
        &crate::limits::stage_pointer(&loaded.pipeline_id),
        prior_tokens,
        global,
    ));
    let stop = crate::metered::StopSlot::default();
    let journal = crate::spend::Journal::new(
        results.clone(),
        &loaded.pipeline_id,
        today,
        &uuid::Uuid::new_v4().to_string(),
        false,
    );
    let mut model = crate::metered::Metered::new(factory(), meter, Box::new(journal), stop.clone());
    let draft = match runnel_enrich::propose(&mut model, &sample, &request) {
        Ok(draft) => draft,
        Err(diagnostic) if diagnostic.code == SAMPLE_EMPTY => {
            return refuse(console, json, &Failure(vec![diagnostic]));
        }
        Err(diagnostic) => {
            let stopped = stop
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .take();
            return match stopped {
                Some(stopped) => failed(console, json, stop_diagnostic(&stopped)),
                None => failed(console, json, diagnostic),
            };
        }
    };
    let text = draft.taxonomy.to_yaml();
    let status = match TaxonomyLockStore::create(&*results, &path, &text) {
        Ok(CreateOutcome::Created) => "proposed",
        // Another propose wrote it while this one paid: it stays, and this one changes nothing.
        Ok(CreateOutcome::AlreadyExists) => "exists",
        Err(error) => return failed(console, json, write_failed(error.message)),
    };
    result["status"] = json!(status);
    result["parent_version"] = json!(parent);
    result["labels"] = json!(
        draft
            .taxonomy
            .labels
            .iter()
            .map(|l| &l.id)
            .collect::<Vec<_>>()
    );
    result["sample"] = json!({
        "seed": seed,
        "size": sample.items.len(),
        "texts_found": texts_found,
        "digest": sample.digest,
    });
    result["chunks"] = json!(draft.chunks);
    result["calls"] = json!(draft.calls);
    result["count_token_calls"] = json!(draft.count_calls);
    result["cost_usd"] = json!(draft.cost_usd);
    finish(console, args, result, Some(&text))
}

/// The refusal of a proposal that a token limit stopped: nothing is written, and what was paid is
/// recorded.
fn stop_diagnostic(stop: &runnel_enrich::MeterStop) -> Diagnostic {
    match stop {
        runnel_enrich::MeterStop::Ledger(message) => Diagnostic::new(
            "ENR-TOKEN-LEDGER-UNREACHABLE",
            "environment",
            "/environment/RUNNEL_TOKEN_LEDGER",
            "The installation's token ledger cannot be read or written, so no model call was made.",
        )
        .with_detail(message),
        runnel_enrich::MeterStop::Limit(reached) => Diagnostic::new(
            "ENR-TOKEN-LIMIT-REACHED",
            "pipeline",
            if reached.pointer.is_empty() {
                "/environment/RUNNEL_TOKEN_LIMIT".to_owned()
            } else {
                reached.pointer.clone()
            },
            "The next model call would pass a token total, so no call was made.",
        )
        .with_detail(format!(
            "{}: {}",
            reached.level.name(),
            crate::enrich::limit_message(reached, None, chrono::Utc::now().date_naive())
        )),
        runnel_enrich::MeterStop::Call { key, used, limit } => Diagnostic::new(
            "ENR-TOKEN-LIMIT-REACHED",
            "pipeline",
            "/enrich/budget",
            "A model call would pass a per-call token limit, so no call was made.",
        )
        .with_detail(format!("call: {used} tokens against {limit}; raise {key}")),
    }
}

/// Writes the copy in `--out-dir`, prints the result and returns the exit code.
fn finish(
    console: &mut dyn Console,
    args: &ProposeArgs,
    mut result: Value,
    text: Option<&str>,
) -> u8 {
    if let (Some(dir), Some(text)) = (&args.out_dir, text) {
        let version = result["version"].as_u64().unwrap_or(0) as u32;
        match write_copy(dir, version, text) {
            Ok((file, written)) => {
                result["draft_file"] = json!(file.display().to_string());
                result["draft_file_written"] = json!(written);
            }
            Err(detail) => return failed(console, args.json, write_failed(detail)),
        }
    }
    if args.json {
        console.out(&result.to_string());
        return EXIT_SUCCESS;
    }
    let id = format!(
        "{}@{}",
        result["name"].as_str().unwrap_or(""),
        result["version"]
    );
    if result["status"] == "exists" {
        console.out(&format!(
            "The draft of {id} is already in the store: nothing was read and nothing was paid."
        ));
    } else {
        console.out(&format!(
            "Proposed the draft of {id}: {} label(s) from {} text(s) in {} chunk(s), {} call(s), ${:.6}.",
            result["labels"].as_array().map_or(0, Vec::len),
            result["sample"]["size"],
            result["chunks"],
            result["calls"],
            result["cost_usd"].as_f64().unwrap_or(0.0),
        ));
    }
    console.out(&format!(
        "Store object: {}",
        result["store_object"].as_str().unwrap_or("")
    ));
    match result["draft_file"].as_str() {
        Some(file) => console.out(&format!("Draft file: {file}")),
        None => console.out("Pass --out-dir to also write the draft as a file to edit."),
    }
    EXIT_SUCCESS
}
