//! `runnel-enrich eval`: one operation of a stage over a small labelled set, for two or more models, with
//! the agreement of each model with the labels and what each cost.
//!
//! **The set** is a JSON Lines file. Each line is one object with exactly these keys:
//!
//! - `id`: a unique text, at most 128 bytes, that names the item in the report;
//! - `input`: an object, the input row's columns, as the operation reads them (`from: input.<column>`
//!   and `metadata`);
//! - `label`: the answer a person judged right, any JSON value except `null`. It is compared with the
//!   value of the operation's column by JSON equality: for a classification the label id, for a
//!   sentiment its `sentiment` text.
//!
//! The set holds at most [`MAX_ITEMS`] items and [`MAX_SET_BYTES`] bytes. It is the operator's data and
//! it goes to the model, so the same projection rules apply to it as to a run's input.
//!
//! **The run** takes the stage's block as it is and changes only the model: for each model named by
//! `--models`, the operation and the operations it reads are planned with that model and run over the
//! items with an empty result cache of its own, so every model is really asked. A model call counts against the
//! three token limits and its billed usage joins the stage's spend records, exactly as a run's does.
//! Nothing is committed and no output table is written. An operation that reads audio is refused:
//! the set holds text.
//!
//! **The report** is, for each model: the items it answered and agreed with, the items that failed,
//! the agreement (agreed divided by the labelled items), the calls and tokens it used, and its cost
//! at the block's price list. Without a price list the cost is `unknown`, never zero. Agreement is a
//! count over a small set: it says nothing about items outside it. The command makes no judgement
//! between models; it prints the figures.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use runnel_enrich::{
    Checkpoint, Diagnostic, EnrichBlock, EnrichedRow, ExecItem, Executor, MemoryCache, RunContext,
    RunOptions, Source, StopReason, SystemClock,
};
use runnel_runtime::exit::{EXIT_NOT_STARTED, EXIT_RUN_FAILED, EXIT_SUCCESS};
use runnel_runtime::result::{Console, Process};
use serde_json::{Map, Value, json};

use crate::models;
use crate::plans::plan_output;
use crate::store::{ProcessStores, ResultStore};
use crate::validate::{self, ValidateArgs};

/// The most items a set may hold.
pub const MAX_ITEMS: usize = 10_000;
/// The most bytes a set file may take.
pub const MAX_SET_BYTES: u64 = 16 << 20;
/// The longest item id, in bytes.
const MAX_ID_BYTES: usize = 128;
/// The longest model name, in bytes.
const MAX_MODEL_BYTES: usize = 128;
/// The most disagreeing ids a report names for each model.
const MAX_LISTED: usize = 20;
/// The version of the `--json` shape.
const SCHEMA_VERSION: u64 = 1;

/// The flags of `runnel-enrich eval`.
#[derive(clap::Args, Clone, Default)]
pub struct EvalArgs {
    /// Pipeline document that holds the `enrich` stage. It names its source and destination
    /// documents itself.
    #[arg(long)]
    pub pipeline: Option<PathBuf>,
    /// The stage of the Pipeline to evaluate: its key under `enrich`. Needed only when the Pipeline
    /// holds more than one.
    #[arg(long)]
    pub stage: Option<String>,
    /// The output table of the operation, when the stage has several tables with an operation of that name.
    #[arg(long, value_name = "TABLE")]
    pub table: Option<String>,
    /// The operation to evaluate. The operations it reads run too, over the same items.
    #[arg(long, value_name = "NAME")]
    pub operation: String,
    /// The column of the operation compared with the label. Default: the operation's own column.
    #[arg(long, value_name = "COLUMN")]
    pub column: Option<String>,
    /// The labelled set: a JSON Lines file of `{"id", "input", "label"}` objects.
    #[arg(long = "set", value_name = "FILE")]
    pub set: PathBuf,
    /// The models to compare, at least two, separated by commas. Each replaces the model of the
    /// operation and of the operations it reads.
    #[arg(long, value_delimiter = ',', value_name = "MODEL")]
    pub models: Vec<String>,
    /// Print the report as JSON.
    #[arg(long)]
    pub json: bool,
}

/// One labelled item of a set.
#[derive(Clone, Debug, PartialEq)]
pub struct Labelled {
    pub id: String,
    pub input: Map<String, Value>,
    pub label: Value,
}

/// Reads a set from `text`.
///
/// # Errors
/// A message naming the line and what is wrong with it; the message never repeats an input value.
pub fn parse_set(text: &str) -> Result<Vec<Labelled>, String> {
    let mut items: Vec<Labelled> = Vec::new();
    let mut seen = BTreeSet::new();
    for (index, line) in text.lines().enumerate() {
        let number = index + 1;
        if line.trim().is_empty() {
            continue;
        }
        let value: Value = serde_json::from_str(line)
            .map_err(|_| format!("line {number} is not a JSON object"))?;
        let Value::Object(mut object) = value else {
            return Err(format!("line {number} is not a JSON object"));
        };
        if let Some(key) = object
            .keys()
            .find(|key| !matches!(key.as_str(), "id" | "input" | "label"))
        {
            return Err(format!(
                "line {number} has the key `{}` (the keys are id, input and label)",
                key.chars().take(32).collect::<String>()
            ));
        }
        let id = match object.remove("id") {
            Some(Value::String(id)) if !id.is_empty() && id.len() <= MAX_ID_BYTES => id,
            _ => {
                return Err(format!(
                    "line {number}: `id` is a text of 1 to {MAX_ID_BYTES} bytes"
                ));
            }
        };
        let Some(Value::Object(input)) = object.remove("input") else {
            return Err(format!("line {number}: `input` is an object"));
        };
        let label = match object.remove("label") {
            Some(Value::Null) | None => {
                return Err(format!("line {number}: `label` is a value other than null"));
            }
            Some(label) => label,
        };
        if !seen.insert(id.clone()) {
            return Err(format!("line {number}: the id appears twice"));
        }
        items.push(Labelled { id, input, label });
        if items.len() > MAX_ITEMS {
            return Err(format!("the set holds more than {MAX_ITEMS} items"));
        }
    }
    if items.is_empty() {
        return Err("the set holds no item".to_owned());
    }
    Ok(items)
}

/// What one model did over the set.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Score {
    pub labelled: u64,
    /// Items whose row has status `succeeded` or `partial` and holds a value in the column.
    pub answered: u64,
    pub agreed: u64,
    /// Items without an answer: the row failed or has no value.
    pub failed: u64,
    /// The ids that did not agree, up to [`MAX_LISTED`], in set order.
    pub disagreeing: Vec<String>,
}

impl Score {
    /// Agreed divided by labelled, or `None` for an empty set.
    pub fn agreement(&self) -> Option<f64> {
        (self.labelled > 0).then(|| self.agreed as f64 / self.labelled as f64)
    }
}

/// Compares the `column` of each row with the label of its item. A row is matched to its item by key
/// (the item's id), never by place.
pub fn score(items: &[Labelled], rows: &[EnrichedRow], column: &str) -> Score {
    let by_key: BTreeMap<&str, &EnrichedRow> =
        rows.iter().map(|row| (row.key.as_str(), row)).collect();
    let mut score = Score {
        labelled: items.len() as u64,
        ..Score::default()
    };
    for item in items {
        let answer = by_key
            .get(item.id.as_str())
            .filter(|row| row.status() != "failed")
            .and_then(|row| row.columns.get(column))
            .filter(|value| !value.is_null());
        match answer {
            None => {
                score.failed += 1;
                if score.disagreeing.len() < MAX_LISTED {
                    score.disagreeing.push(item.id.clone());
                }
            }
            Some(value) => {
                score.answered += 1;
                if *value == item.label {
                    score.agreed += 1;
                } else if score.disagreeing.len() < MAX_LISTED {
                    score.disagreeing.push(item.id.clone());
                }
            }
        }
    }
    score
}

/// What one model cost over the set.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Spent {
    pub provider_calls: u64,
    pub input_tokens: u64,
    pub output_tokens: u64,
    pub cost_usd: f64,
}

fn model_value(model: &str, score: &Score, spent: &Spent, priced: bool) -> Value {
    let cost = priced.then_some(spent.cost_usd);
    json!({
        "model": model,
        "labelled": score.labelled,
        "answered": score.answered,
        "agreed": score.agreed,
        "failed": score.failed,
        "agreement": score.agreement(),
        "disagreeing_ids": score.disagreeing,
        "provider_calls": spent.provider_calls,
        "input_tokens": spent.input_tokens,
        "output_tokens": spent.output_tokens,
        "cost_usd": cost,
        "cost_per_agreed_usd": cost.filter(|_| score.agreed > 0).map(|cost| cost / score.agreed as f64),
    })
}

fn model_line(value: &Value) -> String {
    let number = |key: &str| value[key].as_u64().unwrap_or(0);
    let agreement = value["agreement"].as_f64().map_or_else(
        || "n/a".to_owned(),
        |share| format!("{:.1}%", share * 100.0),
    );
    let cost = match value["cost_usd"].as_f64() {
        Some(cost) => {
            let per = value["cost_per_agreed_usd"].as_f64().map_or_else(
                || "no agreed item".to_owned(),
                |per| format!("USD {per:.6} per agreed item"),
            );
            format!("USD {cost:.6}, {per}")
        }
        None => "cost unknown (no price list)".to_owned(),
    };
    format!(
        "  {}: agreed {} of {} labelled ({agreement}), {} failed; {} call(s), {} input and {} output token(s); {cost}",
        value["model"].as_str().unwrap_or(""),
        number("agreed"),
        number("labelled"),
        number("failed"),
        number("provider_calls"),
        number("input_tokens"),
        number("output_tokens"),
    )
}

fn selection(message: &'static str, path: &str, detail: impl Into<String>) -> Diagnostic {
    Diagnostic::new("ENR-EVAL-SELECTION-INVALID", "pipeline", path, message).with_detail(detail)
}

fn set_invalid(detail: impl Into<String>) -> Diagnostic {
    Diagnostic::new(
        "ENR-EVAL-SET-INVALID",
        "environment",
        "/set",
        "The labelled set cannot be read or is not in the set format.",
    )
    .with_detail(detail)
}

fn refuse(console: &mut dyn Console, json: bool, diagnostic: &Diagnostic) -> u8 {
    let diagnostic = &crate::validate::in_stage(diagnostic.clone());
    if json {
        console.err(&serde_json::to_string(&[diagnostic]).expect("diagnostics serialize"));
    } else {
        console.err_raw(&crate::validate::diagnostics_stderr_text(
            std::slice::from_ref(diagnostic),
        ));
    }
    EXIT_NOT_STARTED
}

/// The models, checked: at least two, each a plain name, none twice.
fn check_models(models: &[String]) -> Result<(), Diagnostic> {
    const MESSAGE: &str =
        "An evaluation compares two or more distinct models, each a plain model name.";
    if models.len() < 2 {
        return Err(selection(MESSAGE, "/models", "name at least two models"));
    }
    let mut seen = BTreeSet::new();
    for model in models {
        let plain = !model.is_empty()
            && model.len() <= MAX_MODEL_BYTES
            && model.chars().all(|c| {
                c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_' | '/' | ':' | '@')
            });
        if !plain {
            return Err(selection(MESSAGE, "/models", "a model name is not plain"));
        }
        if !seen.insert(model) {
            return Err(selection(
                MESSAGE,
                "/models",
                format!("`{model}` is named twice"),
            ));
        }
    }
    Ok(())
}

/// The names of `operation` and of the operations it reads, in the table's own order. `Err` names
/// what stops the evaluation.
fn chain(block: &EnrichBlock, table: &str, operation: &str) -> Result<Vec<String>, Diagnostic> {
    const MESSAGE: &str =
        "The operation cannot be evaluated: it is not in the table, or it reads audio.";
    let output = block
        .outputs
        .iter()
        .find(|output| output.table == table)
        .ok_or_else(|| selection(MESSAGE, "/table", format!("table `{table}`")))?;
    let mut wanted = BTreeSet::new();
    let mut next = Some(operation.to_owned());
    while let Some(name) = next.take() {
        let op = output
            .operation(&name)
            .ok_or_else(|| selection(MESSAGE, "/operation", format!("operation `{name}`")))?;
        wanted.insert(name);
        match &op.from {
            Source::Audio => {
                return Err(selection(
                    MESSAGE,
                    "/operation",
                    format!("operation `{}` reads audio", op.name),
                ));
            }
            Source::Operation(from) => next = Some(from.clone()),
            Source::Input(_) => {}
        }
    }
    Ok(output
        .order
        .iter()
        .filter(|name| wanted.contains(*name))
        .cloned()
        .collect())
}

/// The table that holds `operation`: `--table`, or the only table that has it.
fn table_of(block: &EnrichBlock, args: &EvalArgs) -> Result<String, Diagnostic> {
    const MESSAGE: &str =
        "The operation cannot be evaluated: it is not in the table, or it reads audio.";
    let holding: Vec<&str> = block
        .outputs
        .iter()
        .filter(|output| output.operation(&args.operation).is_some())
        .map(|output| output.table.as_str())
        .collect();
    match (&args.table, holding.as_slice()) {
        (Some(table), _) => Ok(table.clone()),
        (None, [only]) => Ok((*only).to_owned()),
        (None, []) => Err(selection(
            MESSAGE,
            "/operation",
            format!("operation `{}`", args.operation),
        )),
        (None, _) => Err(selection(
            MESSAGE,
            "/table",
            "several tables have the operation: pass --table",
        )),
    }
}

fn read_set(path: &Path, base: &Path) -> Result<Vec<Labelled>, Diagnostic> {
    let path = if path.is_absolute() {
        path.to_path_buf()
    } else {
        base.join(path)
    };
    let meta = std::fs::metadata(&path).map_err(|e| set_invalid(format!("{}", e.kind())))?;
    if !meta.is_file() || meta.len() > MAX_SET_BYTES {
        return Err(set_invalid(format!(
            "the set is a file of at most {MAX_SET_BYTES} bytes"
        )));
    }
    let text = std::fs::read_to_string(&path).map_err(|e| set_invalid(format!("{}", e.kind())))?;
    parse_set(&text).map_err(set_invalid)
}

/// The block of one model: the table keeps the chain only, and every operation of it calls `model`.
fn block_for(block: &EnrichBlock, table: &str, chain: &[String], model: &str) -> EnrichBlock {
    let mut block = block.clone();
    block.model.name = model.to_owned();
    for output in block.outputs.iter_mut().filter(|o| o.table == table) {
        output.operations.retain(|op| chain.contains(&op.name));
        output.order.retain(|name| chain.contains(name));
        for op in &mut output.operations {
            op.model = None;
        }
    }
    block
}

fn stop_diagnostic(stop: &StopReason, stage: &str) -> Diagnostic {
    let (code, message): (&'static str, &'static str) = match stop {
        StopReason::TokenLimit(_) => (
            "ENR-TOKEN-LIMIT-REACHED",
            "The next model call would pass a token total, so the evaluation stopped.",
        ),
        StopReason::Ledger(_) => (
            "ENR-TOKEN-LEDGER-UNREACHABLE",
            "The installation's token ledger cannot be read or written, so the evaluation stopped.",
        ),
        StopReason::CallsExhausted(_) => (
            "ENR-BUDGET-EXHAUSTED",
            "The evaluation would pass enrich.<stage>.limits.max_calls_per_run, so it stopped.",
        ),
        StopReason::CircuitOpen => (
            "ENR-CIRCUIT-OPEN",
            "The model failed too many calls in a row, so the evaluation stopped.",
        ),
        StopReason::Auth => (
            "ENR-MODEL-AUTH-FAILED",
            "The model refused the credentials, so the evaluation stopped.",
        ),
        StopReason::Cancelled
        | StopReason::Cache(_)
        | StopReason::Spend(_)
        | StopReason::Checkpoint(_) => (
            "ENR-EVAL-STOPPED",
            "The evaluation stopped before every model answered the whole set.",
        ),
    };
    let diagnostic = Diagnostic::new(
        code,
        "pipeline",
        crate::limits::stage_pointer(stage),
        message,
    )
    .in_stage(stage);
    match stop {
        StopReason::TokenLimit(reached) => diagnostic.with_detail(format!(
            "{}: {} of {} used, {} needed",
            reached.level.name(),
            reached.used,
            reached.limit,
            reached.needed
        )),
        StopReason::Ledger(detail) | StopReason::Cache(detail) | StopReason::Spend(detail) => {
            diagnostic.with_detail(detail)
        }
        _ => diagnostic,
    }
}

/// Runs the command on `console` and returns its exit code: `0` with a report, `2` when it could
/// not start, `3` when a stop ended it before every model had answered.
pub fn execute(args: &EvalArgs, console: &mut dyn Console) -> u8 {
    let json = args.json;
    if let Err(diagnostic) = check_models(&args.models) {
        return refuse(console, json, &diagnostic);
    }
    let valid = match validate::check(&ValidateArgs {
        pipeline: args.pipeline.clone(),
        stage: args.stage.clone(),
        json: false,
    }) {
        Ok(valid) => valid,
        Err(failure) => {
            if json {
                console.err(&serde_json::to_string(&failure.0).expect("diagnostics serialize"));
            } else {
                console.err_raw(&failure.stderr_text());
            }
            return EXIT_NOT_STARTED;
        }
    };
    crate::validate::warn_if_unpriced(&valid, console);
    let loaded = &valid.loaded;
    crate::notice::begin(&loaded.pipeline_id, None);
    let table = match table_of(&valid.block, args) {
        Ok(table) => table,
        Err(diagnostic) => return refuse(console, json, &diagnostic),
    };
    let names = match chain(&valid.block, &table, &args.operation) {
        Ok(names) => names,
        Err(diagnostic) => return refuse(console, json, &diagnostic),
    };
    let column = args
        .column
        .clone()
        .unwrap_or_else(|| args.operation.clone());
    let base = loaded
        .pipeline_dir
        .as_deref()
        .or_else(|| args.pipeline.as_deref().and_then(Path::parent))
        .unwrap_or(Path::new("."))
        .to_path_buf();
    let items = match read_set(&args.set, &base) {
        Ok(items) => items,
        Err(diagnostic) => return refuse(console, json, &diagnostic),
    };
    let exec_items: Vec<ExecItem> = items
        .iter()
        .map(|item| ExecItem {
            key: item.id.clone(),
            columns: item.input.clone(),
            audio: None,
        })
        .collect();

    let (bucket, prefix) = loaded
        .plan
        .destination()
        .map(|destination| (destination.bucket.clone(), destination.prefix.clone()))
        .unwrap_or_default();
    crate::store::remember_prefix(loaded, &prefix);
    let results = match ProcessStores::open(loaded, &bucket, &prefix) {
        Ok(store) => Arc::new(ResultStore::for_process(store, &prefix)),
        Err(code) => {
            return runnel_runtime::result::start_failed(console, json, None, None, code, None);
        }
    };
    let global = match crate::ledger::open_from_env() {
        Ok(global) => global,
        Err(refusal) => {
            return refuse(
                console,
                json,
                &Diagnostic::new(
                    refusal.code,
                    "pipeline",
                    "",
                    "The installation's token limit cannot be applied.",
                )
                .with_detail(refusal.message),
            );
        }
    };
    let today = chrono::Utc::now().date_naive();
    let period = valid.block.budget.as_ref().and_then(|budget| budget.period);
    let priced = valid.block.model.pricing.is_some();
    let at = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    let cancel = AtomicBool::new(false);
    let mut reports = Vec::new();
    for model in &args.models {
        let block = block_for(&valid.block, &table, &names, model);
        let Some(output) = block.outputs.iter().find(|o| o.table == table) else {
            return refuse(
                console,
                json,
                &selection(
                    "The operation cannot be evaluated: it is not in the table, or it reads audio.",
                    "/table",
                    &table,
                ),
            );
        };
        let plan = plan_output(&block, output, &valid.files);
        let factory = match models::factory(&block) {
            Ok(factory) => factory,
            Err(_) => {
                return refuse(
                    console,
                    json,
                    &Diagnostic::new(
                        "ENR-FIELD-INVALID",
                        "pipeline",
                        "/enrich/model",
                        "The model settings do not give a Vertex endpoint: check the project, the location, the name and the endpoint.",
                    ),
                );
            }
        };
        let journal = crate::spend::Journal::new(
            results.clone(),
            &loaded.pipeline_id,
            today,
            &uuid::Uuid::new_v4().to_string(),
            false,
        );
        // What the stage has paid so far in its period, read again for each model: the previous model's
        // answers were recorded before this one starts.
        let mut options = RunOptions::new(loaded.pipeline_id.clone(), at.clone());
        options.limit_pointer = crate::limits::stage_pointer(&loaded.pipeline_id);
        if block
            .budget
            .as_ref()
            .is_some_and(|b| b.max_tokens.is_some())
        {
            match journal.spent_in(period) {
                Ok((_, tokens)) => options.period_tokens = tokens,
                Err(detail) => {
                    return refuse(
                        console,
                        json,
                        &Diagnostic::new(
                            "ENR-SPEND-STORE-FAILED",
                            "destination",
                            "/enrich/budget",
                            "The store that records billed usage failed, so the run stopped.",
                        )
                        .with_detail(detail),
                    );
                }
            }
        }
        options.global.clone_from(&global);
        let executor = match Executor::new(&block, &table, plan.operations, options) {
            Ok(executor) => executor,
            Err(detail) => {
                return refuse(
                    console,
                    json,
                    &selection(
                        "The operation cannot be evaluated: it is not in the table, or it reads audio.",
                        "/operation",
                        detail,
                    ),
                );
            }
        };
        let cache = MemoryCache::new();
        let clock = SystemClock::new();
        let make = || (*factory)();
        let context = RunContext {
            make_model: &make,
            cache: &cache,
            clock: &clock,
            spend: Some(&journal as &dyn runnel_enrich::SpendRecorder),
            cancel: &cancel,
        };
        let outcome = executor.run(&exec_items, &context, &mut |_: &Checkpoint| Ok(()));
        if let Some(stop) = outcome.stop {
            let diagnostic = stop_diagnostic(&stop, &loaded.pipeline_id);
            if json {
                console.err(&serde_json::to_string(&[diagnostic]).expect("diagnostics serialize"));
            } else {
                console.err_raw(&crate::validate::diagnostics_stderr_text(
                    std::slice::from_ref(&diagnostic),
                ));
            }
            return EXIT_RUN_FAILED;
        }
        let scored = score(&items, &outcome.rows, &column);
        let spent = Spent {
            provider_calls: outcome.stats.provider_calls,
            input_tokens: outcome.stats.input_tokens,
            output_tokens: outcome.stats.output_tokens,
            cost_usd: outcome.stats.cost_usd,
        };
        reports.push(model_value(model, &scored, &spent, priced));
    }
    if json {
        console.out(
            &json!({
                "schema_version": SCHEMA_VERSION,
                "tool": runnel_core::product::binary::ENRICH,
                "pipeline": loaded.pipeline_id,
                "table": table,
                "operation": args.operation,
                "column": column,
                "items": items.len(),
                "models": reports,
            })
            .to_string(),
        );
    } else {
        console.out(&format!(
            "Evaluation of {}.{} over {} labelled item(s), column {column}:",
            table,
            args.operation,
            items.len()
        ));
        for report in &reports {
            console.out(&model_line(report));
        }
    }
    EXIT_SUCCESS
}

/// The process entry of `runnel-enrich eval`.
pub fn eval(args: &EvalArgs) -> std::process::ExitCode {
    std::process::ExitCode::from(execute(args, &mut Process))
}

#[cfg(test)]
#[path = "../tests/unit/eval/tests.rs"]
mod tests;
