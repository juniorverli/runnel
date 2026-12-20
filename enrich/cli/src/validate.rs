//! `runnel-enrich validate`: check an enrich pipeline offline, before anything is deployed.
//!
//! The command takes the same documents as `runnel-transform validate` and stops before any effect: it opens
//! no store, sends no request and takes no lease. In order:
//!
//! 1. The source, pipeline and destination documents load as every Runnel tool loads them
//!    ([`crate::documents::load_documents_offline`]), so the same registrations and diagnostics apply.
//! 2. The pipeline holds an `enrich` stage, and its destination is one the tool writes (GCS or local).
//! 3. `runnel-enrich-engine` parses the block: unknown keys, names, `from` references, classification modes,
//!    labels, the budget and its prices.
//! 4. The files the block names are read: a smart classification's taxonomy file (a draft is
//!    refused, a missing file is a warning) and each `prompt:` template.
//! 5. `runnel-enrich-engine` checks each output table's schema in `output.stream_schemas`. The complete
//!    schema to copy into it is printed by `runnel-enrich describe`, not here.
//!
//! A failure is a list of diagnostics, as for `runnel-transform validate`: registered codes, a JSON pointer, and
//! a `detail` line that names the value. The exit code is `0` when valid and `2` when not.

use runnel_runtime::exit::{EXIT_NOT_STARTED, EXIT_SUCCESS};
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use runnel_core::{ValidatedConfiguration, ValidationFailure};
use runnel_enrich::{
    Diagnostic, EnrichBlock, OperationKind, Taxonomy, TaxonomyRef, TaxonomyStatus,
};
use runnel_runtime::result::{Console, Process};
use serde_json::{Map, Value, json};

use crate::documents::load_documents_offline;

/// The largest prompt or taxonomy file `validate` reads, in bytes.
const MAX_FILE_BYTES: u64 = 256 * 1024;

/// The flags of `runnel-enrich validate`: the document flags of `runnel-transform validate` and `--json`.
#[derive(clap::Args, Clone, Default)]
pub struct ValidateArgs {
    /// Pipeline document that holds the `enrich` stage. It names its source and
    /// destination documents itself.
    #[arg(long)]
    pub pipeline: Option<PathBuf>,
    /// The stage of the Pipeline to check: its key under `enrich`. Needed only when the
    /// Pipeline holds more than one.
    #[arg(long)]
    pub stage: Option<String>,
    /// Print the report, or the diagnostics, as JSON.
    #[arg(long)]
    pub json: bool,
}

/// Why the documents are not valid: at least one diagnostic.
#[derive(Debug)]
pub struct Failure(pub Vec<Diagnostic>);

impl Failure {
    fn of(failure: ValidationFailure) -> Self {
        Self(
            failure
                .0
                .into_iter()
                .map(|d| Diagnostic::new(d.code, d.document, d.path, d.message))
                .collect(),
        )
    }
}

impl Failure {
    /// The failure as a text error on standard error: the lines of [`std::fmt::Display`], the
    /// registry action of each code under its first line, and the line that names `explain`.
    pub fn stderr_text(&self) -> String {
        diagnostics_stderr_text(&self.0)
    }
}

/// Diagnostics as a text error on standard error, as [`Failure::stderr_text`] writes them.
pub fn diagnostics_stderr_text(diagnostics: &[Diagnostic]) -> String {
    runnel_core::diagnostic_stderr_text(
        diagnostics
            .iter()
            .map(|diagnostic| (diagnostic.code, format!("{diagnostic}\n"))),
    )
}

impl std::fmt::Display for Failure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        for diagnostic in &self.0 {
            writeln!(f, "{diagnostic}")?;
        }
        Ok(())
    }
}

/// What was checked for one operation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OperationReport {
    pub name: String,
    pub kind: &'static str,
    pub digest: String,
}

/// What was checked for one output table.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OutputReport {
    pub table: String,
    pub digest: String,
    pub operations: Vec<OperationReport>,
}

/// A pipeline that passed every check.
pub struct Valid {
    pub loaded: ValidatedConfiguration,
    pub block: EnrichBlock,
    pub outputs: Vec<OutputReport>,
    pub warnings: Vec<Diagnostic>,
    /// The prompt, instruction and taxonomy files the block names, read.
    pub files: Files,
}

/// The files `validate` read for a block, by table and operation name: the text of each `prompt:`
/// (for a structured operation, its instruction files joined in order) and the approved taxonomy of
/// each smart classification that has one.
#[derive(Default)]
pub struct Files {
    pub prompts: std::collections::BTreeMap<(String, String), String>,
    pub taxonomies: std::collections::BTreeMap<(String, String), Taxonomy>,
}

/// Runs every check and returns the first failing stage's diagnostics.
pub fn check(args: &ValidateArgs) -> Result<Valid, Failure> {
    check_stage(args)
        .map(|mut valid| {
            valid.warnings = std::mem::take(&mut valid.warnings)
                .into_iter()
                .map(in_stage)
                .collect();
            valid
        })
        .map_err(|Failure(found)| Failure(found.into_iter().map(in_stage).collect()))
}

/// A refusal or a warning of the rebuilt block, as the person reads it: at the pointer of the stage,
/// not of the block, and naming the keys of the stage (`enrich.<stage>.model.pricing`).
pub(crate) fn in_stage(d: Diagnostic) -> Diagnostic {
    let path = runnel_core::transform::retarget(&d.path);
    let stage = runnel_enrich::diagnostics::stage_of_path(&path).map(str::to_owned);
    let d = Diagnostic { path, ..d };
    match stage {
        Some(stage) => d.in_stage(&stage),
        None => d,
    }
}

fn check_stage(args: &ValidateArgs) -> Result<Valid, Failure> {
    let (valid, input) = check_block(args.pipeline.as_deref(), args.stage.as_deref())?;
    let pipeline = pipeline_value(&valid.loaded);
    let found = runnel_enrich::check_stream_schemas(&valid.block, &pipeline, input.as_ref());
    if !found.is_empty() {
        return Err(Failure(found));
    }
    require_token_limit(&valid.block)?;
    Ok(valid)
}

/// Every check of `check` except the output table schemas: the documents, the block of the stage
/// `stage`, the files it names. `runnel-enrich describe` reads a block through this, so it describes a
/// block whose schemas are still to be written. Also returns the input columns the pipeline
/// declares, when it does.
pub(crate) fn check_block(
    pipeline: Option<&Path>,
    stage: Option<&str>,
) -> Result<(Valid, Option<BTreeSet<String>>), Failure> {
    read_block(pipeline, stage)
        .map(|(mut valid, input)| {
            valid.warnings = std::mem::take(&mut valid.warnings)
                .into_iter()
                .map(in_stage)
                .collect();
            (valid, input)
        })
        .map_err(|Failure(found)| Failure(found.into_iter().map(in_stage).collect()))
}

/// `pointer` of the rebuilt block (`/enrich/model`, `/output/stream_schemas/t`) at the stage `stage`
/// (`/enrich/<stage>/model`, `/enrich/<stage>/outputs/t/schema`). A pointer that is not in the block,
/// or is in a stage already, is returned as it is.
pub(crate) fn at_stage(stage: &str, pointer: &str) -> String {
    runnel_core::transform::shown_in(runnel_core::transform::Tool::Enrich, stage, pointer)
}

fn stage_required() -> Diagnostic {
    Diagnostic::new(
        "ENR-STAGE-REQUIRED",
        "pipeline",
        "/enrich",
        "This pipeline holds no enrich stage, so there is nothing for Runnel Enrich to run. Run it with `runnel run` or `runnel-transform run`.",
    )
}

fn read_block(
    pipeline: Option<&Path>,
    stage: Option<&str>,
) -> Result<(Valid, Option<BTreeSet<String>>), Failure> {
    // A Pipeline document that holds no enrich stage is no document of this tool: it is reported as
    // that before the loader checks it as the extraction it is, whose refusals name nothing the person
    // asked this tool about.
    if let Some(document) = pipeline
        .and_then(|path| std::fs::read(path).ok())
        .and_then(|bytes| runnel_core::transform::pipeline_document(&bytes))
        && runnel_core::transform::stages(&document, runnel_core::transform::Tool::Enrich)
            .is_empty()
    {
        return Err(Failure(vec![stage_required()]));
    }
    let loaded = load_documents_offline(pipeline, stage).map_err(Failure::of)?;
    let pipeline = pipeline_value(&loaded);
    let Some(block_value) = pipeline.get("enrich") else {
        return Err(Failure(vec![stage_required()]));
    };
    if !runnel_core::destinations::runtime(&loaded.destination_type)
        .is_some_and(|runtime| runtime.opens_store())
    {
        return Err(Failure(vec![Diagnostic::new(
            runnel_core::destinations::OPERATION_UNSUPPORTED,
            "destination",
            "/type",
            "This destination type has no writer for enrichment outputs in this build or this release.",
        )]));
    }
    let mut warnings = Vec::new();
    let stream_columns = input_columns(&loaded, block_value);
    let input = match &stream_columns {
        Some(columns) => Some(columns.clone()),
        None => {
            warnings.push(
                Diagnostic::new(
                    "ENR-INPUT-SCHEMA-UNDECLARED",
                    "pipeline",
                    "/enrich/stream",
                    "The input columns are not declared offline, so operation names and `from: input.` columns were not checked against them: a run finds the rest.",
                )
                .with_detail(
                    "a runnel-view input has the origin pipeline's committed columns, which only a run can read",
                ),
            );
            None
        }
    };
    let mut block =
        runnel_enrich::parse_enrich(block_value, &pipeline, input.as_ref()).map_err(Failure)?;
    if block.model.pricing.is_none() {
        warnings.push(Diagnostic::new(
            "ENR-PRICING-MISSING",
            "pipeline",
            "/enrich/model/pricing",
            "Model pricing is missing. USD estimates and reported costs are zero.",
        ));
    }
    let dir = loaded
        .pipeline_dir
        .clone()
        .unwrap_or_else(|| PathBuf::from("."));
    // The instruction files of analysis fields are read into the block, so digests and calls use
    // their text.
    if let Err(path) =
        runnel_enrich::resolve_instructions(&mut block, &|path| read_text(&dir, path).ok())
    {
        return Err(Failure(vec![
            Diagnostic::new(
                "ENR-PROMPT-FILE-UNREADABLE",
                "pipeline",
                "/enrich/outputs",
                "An instruction file of an analysis field cannot be read.",
            )
            .with_detail(path),
        ]));
    }
    let files = read_files(&block, &dir, &mut warnings)?;
    let outputs = reports(&block, &files);
    Ok((
        Valid {
            loaded,
            block,
            outputs,
            warnings,
            files,
        },
        input,
    ))
}

/// A stage with no `budget.max_tokens` is refused: every stage that can spend has a total, so no
/// caller (the command line, a scheduler or an agent through MCP) can run one without a bound.
fn require_token_limit(block: &EnrichBlock) -> Result<(), Failure> {
    if block
        .budget
        .as_ref()
        .is_some_and(|budget| budget.max_tokens.is_some())
    {
        return Ok(());
    }
    Err(Failure(vec![
        Diagnostic::new(
            "ENR-TOKEN-LIMIT-REQUIRED",
            "pipeline",
            "/enrich/budget/max_tokens",
            "This stage sets no token total, so nothing bounds what it may spend. Set enrich.<stage>.budget.max_tokens, with an optional enrich.<stage>.budget.period (day or month).",
        )
        .with_detail("key `enrich.<stage>.budget.max_tokens`"),
    ]))
}

/// The pipeline as the engine reads it: the Pipeline document, with the `output` block that the
/// loader folded into the destination put back. The pointers of a finding are those of the rebuilt
/// block (`/output/stream_schemas/...`); [`in_stage`] shows them where the document holds the value.
pub(crate) fn pipeline_value(loaded: &ValidatedConfiguration) -> Value {
    let mut pipeline =
        runnel_core::transform::pipeline_document(&loaded.pipeline_bytes).unwrap_or(Value::Null);
    let destination = runnel_core::destinations::destination_document(&loaded.destination_bytes)
        .unwrap_or(Value::Null);
    let mut output = Map::new();
    for field in runnel_core::documents::PIPELINE_OWNED_DESTINATION_FIELDS {
        if let Some(value) = destination.get(*field) {
            output.insert((*field).to_owned(), value.clone());
        }
    }
    if let Some(object) = pipeline.as_object_mut()
        && !output.is_empty()
    {
        object
            .entry("output")
            .or_insert_with(|| Value::Object(Map::new()));
        if let Some(Value::Object(existing)) = object.get_mut("output") {
            for (key, value) in output {
                existing.entry(key).or_insert(value);
            }
        }
    }
    pipeline
}

/// The columns the enrich stream is known to have: a `files` source that declares them. `None` for
/// every other input.
fn input_columns(loaded: &ValidatedConfiguration, block: &Value) -> Option<BTreeSet<String>> {
    if loaded.source_type != runnel_files::SOURCE_TYPE {
        return None;
    }
    let stream = block.get("stream")?.as_str()?;
    let declared = loaded
        .plan
        .source_adapter_plan()
        .map(runnel_files::declared_schemas)?;
    let schema = declared.get(stream)?;
    Some(schema.fields().iter().map(|f| f.name().clone()).collect())
}

/// Reads the prompt files and the taxonomy files the block names, relative to `dir`.
fn read_files(
    block: &EnrichBlock,
    dir: &Path,
    warnings: &mut Vec<Diagnostic>,
) -> Result<Files, Failure> {
    let mut files = Files::default();
    let mut failures = Vec::new();
    for output in &block.outputs {
        for operation in &output.operations {
            let at = format!(
                "/enrich/outputs/{}/operations/{}",
                output.table, operation.name
            );
            let key = (output.table.clone(), operation.name.clone());
            if let Some(prompt) = &operation.prompt {
                match read_text(dir, prompt) {
                    Err(reason) => failures.push(
                        Diagnostic::new(
                            "ENR-PROMPT-FILE-UNREADABLE",
                            "pipeline",
                            format!("{at}/prompt"),
                            "A prompt file cannot be read.",
                        )
                        .with_detail(format!("{prompt}: {reason}")),
                    ),
                    Ok(text) => match runnel_enrich::check_prompt_template(&text) {
                        Err(reason) => failures.push(
                            Diagnostic::new(
                                "ENR-PROMPT-FILE-UNREADABLE",
                                "pipeline",
                                format!("{at}/prompt"),
                                "A prompt file is not a valid MiniJinja template.",
                            )
                            .with_detail(format!("{prompt}: {reason}")),
                        ),
                        Ok(()) => {
                            files.prompts.insert(key.clone(), text);
                        }
                    },
                }
            }
            if let OperationKind::Structured { instructions, .. } = &operation.kind {
                match read_instructions(dir, instructions) {
                    Ok(text) => {
                        files.prompts.insert(key.clone(), text);
                    }
                    Err((file, reason)) => failures.push(
                        Diagnostic::new(
                            "ENR-PROMPT-FILE-UNREADABLE",
                            "pipeline",
                            format!("{at}/instructions"),
                            "An instruction file cannot be read.",
                        )
                        .with_detail(format!("{file}: {reason}")),
                    ),
                }
            }
            if let OperationKind::Classification(classification) = &operation.kind
                && let TaxonomyRef::File { path } = &classification.taxonomy
            {
                match read_taxonomy(dir, path, &at) {
                    Ok(Some(taxonomy)) => {
                        files.taxonomies.insert(key, taxonomy);
                    }
                    Ok(None) => warnings.push(
                        Diagnostic::new(
                            "ENR-TAXONOMY-NOT-APPROVED-YET",
                            "pipeline",
                            format!("{at}/taxonomy/file"),
                            "The taxonomy file does not exist yet: the classification stays null until one is approved.",
                        )
                        .with_detail(path.clone()),
                    ),
                    Err(found) => failures.extend(found),
                }
            }
        }
    }
    if failures.is_empty() {
        Ok(files)
    } else {
        Err(Failure(failures))
    }
}

/// Reads and checks one taxonomy file. `Ok(None)` when it does not exist.
fn read_taxonomy(dir: &Path, path: &str, at: &str) -> Result<Option<Taxonomy>, Vec<Diagnostic>> {
    let full = dir.join(path);
    if !full.exists() {
        return Ok(None);
    }
    let text = read_text(dir, path).map_err(|reason| {
        vec![
            Diagnostic::new(
                "ENR-TAXONOMY-FILE-UNREADABLE",
                "pipeline",
                format!("{at}/taxonomy/file"),
                "A taxonomy file cannot be read.",
            )
            .with_detail(format!("{path}: {reason}")),
        ]
    })?;
    let taxonomy = runnel_enrich::parse_taxonomy_yaml(&text).map_err(|found| {
        found
            .into_iter()
            .map(|d| d.with_detail(format!("in {path}")))
            .collect::<Vec<_>>()
    })?;
    if taxonomy.status != TaxonomyStatus::Approved {
        return Err(vec![
            Diagnostic::new(
                "ENR-TAXONOMY-DRAFT",
                "taxonomy",
                "/status",
                "The taxonomy file is a draft: Runnel Enrich classifies only with an approved taxonomy.",
            )
            .with_detail(format!("in {path}")),
        ]);
    }
    Ok(Some(taxonomy))
}

/// The instruction files of a structured operation, joined in order by a blank line. The error is the
/// first file that cannot be read, and why.
fn read_instructions(dir: &Path, files: &[String]) -> Result<String, (String, String)> {
    let mut texts = Vec::with_capacity(files.len());
    for file in files {
        texts.push(read_text(dir, file).map_err(|reason| (file.clone(), reason))?);
    }
    Ok(texts.join("\n\n"))
}

/// The text of `relative` under `dir`, at most [`MAX_FILE_BYTES`], as UTF-8. The error says why not.
fn read_text(dir: &Path, relative: &str) -> Result<String, String> {
    let path = dir.join(relative);
    let metadata = std::fs::metadata(&path).map_err(|e| e.kind().to_string())?;
    if !metadata.is_file() {
        return Err("not a file".to_owned());
    }
    if metadata.len() > MAX_FILE_BYTES {
        return Err("larger than 256 KiB".to_owned());
    }
    std::fs::read_to_string(&path).map_err(|e| e.kind().to_string())
}

fn reports(block: &EnrichBlock, files: &Files) -> Vec<OutputReport> {
    block
        .outputs
        .iter()
        .map(|output| {
            let prompt = |name: &str| {
                files
                    .prompts
                    .get(&(output.table.clone(), name.to_owned()))
                    .cloned()
            };
            let taxonomy = |name: &str| {
                files
                    .taxonomies
                    .get(&(output.table.clone(), name.to_owned()))
                    .map(Taxonomy::identity)
            };
            OutputReport {
                table: output.table.clone(),
                digest: runnel_enrich::output_digest(block, output, &prompt, &taxonomy),
                operations: output
                    .operations
                    .iter()
                    .map(|operation| OperationReport {
                        name: operation.name.clone(),
                        kind: operation.kind.name(),
                        digest: runnel_enrich::operation_digest(
                            &block.model,
                            operation,
                            prompt(&operation.name).as_deref(),
                            taxonomy(&operation.name).as_ref(),
                        ),
                    })
                    .collect(),
            }
        })
        .collect()
}

/// The `--json` report: what `runnel validate` prints for the documents, then what the enrich checks
/// found.
fn report_value(valid: &Valid) -> Value {
    let mut value = serde_json::to_value(&valid.loaded.report).expect("report serializes");
    let object = value.as_object_mut().expect("the report is an object");
    object.insert(
        "enrich".to_owned(),
        json!({
            "stream": valid.block.stream,
            "model": valid.block.model.name,
            "outputs": valid.outputs.iter().map(|output| {
                let mut entry = Map::new();
                entry.insert("table".to_owned(), json!(output.table));
                entry.insert("digest".to_owned(), json!(output.digest));
                entry.insert(
                    "operations".to_owned(),
                    json!(output.operations.iter().map(|op| json!({
                        "name": op.name,
                        "kind": op.kind,
                        "digest": op.digest,
                    })).collect::<Vec<_>>()),
                );
                Value::Object(entry)
            }).collect::<Vec<_>>(),
        }),
    );
    if !valid.warnings.is_empty() {
        object.insert(
            "warnings".to_owned(),
            serde_json::to_value(&valid.warnings).expect("diagnostics serialize"),
        );
    }
    value
}

/// Runs the command on `console` and returns its exit code: `0` when valid, `2` when not.
pub fn execute(args: &ValidateArgs, console: &mut dyn Console) -> u8 {
    match check(args) {
        Ok(valid) if args.json => {
            console.out(
                &serde_json::to_string_pretty(&report_value(&valid)).expect("report serializes"),
            );
            EXIT_SUCCESS
        }
        Ok(valid) => {
            let report = &valid.loaded.report;
            console.out(&format!(
                "Pipeline is valid ({} selected stream(s)).",
                report.selected_streams
            ));
            console.out(&format!("Source type: {}", report.source_type));
            console.out(&format!("Pipeline SHA-256: {}", report.pipeline_sha256));
            for output in &valid.outputs {
                console.out(&format!(
                    "Output {}: {} operation(s), digest {}.",
                    output.table,
                    output.operations.len(),
                    output.digest
                ));
                for operation in &output.operations {
                    console.out(&format!(
                        "  {} ({}): {}",
                        operation.name, operation.kind, operation.digest
                    ));
                }
            }
            for warning in &valid.warnings {
                console.out(&format!("Warning: {warning}"));
            }
            EXIT_SUCCESS
        }
        Err(failure) => {
            if args.json {
                console.err(&serde_json::to_string(&failure.0).expect("diagnostics serialize"));
            } else {
                console.err_raw(&failure.stderr_text());
            }
            EXIT_NOT_STARTED
        }
    }
}

pub(crate) fn warn_if_unpriced(valid: &Valid, console: &mut dyn Console) {
    for warning in valid
        .warnings
        .iter()
        .filter(|warning| warning.code == "ENR-PRICING-MISSING")
    {
        console.err(&format!("Warning: {warning}"));
    }
}

/// The process entry of `runnel-enrich validate`.
pub fn validate(args: &ValidateArgs) -> ExitCode {
    ExitCode::from(execute(args, &mut Process))
}
