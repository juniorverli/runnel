//! The pipelines of a Pipeline file's stages, which `runnel-ops migrate` moves besides the
//! Pipeline's own destination.
//!
//! A stage (a key of `transform`, run by Runnel Transform, or of `enrich`, run by Runnel Enrich)
//! keeps its state in a pipeline of its own, named by the stage id, and writes each output table
//! through the pipeline `<stage>--<table>`. Each of them is a pipeline with a commit pointer and a
//! recorded output contract version, and each output holds the renamed control column, so each
//! is migrated like the destination of any other pipeline. Both ids and both destination
//! documents come from the code a stage run builds them with: [`runnel_core::load_stage`] for the
//! stage, and the shared derived-output runner for its outputs. The file names everything the
//! command needs, so it takes no flag for them.
use std::path::Path;

use runnel_core::transform::{Tool, stages};
use runnel_core::{ValidatedConfiguration, ValidationFailure};
use runnel_runtime::derived::Block;
use runnel_runtime::derived::output::{OutputSpec, destination_value, output_configurations};
use serde_json::Value;

/// The code of a stage over a destination that no stage writes to (a stage writes to an object
/// store or a local directory, unless it reads a `view` or `files` source as it is).
const DESTINATION_UNSUPPORTED: &str = "RNL-STAGE-DESTINATION-UNSUPPORTED";

/// One pipeline of a stage.
pub(super) struct Target {
    pub(super) tool: Tool,
    /// The stage id.
    pub(super) stage: String,
    /// The output table, or `None` for the stage's own pipeline.
    pub(super) table: Option<String>,
    pub(super) loaded: ValidatedConfiguration,
}

/// A stage that cannot have a pipeline of its own or any output: no tool runs it.
pub(super) struct Skipped {
    pub(super) tool: Tool,
    pub(super) stage: String,
    pub(super) code: &'static str,
}

/// Every pipeline of every stage of the file, in the order the file declares them: for each stage,
/// its own pipeline and then its outputs by table name.
#[derive(Default)]
pub(super) struct Found {
    pub(super) targets: Vec<Target>,
    pub(super) skipped: Vec<Skipped>,
}

/// The pipelines of the stages in the Pipeline file at `path`, loaded as a run loads them. `loaded`
/// is what the command loaded from the file for its own destination: a file whose source is read
/// as it is (`view`, `files`) loads as its first stage, whose own pipeline the command has already
/// taken, so it is not listed twice.
///
/// # Errors
/// The refusal of the loader for a stage that does not load, which the command reports before it
/// writes anything.
pub(super) fn find(
    path: &Path,
    loaded: &ValidatedConfiguration,
) -> Result<Found, ValidationFailure> {
    let document = runnel_core::read_document_value(path, "pipeline")?;
    let mut found = Found::default();
    for tool in Tool::ALL {
        for entry in stages(&document, tool) {
            let stage = match runnel_core::load_stage(path, tool, Some(entry.id)) {
                Ok(stage) => stage,
                Err(failure) if only_unsupported_destination(&failure) => {
                    found.skipped.push(Skipped {
                        tool,
                        stage: entry.id.to_owned(),
                        code: DESTINATION_UNSUPPORTED,
                    });
                    continue;
                }
                Err(failure) => return Err(failure),
            };
            let mut outputs = output_pipelines(tool, &stage)?;
            if stage.pipeline_id != loaded.pipeline_id {
                found.targets.push(Target {
                    tool,
                    stage: entry.id.to_owned(),
                    table: None,
                    loaded: stage,
                });
            }
            outputs.sort_by(|a, b| a.table.cmp(&b.table));
            for output in outputs {
                found.targets.push(Target {
                    tool,
                    stage: entry.id.to_owned(),
                    table: Some(output.table),
                    loaded: output.loaded,
                });
            }
        }
    }
    // Loading a stage notes it for the diagnostics of this thread; nothing of the command reads one.
    runnel_core::transform::note_stage(Tool::Transform, None);
    Ok(found)
}

fn only_unsupported_destination(failure: &ValidationFailure) -> bool {
    !failure.0.is_empty()
        && failure
            .0
            .iter()
            .all(|diagnostic| diagnostic.code == DESTINATION_UNSUPPORTED)
}

/// The output pipeline `<stage>--<table>` of each output table of the loaded stage, built as a run
/// builds it. The rows of an output are not needed: its SQL (Runnel Transform) or digest (Runnel
/// Enrich) only names a definition, and neither the primary key nor the order column changes the
/// pipeline id, where its state is kept or the format identity.
fn output_pipelines(
    tool: Tool,
    stage: &ValidatedConfiguration,
) -> Result<Vec<runnel_runtime::derived::output::OutputConfig>, ValidationFailure> {
    let block = match tool {
        Tool::Transform => Block::TRANSFORM,
        Tool::Enrich => Block::ENRICH,
    };
    let pipeline =
        runnel_core::transform::pipeline_document(&stage.pipeline_bytes).unwrap_or(Value::Null);
    let destination = destination_value(stage);
    let mut specs = Vec::new();
    for (table, output) in pipeline
        .get(tool.key())
        .and_then(|stage_block| stage_block.get("outputs"))
        .and_then(Value::as_object)
        .into_iter()
        .flatten()
    {
        let Some(schema) = destination
            .pointer(&format!("/stream_schemas/{table}"))
            .filter(|schema| schema.is_object())
        else {
            continue;
        };
        specs.push(OutputSpec {
            table: table.clone(),
            sql: String::new(),
            primary_key: output
                .get("primary_key")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
                .filter_map(|column| column.as_str().map(str::to_owned))
                .collect(),
            order_by: output
                .get("order_by")
                .and_then(Value::as_str)
                .map(str::to_owned),
            schema: schema.clone(),
        });
    }
    // The nested runs load their pipeline through the output family, which the process registers.
    runnel_runtime::derived::family::register().expect("output source registration rejected");
    // A `files` source's rows carry no identity of their own, so its outputs take a content identity.
    output_configurations(block, stage, &specs, stage.source_type == "files")
}
