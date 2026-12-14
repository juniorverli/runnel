//! `runnel-transform describe`: print what a `transform` stage reads and writes, offline.
//!
//! The command loads the Pipeline as `runnel-transform validate` does (the same documents, the same
//! diagnostics) and prints, per stage: the stage id; each input with its relation name, its origin
//! pipeline and its stream; and each output with its SQL file, primary key, `order_by`, declared
//! schema and the id of its output pipeline. It does not plan the SQL, writes nothing, opens no
//! store and exits `0`; a Pipeline that does not load exits `2` with the diagnostics of
//! `runnel-transform validate`.
//!

use std::path::PathBuf;
use std::process::ExitCode;

use runnel_core::ValidatedConfiguration;
use runnel_runtime::exit::{EXIT_NOT_STARTED, EXIT_SUCCESS};
use runnel_runtime::result::{Console, Process};
use serde_json::{Value, json};

use crate::command::{check_pipeline, load_documents_offline};
use crate::transform::run::{OutputSpec, plan_of, stream_names};
use crate::validate::{Failure, Finding};

/// The version of the `--json` shape.
const SCHEMA_VERSION: u64 = 1;
/// The code of a `--stage` that names no stage of the Pipeline.
const STAGE_NOT_FOUND: &str = "RNL-STAGE-NOT-FOUND";
/// The joiner of a stage id and an output table name in an output pipeline id.
const OUTPUT_ID_JOINER: &str = "--";

/// The flags of `runnel-transform describe`.
#[derive(clap::Args, Clone, Default)]
pub struct DescribeArgs {
    /// Pipeline document that holds the `transform` stage. It names its source and destination
    /// documents itself.
    #[arg(long)]
    pub pipeline: Option<PathBuf>,
    /// The stage to describe: its key under `transform`. Without it, every Runnel Transform stage of the
    /// Pipeline is described.
    #[arg(long, value_name = "ID")]
    pub stage: Option<String>,
    /// Print the description as JSON.
    #[arg(long)]
    pub json: bool,
}

/// One input of a stage: the relation its SQL reads, and where the rows come from.
struct Input {
    relation: String,
    /// The origin pipeline a `runnel-view` input reads; `None` for any other source.
    origin_pipeline: Option<String>,
    stream: String,
}

/// One output of a stage, read.
struct Output {
    spec: OutputSpec,
    sql_file: String,
    pipeline_id: String,
}

/// One stage: its id, inputs and outputs.
struct Stage {
    id: String,
    inputs: Vec<Input>,
    outputs: Vec<Output>,
}

/// The id of the output pipeline of `table` of the stage `stage_id`: `<stage>--<table>`.
fn output_pipeline_id(stage_id: &str, table: &str) -> String {
    format!("{stage_id}{OUTPUT_ID_JOINER}{table}")
}

/// The stage `id`, read from the Pipeline loaded for that stage.
fn stage_of(loaded: &ValidatedConfiguration, id: &str) -> Result<Stage, Failure> {
    let failed = |failure| Failure(Finding::of(failure));
    let plan = plan_of(loaded)
        .map_err(failed)?
        .ok_or_else(|| failed(crate::command::block_required()))?;
    let pipeline =
        runnel_core::transform::pipeline_document(&loaded.pipeline_bytes).unwrap_or(Value::Null);
    let origin_pipeline = loaded
        .plan
        .source_adapter_plan()
        .filter(|_| crate::validate::reads_another_pipeline(loaded))
        .and_then(|plan| plan.get("origin")?.get("pipeline_id")?.as_str())
        .map(str::to_owned);
    let inputs = stream_names(loaded)
        .unwrap_or_default()
        .into_values()
        .map(|name| Input {
            relation: name.clone(),
            origin_pipeline: origin_pipeline.clone(),
            stream: name,
        })
        .collect();
    let outputs = plan
        .outputs
        .into_iter()
        .map(|spec| Output {
            sql_file: pipeline["transform"]["outputs"][&spec.table]["sql"]
                .as_str()
                .unwrap_or_default()
                .to_owned(),
            pipeline_id: output_pipeline_id(id, &spec.table),
            spec,
        })
        .collect();
    Ok(Stage {
        id: id.to_owned(),
        inputs,
        outputs,
    })
}

fn stage_value(stage: &Stage) -> Value {
    json!({
        "id": stage.id,
        "inputs": stage.inputs.iter().map(|input| json!({
            "relation": input.relation,
            "origin_pipeline": input.origin_pipeline,
            "stream": input.stream,
        })).collect::<Vec<_>>(),
        "outputs": stage.outputs.iter().map(|output| json!({
            "table": output.spec.table,
            "sql": output.sql_file,
            "primary_key": output.spec.primary_key,
            "order_by": output.spec.order_by,
            "schema": output.spec.schema,
            "pipeline_id": output.pipeline_id,
        })).collect::<Vec<_>>(),
    })
}

fn describe_text(stages: &[Stage], console: &mut dyn Console) {
    for stage in stages {
        console.out(&format!("Stage {}", stage.id));
        for input in &stage.inputs {
            let origin = input
                .origin_pipeline
                .as_deref()
                .map_or_else(String::new, |id| format!(" of pipeline {id}"));
            console.out(&format!(
                "  Input {} <- stream {}{origin}",
                input.relation, input.stream
            ));
        }
        for output in &stage.outputs {
            console.out(&format!(
                "  Output {} -> pipeline {}",
                output.spec.table, output.pipeline_id
            ));
            console.out(&format!("    SQL: {}", output.sql_file));
            console.out(&format!(
                "    Primary key: {}",
                output.spec.primary_key.join(", ")
            ));
            if let Some(order) = &output.spec.order_by {
                console.out(&format!("    Order by: {order}"));
            }
            if output.spec.schema.is_object() {
                console.out("    Schema:");
                let text =
                    serde_json::to_string_pretty(&output.spec.schema).expect("schema serializes");
                for line in text.lines() {
                    console.out(&format!("      {line}"));
                }
            }
        }
    }
}

/// One stage for each load: the stage `--stage` names, else every stage of the map of stages, else
/// the one stage of the old single block. A stage loads under its own id.
fn load(args: &DescribeArgs) -> Result<Vec<Stage>, Failure> {
    let ids = runnel_runtime::load::stage_ids(
        args.pipeline.as_deref(),
        runnel_core::transform::Tool::Transform,
    );
    let wanted: Vec<Option<&str>> = match &args.stage {
        Some(stage) => vec![Some(stage.as_str())],
        None if ids.len() > 1 => ids.iter().map(|id| Some(id.as_str())).collect(),
        None => vec![None],
    };
    if let Some(named) = &args.stage {
        // The old single block is one stage, named by the id of its Pipeline.
        let held = if ids.is_empty() {
            let loaded = load_documents_offline(args.pipeline.as_deref(), None)
                .map_err(|failure| Failure(Finding::of(failure)))?;
            vec![loaded.pipeline_id]
        } else {
            ids.clone()
        };
        if !held.contains(named) {
            return Err(Failure(vec![Finding::new(
                STAGE_NOT_FOUND,
                "/transform".to_owned(),
                "--stage names a stage the pipeline does not hold.",
                format!(
                    "stage `{named}`; the pipeline's stage is `{}`",
                    held.join("`, `")
                ),
            )]));
        }
    }
    wanted
        .into_iter()
        .map(|stage| {
            let loaded = load_documents_offline(args.pipeline.as_deref(), stage)
                .map_err(|failure| Failure(Finding::of(failure)))?;
            check_pipeline(&loaded).map_err(|failure| Failure(Finding::of(failure)))?;
            stage_of(&loaded, &loaded.pipeline_id)
        })
        .collect()
}

/// Runs the command on `console` and returns its exit code: `0`, or `2` when the Pipeline does not
/// load or has no such stage.
pub fn execute(args: &DescribeArgs, console: &mut dyn Console) -> u8 {
    match load(args) {
        Ok(stages) => {
            if args.json {
                let value = json!({
                    "schema_version": SCHEMA_VERSION,
                    "tool": "runnel-transform",
                    "stages": stages.iter().map(stage_value).collect::<Vec<_>>(),
                });
                console.out(&serde_json::to_string_pretty(&value).expect("description serializes"));
            } else {
                describe_text(&stages, console);
            }
            EXIT_SUCCESS
        }
        Err(failure) => {
            if args.json {
                let values: Vec<Value> = failure.0.iter().map(Finding::to_value).collect();
                console.err(&serde_json::to_string(&values).expect("diagnostics serialize"));
            } else {
                console.err_raw(&failure.to_string());
            }
            EXIT_NOT_STARTED
        }
    }
}

/// The process entry of `runnel-transform describe`.
pub fn describe(args: &DescribeArgs) -> ExitCode {
    ExitCode::from(execute(args, &mut Process))
}
