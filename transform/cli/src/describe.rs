//! `runnel-transform describe`: print what a `transform` stage reads and writes, offline.
//!
//! The command loads the Connection as `runnel-transform validate` does (the same documents, the same
//! diagnostics) and prints, per stage: the stage id; each input with its relation name, its origin
//! connection and its stream; and each output with its SQL file, primary key, `order_by`, declared
//! schema and the id of its output connection. It does not plan the SQL, writes nothing, opens no
//! store and exits `0`; a Connection that does not load exits `2` with the diagnostics of
//! `runnel-transform validate`.
//!

use std::path::PathBuf;
use std::process::ExitCode;

use runnel_core::ValidatedConfiguration;
use runnel_runtime::exit::{EXIT_NOT_STARTED, EXIT_SUCCESS};
use runnel_runtime::result::{Console, Process};
use serde_json::{Value, json};

use crate::command::{check_connection, load_documents_offline};
use crate::transform::run::{OutputSpec, plan_of, stream_names};
use crate::validate::{Failure, Finding};

/// The version of the `--json` shape.
const SCHEMA_VERSION: u64 = 1;
/// The code of a `--stage` that names no stage of the Connection.
const STAGE_NOT_FOUND: &str = "RNL-STAGE-NOT-FOUND";
/// The joiner of a stage id and an output table name in an output connection id.
const OUTPUT_ID_JOINER: &str = "--";

/// The flags of `runnel-transform describe`.
#[derive(clap::Args, Clone, Default)]
pub struct DescribeArgs {
    /// Connection document that holds the `transform` stage. It names its source and destination
    /// documents itself.
    #[arg(long)]
    pub connection: Option<PathBuf>,
    /// The stage to describe: its key under `transform`. Without it, every Runnel Transform stage of the
    /// Connection is described.
    #[arg(long, value_name = "ID")]
    pub stage: Option<String>,
    /// Print the description as JSON.
    #[arg(long)]
    pub json: bool,
}

/// One input of a stage: the relation its SQL reads, and where the rows come from.
struct Input {
    relation: String,
    /// The origin connection a `runnel-view` input reads; `None` for any other source.
    origin_connection: Option<String>,
    stream: String,
}

/// One output of a stage, read.
struct Output {
    spec: OutputSpec,
    sql_file: String,
    connection_id: String,
}

/// One stage: its id, inputs and outputs.
struct Stage {
    id: String,
    inputs: Vec<Input>,
    outputs: Vec<Output>,
}

/// The id of the output connection of `table` of the stage `stage_id`: `<stage>--<table>`.
fn output_connection_id(stage_id: &str, table: &str) -> String {
    format!("{stage_id}{OUTPUT_ID_JOINER}{table}")
}

/// The stage `id`, read from the Connection loaded for that stage.
fn stage_of(loaded: &ValidatedConfiguration, id: &str) -> Result<Stage, Failure> {
    let failed = |failure| Failure(Finding::of(failure));
    let plan = plan_of(loaded)
        .map_err(failed)?
        .ok_or_else(|| failed(crate::command::block_required()))?;
    let connection = runnel_core::transform::connection_document(&loaded.connection_bytes)
        .unwrap_or(Value::Null);
    let origin_connection = loaded
        .plan
        .source_adapter_plan()
        .filter(|_| crate::validate::reads_another_connection(loaded))
        .and_then(|plan| plan.get("origin")?.get("connection_id")?.as_str())
        .map(str::to_owned);
    let inputs = stream_names(loaded)
        .unwrap_or_default()
        .into_values()
        .map(|name| Input {
            relation: name.clone(),
            origin_connection: origin_connection.clone(),
            stream: name,
        })
        .collect();
    let outputs = plan
        .outputs
        .into_iter()
        .map(|spec| Output {
            sql_file: connection["transform"]["outputs"][&spec.table]["sql"]
                .as_str()
                .unwrap_or_default()
                .to_owned(),
            connection_id: output_connection_id(id, &spec.table),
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
            "origin_connection": input.origin_connection,
            "stream": input.stream,
        })).collect::<Vec<_>>(),
        "outputs": stage.outputs.iter().map(|output| json!({
            "table": output.spec.table,
            "sql": output.sql_file,
            "primary_key": output.spec.primary_key,
            "order_by": output.spec.order_by,
            "schema": output.spec.schema,
            "connection_id": output.connection_id,
        })).collect::<Vec<_>>(),
    })
}

fn describe_text(stages: &[Stage], console: &mut dyn Console) {
    for stage in stages {
        console.out(&format!("Stage {}", stage.id));
        for input in &stage.inputs {
            let origin = input
                .origin_connection
                .as_deref()
                .map_or_else(String::new, |id| format!(" of connection {id}"));
            console.out(&format!(
                "  Input {} <- stream {}{origin}",
                input.relation, input.stream
            ));
        }
        for output in &stage.outputs {
            console.out(&format!(
                "  Output {} -> connection {}",
                output.spec.table, output.connection_id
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
        args.connection.as_deref(),
        runnel_core::transform::Tool::Transform,
    );
    let wanted: Vec<Option<&str>> = match &args.stage {
        Some(stage) => vec![Some(stage.as_str())],
        None if ids.len() > 1 => ids.iter().map(|id| Some(id.as_str())).collect(),
        None => vec![None],
    };
    if let Some(named) = &args.stage {
        // The old single block is one stage, named by the id of its Connection.
        let held = if ids.is_empty() {
            let loaded = load_documents_offline(args.connection.as_deref(), None)
                .map_err(|failure| Failure(Finding::of(failure)))?;
            vec![loaded.connection_id]
        } else {
            ids.clone()
        };
        if !held.contains(named) {
            return Err(Failure(vec![Finding::new(
                STAGE_NOT_FOUND,
                "/transform".to_owned(),
                "--stage names a stage the connection does not hold.",
                format!(
                    "stage `{named}`; the connection's stage is `{}`",
                    held.join("`, `")
                ),
            )]));
        }
    }
    wanted
        .into_iter()
        .map(|stage| {
            let loaded = load_documents_offline(args.connection.as_deref(), stage)
                .map_err(|failure| Failure(Finding::of(failure)))?;
            check_connection(&loaded).map_err(|failure| Failure(Finding::of(failure)))?;
            stage_of(&loaded, &loaded.connection_id)
        })
        .collect()
}

/// Runs the command on `console` and returns its exit code: `0`, or `2` when the Connection does not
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
