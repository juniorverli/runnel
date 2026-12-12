//! `runnel connection add`: one stage of Sluice or Ouzel added to a Connection file that exists.
//!
//! The file is never reformatted: the stage's lines are inserted, the result is written to a temporary
//! file beside the Connection, checked as `validate` checks it (the Connection itself, then the tool's
//! own offline check as a child), and only then does it replace the file. Every refusal happens
//! before the Connection file is touched.
use super::insert::insert_stage;
use super::{Built, Problem, StreamInfo, ouzel_stage, print_problems, sluice_stage};
use crate::commands::companion::{self, ToolValidation};
use runnel_core::transform::{Form, Tool, stages};
use runnel_runtime::exit::{EXIT_NOT_STARTED, EXIT_SUCCESS};
use serde_json::Value;
use std::{
    ffi::OsString,
    path::{Path, PathBuf},
    process::ExitCode,
};

#[derive(clap::Args, Debug)]
pub(super) struct AddArgs {
    /// The Connection file to add the stage to.
    #[arg(long)]
    connection: PathBuf,
    /// The tool of the stage: `sluice` (SQL over the committed view) or `ouzel` (model classification).
    #[arg(long, value_parser = ["sluice", "ouzel"])]
    with: String,
    /// The stage id. Default `<connection id>-sluice`.
    #[arg(long = "sluice-stage", value_name = "ID")]
    sluice_stage: Option<String>,
    /// A stream the stage reads: STREAM, or CONNECTION:STREAM for another Connection of the bundle, with =AS to name the relation. Repeatable. Default every selected stream.
    #[arg(long = "sluice-input", value_name = "[CONNECTION:]STREAM[=AS]")]
    sluice_input: Vec<String>,
    /// The output table of an input, TABLE=RELATION. Repeatable. Default one table named after each input.
    #[arg(long = "sluice-table", value_name = "NAME=RELATION")]
    sluice_table: Vec<String>,
    /// The deduplication key of a table, TABLE=COLUMN[,COLUMN]. Default the stream's primary key.
    #[arg(long = "sluice-key", value_name = "TABLE=COLUMNS")]
    sluice_key: Vec<String>,
    /// The stage id. Default `<connection id>-ouzel`.
    #[arg(long = "ouzel-stage", value_name = "ID")]
    ouzel_stage: Option<String>,
    /// The stream the stage reads. Needed when the Connection selects several streams.
    #[arg(long = "ouzel-stream", value_name = "STREAM")]
    ouzel_stream: Option<String>,
    /// What the model reads: text:COLUMN, file, or files:CONTENT_TYPE_PREFIX.
    #[arg(long = "ouzel-input", value_name = "INPUT")]
    ouzel_input: Option<String>,
    /// An approved taxonomy file of the bundle. Default: a taxonomy to propose and approve.
    #[arg(long = "ouzel-taxonomy", value_name = "FILE")]
    ouzel_taxonomy: Option<String>,
    /// The classification operation's name. Default `classification`.
    #[arg(long = "ouzel-operation", value_name = "NAME")]
    ouzel_operation: Option<String>,
    /// The output table. Default `<stream>_enriched`.
    #[arg(long = "ouzel-table", value_name = "NAME")]
    ouzel_table: Option<String>,
    /// The output table's key, COLUMN[,COLUMN]. Default the stream's primary key.
    #[arg(long = "ouzel-key", value_name = "COLUMNS")]
    ouzel_key: Option<String>,
    /// The Vertex model, PROJECT/LOCATION/NAME.
    #[arg(long = "ouzel-model", value_name = "P/L/N")]
    ouzel_model: Option<String>,
    /// The most tokens, input plus output, the stage may use.
    #[arg(long = "ouzel-max-tokens", value_name = "N")]
    ouzel_max_tokens: Option<u64>,
    /// The period of that limit: day or month. Default: the total never restarts.
    #[arg(long = "ouzel-period", value_parser = ["day", "month"])]
    ouzel_period: Option<String>,
    /// The most input tokens one call may use.
    #[arg(long = "ouzel-max-input-tokens-per-item", value_name = "N")]
    ouzel_max_input_tokens_per_item: Option<u64>,
    /// The most output tokens one call may use.
    #[arg(long = "ouzel-max-output-tokens-per-item", value_name = "N")]
    ouzel_max_output_tokens_per_item: Option<u64>,
    /// Model prices for reporting, INPUT_TEXT,INPUT_AUDIO,OUTPUT, USD per million tokens.
    #[arg(long = "ouzel-pricing", value_name = "PRICES")]
    ouzel_pricing: Option<String>,
}

/// What a successful run reports.
struct Done {
    connection: PathBuf,
    stage: String,
    files: Vec<PathBuf>,
    warning: Option<String>,
}

pub(super) fn run(args: AddArgs, json: bool) -> ExitCode {
    match add(&args) {
        Ok(done) => {
            if json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&serde_json::json!({
                        "schema_version": 1,
                        "connection": done.connection,
                        "stage": done.stage,
                        "files": done.files,
                        "warning": done.warning,
                    }))
                    .expect("a result serializes")
                );
            } else {
                if let Some(warning) = &done.warning {
                    eprintln!("warning: {warning}");
                }
                println!(
                    "Added stage {} to {}. Next: review it, run `runnel validate --connection {}`, then commit.",
                    done.stage,
                    done.connection.display(),
                    done.connection.display()
                );
            }
            ExitCode::from(EXIT_SUCCESS)
        }
        Err(problems) => {
            print_problems(&problems, json);
            ExitCode::from(EXIT_NOT_STARTED)
        }
    }
}

/// Removes what a failed run staged: the temporary Connection and the starter files it wrote.
struct Cleanup(Vec<PathBuf>);

impl Drop for Cleanup {
    fn drop(&mut self) {
        for path in &self.0 {
            let _ = std::fs::remove_file(path);
        }
    }
}

fn refuse_foreign_flags(args: &AddArgs) -> Result<(), Problem> {
    let sluice_flags = args.sluice_stage.is_some()
        || !args.sluice_input.is_empty()
        || !args.sluice_table.is_empty()
        || !args.sluice_key.is_empty();
    let ouzel_flags = args.ouzel_stage.is_some()
        || args.ouzel_stream.is_some()
        || args.ouzel_input.is_some()
        || args.ouzel_taxonomy.is_some()
        || args.ouzel_operation.is_some()
        || args.ouzel_table.is_some()
        || args.ouzel_key.is_some()
        || args.ouzel_model.is_some()
        || args.ouzel_max_tokens.is_some()
        || args.ouzel_period.is_some()
        || args.ouzel_max_input_tokens_per_item.is_some()
        || args.ouzel_max_output_tokens_per_item.is_some()
        || args.ouzel_pricing.is_some();
    match (args.with.as_str(), sluice_flags, ouzel_flags) {
        ("sluice", _, true) => Err(Problem::refused(
            "--with sluice does not take --ouzel-* flags",
        )),
        ("ouzel", true, _) => Err(Problem::refused(
            "--with ouzel does not take --sluice-* flags",
        )),
        _ => Ok(()),
    }
}

fn streams_of(loaded: &runnel_core::ValidatedConfiguration) -> Vec<StreamInfo> {
    loaded
        .plan
        .discover_streams()
        .into_iter()
        .map(|stream| StreamInfo {
            name: stream.name,
            schema: stream.json_schema,
            primary_key: stream.primary_key,
        })
        .collect()
}

fn build(
    args: &AddArgs,
    connection_id: &str,
    directory: &Path,
    streams: &[StreamInfo],
    schema: Option<&Value>,
) -> Result<Built, Problem> {
    let selected: Vec<String> = streams.iter().map(|stream| stream.name.clone()).collect();
    if args.with == "sluice" {
        sluice_stage::build(
            connection_id,
            streams,
            &selected,
            &sluice_stage::Flags {
                stage: args.sluice_stage.clone(),
                inputs: args.sluice_input.clone(),
                tables: args.sluice_table.clone(),
                keys: args.sluice_key.clone(),
            },
        )
    } else {
        ouzel_stage::build(
            connection_id,
            directory,
            streams,
            &selected,
            &ouzel_stage::Flags {
                stage: args.ouzel_stage.clone(),
                stream: args.ouzel_stream.clone(),
                input: args.ouzel_input.clone(),
                taxonomy: args.ouzel_taxonomy.clone(),
                operation: args.ouzel_operation.clone(),
                table: args.ouzel_table.clone(),
                key: args.ouzel_key.clone(),
                model: args.ouzel_model.clone(),
                max_tokens: args.ouzel_max_tokens,
                period: args.ouzel_period.clone(),
                max_input_tokens_per_item: args.ouzel_max_input_tokens_per_item,
                max_output_tokens_per_item: args.ouzel_max_output_tokens_per_item,
                pricing: args.ouzel_pricing.clone(),
            },
            schema,
        )
    }
}

fn io_problem(action: &str, path: &Path, error: &std::io::Error) -> Problem {
    Problem::refused(format!("cannot {action} {}: {error}", path.display()))
}

/// The tool's own offline check of the stage, as a child on the temporary Connection file.
fn child_args(temporary: &Path, stage: &str) -> Vec<OsString> {
    vec![
        "--connection".into(),
        temporary.into(),
        "--stage".into(),
        stage.into(),
    ]
}

/// The output schema Ouzel computes for the stage's table, or why it could not be read.
fn computed_schema(temporary: &Path, stage: &str, table: &str) -> Result<Option<Value>, Problem> {
    let program = match companion::installed(&companion::OUZEL) {
        Ok(located) => located.path,
        Err(_) => return Ok(None),
    };
    let mut command = runnel_runtime::companion::companion_command(&program);
    command
        .arg("validate")
        .args(child_args(temporary, stage))
        .args(["--print-schema", table]);
    let output = command
        .output()
        .map_err(|error| Problem::refused(format!("could not start ouzel: {error}")))?;
    if !output.status.success() {
        let mut text = String::from_utf8_lossy(&output.stdout).into_owned();
        text.push_str(&String::from_utf8_lossy(&output.stderr));
        return Err(Problem::refused(format!(
            "ouzel refused the stage: {}",
            text.trim()
        )));
    }
    serde_json::from_slice(&output.stdout)
        .map(Some)
        .map_err(|_| Problem::refused("ouzel did not print a table schema"))
}

fn add(args: &AddArgs) -> Result<Done, Vec<Problem>> {
    refuse_foreign_flags(args).map_err(|problem| vec![problem])?;
    let path = &args.connection;
    let text =
        std::fs::read_to_string(path).map_err(|error| vec![io_problem("read", path, &error)])?;
    let value: Value = serde_saphyr::from_str(&text).map_err(|_| {
        vec![Problem::refused(format!(
            "{} is not a YAML document",
            path.display()
        ))]
    })?;
    let tool = if args.with == "sluice" {
        Tool::Sluice
    } else {
        Tool::Ouzel
    };
    // A key written in flow style is refused first: no check of what is there could make it extendable.
    insert_stage(&text, tool.key(), "probe", &[])
        .map_err(|refused| vec![Problem::coded(refused.code, refused.message)])?;
    let loaded = runnel_core::load_connection(path, runnel_core::LoadScope::All, None)
        .map_err(|failure| failure.0.iter().map(Problem::of).collect::<Vec<_>>())?;
    let directory = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."))
        .to_path_buf();
    let streams = streams_of(&loaded);

    if stages(&value, tool)
        .iter()
        .any(|entry| entry.form == Form::Legacy)
    {
        return Err(vec![Problem::coded(
            "RNL-CONNECTION-ADD-OLD-BLOCK",
            format!(
                "{} writes its {} block in the old single form, which names no stage: rewrite it as a map of stages by hand, then add",
                path.display(),
                tool.key()
            ),
        )]);
    }
    let first = build(args, &loaded.connection_id, &directory, &streams, None)
        .map_err(|problem| vec![problem])?;
    if !runnel_core::valid_document_id(&first.id) {
        return Err(vec![Problem::coded(
            "RNL-STAGE-ID-INVALID",
            format!("{:?} is not a valid stage id", first.id),
        )]);
    }
    let taken = [Tool::Sluice, Tool::Ouzel].iter().any(|other| {
        stages(&value, *other)
            .iter()
            .any(|entry| entry.id == Some(first.id.as_str()))
    }) || first.id == loaded.connection_id
        && loaded.source_type != "view"
        && loaded.source_type != "files";
    if taken {
        return Err(vec![Problem::coded(
            "RNL-STAGE-ID-TAKEN",
            format!(
                "the stage id {:?} is already a stage or the id of the Connection",
                first.id
            ),
        )]);
    }
    for (relative, _) in &first.files {
        let target = directory.join(relative);
        if target.exists() {
            return Err(vec![Problem::refused(format!(
                "{} exists: `connection add` writes no file over another",
                target.display()
            ))]);
        }
    }

    let mut cleanup = Cleanup(Vec::new());
    let temporary = directory.join(format!(
        ".{}.add-{}",
        path.file_name()
            .and_then(|name| name.to_str())
            .unwrap_or("connection.yaml"),
        std::process::id()
    ));
    cleanup.0.push(temporary.clone());
    let mut written: Vec<PathBuf> = Vec::new();
    for (relative, content) in &first.files {
        let target = directory.join(relative);
        if let Some(parent) = target.parent() {
            std::fs::create_dir_all(parent)
                .map_err(|error| vec![io_problem("create", parent, &error)])?;
        }
        std::fs::write(&target, content)
            .map_err(|error| vec![io_problem("write", &target, &error)])?;
        cleanup.0.push(target);
        written.push(relative.clone());
    }
    let insert = |built: &Built| {
        insert_stage(&text, tool.key(), &built.id, &built.fields)
            .map_err(|refused| vec![Problem::coded(refused.code, refused.message)])
    };
    let mut inserted = insert(&first)?;
    let mut warning = None;
    let mut built = first;
    if let Some(table) = built.table.clone() {
        std::fs::write(&temporary, &inserted)
            .map_err(|error| vec![io_problem("write", &temporary, &error)])?;
        match computed_schema(&temporary, &built.id, &table).map_err(|problem| vec![problem])? {
            Some(schema) => {
                built = build(
                    args,
                    &loaded.connection_id,
                    &directory,
                    &streams,
                    Some(&schema),
                )
                .map_err(|problem| vec![problem])?;
                inserted = insert(&built)?;
            }
            None => {
                warning = Some(
                    "ouzel is not installed: the output schema of the stage is the placeholder {type: object}; run `ouzel validate --print-schema` and write the schema in".to_owned(),
                );
            }
        }
    }
    std::fs::write(&temporary, &inserted)
        .map_err(|error| vec![io_problem("write", &temporary, &error)])?;

    runnel_core::load_connection(&temporary, runnel_core::LoadScope::All, None)
        .map_err(|failure| failure.0.iter().map(Problem::of).collect::<Vec<_>>())?;
    let companion_tool = if tool == Tool::Sluice {
        &companion::SLUICE
    } else {
        &companion::OUZEL
    };
    match companion::validate_quietly(companion_tool, &child_args(&temporary, &built.id)) {
        ToolValidation::Passed => {}
        ToolValidation::Skipped(reason) => {
            let skipped = format!(
                "{} was not run on the new stage ({reason}); the Connection itself is valid",
                tool.key()
            );
            warning = Some(match warning {
                Some(existing) => format!("{existing}; {skipped}"),
                None => skipped,
            });
        }
        ToolValidation::Failed(text) => {
            return Err(vec![Problem::refused(format!(
                "{} refused the stage, so nothing was written: {text}",
                tool.key()
            ))]);
        }
    }
    std::fs::rename(&temporary, path).map_err(|error| vec![io_problem("replace", path, &error)])?;
    // The files and the new Connection stay: nothing is removed from here on.
    cleanup.0.clear();
    Ok(Done {
        connection: path.clone(),
        stage: built.id,
        files: written,
        warning,
    })
}
