//! `runnel-transform validate`: check a transform pipeline offline, before anything is deployed.
//!
//! The command takes the same documents as `runnel-transform run` and does what `runnel-transform run` does at its
//! start, then more, and stops before any effect: it opens no store, sends no request and takes no
//! lease. In order:
//!
//! 1. The source, pipeline and destination documents load as `runnel-transform run` loads them
//!    ([`crate::command::load_documents_offline`]), so the same registrations and the same
//!    diagnostics apply, Iceberg table rules and `events` declarations included.
//! 2. The pipeline passes [`crate::command::check_pipeline`]: it has a `transform` block, its
//!    destination is one the tool runs, and its SQL files, table schemas and `order_by` columns read.
//! 3. Every output's SQL is checked by the Runnel Transform library over what the pipeline declares of the
//!    input (see [`input_schemas`]): the `columns` of a `files` stream, or a complete schema in the
//!    destination. With a complete declaration, the SQL is *planned* over empty
//!    tables of that schema: an unknown column, an unknown function or a type error fails here, with
//!    the engine's message. Each `primary_key` column and the `order_by` column must then be a column
//!    of the planned result, and `order_by` must be an integer or a timestamp. Without one, the SQL
//!    is checked for syntax and for the relations it reads only, and a warning says so.
//!
//! A failure is a list of diagnostics, as for `runnel validate`: registered codes, with a `detail`
//! line that names the output and carries the engine's bounded message. The detail never holds a
//! value, because no row is read.

use runnel_runtime::exit::{EXIT_NOT_STARTED, EXIT_SUCCESS};
use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::process::ExitCode;

use arrow::datatypes::{DataType, Schema, SchemaRef};
use runnel_core::{Diagnostic, ValidatedConfiguration, ValidationFailure};
use runnel_runtime::result::{Console, Process};
use runnel_transform::PlanError;
use serde_json::{Map, Value, json};

use crate::command::{check_pipeline, load_documents_offline, stage_required};
use crate::transform::run::{OutputSpec, destination_value, plan_of, stream_names};

/// The diagnostic of an output SQL that does not parse as one `SELECT`.
pub const SQL_SYNTAX: &str = "RNL-TRANSFORM-SQL-SYNTAX";
/// The diagnostic of an output SQL that parses but does not plan over the input columns.
pub const SQL_PLAN: &str = "RNL-TRANSFORM-SQL-PLAN";
/// The diagnostic of a primary key column that the output's SQL result does not have.
pub const PRIMARY_KEY_NOT_IN_OUTPUT: &str = "RNL-TRANSFORM-PRIMARY-KEY-NOT-IN-OUTPUT";
/// The diagnostic of an `order_by` column that the output's SQL result does not have.
pub const ORDER_NOT_IN_OUTPUT: &str = "RNL-TRANSFORM-ORDER-NOT-IN-OUTPUT";
/// The diagnostic of an `order_by` column whose SQL type is not an integer or a timestamp.
pub const ORDER_TYPE_INVALID: &str = "RNL-TRANSFORM-ORDER-TYPE-INVALID";
/// The warning that the input columns are not declared, so the SQL was checked for syntax only.
pub const INPUT_UNDECLARED: &str = "RNL-TRANSFORM-INPUT-SCHEMA-UNDECLARED";

/// The diagnostic code of a relation the SQL reads that is not an input stream, as `runnel-transform run`
/// reports it.
const INPUT_INVALID: &str = "RNL-TRANSFORM-INPUT-INVALID";
/// The diagnostic code of a planner failure that is not the SQL, as `runnel-transform run` reports it.
const ENGINE_FAILED: &str = "RNL-TRANSFORM-ENGINE-FAILED";
/// The longest `detail` text, in bytes.
const MAX_DETAIL_BYTES: usize = 512;
/// The most output columns a `detail` text lists.
const MAX_LISTED_COLUMNS: usize = 24;

/// The flags of `runnel-transform validate`: the document flags of `runnel-transform run`, and `--json`.
#[derive(clap::Args, Clone, Default)]
pub struct ValidateArgs {
    /// Pipeline document that holds the `transform` block. It names its source and
    /// destination documents itself.
    #[arg(long)]
    pub pipeline: Option<PathBuf>,
    /// The stage of the Pipeline to check: its key under `transform`. Needed only when the
    /// Pipeline holds more than one.
    #[arg(long)]
    pub stage: Option<String>,
    /// Print the report, or the diagnostics, as JSON.
    #[arg(long)]
    pub json: bool,
}

/// One diagnostic and, for a failure of an output's SQL or columns, a bounded line that names the
/// output and carries the engine's message.
#[derive(Clone, Debug)]
pub struct Finding {
    pub diagnostic: Diagnostic,
    pub detail: Option<String>,
}

impl Finding {
    pub(crate) fn new(
        code: &'static str,
        path: String,
        message: &'static str,
        detail: String,
    ) -> Self {
        Self {
            diagnostic: Diagnostic {
                code,
                document: "pipeline",
                path: runnel_core::transform::retarget(&path),
                message,
                http_error: None,
            },
            detail: Some(bounded(&detail)),
        }
    }

    pub(crate) fn of(failure: ValidationFailure) -> Vec<Self> {
        failure
            .0
            .into_iter()
            .map(|diagnostic| Self {
                diagnostic: Diagnostic {
                    path: runnel_core::transform::retarget(&diagnostic.path),
                    ..diagnostic
                },
                detail: None,
            })
            .collect()
    }

    /// The JSON object of the finding: the diagnostic's fields, and `detail` when there is one.
    pub fn to_value(&self) -> Value {
        let mut value = serde_json::to_value(&self.diagnostic).expect("diagnostics serialize");
        if let (Some(detail), Some(object)) = (&self.detail, value.as_object_mut()) {
            object.insert("detail".to_owned(), json!(detail));
        }
        value
    }
}

/// Why the documents are not valid: at least one finding.
#[derive(Debug)]
pub struct Failure(pub Vec<Finding>);

impl Failure {
    /// The failure as a text error on standard error: the lines of [`std::fmt::Display`], the
    /// registry action of each code under its first line, and the line that names `explain`.
    pub fn stderr_text(&self) -> String {
        runnel_core::diagnostic_stderr_text(self.0.iter().map(|finding| {
            let mut block = format!("{}\n", finding.diagnostic.line());
            if let Some(detail) = &finding.detail {
                block.push_str("  ");
                block.push_str(detail);
                block.push('\n');
            }
            (finding.diagnostic.code, block)
        }))
    }
}

impl std::fmt::Display for Failure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        for finding in &self.0 {
            let diagnostic = &finding.diagnostic;
            writeln!(f, "{}", diagnostic.line())?;
            if let Some(detail) = &finding.detail {
                writeln!(f, "  {detail}")?;
            }
        }
        Ok(())
    }
}

/// What was checked for one output.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OutputReport {
    pub table: String,
    /// `true` when the SQL was planned over the declared input columns, `false` when only its
    /// syntax and the relations it reads were checked.
    pub planned: bool,
    /// The columns of the planned result, in order. Empty when the SQL was not planned.
    pub columns: Vec<String>,
}

/// A configuration that passed every check.
pub struct Valid {
    pub loaded: ValidatedConfiguration,
    pub outputs: Vec<OutputReport>,
    pub warnings: Vec<Finding>,
}

/// The input of the SQL, as far as the pipeline declares it.
enum Inputs {
    /// Every input stream's columns, as Arrow fields.
    Declared(BTreeMap<String, SchemaRef>),
    /// The names of the input streams, and why their columns are not known offline.
    NamesOnly {
        names: BTreeSet<String>,
        reason: String,
    },
}

/// Runs every check and returns the first stage's failure, or every failure of the outputs.
pub fn check(args: &ValidateArgs) -> Result<Valid, Failure> {
    let loaded = load_documents_offline(args.pipeline.as_deref(), args.stage.as_deref())
        .map_err(|failure| Failure(Finding::of(failure)))?;
    check_pipeline(&loaded).map_err(|failure| Failure(Finding::of(failure)))?;
    let Some(plan) = plan_of(&loaded).map_err(|failure| Failure(Finding::of(failure)))? else {
        // `check_pipeline` has refused a pipeline without a block already.
        return Err(Failure(Finding::of(stage_required())));
    };
    let outputs: BTreeSet<&str> = plan.outputs.iter().map(|o| o.table.as_str()).collect();
    let inputs = input_schemas(&loaded, &outputs);
    let mut failures = Vec::new();
    let mut warnings = Vec::new();
    let mut reports = Vec::new();
    for spec in &plan.outputs {
        match check_output(spec, &inputs) {
            Ok((report, warning)) => {
                reports.push(report);
                warnings.extend(warning);
            }
            Err(found) => failures.extend(found),
        }
    }
    if failures.is_empty() {
        Ok(Valid {
            loaded,
            outputs: reports,
            warnings,
        })
    } else {
        Err(Failure(failures))
    }
}

/// Whether the input of the Pipeline is another pipeline's committed output, read through a
/// view. `validate` and `describe` ask it here, so one place names the source type.
pub(crate) fn reads_another_pipeline(loaded: &ValidatedConfiguration) -> bool {
    loaded.source_type == runnel_view::SOURCE_TYPE
}

/// The input columns the pipeline declares, or why it declares none.
///
/// A `runnel-view` source reads the origin pipeline's committed schema, control columns included,
/// which a run learns when it reads. A `files` stream reads the Parquet objects' own columns, unless
/// its source document declares `columns`: then the relation is exactly those columns, and they take
/// precedence over anything the destination says. Otherwise the only typed declaration offline is the
/// destination's JSON schema for the input stream (`stream_schemas.<stream>`, or `schema`), which the
/// docs show as a sample of the columns. It is trusted as the whole input only when it says so: an
/// object with `properties` and `additionalProperties: false`, whose columns all have a scalar type.
/// A `runnel-view` input is never planned, because its columns are not these.
///
/// The SQL is planned only when every input stream has columns: a stream without any makes the check
/// syntax-only for all outputs, as the plan needs the columns of each relation the SQL may read.
fn input_schemas(loaded: &ValidatedConfiguration, outputs: &BTreeSet<&str>) -> Inputs {
    let names: BTreeSet<String> = stream_names(loaded)
        .map(|names| names.into_values().collect())
        .unwrap_or_default();
    let names_only = |reason: String| Inputs::NamesOnly {
        names: names.clone(),
        reason,
    };
    if reads_another_pipeline(loaded) {
        return names_only(
            "the columns of a runnel-view input are the origin pipeline's committed schema, \
             which only a run can read"
                .to_owned(),
        );
    }
    let destination = destination_value(loaded);
    let declared_by_source = loaded
        .plan
        .source_adapter_plan()
        .filter(|_| loaded.source_type == runnel_files::SOURCE_TYPE)
        .map(runnel_files::declared_schemas)
        .unwrap_or_default();
    let mut schemas = BTreeMap::new();
    for name in &names {
        if let Some(schema) = declared_by_source.get(name) {
            schemas.insert(name.clone(), schema.clone());
            continue;
        }
        // `stream_schemas.<name>` of a stream that is also an output table is that table's schema.
        let own = (!outputs.contains(name.as_str()))
            .then(|| destination.get("stream_schemas")?.get(name))
            .flatten();
        let declared = own
            .or_else(|| destination.get("schema"))
            .filter(|schema| schema.is_object());
        match declared.map(declared_columns) {
            Some(Ok(schema)) => {
                schemas.insert(name.clone(), schema);
            }
            Some(Err(reason)) => {
                return names_only(format!("input stream `{name}`: {reason}"));
            }
            None => {
                return names_only(format!(
                    "input stream `{name}` declares no columns; add `columns` to its stream in the \
                     files source document, or its columns with additionalProperties: false to \
                     `schema` or to `stream_schemas.{name}` of the destination"
                ));
            }
        }
    }
    Inputs::Declared(schemas)
}

/// The Arrow columns of a JSON schema that declares them completely.
fn declared_columns(schema: &Value) -> Result<SchemaRef, String> {
    let properties = schema
        .get("properties")
        .and_then(Value::as_object)
        .filter(|properties| !properties.is_empty());
    let (Some(properties), Some(false)) = (
        properties,
        schema.get("additionalProperties").and_then(Value::as_bool),
    ) else {
        return Err(
            "its schema is not a complete declaration of the columns: set `properties` and \
             `additionalProperties: false` to plan the SQL against it"
                .to_owned(),
        );
    };
    const UNTYPED: &str = "its schema declares a column that cannot be typed offline (an object, an \
                           array, or a type the writer does not take)";
    let arrow =
        runnel_formats::declared_table_schema(schema, false).map_err(|_| UNTYPED.to_owned())?;
    if arrow.fields().len() != properties.len() {
        return Err(UNTYPED.to_owned());
    }
    Ok(arrow)
}

/// Checks one output's SQL and columns: its report and, when it was not planned, the warning that
/// says why; or every finding.
fn check_output(
    spec: &OutputSpec,
    inputs: &Inputs,
) -> Result<(OutputReport, Option<Finding>), Vec<Finding>> {
    let sql = [(spec.table.as_str(), spec.sql.as_str())];
    match inputs {
        Inputs::Declared(schemas) => {
            let mut planned =
                runnel_transform::plan(schemas, &sql).map_err(|e| vec![sql_finding(e)])?;
            let schema = planned.remove(&spec.table).expect("the output was planned");
            let findings = column_findings(spec, &schema);
            if !findings.is_empty() {
                return Err(findings);
            }
            let columns = schema.fields().iter().map(|f| f.name().clone()).collect();
            Ok((
                OutputReport {
                    table: spec.table.clone(),
                    planned: true,
                    columns,
                },
                None,
            ))
        }
        Inputs::NamesOnly { names, reason } => {
            let relations: BTreeSet<&str> = names.iter().map(String::as_str).collect();
            runnel_transform::check_sql(&sql, &relations).map_err(|e| vec![sql_finding(e)])?;
            let warning = Finding::new(
                INPUT_UNDECLARED,
                format!("/transform/outputs/{}/sql", spec.table),
                "The input columns are not declared offline, so the SQL was checked for syntax and input names only: an unknown column or a type error is found at run time.",
                format!("output `{}`: {reason}", spec.table),
            );
            Ok((
                OutputReport {
                    table: spec.table.clone(),
                    planned: false,
                    columns: Vec::new(),
                },
                Some(warning),
            ))
        }
    }
}

/// The finding of a failure to parse or plan an output's SQL.
fn sql_finding(error: PlanError) -> Finding {
    let sql_path = |output: &str| format!("/transform/outputs/{output}/sql");
    match error {
        PlanError::Syntax { output, message } => Finding::new(
            SQL_SYNTAX,
            sql_path(&output),
            "The SQL of an output does not parse as one SELECT statement.",
            format!("output `{output}`: {message}"),
        ),
        PlanError::Plan { output, message } => Finding::new(
            SQL_PLAN,
            sql_path(&output),
            "The SQL of an output parses but does not plan over the input columns: an unknown column or function, or a type error.",
            format!("output `{output}`: {message}"),
        ),
        PlanError::MissingRelation { output, relation } => Finding::new(
            INPUT_INVALID,
            sql_path(&output),
            "The SQL reads a relation that is not an input stream.",
            format!(
                "output `{output}`: the SQL reads relation `{relation}`, which is not an input stream"
            ),
        ),
        PlanError::Engine { output, message } => Finding::new(
            ENGINE_FAILED,
            format!("/transform/outputs/{output}"),
            "The SQL engine failed for a reason that is not the SQL or the input.",
            format!("output `{output}`: {message}"),
        ),
    }
}

/// The findings of an output's `primary_key` and `order_by` against the columns its SQL plans to.
fn column_findings(spec: &OutputSpec, schema: &Schema) -> Vec<Finding> {
    let at = format!("/transform/outputs/{}", spec.table);
    let listed = || {
        let names: Vec<&str> = schema
            .fields()
            .iter()
            .take(MAX_LISTED_COLUMNS)
            .map(|field| field.name().as_str())
            .collect();
        let more = schema.fields().len().saturating_sub(MAX_LISTED_COLUMNS);
        let more = if more > 0 {
            format!(", and {more} more")
        } else {
            String::new()
        };
        format!("columns: {}{more}", names.join(", "))
    };
    let mut findings = Vec::new();
    for column in &spec.primary_key {
        if schema.field_with_name(column).is_err() {
            findings.push(Finding::new(
                PRIMARY_KEY_NOT_IN_OUTPUT,
                format!("{at}/primary_key"),
                "A primary key column is not a column of the output's SQL result.",
                format!(
                    "output `{}`: primary_key column `{column}` is not in the SQL result ({})",
                    spec.table,
                    listed()
                ),
            ));
        }
    }
    if let Some(column) = &spec.order_by {
        match schema.field_with_name(column) {
            Err(_) => findings.push(Finding::new(
                ORDER_NOT_IN_OUTPUT,
                format!("{at}/order_by"),
                "order_by names a column that the output's SQL result does not have.",
                format!(
                    "output `{}`: order_by column `{column}` is not in the SQL result ({})",
                    spec.table,
                    listed()
                ),
            )),
            Ok(field) if !order_type_allowed(field.data_type()) => findings.push(Finding::new(
                ORDER_TYPE_INVALID,
                format!("{at}/order_by"),
                "order_by names an output column whose SQL type is neither an integer nor a timestamp.",
                format!(
                    "output `{}`: order_by column `{column}` has the SQL type {}",
                    spec.table,
                    field.data_type()
                ),
            )),
            Ok(_) => {}
        }
    }
    findings
}

/// The SQL types an `order_by` column may have: an integer, or a timestamp.
fn order_type_allowed(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Timestamp(_, _)
    )
}

/// `text` with control characters as spaces, cut to [`MAX_DETAIL_BYTES`] at a character boundary.
fn bounded(text: &str) -> String {
    let mut out = String::new();
    for c in text.chars() {
        let c = if c.is_control() { ' ' } else { c };
        if out.len() + c.len_utf8() > MAX_DETAIL_BYTES {
            break;
        }
        out.push(c);
    }
    out
}

/// The `--json` report: what `runnel validate` prints for the documents, then what the transform
/// checks found.
fn report_value(valid: &Valid) -> Value {
    let mut value = serde_json::to_value(&valid.loaded.report).expect("report serializes");
    let object = value.as_object_mut().expect("the report is an object");
    object.insert(
        "transform".to_owned(),
        json!({"outputs": valid.outputs.iter().map(|output| {
            let mut entry = Map::new();
            entry.insert("table".to_owned(), json!(output.table));
            entry.insert(
                "sql_check".to_owned(),
                json!(if output.planned { "plan" } else { "syntax" }),
            );
            if output.planned {
                entry.insert("columns".to_owned(), json!(output.columns));
            }
            Value::Object(entry)
        }).collect::<Vec<_>>()}),
    );
    if !valid.warnings.is_empty() {
        object.insert(
            "warnings".to_owned(),
            Value::Array(valid.warnings.iter().map(Finding::to_value).collect()),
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
                if output.planned {
                    console.out(&format!(
                        "Output {}: SQL planned over the declared input, {} column(s).",
                        output.table,
                        output.columns.len()
                    ));
                } else {
                    console.out(&format!(
                        "Output {}: SQL checked for syntax and input names only.",
                        output.table
                    ));
                }
            }
            for warning in &valid.warnings {
                let diagnostic = &warning.diagnostic;
                console.out(&format!(
                    "Warning: {} ({} {}): {}",
                    diagnostic.code, diagnostic.document, diagnostic.path, diagnostic.message
                ));
                if let Some(detail) = &warning.detail {
                    console.out(&format!("  {detail}"));
                }
            }
            EXIT_SUCCESS
        }
        Err(failure) => {
            if args.json {
                let findings: Vec<Value> = failure.0.iter().map(Finding::to_value).collect();
                console.err(&serde_json::to_string(&findings).expect("diagnostics serialize"));
            } else {
                console.err_raw(&failure.stderr_text());
            }
            EXIT_NOT_STARTED
        }
    }
}

/// The process entry of `runnel-transform validate`.
pub fn validate(args: &ValidateArgs) -> ExitCode {
    ExitCode::from(execute(args, &mut Process))
}
