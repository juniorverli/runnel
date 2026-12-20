//! The results of the `runnel-transform` tools. Each shape is written from the serializer of its
//! command in `transform/cli/src/`, and describes what the command prints when it succeeds.
//!
//! - `transform_run`: the run result of `common/runtime/src/result.rs` (`run_result_value_with`),
//!   printed by `command.rs`;
//! - `transform_validate`: `validate.rs` (`report_value`), after the report of `runnel validate`;
//! - `transform_describe`: `describe.rs` (`describe_value`);
//! - `transform_develop`: `develop.rs`. The tool gives the command no `--json`, and the command
//!   prints a text table, or nothing when `output` names a Parquet file, so the result has
//!   `output` as text, or no `output`.
use serde_json::{Value, json};

use super::enrich::validation_report;
use super::{Success, counter, document, keys, object};

/// The tools this file describes: the unit tests of `output.rs` hold it to the catalog.
#[cfg(test)]
pub(super) const NAMES: &[&str] = &[
    "transform_run",
    "transform_validate",
    "transform_describe",
    "transform_develop",
];

fn string() -> Value {
    json!({"type": "string"})
}

fn nullable_string() -> Value {
    json!({"type": ["string", "null"]})
}

/// What `runnel-transform run --json` prints when it exits `0`: the run of the stage. A run that
/// found nothing new is `idle`, with no run record.
fn run() -> Value {
    let output = object(
        json!({
            "stream": string(),
            "uri": string(),
            "generation": counter(),
            "sha256": string(),
            "bytes": counter(),
            "records": counter()
        }),
        &["stream", "uri", "generation", "sha256", "bytes", "records"],
    );
    let mut shape = object(
        json!({
            "run_id": string(),
            "status": {"type": "string", "description": "`succeeded` for a run that exits `0`."},
            "reused": {"type": "boolean", "description": "The result of an earlier run with the same idempotency key."},
            "run_record": nullable_string(),
            "outputs": {"type": "array", "items": output},
            "error_code": nullable_string(),
            "idempotency_key": string(),
            "idle": {"type": "boolean", "description": "The run found nothing new and stored no record."},
            "runs": counter(),
            "windows_remaining": {"type": "boolean"}
        }),
        &[
            "run_id",
            "status",
            "reused",
            "run_record",
            "outputs",
            "error_code",
        ],
    );
    shape["description"] =
        json!("The result of the run: its id, its status and the record it left.");
    shape
}

/// What `runnel-transform validate --json` prints: the report of the documents, the checks of each
/// output's SQL under `transform`, and the `warnings` of a check that could only read the syntax.
fn validate() -> Value {
    validation_report(
        json!({
            "transform": object(
                json!({
                    "outputs": {"type": "array", "items": object(
                        json!({
                            "table": string(),
                            "sql_check": {"type": "string", "description": "`plan` when the SQL was planned over the declared input columns, `syntax` when only its syntax and the relations it reads were checked."},
                            "columns": {"type": "array", "items": string()}
                        }),
                        &["table", "sql_check"],
                    )}
                }),
                &["outputs"],
            )
        }),
        &["transform"],
    )
}

/// What `runnel-transform describe --json` prints: `describe_value` in `describe.rs`.
fn describe() -> Value {
    let input = object(
        json!({
            "relation": string(),
            "origin_pipeline": nullable_string(),
            "stream": string()
        }),
        &["relation", "origin_pipeline", "stream"],
    );
    let output = object(
        json!({
            "table": string(),
            "sql": string(),
            "primary_key": {"type": "array", "items": string()},
            "order_by": nullable_string(),
            "schema": {"description": "The declared schema of the output table; `null` when none is declared."},
            "pipeline_id": string()
        }),
        &[
            "table",
            "sql",
            "primary_key",
            "order_by",
            "schema",
            "pipeline_id",
        ],
    );
    let stage = object(
        json!({
            "id": string(),
            "inputs": {"type": "array", "items": input},
            "outputs": {"type": "array", "items": output}
        }),
        &["id", "inputs", "outputs"],
    );
    let mut shape = object(
        json!({
            "schema_version": {"const": 1},
            "tool": string(),
            "stages": {"type": "array", "items": stage}
        }),
        &["schema_version", "tool", "stages"],
    );
    shape["description"] = json!("What each Runnel Transform stage reads and writes.");
    shape
}

pub(super) fn success(name: &str) -> Option<Success> {
    match name {
        "transform_run" => Some(document(run())),
        "transform_validate" => Some(document(validate())),
        "transform_describe" => Some(document(describe())),
        "transform_develop" => Some(keys(
            vec![(
                "output",
                json!({
                    "type": "string",
                    "description": "The result table, as text. Absent when the result was written to the Parquet file of `output`."
                }),
            )],
            &[],
        )),
        _ => None,
    }
}
