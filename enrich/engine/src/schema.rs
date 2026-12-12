//! The check of the output tables the connection declares in `output.stream_schemas`.
//!
//! Each declared property is one of three things: an input column (copied), an operation column or
//! a row column. The columns that every row must carry are required: the primary key,
//! `_runnel_enrich_status` and each classification's `<op>_taxonomy_version`.

use std::collections::BTreeSet;

use serde_json::Value;

use crate::block::EnrichBlock;
use crate::columns::{operation_column_names, required_columns, row_columns};
use crate::diagnostics::Diagnostic;
use crate::read::segment;

const STREAM_SCHEMAS: &str = "/output/stream_schemas";

/// Checks the declared schema of every output table of `block` in `connection`. `input_columns` are
/// the columns the input rows are known to have, as for [`crate::parse_enrich`]. When they are not
/// known, a property that is not an operation column or a row column is presumed to be an input
/// column, except that a name starting with `_runnel_enrich_` is never an input: Runnel Enrich reserves it.
pub fn check_stream_schemas(
    block: &EnrichBlock,
    connection: &Value,
    input_columns: Option<&BTreeSet<String>>,
) -> Vec<Diagnostic> {
    let mut found = Vec::new();
    let schemas = connection
        .pointer(STREAM_SCHEMAS)
        .and_then(Value::as_object);
    let mut inputs: BTreeSet<String> = block
        .audio
        .columns()
        .iter()
        .map(|c| (*c).to_owned())
        .collect();
    if let Some(columns) = input_columns {
        inputs.extend(columns.iter().cloned());
    }
    for output in &block.outputs {
        let base = format!("{STREAM_SCHEMAS}/{}", segment(&output.table));
        let Some(schema) = schemas.and_then(|s| s.get(&output.table)) else {
            found.push(
                Diagnostic::new(
                    "ENR-STREAM-SCHEMA-MISSING",
                    "connection",
                    STREAM_SCHEMAS,
                    "An output table needs its schema in output.stream_schemas.",
                )
                .with_detail(format!("table `{}`", output.table)),
            );
            continue;
        };
        let properties = schema.get("properties").and_then(Value::as_object);
        let required: BTreeSet<&str> = schema
            .get("required")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .collect();
        for column in required_columns(output) {
            if !required.contains(column.as_str()) {
                found.push(
                    Diagnostic::new(
                        "ENR-REQUIRED-COLUMN-MISSING",
                        "connection",
                        format!("{base}/required"),
                        "The primary key, _runnel_enrich_status and each classification's taxonomy version column are required.",
                    )
                    .with_detail(format!("column `{column}` is not in required")),
                );
            }
        }
        for column in required_columns(output) {
            if !properties.is_some_and(|p| p.contains_key(&column)) {
                found.push(
                    Diagnostic::new(
                        "ENR-REQUIRED-COLUMN-MISSING",
                        "connection",
                        format!("{base}/properties"),
                        "A required column must be declared in properties.",
                    )
                    .with_detail(format!("column `{column}` is not a property")),
                );
            }
        }
        if let Some(order) = &output.order_by
            && !properties.is_some_and(|p| p.contains_key(order))
        {
            found.push(
                Diagnostic::new(
                    "ENR-ORDER-BY-NOT-DECLARED",
                    "connection",
                    format!("/enrich/outputs/{}/order_by", segment(&output.table)),
                    "order_by names a column that the table's schema does not declare.",
                )
                .with_detail(format!("column `{order}`")),
            );
        }
        let generated: BTreeSet<String> = output
            .operations
            .iter()
            .flat_map(operation_column_names)
            .collect();
        let mut names: Vec<&String> = properties.into_iter().flat_map(|p| p.keys()).collect();
        names.sort();
        for name in names {
            let known = generated.contains(name)
                || row_columns().contains(&name.as_str())
                || inputs.contains(name)
                || (input_columns.is_none() && !name.starts_with("_runnel_enrich_"));
            if !known {
                found.push(
                    Diagnostic::new(
                        "ENR-STREAM-SCHEMA-PROPERTY-UNKNOWN",
                        "connection",
                        format!("{base}/properties/{}", segment(name)),
                        "A property is neither an input column nor a column an operation or the row produces. `runnel-enrich describe --table <table>` prints the columns.",
                    )
                    .with_detail(format!("property `{name}`")),
                );
            }
        }
    }
    // A schema for something that is neither an output table nor the input stream.
    let mut extras: Vec<&String> = schemas
        .into_iter()
        .flat_map(|s| s.keys())
        .filter(|name| **name != block.stream && !block.outputs.iter().any(|o| &o.table == *name))
        .collect();
    extras.sort();
    for name in extras {
        found.push(Diagnostic::new(
            "ENR-STREAM-SCHEMA-UNKNOWN-TABLE",
            "connection",
            format!("{STREAM_SCHEMAS}/{}", segment(name)),
            "output.stream_schemas names a table that is not an output of the enrich block.",
        ));
    }
    found
}
