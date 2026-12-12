//! Column naming. Every column of an output table is an input column (copied), an operation column
//! (named by the operation and its kind) or a row column (`_runnel_enrich_*`).

use serde_json::{Map, Value, json};

use crate::block::{EnrichBlock, Operation, OperationKind};
use crate::operations::property_type;

/// The columns every output row has, besides the input columns and the operation columns.
const ROW_COLUMNS: [&str; 10] = [
    "_runnel_enrich_status",
    "_runnel_enrich_errors_json",
    "_runnel_enrich_model",
    "_runnel_enrich_model_version",
    "_runnel_enrich_digest",
    "_runnel_enrich_mode",
    "_runnel_enrich_input_tokens",
    "_runnel_enrich_output_tokens",
    "_runnel_enrich_cost_usd",
    "_runnel_enrich_enriched_at",
];

/// The values of `_runnel_enrich_status`. A row is `succeeded` when every operation did, `partial` when some
/// did, `failed` when none did, and `skipped_too_large` when its input is over a per-item token cap.
/// `waiting_for_batch` is the status of a run that has submitted a batch job and committed nothing:
/// no committed row carries it in this release, and the column accepts it so that a later slice that
/// writes it needs no schema change.
pub const RUNNEL_ENRICH_STATUSES: [&str; 5] = [
    "succeeded",
    "partial",
    "failed",
    "skipped_too_large",
    "waiting_for_batch",
];

/// The row columns, in their order.
pub fn row_columns() -> &'static [&'static str] {
    &ROW_COLUMNS
}

/// One generated column and the JSON schema that describes it.
#[derive(Clone, Debug, PartialEq)]
pub struct Column {
    pub name: String,
    pub schema: Value,
    /// Whether a row of a failed or partial enrichment holds a null here. The `_runnel_enrich_status`
    /// column, `_runnel_enrich_enriched_at` and the primary key never are null.
    pub nullable: bool,
}

fn column(name: String, schema: Value) -> Column {
    Column {
        name,
        schema,
        nullable: true,
    }
}

/// The columns an operation produces, in order. A multi-label classification adds
/// `<op>_labels_json`.
pub fn operation_columns(operation: &Operation) -> Vec<Column> {
    let name = &operation.name;
    let col = |suffix: &str, schema: Value| {
        column(
            if suffix.is_empty() {
                name.clone()
            } else {
                format!("{name}_{suffix}")
            },
            schema,
        )
    };
    match &operation.kind {
        OperationKind::Transcription { .. } => vec![
            col("", json!({"type": "string"})),
            col("language", json!({"type": "string"})),
            col("duration_seconds", json!({"type": "number", "minimum": 0})),
            col("segments_json", json!({"type": "string"})),
        ],
        OperationKind::Summary => vec![col("", json!({"type": "string"}))],
        OperationKind::Sentiment => vec![
            col(
                "",
                json!({"type": "string", "enum": ["positive", "neutral", "negative", "mixed"]}),
            ),
            col(
                "score",
                json!({"type": "number", "minimum": -1, "maximum": 1}),
            ),
        ],
        OperationKind::Classification(classification) => {
            let mut columns = vec![col("", json!({"type": "string"}))];
            if classification.multi_label {
                columns.push(col("labels_json", json!({"type": "string"})));
            }
            columns.extend([
                col(
                    "confidence",
                    json!({"type": "number", "minimum": 0, "maximum": 1}),
                ),
                col("rationale", json!({"type": "string"})),
                col("other_suggestion", json!({"type": "string"})),
                col("taxonomy_version", json!({"type": "string"})),
            ]);
            columns
        }
        OperationKind::Analysis(analysis) => crate::analysis::all_properties(analysis)
            .into_iter()
            .map(|(property, schema)| {
                let kind = property_type(&schema).unwrap_or("string");
                let column = crate::analysis::column_of(name, &property, &schema);
                let mut column_schema = match kind {
                    "array" | "object" => json!({"type": "string"}),
                    scalar => json!({"type": scalar}),
                };
                for key in ["enum", "minimum", "maximum"] {
                    if let Some(value) = schema.get(key) {
                        column_schema[key] = value.clone();
                    }
                }
                col(
                    column.strip_prefix(&format!("{name}_")).unwrap_or(&column),
                    column_schema,
                )
            })
            .collect(),
        OperationKind::Structured {
            response_schema,
            version_field,
            ..
        } => {
            let mut columns = Vec::new();
            let mut properties: Vec<_> = response_schema["properties"]
                .as_object()
                .into_iter()
                .flatten()
                .collect();
            properties.sort_by(|a, b| a.0.cmp(b.0));
            for (property, schema) in properties {
                let kind = property_type(schema).unwrap_or("string");
                columns.push(match kind {
                    "array" | "object" => {
                        col(&format!("{property}_json"), json!({"type": "string"}))
                    }
                    scalar => col(property, json!({"type": scalar})),
                });
            }
            if let Some(field) = version_field {
                columns.push(col(field, json!({"type": "string"})));
            }
            columns
        }
    }
}

/// The names of the columns an operation produces.
pub(crate) fn operation_column_names(operation: &Operation) -> Vec<String> {
    operation_columns(operation)
        .into_iter()
        .map(|c| c.name)
        .collect()
}

/// The generated columns that every row of `table` must declare as required: the primary key,
/// `_runnel_enrich_status`, and the `<op>_taxonomy_version` of each classification. In a fixed order.
pub(crate) fn required_columns(output: &crate::block::OutputSpec) -> Vec<String> {
    let mut required: Vec<String> = output.primary_key.clone();
    required.push("_runnel_enrich_status".to_owned());
    for operation in &output.operations {
        if matches!(operation.kind, OperationKind::Classification(_)) {
            required.push(format!("{}_taxonomy_version", operation.name));
        }
    }
    required
}

fn row_column(name: &str) -> Column {
    let (schema, nullable) = match name {
        "_runnel_enrich_status" => (
            json!({"type": "string", "enum": RUNNEL_ENRICH_STATUSES}),
            false,
        ),
        "_runnel_enrich_mode" => (json!({"type": "string", "enum": ["online", "batch"]}), true),
        "_runnel_enrich_errors_json"
        | "_runnel_enrich_model"
        | "_runnel_enrich_model_version"
        | "_runnel_enrich_digest" => (json!({"type": "string"}), true),
        "_runnel_enrich_input_tokens" | "_runnel_enrich_output_tokens" => {
            (json!({"type": "integer", "minimum": 0}), true)
        }
        "_runnel_enrich_cost_usd" => (json!({"type": "number", "minimum": 0}), true),
        _ => (json!({"type": "string", "format": "date-time"}), false),
    };
    Column {
        name: name.to_owned(),
        schema,
        nullable,
    }
}

/// The complete JSON schema of one output table, to copy into `output.stream_schemas.<table>`:
/// the primary key columns, every operation column and every row column, with the required
/// columns listed. `None` when the block has no such table.
///
/// The types of the primary key columns are not known offline (they are input columns), so they are
/// declared as strings: edit them to the input's types. A column that a failed operation leaves
/// empty is nullable.
pub fn output_schema(block: &EnrichBlock, table: &str) -> Option<Value> {
    let output = block.outputs.iter().find(|o| o.table == table)?;
    let mut properties = Map::new();
    for key in &output.primary_key {
        properties.insert(key.clone(), json!({"type": "string"}));
    }
    let mut generated: Vec<Column> = Vec::new();
    for name in &output.order {
        if let Some(operation) = output.operation(name) {
            generated.extend(operation_columns(operation));
        }
    }
    generated.sort_by(|a, b| a.name.cmp(&b.name));
    generated.extend(ROW_COLUMNS.iter().map(|name| row_column(name)));
    for column in generated {
        let mut schema = column.schema;
        if column.nullable
            && let Some(kind) = schema.get("type").cloned()
        {
            schema["type"] = json!([kind, "null"]);
            if let Some(options) = schema.get_mut("enum").and_then(Value::as_array_mut) {
                options.push(Value::Null);
            }
        }
        properties.insert(column.name, schema);
    }
    Some(json!({
        "type": "object",
        "additionalProperties": false,
        "required": required_columns(output),
        "properties": properties,
    }))
}
