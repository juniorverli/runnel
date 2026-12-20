//! Whether an existing BigQuery table may serve as a stream's target: its schema against the
//! desired schema, which the core may extend by optional columns BigQuery can append.

use super::BigQueryApiError;
use runnel_core::output_contract::PAYLOAD_COLUMN;
use serde_json::Value;

/// What an existing table needs before Runnel reuses it.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum TableAdmission {
    /// The table is the desired table.
    Same,
    /// The table lacks only these optional columns, which BigQuery can append.
    Additive(Vec<Value>),
}

/// Whether an existing table may be used: its ownership, its schema relation to the desired
/// one, and its partitioning and clustering.
pub(super) fn table_admission(
    actual: &Value,
    desired: &Value,
    owner_label: Option<&str>,
) -> Result<TableAdmission, BigQueryApiError> {
    // Ownership is checked first: a table another pipeline owns (or an
    // unlabeled pre-existing table) is refused whatever its schema.
    if let Some(label) = owner_label
        && actual
            .get("labels")
            .and_then(|labels| labels.get(crate::bigquery_planner::PIPELINE_LABEL_KEY))
            .and_then(Value::as_str)
            != Some(label)
    {
        return Err(BigQueryApiError::TableNotOwned);
    }
    let actual_schema = actual
        .get("schema")
        .ok_or(BigQueryApiError::InvalidResponse)?;
    let desired_schema = desired
        .get("schema")
        .ok_or(BigQueryApiError::InvalidRequest)?;
    let relation = relate(actual_schema, desired_schema);
    for property in ["timePartitioning", "clustering"] {
        if let Some(expected) = desired.get(property).filter(|value| !value.is_null())
            && actual.get(property) != Some(expected)
        {
            return Err(BigQueryApiError::TableSchemaMismatch);
        }
    }
    match relation {
        SchemaRelation::Same => Ok(TableAdmission::Same),
        SchemaRelation::AdditiveTail(added) => Ok(TableAdmission::Additive(added)),
        SchemaRelation::Different => Err(BigQueryApiError::TableSchemaMismatch),
    }
}

/// A table that must be the desired one as it stands: no additive change is admitted.
pub(super) fn ensure_table_definition(
    actual: &Value,
    desired: &Value,
    owner_label: Option<&str>,
) -> Result<Value, BigQueryApiError> {
    match table_admission(actual, desired, owner_label)? {
        TableAdmission::Same => Ok(actual.clone()),
        TableAdmission::Additive(_) => Err(BigQueryApiError::TableSchemaMismatch),
    }
}

/// How a table's columns relate to the desired columns.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum SchemaRelation {
    /// The same columns, each with the same name, type and mode, in the same order.
    Same,
    /// The table's columns are the first desired columns, unchanged, and the columns after
    /// them are optional (NULLABLE or REPEATED). The vector holds those columns, in desired
    /// order: BigQuery adds columns at the end of a table.
    AdditiveTail(Vec<Value>),
    /// Any other difference: a changed, removed or reordered column, a required new column,
    /// or a changed nested record.
    Different,
}

/// Relate a table's schema to the desired one. Runnel orders columns by name, and BigQuery
/// appends new columns, so a new column that sorts before an existing one is `Different`:
/// the table could not keep the desired order.
pub(super) fn relate(actual: &Value, desired: &Value) -> SchemaRelation {
    match relate_in_order(actual, desired) {
        SchemaRelation::Different => relate_with_payload_aside(actual, desired),
        relation => relation,
    }
}

/// [`relate`] for a table whose payload column is not where the desired schema puts it. A table
/// that `runnel-ops migrate` renamed keeps the column where its old name sorted, BigQuery cannot
/// move a column, and every statement Runnel writes names its columns, so the position carries
/// no meaning. The payload column must still have the desired type and mode, and the other
/// columns are related as they stand.
fn relate_with_payload_aside(actual: &Value, desired: &Value) -> SchemaRelation {
    let (Some(actual_fields), Some(desired_fields)) = (fields(actual), fields(desired)) else {
        return SchemaRelation::Different;
    };
    let is_payload =
        |field: &Value| field.get("name").and_then(Value::as_str) == Some(PAYLOAD_COLUMN);
    let (Some(actual_payload), Some(desired_payload)) = (
        actual_fields.iter().find(|field| is_payload(field)),
        desired_fields.iter().find(|field| is_payload(field)),
    ) else {
        return SchemaRelation::Different;
    };
    if !same_field(actual_payload, desired_payload) {
        return SchemaRelation::Different;
    }
    let without_payload = |fields: &[Value]| {
        serde_json::json!({
            "fields": fields
                .iter()
                .filter(|field| !is_payload(field))
                .cloned()
                .collect::<Vec<_>>()
        })
    };
    relate_in_order(
        &without_payload(actual_fields),
        &without_payload(desired_fields),
    )
}

/// [`relate`] with every column in the position the desired schema gives it.
fn relate_in_order(actual: &Value, desired: &Value) -> SchemaRelation {
    if same_schema(actual, desired) {
        return SchemaRelation::Same;
    }
    let (Some(actual), Some(desired)) = (fields(actual), fields(desired)) else {
        return SchemaRelation::Different;
    };
    if actual.len() >= desired.len()
        || !actual
            .iter()
            .zip(desired)
            .all(|(actual, desired)| same_field(actual, desired))
    {
        return SchemaRelation::Different;
    }
    let added = &desired[actual.len()..];
    if added.iter().any(|field| field_mode(field) == "REQUIRED") {
        return SchemaRelation::Different;
    }
    SchemaRelation::AdditiveTail(added.to_vec())
}

pub(super) fn fields(schema: &Value) -> Option<&Vec<Value>> {
    schema.get("fields").and_then(Value::as_array)
}

/// A field's mode as the API reports it: NULLABLE when the mode is omitted.
fn field_mode(field: &Value) -> String {
    field
        .get("mode")
        .and_then(Value::as_str)
        .map_or_else(|| "NULLABLE".to_owned(), |mode| mode.to_ascii_uppercase())
}

fn standard_type(kind: &str) -> String {
    match kind.to_ascii_uppercase().as_str() {
        "INTEGER" => "INT64".to_owned(),
        "FLOAT" => "FLOAT64".to_owned(),
        "BOOLEAN" => "BOOL".to_owned(),
        "RECORD" => "STRUCT".to_owned(),
        other => other.to_owned(),
    }
}

/// Whether two fields have the same name, standard type and mode, and, for a record, the same
/// nested fields.
fn same_field(actual: &Value, desired: &Value) -> bool {
    let text = |field: &Value, key: &str| field.get(key).and_then(Value::as_str).map(str::to_owned);
    text(actual, "name").is_some()
        && text(actual, "name") == text(desired, "name")
        && text(actual, "type").map(|kind| standard_type(&kind))
            == text(desired, "type").map(|kind| standard_type(&kind))
        && field_mode(actual) == field_mode(desired)
        && match (fields(actual), fields(desired)) {
            (None, None) => true,
            (Some(_), Some(_)) => same_schema(actual, desired),
            _ => false,
        }
}

/// Whether a table's schema, as `tables.get` returns it, is the one Runnel would create:
/// the same fields in the same order, each with the same name, type and mode. The API spells
/// types with their alternate names (`INTEGER`, `FLOAT`, `BOOLEAN`, `RECORD`), returns `mode`
/// `NULLABLE` when none was given, and adds properties Runnel does not set (`description`,
/// `policyTags`, ...): those do not make a difference.
fn same_schema(actual: &Value, desired: &Value) -> bool {
    match (fields(actual), fields(desired)) {
        (Some(actual), Some(desired)) => {
            actual.len() == desired.len()
                && actual
                    .iter()
                    .zip(desired)
                    .all(|(actual, desired)| same_field(actual, desired))
        }
        _ => false,
    }
}
