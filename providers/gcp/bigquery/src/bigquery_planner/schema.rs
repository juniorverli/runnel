//! JSON Schema projection to BigQuery column types, destination metadata
//! columns, and the permanent and staging table definitions.
use serde_json::{Map, Value};

use crate::bigquery_planner::{ConfiguredWriteMode, DestinationConfig};

/// The internal deterministic row ordinal of an attempt's staged rows. It breaks dedup ties and
/// collapses replayed `insertAll` rows, and no source field or destination column may use it.
pub const ROW_ORDINAL_COLUMN: &str = "_runnel_stage_ordinal";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FieldSchema {
    pub name: String,
    pub field_type: &'static str,
    pub mode: &'static str,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SchemaError {
    pub path: String,
}

impl std::fmt::Display for SchemaError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "unsupported BigQuery schema at {}", self.path)
    }
}

impl std::error::Error for SchemaError {}

/// Project a JSON Schema object to BigQuery's native scalar types.
///
/// Objects and arrays use BigQuery JSON, matching Airbyte's documented
/// BigQuery output mapping. A property is REQUIRED only when listed in the
/// JSON Schema object's `required` array; all other fields are NULLABLE.
pub fn project_schema(schema: &Value) -> Result<Vec<FieldSchema>, SchemaError> {
    let object = schema.as_object().ok_or_else(|| SchemaError {
        path: "/".to_owned(),
    })?;
    if object.get("type").and_then(Value::as_str) != Some("object") {
        return Err(SchemaError {
            path: "/type".to_owned(),
        });
    }
    let properties = object
        .get("properties")
        .and_then(Value::as_object)
        .ok_or_else(|| SchemaError {
            path: "/properties".to_owned(),
        })?;
    let required = object
        .get("required")
        .and_then(Value::as_array)
        .map(|fields| fields.iter().filter_map(Value::as_str).collect::<Vec<_>>())
        .unwrap_or_default();
    properties
        .iter()
        .map(|(name, property)| {
            if !valid_field_name(name) {
                return Err(SchemaError {
                    path: format!("/properties/{name}"),
                });
            }
            let (field_type, nullable) =
                bigquery_type(schema, property).ok_or_else(|| SchemaError {
                    path: format!("/properties/{name}"),
                })?;
            Ok(FieldSchema {
                name: name.clone(),
                field_type,
                mode: if required.contains(&name.as_str()) && !nullable {
                    "REQUIRED"
                } else {
                    "NULLABLE"
                },
            })
        })
        .collect()
}

/// Build the attempt-staging schema, adding the internal deterministic row
/// ordinal used both to break dedup ties and collapse replayed insertAll rows.
pub fn staging_table_definition(fields: &[FieldSchema]) -> Result<Value, SchemaError> {
    if fields.is_empty()
        || fields.iter().any(|field| {
            !valid_field_name(&field.name)
                || field.name == ROW_ORDINAL_COLUMN
                || !matches!(field.mode, "NULLABLE" | "REQUIRED")
                || !matches!(
                    field.field_type,
                    "STRING"
                        | "INT64"
                        | "NUMERIC"
                        | "BOOL"
                        | "DATE"
                        | "TIME"
                        | "TIMESTAMP"
                        | "DATETIME"
                        | "JSON"
                )
        })
        || fields
            .iter()
            .map(|field| &field.name)
            .collect::<std::collections::BTreeSet<_>>()
            .len()
            != fields.len()
    {
        return Err(SchemaError {
            path: "/staging_schema".to_owned(),
        });
    }
    let mut projected = fields
        .iter()
        .map(|field| {
            serde_json::json!({
                "name": field.name,
                "type": field.field_type,
                "mode": field.mode
            })
        })
        .collect::<Vec<_>>();
    projected.push(serde_json::json!({
        "name": ROW_ORDINAL_COLUMN,
        "type":"INT64",
        "mode":"REQUIRED"
    }));
    Ok(serde_json::json!({"schema":{"fields":projected}}))
}

pub(crate) fn bigquery_type(root: &Value, schema: &Value) -> Option<(&'static str, bool)> {
    bigquery_type_inner(root, schema, &mut std::collections::BTreeSet::new(), 0)
}

fn bigquery_type_inner(
    root: &Value,
    schema: &Value,
    references: &mut std::collections::BTreeSet<String>,
    depth: usize,
) -> Option<(&'static str, bool)> {
    if depth >= 64 {
        return None;
    }
    if let Some(reference) = schema.get("$ref").and_then(Value::as_str) {
        if !reference.starts_with("#/") || !references.insert(reference.to_owned()) {
            return None;
        }
        let result = root
            .pointer(&reference[1..])
            .and_then(|target| bigquery_type_inner(root, target, references, depth + 1));
        references.remove(reference);
        return result;
    }

    for keyword in ["oneOf", "anyOf"] {
        if let Some(branches) = schema.get(keyword).and_then(Value::as_array) {
            let mut result: Option<(&'static str, bool)> = None;
            let mut saw_null = false;
            for branch in branches {
                if is_null_schema(branch) {
                    saw_null = true;
                    continue;
                }
                let candidate = bigquery_type_inner(root, branch, references, depth + 1)?;
                if result.is_some_and(|(kind, _)| kind != candidate.0) {
                    return None;
                }
                result = Some((candidate.0, candidate.1 || saw_null));
            }
            let (kind, nullable) = result?;
            return Some((kind, nullable || saw_null));
        }
    }

    let types = schema.get("type");
    // `{"type": "integer", "nullable": true}` is as nullable as `{"type": ["integer", "null"]}`.
    let nullable = types
        .and_then(Value::as_array)
        .is_some_and(|values| values.iter().any(|value| value == "null"))
        || schema.get("nullable") == Some(&Value::Bool(true));
    let kind = match types {
        Some(Value::String(kind)) => Some(kind.as_str()),
        Some(Value::Array(values)) => {
            let non_null = values
                .iter()
                .filter(|value| *value != "null")
                .collect::<Vec<_>>();
            if non_null.len() > 1 || non_null.iter().any(|value| !value.is_string()) {
                return None;
            }
            non_null.first().and_then(|value| value.as_str())
        }
        Some(_) => return None,
        None => infer_type(schema),
    };
    let has_declared_kind = kind.is_some();
    let own_type = kind.and_then(|kind| {
        let format = schema.get("format").and_then(Value::as_str);
        let field_type = match (kind, format) {
            ("string", Some("date")) => "DATE",
            ("string", Some("date-time-local" | "datetime")) => "DATETIME",
            ("string", Some("date-time")) => "TIMESTAMP",
            ("string", Some("time-with-timezone")) => "STRING",
            ("string", Some("time")) => "TIME",
            ("string", _) => "STRING",
            ("integer", _) => "INT64",
            ("number", _) => "NUMERIC",
            ("boolean", _) => "BOOL",
            ("object" | "array", _) => "JSON",
            _ => return None,
        };
        Some((field_type, nullable))
    });
    if has_declared_kind && own_type.is_none() {
        return None;
    }

    if let Some(branches) = schema.get("allOf").and_then(Value::as_array) {
        let mut result = own_type;
        for branch in branches {
            // Constraint-only branches have no projected type. Typed siblings
            // must all agree because allOf intersects every branch.
            let Some(candidate) = bigquery_type_inner(root, branch, references, depth + 1) else {
                if branch.get("type").is_some()
                    || branch.get("allOf").is_some()
                    || branch.get("oneOf").is_some()
                    || branch.get("anyOf").is_some()
                    || branch.get("$ref").is_some()
                {
                    return None;
                }
                continue;
            };
            if let Some((kind, nullable)) = result {
                if kind != candidate.0 {
                    return None;
                }
                result = Some((kind, nullable && candidate.1));
            } else {
                result = Some(candidate);
            }
        }
        return result;
    }

    own_type
}

fn is_null_schema(schema: &Value) -> bool {
    schema.get("type").is_some_and(|kind| {
        kind == "null"
            || kind
                .as_array()
                .is_some_and(|types| types.iter().all(|value| value == "null"))
    })
}

fn infer_type(schema: &Value) -> Option<&'static str> {
    if schema.get("properties").is_some() {
        Some("object")
    } else if schema.get("items").is_some() {
        Some("array")
    } else {
        None
    }
}

fn valid_field_name(name: &str) -> bool {
    name.len() <= 300
        && name
            .bytes()
            .next()
            .is_some_and(|byte| byte.is_ascii_alphabetic() || byte == b'_')
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
}

/// Add the control columns and `_runnel_data_json` to a cloned source schema.
pub fn output_schema(source: &Value) -> Result<Value, SchemaError> {
    let mut output = source.clone();
    let object = output.as_object_mut().ok_or_else(|| SchemaError {
        path: "/".to_owned(),
    })?;
    let properties = object
        .entry("properties")
        .or_insert_with(|| Value::Object(Map::new()))
        .as_object_mut()
        .ok_or_else(|| SchemaError {
            path: "/properties".to_owned(),
        })?;
    // The columns of the output contract, typed by their logical type. Every one is nullable: a
    // reader finds a null in the rows written before a column existed.
    let mut additions = Map::new();
    for column in std::iter::once(&runnel_core::output_contract::PAYLOAD)
        .chain(runnel_core::output_contract::CONTROL_COLUMNS.iter())
    {
        use runnel_core::output_contract::{LogicalType, PAYLOAD_COLUMN};
        let property = match column.logical_type {
            // The payload is text in BigQuery: its JSON type would round a number past a double.
            LogicalType::Json if column.name == PAYLOAD_COLUMN => {
                serde_json::json!({"type":["string","null"]})
            }
            LogicalType::Json => serde_json::json!({"type":["object","null"]}),
            LogicalType::Text => serde_json::json!({"type":["string","null"]}),
            LogicalType::Timestamp => {
                serde_json::json!({"type":["string","null"],"format":"date-time"})
            }
            LogicalType::Integer => serde_json::json!({"type":["integer","null"]}),
        };
        additions.insert(column.name.to_owned(), property);
    }
    for (name, property) in additions {
        if properties.insert(name, property).is_some() {
            return Err(SchemaError {
                path: "/properties".to_owned(),
            });
        }
    }
    Ok(output)
}

impl DestinationConfig {
    /// Build the permanent target schema and partition/clustering definition.
    /// Permanent DDL stays outside a data publication transaction.
    pub fn table_definition(&self, primary_keys: &[String]) -> Result<Value, SchemaError> {
        let output = self.output_schema()?;
        let fields = project_schema(&output)?;
        let names = fields
            .iter()
            .map(|field| field.name.as_str())
            .collect::<std::collections::BTreeSet<_>>();
        if primary_keys.len() > 3
            || !names.contains(self.partition_column())
            || primary_keys.iter().any(|key| {
                !names.contains(key.as_str())
                    || key == self.partition_column()
                    || fields
                        .iter()
                        .any(|field| field.name == *key && field.field_type == "JSON")
            })
            || primary_keys
                .iter()
                .collect::<std::collections::BTreeSet<_>>()
                .len()
                != primary_keys.len()
            || (matches!(
                self.write_mode,
                ConfiguredWriteMode::AppendDeduped | ConfiguredWriteMode::OverwriteDeduped
            ) && primary_keys.iter().any(|key| {
                fields
                    .iter()
                    .any(|field| field.name == *key && field.mode != "REQUIRED")
            }))
        {
            return Err(SchemaError {
                path: "/primary_key".to_owned(),
            });
        }
        let schema_fields = fields
            .iter()
            .map(|field| {
                serde_json::json!({
                    "name": field.name,
                    "type": field.field_type,
                    "mode": field.mode
                })
            })
            .collect::<Vec<_>>();
        let mut clustering = vec![self.partition_column().to_owned()];
        clustering.extend(primary_keys.iter().cloned());
        Ok(serde_json::json!({
            "schema":{"fields":schema_fields},
            "timePartitioning":{"type":"DAY","field":self.partition_column()},
            "clustering":{"fields":clustering}
        }))
    }

    /// The projected column type of a dedup cursor: INT64, DATE, or TIMESTAMP,
    /// the same table column the dedup SQL ranks by. Validation and planning
    /// both decide cursor typing here.
    pub fn cursor_column_type(&self, cursor: &str) -> Result<&'static str, SchemaError> {
        project_schema(&self.output_schema()?)?
            .into_iter()
            .find(|field| field.name == cursor)
            .map(|field| field.field_type)
            .filter(|kind| matches!(*kind, "INT64" | "DATE" | "TIMESTAMP"))
            .ok_or_else(|| SchemaError {
                path: "/cursor_field".to_owned(),
            })
    }

    pub fn staging_definition(&self, primary_keys: &[String]) -> Result<Value, SchemaError> {
        let target = self.table_definition(primary_keys)?;
        let fields = target["schema"]["fields"]
            .as_array()
            .ok_or_else(|| SchemaError {
                path: "/schema/fields".to_owned(),
            })?
            .iter()
            .map(|field| {
                Ok(FieldSchema {
                    name: field
                        .get("name")
                        .and_then(Value::as_str)
                        .ok_or_else(|| SchemaError {
                            path: "/schema/fields/name".to_owned(),
                        })?
                        .to_owned(),
                    field_type: match field.get("type").and_then(Value::as_str) {
                        Some("STRING") => "STRING",
                        Some("INT64") => "INT64",
                        Some("NUMERIC") => "NUMERIC",
                        Some("BOOL") => "BOOL",
                        Some("DATE") => "DATE",
                        Some("TIME") => "TIME",
                        Some("TIMESTAMP") => "TIMESTAMP",
                        Some("DATETIME") => "DATETIME",
                        Some("JSON") => "JSON",
                        _ => {
                            return Err(SchemaError {
                                path: "/schema/fields/type".to_owned(),
                            });
                        }
                    },
                    mode: match field.get("mode").and_then(Value::as_str) {
                        Some("NULLABLE") => "NULLABLE",
                        Some("REQUIRED") => "REQUIRED",
                        _ => {
                            return Err(SchemaError {
                                path: "/schema/fields/mode".to_owned(),
                            });
                        }
                    },
                })
            })
            .collect::<Result<Vec<_>, SchemaError>>()?;
        staging_table_definition(&fields)
    }
}

#[cfg(test)]
#[path = "../../tests/unit/bigquery_planner/schema/tests.rs"]
mod tests;
