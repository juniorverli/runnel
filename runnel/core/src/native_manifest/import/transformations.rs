//! Conversion of Airbyte record transformations.

use super::*;

pub(super) fn convert_transformations(transforms: &Value, path: &str) -> Result<Value, Diagnostic> {
    let mut native = json!({});
    for (index, transform) in transforms
        .as_array()
        .ok_or_else(|| unsupported(path))?
        .iter()
        .enumerate()
    {
        let path = format!("{path}/{index}");
        match transform["type"].as_str() {
            Some("AddFields") => {
                let fields = transform["fields"]
                    .as_array()
                    .ok_or_else(|| unsupported(&path))?;
                let mut added = serde_json::Map::new();
                for (index, field) in fields.iter().enumerate() {
                    let segments = field["path"]
                        .as_array()
                        .and_then(|arr| arr.iter().map(Value::as_str).collect::<Option<Vec<_>>>())
                        .filter(|segs| !segs.is_empty())
                        .ok_or_else(|| unsupported(format!("{path}/fields/{index}/path")))?;
                    let name = segments.join(".");
                    if let Some(vt) = field.get("value_type") {
                        added.insert(name, json!({"value": field["value"], "value_type": vt}));
                    } else {
                        added.insert(name, field["value"].clone());
                    }
                }
                native["add_fields"] = Value::Object(added);
                copy_fields(
                    transform,
                    &mut native,
                    &[("condition", "add_fields_condition")],
                );
            }
            Some("RemoveFields") => {
                let fields = transform["field_pointers"]
                    .as_array()
                    .ok_or_else(|| unsupported(&path))?;
                let mut removed = Vec::with_capacity(fields.len());
                for (index, field) in fields.iter().enumerate() {
                    let segments = field
                        .as_array()
                        .and_then(|arr| arr.iter().map(Value::as_str).collect::<Option<Vec<_>>>())
                        .filter(|segs| !segs.is_empty())
                        .ok_or_else(|| unsupported(format!("{path}/field_pointers/{index}")))?;
                    removed.push(json!(segments.join(".")));
                }
                native["remove_fields"] = Value::Array(removed);
            }
            Some("FlattenFields") => {
                let mut flatten = json!({});
                copy_fields(
                    transform,
                    &mut flatten,
                    &[("flatten_lists", "flatten_lists")],
                );
                native["flatten"] = flatten;
            }
            Some("DpathFlattenFields") => {
                let mut flatten = json!({"path": transform["field_path"]});
                copy_fields(
                    transform,
                    &mut flatten,
                    &[
                        ("delete_origin_value", "remove_original"),
                        ("replace_record", "replace_record"),
                    ],
                );
                if let Some(keys) = transform.get("key_transformation") {
                    copy_fields(
                        keys,
                        &mut flatten,
                        &[("prefix", "prefix"), ("suffix", "suffix")],
                    );
                }
                native["flatten_object"] = flatten;
            }
            Some("KeysToLower") => {
                if !native["keys"].is_object() {
                    native["keys"] = json!({});
                }
                native["keys"]["to_lower"] = json!(true);
            }
            Some("KeysToSnakeCase") => {
                if !native["keys"].is_object() {
                    native["keys"] = json!({});
                }
                native["keys"]["to_snake_case"] = json!(true);
            }
            Some("KeysReplace") => {
                if !native["keys"].is_object() {
                    native["keys"] = json!({});
                }
                native["keys"]["replace"] =
                    json!({"old": transform["old"], "new": transform["new"]});
            }
            _ => return Err(unsupported(format!("{path}/type"))),
        }
    }
    Ok(native)
}
