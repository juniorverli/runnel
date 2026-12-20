//! Lowering of request bodies, response decoders and record transformations.

use super::*;

pub(super) fn lower_body(body: &Value, path: &str) -> Result<(&'static str, Value), Diagnostic> {
    if let Some(object) = body.as_object() {
        if object.len() == 1 && object.contains_key("form") {
            let form = &object["form"];
            if !form
                .as_object()
                .is_some_and(|fields| fields.values().all(Value::is_string))
            {
                return Err(invalid(
                    format!("{path}/form"),
                    "Form body must be an object mapping field names to string values.",
                ));
            }
            return Ok(("request_body", json!({"type": "FormBody", "value": form})));
        }
        if object.len() == 1 && object.contains_key("graphql") {
            let graphql = &object["graphql"];
            if !graphql.as_object().is_some_and(|fields| {
                fields
                    .get("query")
                    .is_some_and(|q| q.as_str().is_some_and(|s| !s.is_empty()))
            }) {
                return Err(invalid(
                    format!("{path}/graphql"),
                    "GraphQL body must be an object with a non-empty query string.",
                ));
            }
            return Ok((
                "request_body",
                json!({"type": "GraphqlBody", "value": graphql}),
            ));
        }
        return Ok(("request_body_json", body.clone()));
    }
    Ok(("request_body_data", body.clone()))
}

pub(super) fn lower_decoder(
    decoder: Option<&Value>,
    path: &str,
) -> Result<Option<Value>, Diagnostic> {
    let Some(decoder) = decoder else {
        return Ok(Some(json!({"type": "JsonDecode"})));
    };
    if let Some(kind) = decoder.as_str() {
        return match kind {
            "default" => Ok(None),
            "json" => Ok(Some(json!({"type": "JsonDecode"}))),
            "jsonl" => Ok(Some(json!({"type": "JsonlDecode"}))),
            "csv" => Ok(Some(json!({"type": "CsvDecode"}))),
            "xml" => Ok(Some(json!({"type": "XmlDecode"}))),
            "iterable" => Ok(Some(json!({"type": "IterableDecode"}))),
            _ => Err(invalid(path, "Unknown decoder type.")),
        };
    }
    let Some(object) = decoder.as_object() else {
        return Err(invalid(path, "Decoder must be a string or an object."));
    };
    match object.get("type").and_then(Value::as_str) {
        Some("xml") => {
            allow_fields(decoder, path, &["type", "namespaces"])?;
            let mut lowered = json!({"type": "XmlDecode"});
            if let Some(mode) = object.get("namespaces") {
                if !matches!(mode.as_str(), Some("refuse" | "strip" | "keep")) {
                    return Err(invalid(
                        format!("{path}/namespaces"),
                        "XML namespaces must be 'refuse', 'strip' or 'keep'.",
                    ));
                }
                lowered["namespaces"] = mode.clone();
            }
            Ok(Some(lowered))
        }
        Some("json_items") => {
            allow_fields(decoder, path, &["type", "items_path"])?;
            require_fields(decoder, path, &["items_path"])?;
            Ok(Some(json!({
                "type": "JsonItemsDecode",
                "items_path": object["items_path"],
            })))
        }
        Some("csv") => {
            allow_fields(
                decoder,
                path,
                &["type", "delimiter", "encoding", "set_values_to_none"],
            )?;
            let mut lowered = json!({"type": "CsvDecode"});
            copy_fields(
                decoder,
                &mut lowered,
                &[
                    ("delimiter", "delimiter"),
                    ("encoding", "encoding"),
                    ("set_values_to_none", "set_values_to_none"),
                ],
            );
            Ok(Some(lowered))
        }
        Some("protobuf") => {
            allow_fields(decoder, path, &["type", "descriptor", "message", "carry"])?;
            require_fields(decoder, path, &["descriptor", "message"])?;
            // The descriptor is a path beside the manifest: the loader reads it and replaces
            // `descriptor_file` with `descriptor`, the bytes in base64.
            if !object["descriptor"]
                .as_str()
                .is_some_and(|file| !file.is_empty())
            {
                return Err(invalid(
                    format!("{path}/descriptor"),
                    "The protobuf descriptor must be a non-empty path beside the manifest.",
                ));
            }
            if !object["message"]
                .as_str()
                .is_some_and(|name| !name.is_empty())
            {
                return Err(invalid(
                    format!("{path}/message"),
                    "The protobuf message must be a non-empty full message name.",
                ));
            }
            let mut lowered = json!({
                "type": "ProtobufDecoder",
                "descriptor_file": object["descriptor"],
                "message": object["message"],
            });
            copy_fields(decoder, &mut lowered, &[("carry", "carry")]);
            Ok(Some(lowered))
        }
        Some(kind @ ("gzip" | "zip")) => {
            allow_fields(decoder, path, &["type", "decoder"])?;
            require_fields(decoder, path, &["decoder"])?;
            let inner = lower_decoder(Some(&object["decoder"]), &format!("{path}/decoder"))?
                .ok_or_else(|| invalid(format!("{path}/decoder"), "Unknown decoder type."))?;
            Ok(Some(json!({
                "type": if kind == "gzip" { "GzipDecode" } else { "ZipfileDecode" },
                "decoder": inner,
            })))
        }
        _ => Err(invalid(
            path,
            "Decoder object must have type 'xml', 'json_items', 'csv', 'protobuf', 'gzip' or 'zip'.",
        )),
    }
}

pub(super) fn lower_transformations(
    transforms: &Value,
    stream: &mut Value,
    path: &str,
) -> Result<(), Diagnostic> {
    let mut lowered = Vec::new();
    if let Some(fields) = transforms["add_fields"].as_object() {
        let fields = fields
            .iter()
            .map(|(name, value)| {
                let segments: Vec<&str> = name.split('.').collect();
                if segments.iter().any(|s| s.is_empty()) {
                    return Err(invalid(
                        format!("{path}/add_fields"),
                        "Added field path segments must be non-empty.",
                    ));
                }
                let mut field = json!({"type": "FieldSpec", "path": segments});
                let (raw_value, value_type) = if let Some(obj) = value.as_object() {
                    allow_fields(
                        value,
                        &format!("{path}/add_fields/{name}"),
                        &["value", "value_type"],
                    )?;
                    require_fields(value, &format!("{path}/add_fields/{name}"), &["value"])?;
                    (&obj["value"], obj.get("value_type").and_then(Value::as_str))
                } else {
                    (value, None)
                };
                match raw_value {
                    Value::String(text) => field["value"] = json!(text),
                    Value::Number(_) | Value::Bool(_) => {
                        field["value"] = json!(format!("{{{{ {raw_value} }}}}"))
                    }
                    _ => {
                        return Err(unsupported(
                            format!("{path}/add_fields"),
                            "Added fields require scalar values or templates.",
                        ));
                    }
                }
                if let Some(vt) = value_type {
                    field["value_type"] = json!(vt);
                }
                Ok(field)
            })
            .collect::<Result<Vec<_>, _>>()?;
        if !fields.is_empty() {
            let mut add_fields = json!({"type": "FieldAdd", "fields": fields});
            if let Some(condition) = transforms.get("add_fields_condition") {
                add_fields["condition"] = condition.clone();
            }
            lowered.push(add_fields);
        }
    }
    if let Some(fields) = transforms["remove_fields"]
        .as_array()
        .filter(|fields| !fields.is_empty())
    {
        let pointers: Vec<Value> = fields
            .iter()
            .map(|field| {
                let text = field.as_str().ok_or_else(|| {
                    invalid(
                        format!("{path}/remove_fields"),
                        "Removed field must be a string.",
                    )
                })?;
                let segments: Vec<&str> = text.split('.').collect();
                if segments.iter().any(|s| s.is_empty()) {
                    return Err(invalid(
                        format!("{path}/remove_fields"),
                        "Removed field path segments must be non-empty.",
                    ));
                }
                Ok(json!(segments))
            })
            .collect::<Result<Vec<_>, _>>()?;
        lowered.push(json!({"type": "FieldRemove", "field_pointers": pointers}));
    }
    if let Some(flatten) = transforms.get("flatten") {
        let mut node = json!({"type": "FieldFlatten"});
        copy_fields(flatten, &mut node, &[("flatten_lists", "flatten_lists")]);
        lowered.push(node);
    }
    if let Some(flatten) = transforms.get("flatten_object") {
        let mut node = json!({"type": "PathFieldFlatten", "field_path": flatten["path"]});
        copy_fields(
            flatten,
            &mut node,
            &[
                ("remove_original", "delete_origin_value"),
                ("replace_record", "replace_record"),
            ],
        );
        if flatten.get("prefix").is_some() || flatten.get("suffix").is_some() {
            let mut keys = json!({"type": "KeyTransform"});
            copy_fields(
                flatten,
                &mut keys,
                &[("prefix", "prefix"), ("suffix", "suffix")],
            );
            node["key_transformation"] = keys;
        }
        lowered.push(node);
    }
    if let Some(keys) = transforms.get("keys") {
        if keys["to_lower"] == true {
            lowered.push(json!({"type": "LowerKeys"}));
        }
        if keys["to_snake_case"] == true {
            lowered.push(json!({"type": "SnakeKeys"}));
        }
        if let Some(replace) = keys.get("replace") {
            lowered
                .push(json!({"type": "ReplaceKeys", "old": replace["old"], "new": replace["new"]}));
        }
    }
    if let Some(expand) = transforms.get("expand") {
        let mut node = json!({
            "type": "RecordExpander", "expand_records_from_field": expand["field_path"]
        });
        copy_fields(
            expand,
            &mut node,
            &[
                ("keep_original", "remain_original_record"),
                ("merge_parent", "merge_parent"),
                ("on_no_records", "on_no_records"),
            ],
        );
        if let Some(parents) = expand["parent_fields"].as_array() {
            node["parent_fields"] = Value::Array(
                parents
                    .iter()
                    .map(|parent| {
                        json!({
                            "type": "ParentFieldPath",
                            "parent_path": parent["parent_path"],
                            "record_path": parent["record_path"]
                        })
                    })
                    .collect(),
            );
        }
        stream["reader"]["record_select"]["extractor"]["record_expander"] = node;
    }
    if !lowered.is_empty() {
        stream["transformations"] = json!(lowered);
    }
    if let Some(condition) = transforms.get("filter") {
        stream["reader"]["record_select"]["record_filter"] = json!({
            "type": "RecordFilter", "condition": condition
        });
    }
    Ok(())
}
