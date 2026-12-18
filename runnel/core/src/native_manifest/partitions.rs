//! Translation of a native stream's `partitions` block into a partition router.
use std::collections::BTreeMap;

use serde_json::{Value, json};

use super::{copy_fields, invalid, request_option, require_fields};
use crate::Diagnostic;

/// Whether `partitions.resolve.scope` asks for one cursor value shared by every partition
/// (`stream`) instead of one value for each (`partition`, the default).
pub(super) fn shares_one_cursor(partitions: &Value, path: &str) -> Result<bool, Diagnostic> {
    match partitions.pointer("/resolve/scope").map(Value::as_str) {
        None | Some(Some("partition")) => Ok(false),
        Some(Some("stream")) => Ok(true),
        Some(_) => Err(invalid(
            format!("{path}/resolve/scope"),
            "scope is partition (one cursor for each partition) or stream (one cursor for all).",
        )),
    }
}

pub(super) fn lower_partitions(
    partitions: &Value,
    streams: &[Value],
    pointers: &[String],
    hidden: &BTreeMap<String, Value>,
    stream: &Value,
    path: &str,
) -> Result<Value, Diagnostic> {
    if let Some(resolve) = partitions.get("resolve") {
        if ["values", "param", "partition_field", "inject_into"]
            .iter()
            .any(|key| partitions.get(key).is_some())
        {
            return Err(invalid(
                path,
                "Choose resolved partitions, or static values with param and inject_into.",
            ));
        }
        let grouped = partitions.get("group_size").is_some();
        if partitions.get("deduplicate").is_some() && !grouped {
            return Err(invalid(
                format!("{path}/deduplicate"),
                "deduplicate applies to grouped partitions; set group_size.",
            ));
        }
        if grouped {
            // A group is a list of parent values sent together: it cannot fill a path segment,
            // and its state would be kept per group, which changes whenever the parents do.
            if resolve["inject_into"] == "path" {
                return Err(invalid(
                    format!("{path}/group_size"),
                    "A group of parent values cannot fill the request path; use request_parameter or header.",
                ));
            }
            if resolve["incremental_dependency"] == true || stream.get("incremental").is_some() {
                return Err(invalid(
                    format!("{path}/group_size"),
                    "Grouped resolved partitions are read in full on every run: remove incremental and incremental_dependency, or remove group_size.",
                ));
            }
        }
        let mut found = streams
            .iter()
            .enumerate()
            .filter(|(_, parent)| parent["name"] == resolve["parent_stream"]);
        let parent = match (found.next(), resolve["parent_stream"].as_str()) {
            (Some((index, parent)), _) => {
                if found.next().is_some() || std::ptr::eq(parent, stream) {
                    return Err(invalid(
                        format!("{path}/resolve/parent_stream"),
                        "Resolve must name a unique, different parent stream.",
                    ));
                }
                json!({"$ref": pointers[index]})
            }
            (None, Some(name)) if hidden.contains_key(name) => hidden[name].clone(),
            _ => {
                return Err(invalid(
                    format!("{path}/resolve/parent_stream"),
                    "Parent stream is not declared in streams or parent_streams.",
                ));
            }
        };
        let mut config = json!({
            "type": "ParentStreamConfig",
            "stream": parent,
            "parent_key": resolve["parent_key"],
            "partition_field": resolve.get("partition_field").unwrap_or(&resolve["param"])
        });
        let location = resolve["inject_into"]
            .as_str()
            .unwrap_or("request_parameter");
        if location != "path" {
            config["request_option"] = request_option(&resolve["param"], location);
        }
        copy_fields(
            resolve,
            &mut config,
            &[
                ("incremental_dependency", "incremental_dependency"),
                ("extra_fields", "extra_fields"),
            ],
        );
        let router = json!({"type": "SubstreamPartitionRouter", "parent_stream_configs": [config]});
        if let Some(group_size) = partitions.get("group_size") {
            let mut grouped = json!({
                "type": "GroupingPartitionRouter",
                "group_size": group_size,
                "underlying_partition_router": router,
            });
            copy_fields(partitions, &mut grouped, &[("deduplicate", "deduplicate")]);
            return Ok(grouped);
        }
        Ok(router)
    } else {
        require_fields(partitions, path, &["values", "param"])?;
        // A list written here, or a template over the config that renders to one when the run
        // starts. A list with nothing in it would read no partition and say nothing.
        match &partitions["values"] {
            Value::Array(items) if !items.is_empty() => {}
            Value::String(text) if text.contains("{{") => {}
            _ => {
                return Err(invalid(
                    format!("{path}/values"),
                    "values is a list with at least one value, or a template such as {{ config.ids }} that renders to one.",
                ));
            }
        }
        let location = partitions["inject_into"]
            .as_str()
            .unwrap_or("request_parameter");
        if partitions.get("deduplicate").is_some() && partitions.get("group_size").is_none() {
            return Err(invalid(
                format!("{path}/deduplicate"),
                "deduplicate applies to grouped partitions; set group_size.",
            ));
        }
        let mut router = json!({
            "type": "ListPartitionRouter", "values": partitions["values"],
            "cursor_field": partitions.get("partition_field").unwrap_or(&partitions["param"]),
        });
        if location != "path" {
            router["request_option"] = request_option(&partitions["param"], location);
        }
        if let Some(group_size) = partitions.get("group_size") {
            let mut grouped = json!({
                "type": "GroupingPartitionRouter",
                "group_size": group_size,
                "underlying_partition_router": router,
            });
            copy_fields(partitions, &mut grouped, &[("deduplicate", "deduplicate")]);
            return Ok(grouped);
        }
        Ok(router)
    }
}
