//! The `source_identity` field of a Connection: an optional, non-secret operator label
//! bound into the incremental cursor definition digest.
use crate::diagnostics::{Diagnostic, diagnostic};
use crate::document::semantic_sha256;
use serde_json::{Map, Value};
use std::collections::{BTreeMap, BTreeSet};

/// Whether `label` is a secret reference: a registered secret syntax, or a `projects/PROJECT/secrets/NAME`
/// resource name with or without a version. The events block's `source` refuses the same shapes.
pub(crate) fn looks_like_secret_reference(label: &str) -> bool {
    if crate::secrets::matches_registered_syntax(label) {
        return true;
    }
    let segments: Vec<&str> = label.split('/').collect();
    matches!(
        segments.as_slice(),
        ["projects", project, "secrets", secret]
            | ["projects", project, "secrets", secret, "versions", _]
            if !project.is_empty() && !secret.is_empty()
    )
}

fn parse_source_identity(connection: &Value) -> Option<Result<&str, Diagnostic>> {
    let value = connection.get("source_identity")?;
    let valid = value.as_str().filter(|label| {
        !label.is_empty()
            && label.len() <= 128
            && label.bytes().all(|byte| {
                byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'/')
            })
            && !label
                .split('/')
                .any(|segment| segment.is_empty() || segment == "." || segment == "..")
            && !looks_like_secret_reference(label)
    });
    Some(valid.ok_or_else(|| {
        diagnostic(
            "RNL-SOURCE-IDENTITY-INVALID",
            "connection",
            "/source_identity",
            "source_identity must be a non-secret label of 1 to 128 ASCII letters, digits, dots, hyphens, underscores or non-empty slash segments, and never a secret reference.",
        )
    }))
}

pub(crate) fn validate_source_identity(connection: &Value, errors: &mut Vec<Diagnostic>) {
    if let Some(Err(error)) = parse_source_identity(connection) {
        errors.push(error);
    }
}

/// Bind an operator-chosen, non-secret source/tenant label to a cursor definition.
/// Omitting the label preserves the exact legacy digest and checkpoint behavior.
pub(crate) fn bind_source_identity(
    connection: &Value,
    cursor_digest: String,
) -> Result<String, Diagnostic> {
    let Some(parsed) = parse_source_identity(connection) else {
        return Ok(cursor_digest);
    };
    let label = parsed?;
    semantic_sha256(&serde_json::json!({
        "domain": "runnel-source-identity-v1",
        "cursor_definition_sha256": cursor_digest,
        "source_identity": label,
    }))
}

/// Look up a local `#/...` pointer inside `root` using the manifest resolver's exact-key-first
/// path rule.
fn lookup_local_pointer<'a>(mut value: &'a Value, mut path: &str) -> Option<&'a Value> {
    loop {
        if let Some(found) = value.as_object().and_then(|map| map.get(path)) {
            return Some(found);
        }
        let (head, rest) = path.split_once('/').unwrap_or((path, ""));
        value = if let Some(array) = value.as_array() {
            array.get(head.parse::<usize>().ok()?)?
        } else {
            value.get(head)?
        };
        if rest.is_empty() {
            return Some(value);
        }
        path = rest;
    }
}

/// Extract a stream's own resolved definition, including any local `#/...` definitions inside
/// `source` that it still references (such as shared schema definitions under `#/definitions/`).
/// Unrelated streams and unreferenced definitions are excluded.
pub(crate) fn stream_resolved_definition(source: &Value, declaration: &Value) -> Value {
    const MAX_REFERENCED: usize = 4_096;
    fn collect_refs(
        value: &Value,
        source: &Value,
        referenced: &mut BTreeMap<String, Value>,
        visited: &mut BTreeSet<String>,
    ) {
        if referenced.len() >= MAX_REFERENCED {
            return;
        }
        match value {
            Value::String(text) if text.starts_with("#/") => {
                if !visited.insert(text.clone()) {
                    return;
                }
                if let Some(target) = lookup_local_pointer(source, &text[2..]) {
                    referenced.insert(text.clone(), target.clone());
                    collect_refs(target, source, referenced, visited);
                }
            }
            Value::Array(items) => {
                for item in items {
                    collect_refs(item, source, referenced, visited);
                }
            }
            Value::Object(map) => {
                for child in map.values() {
                    collect_refs(child, source, referenced, visited);
                }
            }
            _ => {}
        }
    }
    let mut referenced = BTreeMap::new();
    let mut visited = BTreeSet::new();
    collect_refs(declaration, source, &mut referenced, &mut visited);
    if referenced.is_empty() {
        declaration.clone()
    } else {
        serde_json::json!({
            "stream": declaration,
            "referenced": referenced,
        })
    }
}

/// Collect the top-level `config` and `secrets` keys referenced by templates and
/// selective authenticators inside a single stream's resolved definition.
pub(crate) fn stream_referenced_config_keys(
    declaration: &Value,
    include_tuning: bool,
) -> BTreeSet<String> {
    fn walk(value: &Value, keys: &mut BTreeSet<String>, include_tuning: bool) {
        match value {
            Value::String(text) if text.contains("{{") || text.contains("{%") => {
                if let Ok(template) = crate::expression::Template::parse(text) {
                    keys.extend(template.config_keys());
                }
            }
            Value::Array(items) => {
                for item in items {
                    walk(item, keys, include_tuning);
                }
            }
            Value::Object(map) => {
                let kind = map.get("type").and_then(Value::as_str);
                if kind == Some("SelectiveAuthenticator")
                    && let Some(first) = map
                        .get("authenticator_selection_path")
                        .and_then(Value::as_array)
                        .and_then(|path| path.first())
                        .and_then(Value::as_str)
                {
                    keys.insert(first.to_owned());
                }
                for (key, child) in map {
                    if matches!(
                        key.as_str(),
                        "description" | "title" | "examples" | "$comment" | "deprecated"
                    ) {
                        continue;
                    }
                    if matches!(
                        (kind, key.as_str()),
                        (Some("InlineSchemaLoader"), "schema")
                            | (Some("ValidateAdheresToSchema"), "base_schema")
                    ) {
                        continue;
                    }
                    if !include_tuning
                        && matches!(
                            (kind, key.as_str()),
                            (
                                Some("DeclarativeSource" | "DeclarativeStream"),
                                "api_budget"
                            ) | (
                                Some("CursorPagination" | "PageIncrement" | "OffsetIncrement"),
                                "page_size"
                            ) | (
                                Some("DatetimeBasedCursor"),
                                "end_datetime" | "lookback_window" | "step"
                            )
                        )
                    {
                        continue;
                    }
                    walk(child, keys, include_tuning);
                }
            }
            _ => {}
        }
    }
    let mut keys = BTreeSet::new();
    walk(declaration, &mut keys, include_tuning);
    keys
}

/// Project an optional JSON object down to only the keys in `keys`, preserving `Null` when absent.
pub(crate) fn filter_object_keys(value: Option<&Value>, keys: &BTreeSet<String>) -> Value {
    let Some(map) = value.and_then(Value::as_object) else {
        return Value::Null;
    };
    let filtered: Map<String, Value> = map
        .iter()
        .filter(|(key, _)| keys.contains(key.as_str()))
        .map(|(key, val)| (key.clone(), val.clone()))
        .collect();
    Value::Object(filtered)
}

#[cfg(test)]
#[path = "../tests/unit/source_identity/tests.rs"]
mod tests;
