//! Secret references that name a leaf of an object-valued config field.
//!
//! A `config_schema` marks each sensitive leaf `secret: true`, and a reference names it by path, so a
//! connection holds `credentials.client_secret` next to a literal `credentials.auth_type`.
//! A reference key is one to four plain segments joined by `.`; a key without a dot is the
//! single-field reference every connection has always used.
//!
//! Every "must not read a secret" check asks about the FIRST config key, so the set those
//! checks see holds each reference together with all its dotted prefixes. A mapped leaf then
//! taints its whole parent object, and a test for the exact path still means the leaf.
use serde_json::{Map, Value};
use std::collections::BTreeSet;

pub(crate) const MAX_SEGMENTS: usize = 4;
pub(crate) const MAX_SEGMENT_BYTES: usize = 64;
pub(crate) const MAX_REFERENCES: usize = 256;

/// Whether a resource uses the existing secret reference shape.
/// Resolving and validating a pinned numeric version is a separate operation.
pub fn valid_secret_reference(resource: &str) -> bool {
    crate::secrets::reference_is_valid(resource)
}

/// A stable explicit version, suitable for binding across separate runs.
pub(crate) fn immutable_secret_reference(resource: &str) -> bool {
    crate::secrets::is_pinned(resource)
}

#[cfg(test)]
#[path = "../tests/unit/secret_paths/immutable_reference_tests.rs"]
mod immutable_reference_tests;

fn plain_segment(segment: &str) -> bool {
    !segment.is_empty()
        && segment.len() <= MAX_SEGMENT_BYTES
        && segment
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
}

/// Whether a reference key is a legal path: one field name as before, or two to four plain
/// segments.
pub(crate) fn valid_reference_key(key: &str) -> bool {
    if !key.contains('.') {
        return !key.trim().is_empty();
    }
    let segments: Vec<_> = key.split('.').collect();
    segments.len() <= MAX_SEGMENTS && segments.iter().all(|segment| plain_segment(segment))
}

/// Each reference and every dotted prefix of it, for checks that look at one config key.
pub(crate) fn key_set<'a>(keys: impl IntoIterator<Item = &'a String>) -> BTreeSet<String> {
    let mut set = BTreeSet::new();
    for key in keys {
        set.insert(key.clone());
        let mut end = 0;
        for segment in key.split('.') {
            end += segment.len();
            if end < key.len() {
                set.insert(key[..end].to_owned());
            }
            end += 1;
        }
    }
    set
}

/// The key set of a connection's `secrets` object.
pub(crate) fn key_set_of(references: &Map<String, Value>) -> BTreeSet<String> {
    key_set(references.keys())
}

/// Whether one reference key is a strict dotted prefix of another (`a` and `a.b`): the
/// first would put a secret where the second needs an object.
pub(crate) fn has_prefix_conflict<'a>(keys: impl IntoIterator<Item = &'a String>) -> bool {
    let keys: Vec<&String> = keys.into_iter().collect();
    keys.iter().any(|key| {
        keys.iter()
            .any(|other| other.len() > key.len() && other.starts_with(&format!("{key}.")))
    })
}

/// The keyword a `config_schema` leaf carries, with the value `true`, when its value is a secret.
pub const SECRET_MARKER: &str = "secret";

/// The paths of the `config_schema` leaves marked `secret: true`: every `properties`, `oneOf`,
/// `anyOf` and `allOf` step is dropped from the path, and an array is walked with the path it
/// sits on. A key directly under `properties` is a field name, never the marker, so a field may be
/// called `secret`. A path that cannot be a reference key is left out.
pub fn spec_secret_paths(specification: &Value) -> BTreeSet<String> {
    fn walk(
        node: &Value,
        path: &mut Vec<String>,
        out: &mut BTreeSet<String>,
        depth: usize,
        field_names: bool,
    ) {
        if depth > 32 {
            return;
        }
        match node {
            Value::Object(object) => {
                for (key, child) in object {
                    if !field_names && key == SECRET_MARKER && child == &Value::Bool(true) {
                        let reference = path.join(".");
                        if !path.is_empty() && valid_reference_key(&reference) {
                            out.insert(reference);
                        }
                        continue;
                    }
                    let kept = !matches!(key.as_str(), "properties" | "oneOf" | "anyOf" | "allOf");
                    if kept {
                        path.push(key.clone());
                    }
                    walk(
                        child,
                        path,
                        out,
                        depth + 1,
                        !field_names && key == "properties",
                    );
                    if kept {
                        path.pop();
                    }
                }
            }
            Value::Array(items) => {
                for item in items {
                    walk(item, path, out, depth + 1, false);
                }
            }
            _ => {}
        }
    }
    let mut out = BTreeSet::new();
    walk(specification, &mut Vec::new(), &mut out, 0, false);
    out
}

/// The secret leaves that a literal config already holds a value at. A secret enters only by
/// reference, so each one is refused.
pub(crate) fn literal_secret_leaves(
    specification: &Value,
    config: &Map<String, Value>,
) -> Vec<String> {
    spec_secret_paths(specification)
        .into_iter()
        .filter(|path| {
            lookup(config, path).is_some_and(|value| match value {
                Value::Null => false,
                Value::String(text) => !text.trim().is_empty(),
                _ => true,
            })
        })
        .collect()
}

/// Replace each secret leaf the connection references with a plain string schema, so the
/// offline check of a config holding placeholders is not tripped by a constraint on the
/// real credential (it is checked against the original schema once the value is resolved).
/// Walks `properties` by path and passes through `oneOf`/`anyOf`/`allOf`/`items`.
pub(crate) fn relax_secret_leaves(schema: &mut Value, references: &BTreeSet<String>) {
    fn go(node: &mut Value, path: &mut Vec<String>, references: &BTreeSet<String>, depth: usize) {
        if depth > 32 {
            return;
        }
        match node {
            Value::Object(object) => {
                if let Some(Value::Object(properties)) = object.get_mut("properties") {
                    for (key, child) in properties.iter_mut() {
                        path.push(key.clone());
                        if references.contains(&path.join(".")) {
                            *child = serde_json::json!({"type":"string"});
                        } else {
                            go(child, path, references, depth + 1);
                        }
                        path.pop();
                    }
                }
                for (key, child) in object.iter_mut() {
                    if key != "properties" {
                        go(child, path, references, depth + 1);
                    }
                }
            }
            Value::Array(items) => {
                for item in items {
                    go(item, path, references, depth + 1);
                }
            }
            _ => {}
        }
    }
    go(schema, &mut Vec::new(), references, 0);
}

/// The value a reference path names in a config: `credentials.client_secret` walks into
/// the `credentials` object. A single-segment path is the plain key lookup.
pub(crate) fn lookup<'a>(config: &'a Map<String, Value>, path: &str) -> Option<&'a Value> {
    let mut segments = path.split('.');
    let mut value = config.get(segments.next()?)?;
    for segment in segments {
        value = value.as_object()?.get(segment)?;
    }
    Some(value)
}

/// Whether a literal config holds a value at the path, or a non-object where the path
/// needs an object: either way a secret there would collide with it.
pub(crate) fn collides(config: &Map<String, Value>, path: &str) -> bool {
    let mut segments = path.split('.');
    let Some(first) = segments.next() else {
        return false;
    };
    let Some(mut value) = config.get(first) else {
        return false;
    };
    for segment in segments {
        match value.as_object() {
            None => return true,
            Some(object) => match object.get(segment) {
                None => return false,
                Some(next) => value = next,
            },
        }
    }
    true
}

/// Put a secret at its path, creating the objects on the way. The caller has checked
/// `collides` first; a non-object on the way is left alone and the call reports it.
pub(crate) fn insert(config: &mut Map<String, Value>, path: &str, value: Value) -> bool {
    let segments: Vec<&str> = path.split('.').collect();
    let Some((last, parents)) = segments.split_last() else {
        return false;
    };
    let mut object = config;
    for segment in parents {
        let entry = object
            .entry((*segment).to_owned())
            .or_insert_with(|| Value::Object(Map::new()));
        let Some(next) = entry.as_object_mut() else {
            return false;
        };
        object = next;
    }
    object.insert((*last).to_owned(), value);
    true
}

#[cfg(test)]
#[path = "../tests/unit/secret_paths/tests.rs"]
mod tests;
