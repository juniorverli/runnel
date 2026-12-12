//! Overlays: small patches for a published Airbyte manifest, bound to the SHA-256 of its bytes.
//!
//! Adaptations are opt-in. Strict execution always uses the published document.
//! Matching patches are applied atomically before resolution, so executable semantic
//! identities include the adaptation while exact-byte identities retain the published input.
use runnel_core::digest::sha256_hex;
use runnel_core::{Diagnostic, ManifestAdaptation, ManifestPolicy, OverlayMetadata, diagnostic};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::collections::BTreeSet;
use std::path::Path;

/// The most operations one overlay may carry.
const MAX_OPS: usize = 64;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Overlay {
    connector: String,
    manifest_sha256: String,
    #[serde(skip)]
    overlay_sha256: String,
    /// `exact`: the same requests and records as the Airbyte connector. `diverges`: not the same,
    /// and the note says how.
    label: Label,
    note: String,
    ops: Vec<Op>,
}

#[derive(Clone, Copy, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
enum Label {
    Exact,
    Diverges,
}

#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
enum Op {
    /// Replace every object whose `class_name` is `class_name` by `with`, plus the listed fields
    /// copied from the object it replaces (renamed by `rename`: from -> to).
    Substitute {
        class_name: String,
        with: Map<String, Value>,
        #[serde(default)]
        copy: Vec<String>,
        #[serde(default)]
        rename: Map<String, Value>,
    },
    /// Take out of every list the objects whose `class_name` is `class_name`: a custom class the
    /// CDK would run and that changes nothing Runnel reads (a state migration of a legacy state).
    RemoveClass {
        class_name: String,
    },
    /// Give every object of type `from` the type `to`.
    Retype {
        from: String,
        to: String,
    },
    /// Wherever `key` holds exactly `from`, hold `to` instead; only inside objects held by a key
    /// named `within`, when one is given.
    Rewrite {
        key: String,
        from: Value,
        to: Value,
        #[serde(default)]
        within: Option<String>,
    },
    /// Delete `key` wherever it appears, only inside objects held by `within` when one is given.
    Drop {
        key: String,
        #[serde(default)]
        within: Option<String>,
    },
    Replace {
        path: String,
        value: Value,
    },
    Add {
        path: String,
        value: Value,
    },
    Remove {
        path: String,
    },
}

/// A set of operator-supplied overlays, bound by manifest digest.
pub struct OverlaySet {
    overlays: Vec<Overlay>,
}

impl OverlaySet {
    /// Parse explicitly supplied fixture texts.
    #[must_use]
    pub fn from_texts(texts: &[&str]) -> Self {
        Self {
            overlays: texts
                .iter()
                .map(|text| parse_overlay(text).expect("an overlay is valid JSON"))
                .collect(),
        }
    }

    /// Read the JSON files in an external overlay directory. A duplicate manifest digest
    /// would make the patch choice ambiguous, so the entire directory is refused.
    pub fn from_directory(directory: &Path) -> Result<Self, String> {
        let read_error = |path: &Path, error| format!("{}: {error}", path.display());
        let entries = std::fs::read_dir(directory).map_err(|error| read_error(directory, error))?;
        let mut paths = Vec::new();
        for entry in entries {
            let path = entry.map_err(|error| read_error(directory, error))?.path();
            if path
                .extension()
                .is_some_and(|extension| extension == "json")
            {
                paths.push(path);
            }
        }
        paths.sort();
        let mut overlays = Vec::new();
        let mut digests = BTreeSet::new();
        for path in paths {
            let text = std::fs::read_to_string(&path).map_err(|error| read_error(&path, error))?;
            let overlay =
                parse_overlay(&text).map_err(|error| format!("{}: {error}", path.display()))?;
            if overlay.manifest_sha256.len() != 64
                || !overlay
                    .manifest_sha256
                    .bytes()
                    .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
            {
                return Err(format!("{}: invalid manifest SHA-256", path.display()));
            }
            if !digests.insert(overlay.manifest_sha256.clone()) {
                return Err(format!("{}: duplicate manifest SHA-256", path.display()));
            }
            overlays.push(overlay);
        }
        Ok(Self { overlays })
    }
}

/// Parse an overlay and digest its exact file bytes for the conformance report.
fn parse_overlay(text: &str) -> serde_json::Result<Overlay> {
    let mut overlay: Overlay = serde_json::from_str(text)?;
    overlay.overlay_sha256 = sha256_hex(text.as_bytes());
    Ok(overlay)
}

impl ManifestAdaptation for OverlaySet {
    fn metadata(&self, manifest_bytes: &[u8]) -> Option<OverlayMetadata> {
        let digest = sha256_hex(manifest_bytes);
        self.overlays
            .iter()
            .find(|overlay| overlay.manifest_sha256 == digest)
            .map(Overlay::metadata)
    }

    fn apply(
        &self,
        manifest_bytes: &[u8],
        document: &mut Value,
    ) -> Result<Option<OverlayMetadata>, Diagnostic> {
        // The core consults this port only under `ManifestPolicy::AllowAdaptations`.
        apply_from_registry(
            manifest_bytes,
            document,
            ManifestPolicy::AllowAdaptations,
            &self.overlays,
        )
    }
}

fn failed() -> Diagnostic {
    diagnostic(
        "RNL-OVERLAY-FAILED",
        "source",
        "",
        "The supplied overlay could not be applied to this manifest.",
    )
}

impl Overlay {
    fn metadata(&self) -> OverlayMetadata {
        OverlayMetadata {
            connector: self.connector.clone(),
            label: match self.label {
                Label::Exact => "exact",
                Label::Diverges => "diverges",
            }
            .into(),
            note: self.note.clone(),
            manifest_sha256: self.manifest_sha256.clone(),
            overlay_sha256: self.overlay_sha256.clone(),
        }
    }
}

fn apply_from_registry(
    bytes: &[u8],
    document: &mut Value,
    policy: ManifestPolicy,
    registry: &[Overlay],
) -> Result<Option<OverlayMetadata>, Diagnostic> {
    if policy == ManifestPolicy::Strict {
        return Ok(None);
    }
    let digest = sha256_hex(bytes);
    let Some(overlay) = registry
        .iter()
        .find(|overlay| overlay.manifest_sha256 == digest)
    else {
        return Ok(None);
    };
    apply_atomic(overlay, document)?;
    Ok(Some(overlay.metadata()))
}

fn apply_atomic(overlay: &Overlay, document: &mut Value) -> Result<(), Diagnostic> {
    let mut adapted = document.clone();
    apply_ops(overlay, &mut adapted)?;
    *document = adapted;
    Ok(())
}

fn apply_ops(overlay: &Overlay, document: &mut Value) -> Result<(), Diagnostic> {
    if overlay.ops.len() > MAX_OPS {
        return Err(failed());
    }
    for op in &overlay.ops {
        match op {
            Op::Substitute {
                class_name,
                with,
                copy,
                rename,
            } => {
                if !substitute(document, class_name, with, copy, rename) {
                    return Err(failed());
                }
            }
            Op::RemoveClass { class_name } => {
                if !prune(document, class_name) {
                    return Err(failed());
                }
            }
            Op::Retype { from, to } => {
                if !walk(document, &mut |object| {
                    if object.get("type").and_then(Value::as_str) == Some(from) {
                        object.insert("type".into(), Value::String(to.clone()));
                        true
                    } else {
                        false
                    }
                }) {
                    return Err(failed());
                }
            }
            Op::Rewrite {
                key,
                from,
                to,
                within,
            } => {
                if !inside(
                    document,
                    within.as_deref(),
                    &mut |object| match object.get_mut(key) {
                        Some(found) if found == from => {
                            *found = to.clone();
                            true
                        }
                        _ => false,
                    },
                ) {
                    return Err(failed());
                }
            }
            Op::Drop { key, within } => {
                if !inside(document, within.as_deref(), &mut |object| {
                    object.remove(key).is_some()
                }) {
                    return Err(failed());
                }
            }
            Op::Replace { path, value } => {
                let slot = document.pointer_mut(path).ok_or_else(failed)?;
                *slot = value.clone();
            }
            Op::Add { path, value } => {
                let (parent, key) = split(path).ok_or_else(failed)?;
                match document.pointer_mut(parent).ok_or_else(failed)? {
                    Value::Object(map) => {
                        map.insert(unescape(key), value.clone());
                    }
                    Value::Array(items) => {
                        if key == "-" {
                            items.push(value.clone());
                        } else {
                            let at: usize = key.parse().map_err(|_| failed())?;
                            if at > items.len() {
                                return Err(failed());
                            }
                            items.insert(at, value.clone());
                        }
                    }
                    _ => return Err(failed()),
                }
            }
            Op::Remove { path } => {
                let (parent, key) = split(path).ok_or_else(failed)?;
                match document.pointer_mut(parent).ok_or_else(failed)? {
                    Value::Object(map) => {
                        map.remove(&unescape(key)).ok_or_else(failed)?;
                    }
                    Value::Array(items) => {
                        let at: usize = key.parse().map_err(|_| failed())?;
                        if at >= items.len() {
                            return Err(failed());
                        }
                        items.remove(at);
                    }
                    _ => return Err(failed()),
                }
            }
        }
    }
    Ok(())
}

fn split(path: &str) -> Option<(&str, &str)> {
    let at = path.rfind('/')?;
    Some((&path[..at], &path[at + 1..]))
}

fn unescape(key: &str) -> String {
    key.replace("~1", "/").replace("~0", "~")
}

/// Whether at least one list lost an object whose `class_name` is `class_name`.
fn prune(value: &mut Value, class_name: &str) -> bool {
    match value {
        Value::Object(object) => object
            .values_mut()
            .fold(false, |any, child| prune(child, class_name) | any),
        Value::Array(items) => {
            let before = items.len();
            items.retain(|item| item.get("class_name").and_then(Value::as_str) != Some(class_name));
            let mut any = items.len() != before;
            for child in items {
                any |= prune(child, class_name);
            }
            any
        }
        _ => false,
    }
}

/// Run `change` on every object, or only on the objects held by a key named `within`.
fn inside(
    value: &mut Value,
    within: Option<&str>,
    change: &mut dyn FnMut(&mut Map<String, Value>) -> bool,
) -> bool {
    let Some(within) = within else {
        return walk(value, change);
    };
    walk(value, &mut |object| match object.get_mut(within) {
        Some(Value::Object(held)) => change(held),
        _ => false,
    })
}

/// Run `change` on every object, deepest last; whether it changed any.
fn walk(value: &mut Value, change: &mut dyn FnMut(&mut Map<String, Value>) -> bool) -> bool {
    match value {
        Value::Object(object) => {
            let mut any = change(object);
            for child in object.values_mut() {
                any |= walk(child, change);
            }
            any
        }
        Value::Array(items) => {
            let mut any = false;
            for child in items {
                any |= walk(child, change);
            }
            any
        }
        _ => false,
    }
}

/// Returns whether at least one object was replaced.
fn substitute(
    value: &mut Value,
    class_name: &str,
    with: &Map<String, Value>,
    copy: &[String],
    rename: &Map<String, Value>,
) -> bool {
    match value {
        Value::Object(object) => {
            if object.get("class_name").and_then(Value::as_str) == Some(class_name) {
                let mut replacement = with.clone();
                for field in copy {
                    if let Some(found) = object.get(field) {
                        replacement.insert(field.clone(), found.clone());
                    }
                }
                for (from, to) in rename {
                    if let (Some(found), Some(to)) = (object.get(from), to.as_str()) {
                        replacement.insert(to.to_owned(), found.clone());
                    }
                }
                *value = Value::Object(replacement);
                return true;
            }
            let mut any = false;
            for child in object.values_mut() {
                any |= substitute(child, class_name, with, copy, rename);
            }
            any
        }
        Value::Array(items) => {
            let mut any = false;
            for child in items {
                any |= substitute(child, class_name, with, copy, rename);
            }
            any
        }
        _ => false,
    }
}

#[cfg(test)]
#[path = "../tests/unit/overlay/tests.rs"]
mod tests;
