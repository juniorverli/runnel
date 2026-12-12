//! Connection block value checks: one function for both roles of a Connection, and the two defects a
//! manifest can have in its `config_schema`.
//!
//! `check_values` applies a manifest's `config_schema` to the `config` and `secrets` of one block of
//! a Connection (`source` or `destination`) and reports one diagnostic per property, with the rule
//! and its bound in the message and the JSON pointer of the property in the Connection. Every load
//! of a Connection runs it, so a hand-edited Connection cannot pass around the check.
use crate::diagnostics::{Diagnostic, diagnostic, dynamic_message};
use crate::documents::pointer_segment;
use crate::secret_paths::{
    insert, literal_secret_leaves, relax_secret_leaves, spec_secret_paths, valid_reference_key,
    valid_secret_reference,
};
use jsonschema::error::ValidationErrorKind;
use serde_json::{Map, Value};
use std::collections::BTreeSet;

/// Which block of the Connection the values belong to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ValueRole {
    Source,
    Destination,
}

impl ValueRole {
    /// The name of the block, and the start of every pointer of its diagnostics.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Source => "source",
            Self::Destination => "destination",
        }
    }
}

/// The longest stretch of a supplied value a message quotes.
const QUOTED_BYTES: usize = 64;

/// The formats the check enforces; any other `format` is annotation only.
const CHECKED_FORMATS: &[&str] = &["date", "date-time", "uri"];

/// Check the values of one block against the manifest's `config_schema`.
///
/// `config` holds the non-secret values and `secrets` the references. A property the schema marks
/// `secret: true` is accepted only as a reference under `secrets`, and a reference is accepted only
/// at such a property. A schema that declares nothing (no `properties` and no
/// `additionalProperties: false`) checks nothing: it is a manifest not yet completed.
pub fn check_values(
    manifest_id: &str,
    schema: &Value,
    role: ValueRole,
    config: &Map<String, Value>,
    secrets: &Map<String, Value>,
) -> Vec<Diagnostic> {
    let declares_nothing = schema.get("properties").is_none_or(|p| !p.is_object())
        && schema.get("additionalProperties") != Some(&Value::Bool(false));
    if declares_nothing {
        return Vec::new();
    }
    let role_name = role.as_str();
    let secret_paths = spec_secret_paths(schema);
    let mut errors: Vec<Diagnostic> = Vec::new();
    let mut seen: BTreeSet<(&'static str, String)> = BTreeSet::new();
    let mut push = |errors: &mut Vec<Diagnostic>, error: Diagnostic| {
        if seen.insert((error.code, error.path.clone())) {
            errors.push(error);
        }
    };

    // The references: each at a secret property, each a reference no secret backend refuses.
    let mut referenced = BTreeSet::new();
    for (key, value) in secrets {
        let path = format!("/{role_name}/secrets/{}", pointer_segment(key));
        if !valid_reference_key(key) || !(secret_paths.contains(key) || declares(schema, key)) {
            push(
                &mut errors,
                diagnostic(
                    "RNL-VALUE-UNKNOWN",
                    "connection",
                    path,
                    dynamic_message(
                        format!(
                            "the manifest {manifest_id} declares no value {key} (additionalProperties: false)."
                        ),
                        "The manifest declares no such value.",
                    ),
                ),
            );
            continue;
        }
        if !secret_paths.contains(key) {
            push(
                &mut errors,
                diagnostic(
                    "RNL-VALUE-NOT-SECRET",
                    "connection",
                    path,
                    dynamic_message(
                        format!(
                            "{key} is not a secret in the manifest {manifest_id}; write it under config."
                        ),
                        "This value is not a secret; write it under config.",
                    ),
                ),
            );
            continue;
        }
        // A refused reference still stands where the secret goes: the property is not missing.
        referenced.insert(key.clone());
        if !value.as_str().is_some_and(valid_secret_reference) {
            push(
                &mut errors,
                diagnostic(
                    "RNL-SECRET-REFERENCE-INVALID",
                    "connection",
                    path,
                    "A secret is a reference (a name the secret store resolves), never the secret itself.",
                ),
            );
            continue;
        }
    }

    // A secret property written as a literal value is refused, and read as missing.
    let mut supplied = config.clone();
    for leaf in literal_secret_leaves(schema, config) {
        push(
            &mut errors,
            diagnostic(
                "RNL-INLINE-SECRET",
                "connection",
                format!("/{role_name}/config/{}", leaf.replace('.', "/")),
                "The manifest marks this value `secret: true`: give it as a reference under secrets, never as a value under config.",
            ),
        );
        remove(&mut supplied, &leaf);
    }
    for key in &referenced {
        insert(&mut supplied, key, Value::String("secret-reference".into()));
    }

    let mut relaxed = schema.clone();
    relax_secret_leaves(&mut relaxed, &referenced);
    let Ok(validator) = jsonschema::options()
        .should_validate_formats(true)
        .build(&relaxed)
    else {
        return errors;
    };
    let supplied = Value::Object(supplied);
    for error in validator.iter_errors(&supplied).take(256) {
        let at = pointer_segments(&error.instance_path().to_string());
        let found = match error.kind() {
            ValidationErrorKind::Required { property } => {
                let Some(name) = property.as_str() else {
                    continue;
                };
                let mut dotted = at.clone();
                dotted.push(name.to_owned());
                let dotted_key = dotted.join(".");
                let path = if secret_paths.contains(&dotted_key) {
                    format!("/{role_name}/secrets/{}", pointer_segment(&dotted_key))
                } else {
                    format!("/{role_name}/config{}", pointer_of(&dotted))
                };
                vec![diagnostic(
                    "RNL-VALUE-REQUIRED",
                    "connection",
                    path,
                    dynamic_message(
                        format!("{name} is required by the manifest {manifest_id}."),
                        "A value the manifest requires is missing.",
                    ),
                )]
            }
            ValidationErrorKind::AdditionalProperties { unexpected } => unexpected
                .iter()
                .map(|name| {
                    let mut full = at.clone();
                    full.push(name.clone());
                    diagnostic(
                        "RNL-VALUE-UNKNOWN",
                        "connection",
                        format!("/{role_name}/config{}", pointer_of(&full)),
                        dynamic_message(
                            format!(
                                "the manifest {manifest_id} declares no value {name} (additionalProperties: false)."
                            ),
                            "The manifest declares no such value.",
                        ),
                    )
                })
                .collect(),
            ValidationErrorKind::Format { format }
                if !CHECKED_FORMATS.contains(&format.as_str()) =>
            {
                Vec::new()
            }
            kind => {
                let keyword = error
                    .schema_path()
                    .to_string()
                    .rsplit('/')
                    .next()
                    .unwrap_or_default()
                    .to_owned();
                let bound = relaxed
                    .pointer(&error.schema_path().to_string())
                    .cloned()
                    .or_else(|| match kind {
                        ValidationErrorKind::Format { format } => {
                            Some(Value::String(format.clone()))
                        }
                        _ => None,
                    });
                let name = at.last().map_or("values", String::as_str);
                let secret_leaf = secret_paths.contains(&at.join("."));
                let value = if secret_leaf {
                    String::new()
                } else {
                    format!(" is {}", quoted(error.instance()))
                };
                let message = format!(
                    "{name}{value}; the manifest {manifest_id} allows {}.",
                    rule(&keyword, bound.as_ref())
                );
                vec![diagnostic(
                    "RNL-VALUE-INVALID",
                    "connection",
                    format!("/{role_name}/config{}", pointer_of(&at)),
                    dynamic_message(
                        message,
                        "A value breaks a rule of the manifest's config_schema.",
                    ),
                )]
            }
        };
        for error in found {
            push(&mut errors, error);
        }
    }
    errors
}

/// Whether the schema declares the property at the dotted path (a secret or not).
fn declares(schema: &Value, dotted: &str) -> bool {
    let mut node = schema;
    for segment in dotted.split('.') {
        match node.get("properties").and_then(|p| p.get(segment)) {
            Some(next) => node = next,
            None => return false,
        }
    }
    true
}

/// Remove the value at a dotted path, if it is there.
fn remove(config: &mut Map<String, Value>, dotted: &str) {
    let mut segments: Vec<&str> = dotted.split('.').collect();
    let Some(last) = segments.pop() else {
        return;
    };
    let mut object = config;
    for segment in segments {
        match object.get_mut(segment).and_then(Value::as_object_mut) {
            Some(next) => object = next,
            None => return,
        }
    }
    object.remove(last);
}

/// The segments of a JSON pointer, unescaped.
fn pointer_segments(pointer: &str) -> Vec<String> {
    pointer
        .split('/')
        .skip(1)
        .map(|segment| segment.replace("~1", "/").replace("~0", "~"))
        .collect()
}

/// `["a", "b"]` as `/a/b`, each segment escaped.
fn pointer_of(segments: &[String]) -> String {
    segments
        .iter()
        .map(|segment| format!("/{}", pointer_segment(segment)))
        .collect()
}

/// A supplied value as the message quotes it: JSON text, cut at 64 bytes.
fn quoted(value: &Value) -> String {
    let text = value.to_string();
    if text.len() <= QUOTED_BYTES {
        return text;
    }
    let mut end = QUOTED_BYTES;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}...", &text[..end])
}

/// What a keyword allows, with its bound, in words.
fn rule(keyword: &str, bound: Option<&Value>) -> String {
    let text = |bound: &Value| match bound {
        Value::String(text) => text.clone(),
        other => other.to_string(),
    };
    let Some(bound) = bound else {
        return format!("what {keyword} says ({keyword})");
    };
    match keyword {
        "maximum" => format!("at most {} (maximum)", text(bound)),
        "minimum" => format!("at least {} (minimum)", text(bound)),
        "exclusiveMaximum" => format!("less than {} (exclusiveMaximum)", text(bound)),
        "exclusiveMinimum" => format!("more than {} (exclusiveMinimum)", text(bound)),
        "maxLength" => format!("at most {} characters (maxLength)", text(bound)),
        "minLength" => format!("at least {} characters (minLength)", text(bound)),
        "pattern" => format!("values matching {} (pattern)", text(bound)),
        "format" => format!("a {} (format)", text(bound)),
        "type" => match bound {
            Value::Array(types) => format!(
                "type {} (type)",
                types.iter().map(&text).collect::<Vec<_>>().join(" or ")
            ),
            other => format!("type {} (type)", text(other)),
        },
        "enum" => match bound {
            Value::Array(options) => format!(
                "one of {} (enum)",
                options
                    .iter()
                    .map(Value::to_string)
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
            other => format!("one of {} (enum)", text(other)),
        },
        other => format!("{other} {} ({other})", text(bound)),
    }
}

// ---------------------------------------------------------------------------------------------
// The defects of a manifest.
// ---------------------------------------------------------------------------------------------

/// Every object of a `config_schema` sets `additionalProperties: false`, so that a mistyped value
/// name fails instead of being ignored. One `RNL-MANIFEST-CONFIG-SCHEMA-OPEN` per object that does
/// not, at its pointer in the manifest.
pub fn check_config_schema_closed(schema: &Value) -> Vec<Diagnostic> {
    check_config_schema_closed_in("source", schema)
}

/// [`check_config_schema_closed`] for the manifest of `document`.
pub(crate) fn check_config_schema_closed_in(
    document: &'static str,
    schema: &Value,
) -> Vec<Diagnostic> {
    fn walk(
        node: &Value,
        path: &str,
        document: &'static str,
        out: &mut Vec<Diagnostic>,
        depth: usize,
    ) {
        let Some(object) = node.as_object() else {
            return;
        };
        if depth > 32 {
            return;
        }
        let is_object = object.get("type").and_then(Value::as_str) == Some("object")
            || object.contains_key("properties");
        if is_object && object.get("additionalProperties") != Some(&Value::Bool(false)) {
            out.push(diagnostic(
                "RNL-MANIFEST-CONFIG-SCHEMA-OPEN",
                document,
                path,
                "Every object in config_schema sets additionalProperties: false, so that a mistyped value name fails instead of being ignored.",
            ));
        }
        if let Some(Value::Object(properties)) = object.get("properties") {
            for (name, child) in properties {
                walk(
                    child,
                    &format!("{path}/properties/{}", pointer_segment(name)),
                    document,
                    out,
                    depth + 1,
                );
            }
        }
        if let Some(items) = object.get("items") {
            walk(items, &format!("{path}/items"), document, out, depth + 1);
        }
        for combinator in ["oneOf", "anyOf", "allOf"] {
            if let Some(Value::Array(branches)) = object.get(combinator) {
                for (index, branch) in branches.iter().enumerate() {
                    walk(
                        branch,
                        &format!("{path}/{combinator}/{index}"),
                        document,
                        out,
                        depth + 1,
                    );
                }
            }
        }
    }
    let mut out = Vec::new();
    walk(schema, "/config_schema", document, &mut out, 0);
    out
}

/// A template of the manifest reads `config.<key>` or `config['<key>']` of a key the
/// `config_schema` does not declare at its top level. One `RNL-MANIFEST-CONFIG-UNDECLARED` per
/// template string and key, at the string's pointer in the manifest. A manifest that reads no
/// `config` and has no `config_schema` has no defect.
pub fn check_config_keys_declared(manifest: &Value) -> Vec<Diagnostic> {
    use std::sync::OnceLock;
    static TEMPLATE: OnceLock<regex::Regex> = OnceLock::new();
    static KEY: OnceLock<regex::Regex> = OnceLock::new();
    let template = TEMPLATE
        .get_or_init(|| regex::Regex::new(r"(?s)\{\{.*?\}\}|\{%.*?%\}").expect("template pattern"));
    let key = KEY.get_or_init(|| {
        regex::Regex::new(r#"(?:^|[^A-Za-z0-9_.])config\s*(?:\.\s*get\s*\(\s*['"]([^'"]+)['"]|\.\s*([A-Za-z_][A-Za-z0-9_]*)|\[\s*['"]([^'"]+)['"]\s*\])"#)
            .expect("config key pattern")
    });
    let declared: BTreeSet<&str> = manifest
        .pointer("/config_schema/properties")
        .and_then(Value::as_object)
        .map(|properties| properties.keys().map(String::as_str).collect())
        .unwrap_or_default();
    fn walk(
        node: &Value,
        path: &str,
        out: &mut Vec<(String, String)>,
        scan: &dyn Fn(&str) -> Vec<String>,
        depth: usize,
    ) {
        if depth > 64 {
            return;
        }
        match node {
            Value::String(text) => {
                for key in scan(text) {
                    out.push((path.to_owned(), key));
                }
            }
            Value::Array(items) => {
                for (index, item) in items.iter().enumerate() {
                    walk(item, &format!("{path}/{index}"), out, scan, depth + 1);
                }
            }
            Value::Object(object) => {
                for (name, child) in object {
                    // The schema and the prose of a manifest are not templates.
                    if depth == 0 && matches!(name.as_str(), "config_schema" | "spec") {
                        continue;
                    }
                    walk(
                        child,
                        &format!("{path}/{}", pointer_segment(name)),
                        out,
                        scan,
                        depth + 1,
                    );
                }
            }
            _ => {}
        }
    }
    let scan = |text: &str| -> Vec<String> {
        let mut keys = Vec::new();
        for span in template.find_iter(text) {
            for captures in key.captures_iter(span.as_str()) {
                if let Some(name) = captures
                    .get(1)
                    .or_else(|| captures.get(2))
                    .or_else(|| captures.get(3))
                {
                    keys.push(name.as_str().to_owned());
                }
            }
        }
        keys
    };
    let mut reads = Vec::new();
    walk(manifest, "", &mut reads, &scan, 0);
    let mut seen = BTreeSet::new();
    reads
        .into_iter()
        .filter(|(_, name)| !declared.contains(name.as_str()))
        .filter(|read| seen.insert(read.clone()))
        .map(|(path, name)| {
            diagnostic(
                "RNL-MANIFEST-CONFIG-UNDECLARED",
                "source",
                path,
                dynamic_message(
                    format!(
                        "a template reads config.{name}, which config_schema does not declare."
                    ),
                    "A template reads a config value that config_schema does not declare.",
                ),
            )
        })
        .collect()
}

#[cfg(test)]
#[path = "../../tests/unit/load/values/tests.rs"]
mod tests;
