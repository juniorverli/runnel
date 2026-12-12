//! `SelectiveAuthenticator`: the connection's non-secret config chooses one
//! child by name at `authenticator_selection_path`, while compiling. Only
//! the selected child runs, and only it must have its credentials; the
//! others are still validated structurally (schema, component allowlist,
//! and fields). A missing path, an unknown name, or a selected child Runnel
//! does not run (`CustomAuthenticator`, `RateLimitedMultipleTokenAuthenticator`)
//! fails before any effect with a named diagnostic.
use super::AuthIssue;
use serde_json::{Map, Value};

/// The `SelectiveAuthenticator` fields of the pinned CDK v7.32.0 schema.
pub(crate) const SELECTIVE_FIELDS: &[&str] = &["authenticator_selection_path", "authenticators"];

/// The children a selection may run.
const CHILDREN: &[&str] = &[
    "NoAuth",
    "ApiKeyAuthenticator",
    "BasicHttpAuthenticator",
    "BearerAuthenticator",
    "OAuthAuthenticator",
    "JwtAuthenticator",
    "SessionTokenAuthenticator",
    "LegacySessionTokenAuthenticator",
];

pub(crate) fn is_selective(a: &Value) -> bool {
    a.get("type").and_then(Value::as_str) == Some("SelectiveAuthenticator")
}

/// The selected child's name and declaration.
pub(crate) fn selected<'a>(
    a: &'a Value,
    config: &Map<String, Value>,
) -> std::result::Result<(&'a str, &'a Value), AuthIssue> {
    let object = a.as_object().ok_or(AuthIssue::SelectiveUnsupported)?;
    // A stream's `name` or `path` pasted in (lever-hiring) is dropped by the CDK, as elsewhere.
    if object.iter().any(|(k, v)| {
        k != "type"
            && !SELECTIVE_FIELDS.contains(&k.as_str())
            && !crate::manifest::inert_stray_field(k, v)
    }) {
        return Err(AuthIssue::SelectiveUnsupported);
    }
    let path = a
        .get("authenticator_selection_path")
        .and_then(Value::as_array)
        .filter(|path| !path.is_empty())
        .ok_or(AuthIssue::SelectiveUnsupported)?;
    let children = a
        .get("authenticators")
        .and_then(Value::as_object)
        .ok_or(AuthIssue::SelectiveUnsupported)?;
    let mut value: Option<&Value> = None;
    for segment in path {
        let segment = segment.as_str().ok_or(AuthIssue::SelectiveUnsupported)?;
        value = match value {
            None => config.get(segment),
            Some(Value::Object(map)) => map.get(segment),
            Some(Value::Array(items)) => segment.parse::<usize>().ok().and_then(|i| items.get(i)),
            Some(_) => None,
        };
        if value.is_none() {
            return Err(AuthIssue::SelectionMissing);
        }
    }
    // The CDK stringifies the selected value.
    let name = match value {
        None | Some(Value::Null) => return Err(AuthIssue::SelectionMissing),
        Some(Value::String(name)) => name.clone(),
        Some(Value::Number(n)) => n.to_string(),
        Some(_) => return Err(AuthIssue::SelectionUnknown),
    };
    let (name, child) = children
        .get_key_value(&name)
        .ok_or(AuthIssue::SelectionUnknown)?;
    if !child
        .get("type")
        .and_then(Value::as_str)
        .is_some_and(|kind| CHILDREN.contains(&kind))
    {
        return Err(AuthIssue::SelectionUnsupported);
    }
    Ok((name.as_str(), child))
}

/// The authenticator that runs: a selective declaration's selected child,
/// or the declaration itself.
pub(crate) fn effective<'a>(
    a: &'a Value,
    config: &Map<String, Value>,
) -> std::result::Result<&'a Value, AuthIssue> {
    if is_selective(a) {
        selected(a, config).map(|(_, child)| child)
    } else {
        Ok(a)
    }
}

/// The children every selective declaration in a source leaves out (all of
/// them when the selection fails, which is reported on its own), found by
/// map key. Their credentials need not exist.
pub(crate) struct Unselected<'a> {
    /// The left-out child nodes themselves.
    left_out: Vec<&'a Value>,
    /// The selected child nodes.
    chosen: Vec<&'a Value>,
}

impl Unselected<'_> {
    /// Whether the node at `path` is exempt from credential checks: it is a
    /// left-out child (this very node, so an identical selected sibling is
    /// still checked), or a reusable `definitions` entry that only
    /// left-out children equal.
    pub(crate) fn skips(&self, value: &Value, path: &str) -> bool {
        self.left_out.iter().any(|node| std::ptr::eq(*node, value))
            || (path.starts_with("/definitions/")
                && self.left_out.contains(&value)
                && !self.chosen.contains(&value))
    }
}

pub(crate) fn unselected<'a>(value: &'a Value, config: &Map<String, Value>) -> Unselected<'a> {
    let mut found = Unselected {
        left_out: Vec::new(),
        chosen: Vec::new(),
    };
    collect(value, config, &mut found, 0);
    found
}

fn collect<'a>(
    value: &'a Value,
    config: &Map<String, Value>,
    found: &mut Unselected<'a>,
    depth: usize,
) {
    if depth > 64 {
        return;
    }
    match value {
        Value::Object(object) => {
            if is_selective(value)
                && let Some(children) = object.get("authenticators").and_then(Value::as_object)
            {
                let chosen = selected(value, config).ok().map(|(name, _)| name);
                for (name, child) in children {
                    if Some(name.as_str()) == chosen {
                        found.chosen.push(child);
                    } else {
                        found.left_out.push(child);
                    }
                }
            }
            for child in object.values() {
                collect(child, config, found, depth + 1);
            }
        }
        Value::Array(items) => {
            for child in items {
                collect(child, config, found, depth + 1);
            }
        }
        _ => {}
    }
}
