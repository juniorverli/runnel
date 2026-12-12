//! What a manifest's `config_schema` asks a Connection to fill, as `source describe` and
//! `destination describe` print it and as `connection create` reads it. One reading of the schema
//! serves both, so the flags the describe output names are the flags the creation command takes.
use serde_json::{Map, Value, json};
use std::collections::BTreeSet;

/// Which block of the Connection a value belongs to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Role {
    Source,
    Destination,
}

impl Role {
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Source => "source",
            Self::Destination => "destination",
        }
    }

    /// The flag that gives a non-secret value of this role.
    pub(crate) const fn value_flag(self) -> &'static str {
        match self {
            Self::Source => "--source-value",
            Self::Destination => "--destination-value",
        }
    }

    /// The flag that gives a reference to a secret of this role.
    pub(crate) const fn secret_flag(self) -> &'static str {
        match self {
            Self::Source => "--source-secret",
            Self::Destination => "--destination-secret",
        }
    }
}

/// One value a `config_schema` declares.
#[derive(Clone, Debug)]
pub(crate) struct ValueDescription {
    /// The property name, dotted for a nested property.
    pub(crate) name: String,
    /// The JSON pointer the diagnostics use for the value in the Connection.
    pub(crate) path: String,
    pub(crate) kind: String,
    pub(crate) required: bool,
    pub(crate) secret: bool,
    pub(crate) default: Option<Value>,
    /// The bound keywords, as the manifest writes them.
    pub(crate) rules: Map<String, Value>,
    pub(crate) description: Option<String>,
    pub(crate) flag: String,
}

impl ValueDescription {
    pub(crate) fn to_json(&self) -> Value {
        json!({
            "name": self.name,
            "path": self.path,
            "type": self.kind,
            "required": self.required,
            "secret": self.secret,
            "default": self.default,
            "rules": self.rules,
            "description": self.description,
            "flag": self.flag,
        })
    }
}

const RULE_KEYWORDS: &[&str] = &[
    "minimum",
    "maximum",
    "exclusiveMinimum",
    "exclusiveMaximum",
    "minLength",
    "maxLength",
    "minItems",
    "maxItems",
    "pattern",
    "enum",
    "format",
];

/// Every leaf value the schema declares: required values first, then the optional ones, each group
/// in the order the schema writes them. A nested object is described by its leaves, named with dots.
pub(crate) fn values_of(schema: &Value, role: Role) -> Vec<ValueDescription> {
    let secrets: BTreeSet<String> = runnel_core::spec_secret_paths(schema);
    let mut leaves = Vec::new();
    walk(
        schema,
        &mut Vec::new(),
        true,
        &secrets,
        role,
        &mut leaves,
        0,
    );
    let (mut required, optional): (Vec<_>, Vec<_>) =
        leaves.into_iter().partition(|value| value.required);
    required.extend(optional);
    required
}

fn walk(
    node: &Value,
    prefix: &mut Vec<String>,
    parent_required: bool,
    secrets: &BTreeSet<String>,
    role: Role,
    out: &mut Vec<ValueDescription>,
    depth: usize,
) {
    if depth > 8 {
        return;
    }
    let required: BTreeSet<&str> = node
        .get("required")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .collect();
    let Some(properties) = node.get("properties").and_then(Value::as_object) else {
        return;
    };
    for (name, child) in properties {
        prefix.push(name.clone());
        let dotted = prefix.join(".");
        let is_required = parent_required && required.contains(name.as_str());
        let secret = secrets.contains(&dotted);
        let nested = !secret
            && child.get("properties").is_some_and(Value::is_object)
            && child.get("type").is_none_or(|kind| kind == "object");
        if nested {
            walk(child, prefix, is_required, secrets, role, out, depth + 1);
        } else {
            out.push(describe_leaf(
                &dotted,
                prefix,
                child,
                is_required,
                secret,
                role,
            ));
        }
        prefix.pop();
    }
}

fn describe_leaf(
    dotted: &str,
    segments: &[String],
    schema: &Value,
    required: bool,
    secret: bool,
    role: Role,
) -> ValueDescription {
    let path = if secret {
        format!("/{}/secrets/{}", role.as_str(), escape(dotted))
    } else {
        let mut path = format!("/{}/config", role.as_str());
        for segment in segments {
            path.push('/');
            path.push_str(&escape(segment));
        }
        path
    };
    let flag = if secret {
        format!("{} {dotted}=REFERENCE", role.secret_flag())
    } else {
        format!("{} {dotted}=VALUE", role.value_flag())
    };
    let kind = match schema.get("type") {
        Some(Value::String(kind)) => kind.clone(),
        Some(Value::Array(kinds)) => kinds
            .iter()
            .filter_map(Value::as_str)
            .collect::<Vec<_>>()
            .join("|"),
        _ => "any".to_owned(),
    };
    let mut rules = Map::new();
    for keyword in RULE_KEYWORDS {
        if let Some(bound) = schema.get(*keyword) {
            rules.insert((*keyword).to_owned(), bound.clone());
        }
    }
    ValueDescription {
        name: dotted.to_owned(),
        path,
        kind,
        required,
        secret,
        default: if secret {
            None
        } else {
            schema.get("default").cloned()
        },
        rules,
        description: schema
            .get("description")
            .and_then(Value::as_str)
            .map(str::to_owned),
        flag,
    }
}

/// A JSON pointer segment: `~` and `/` escaped.
fn escape(segment: &str) -> String {
    segment.replace('~', "~0").replace('/', "~1")
}

/// One value as the text of a describe output: name, type, whether it is required, its marker and
/// default, the flag that gives it, and its bounds; the description on the next line.
pub(crate) fn text_of(value: &ValueDescription) -> String {
    let mut line = format!(
        "  {}  {}  {}",
        value.name,
        value.kind,
        if value.required {
            "required"
        } else {
            "optional"
        }
    );
    if value.secret {
        line.push_str("  secret");
    }
    if let Some(default) = &value.default {
        line.push_str(&format!("  default {default}"));
    }
    line.push_str(&format!("  {}", value.flag));
    if !value.rules.is_empty() {
        // In the order of `RULE_KEYWORDS`, which the map does not keep.
        let rules: Vec<String> = RULE_KEYWORDS
            .iter()
            .filter_map(|keyword| value.rules.get(*keyword).map(|bound| (keyword, bound)))
            .map(|(keyword, bound)| {
                format!(
                    "{keyword}={}",
                    match bound {
                        Value::String(text) => text.clone(),
                        other => other.to_string(),
                    }
                )
            })
            .collect();
        line.push_str(&format!("  {}", rules.join(" ")));
    }
    line.push('\n');
    if let Some(description) = &value.description {
        line.push_str(&format!("    {description}\n"));
    }
    line
}
