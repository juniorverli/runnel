//! The YAML Runnel Enrich writes: taxonomy drafts, approved taxonomies and the backfill connection stub.
//!
//! A person edits these files, so the writer keeps the order of the keys it is given and leaves
//! plain words unquoted. Every other string is written as a JSON string, which is a valid YAML
//! double-quoted scalar, so no text can break out of its value.

use serde_json::Value;

const INDENT: usize = 2;
/// Words a YAML reader would take for something other than a string when they stand alone.
const RESERVED: [&str; 14] = [
    "true", "false", "null", "yes", "no", "on", "off", "y", "n", "inf", "nan", "infinity", "~",
    "none",
];

/// Whether `text` can stand as a plain YAML scalar and still read back as the same string.
fn is_plain(text: &str) -> bool {
    let mut chars = text.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    first.is_ascii_alphabetic()
        && text
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, ' ' | '_' | '-' | '.' | ',' | '/'))
        && !text.ends_with(' ')
        && !RESERVED.contains(&text.to_ascii_lowercase().as_str())
}

/// A string as a YAML scalar.
pub fn string(text: &str) -> String {
    if is_plain(text) {
        text.to_owned()
    } else {
        Value::String(text.to_owned()).to_string()
    }
}

fn scalar(value: &Value) -> String {
    match value {
        Value::String(text) => string(text),
        other => other.to_string(),
    }
}

/// A node of a document: a scalar, a mapping whose keys keep their order, or a list.
#[derive(Clone, Debug, PartialEq)]
pub enum Node {
    Scalar(Value),
    Map(Vec<(String, Node)>),
    List(Vec<Node>),
}

impl Node {
    pub fn text(text: impl Into<String>) -> Self {
        Self::Scalar(Value::String(text.into()))
    }

    /// A JSON value as a node. A JSON object has no order of its own: its keys are sorted.
    pub fn of(value: &Value) -> Self {
        match value {
            Value::Object(map) => Self::Map(
                map.iter()
                    .map(|(key, item)| (key.clone(), Self::of(item)))
                    .collect(),
            ),
            Value::Array(items) => Self::List(items.iter().map(Self::of).collect()),
            other => Self::Scalar(other.clone()),
        }
    }

    /// Whether the node fits after its key on one line.
    fn is_inline(&self) -> bool {
        match self {
            Self::Scalar(_) => true,
            Self::Map(entries) => entries.is_empty(),
            Self::List(items) => items.iter().all(|item| matches!(item, Self::Scalar(_))),
        }
    }

    fn inline(&self) -> String {
        match self {
            Self::Scalar(value) => scalar(value),
            Self::Map(_) => "{}".to_owned(),
            Self::List(items) => format!(
                "[{}]",
                items
                    .iter()
                    .map(Self::inline)
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
        }
    }

    fn write(&self, indent: usize, out: &mut String) {
        let pad = " ".repeat(indent);
        match self {
            Self::Scalar(value) => {
                out.push_str(&pad);
                out.push_str(&scalar(value));
                out.push('\n');
            }
            Self::Map(entries) => {
                for (key, item) in entries {
                    out.push_str(&pad);
                    out.push_str(&string(key));
                    if item.is_inline() {
                        out.push_str(": ");
                        out.push_str(&item.inline());
                        out.push('\n');
                    } else {
                        out.push_str(":\n");
                        item.write(indent + INDENT, out);
                    }
                }
            }
            Self::List(items) => {
                for item in items {
                    if item.is_inline() {
                        out.push_str(&format!("{pad}- {}\n", item.inline()));
                    } else {
                        let mut nested = String::new();
                        item.write(indent + INDENT, &mut nested);
                        // The first line of the entry shares the line of the dash.
                        out.push_str(&pad);
                        out.push_str("- ");
                        out.push_str(&nested[indent + INDENT..]);
                    }
                }
            }
        }
    }

    /// The node as YAML text.
    pub fn emit(&self) -> String {
        let mut out = String::new();
        self.write(0, &mut out);
        out
    }
}
