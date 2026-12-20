//! The command tree that `help --json` prints, for the four binaries: `runnel`, `runnel-transform`,
//! `runnel-enrich` and `runnel-ops`. The shape is `runnel_runtime::help::HelpTree`.
use serde_json::json;

use super::{Success, counter, document, object};

pub(super) const NAMES: &[&str] = &["help", "transform_help", "enrich_help", "ops_help"];

fn argument() -> serde_json::Value {
    object(
        json!({
            "long": {"type": "string", "description": "The long flag, with its dashes."},
            "short": {"type": "string"},
            "positional": {"type": "string", "description": "The name of a positional argument."},
            "value_name": {"type": "string"},
            "value_type": {"type": "string"},
            "possible_values": {"type": "array", "items": {"type": "string"}},
            "default": {"type": "string"},
            "required": {"type": "boolean"},
            "repeatable": {"type": "boolean"},
            "aliases": {"type": "array", "items": {"type": "string"}},
            "help": {"type": "string"},
            "minimum": {"type": "integer"},
            "maximum": {"type": "integer"}
        }),
        &["value_type", "required", "repeatable"],
    )
}

fn tree() -> serde_json::Value {
    let mut tree = object(
        json!({
            "schema_version": counter(),
            "binary": {"type": "string"},
            "version": {"type": "string"},
            "global_arguments": {"type": "array", "items": argument()},
            "commands": {
                "type": "array",
                "items": object(
                    json!({
                        "path": {"type": "array", "items": {"type": "string"}},
                        "about": {"type": "string"},
                        "takes_documents": {"type": "array", "items": {"type": "string"}},
                        "effect": {"type": "string", "description": "What the command does to what is committed: `none`, `writes_files`, `writes_destination`, `changes_state`, `deletes` or `spends`."},
                        "effect_flags": {"type": "object", "additionalProperties": {"type": "string"}},
                        "reaches": {"type": "array", "items": {"type": "string"}},
                        "available": {"type": "boolean"},
                        "feature": {"type": "string"},
                        "arguments": {"type": "array", "items": argument()},
                        "conflicts": {"type": "array", "items": {"type": "array", "items": {"type": "string"}}}
                    }),
                    &["path", "about", "takes_documents", "effect", "arguments"],
                )
            },
            "companions": {
                "type": "array",
                "items": object(
                    json!({
                        "binary": {"type": "string"},
                        "available": {"type": "boolean"},
                        "path": {"type": "string"},
                        "version": {"type": "string"},
                        "install": {"type": "string"}
                    }),
                    &["binary", "available"],
                )
            }
        }),
        &["schema_version", "binary", "version", "commands"],
    );
    tree["description"] = json!(
        "The command tree of the binary: its global arguments, every visible command with its arguments and effect, and, for `runnel`, whether each companion executable was found."
    );
    tree
}

pub(super) fn success(name: &str) -> Option<Success> {
    NAMES.contains(&name).then(|| document(tree()))
}
