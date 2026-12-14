//! The output schema of a tool: the shape of its `structuredContent`.
//!
//! Every tool answers with the envelope `report` builds (`exit_code`, the command's own output,
//! diagnostics, events, messages and the two flags `truncated` and `timed_out`), and a call the guard
//! refuses answers with `diagnostics` alone, so no key of the envelope is required and the schema
//! stays open for the keys a tool adds (`manifest`, `records`, `state`). A tool whose command prints
//! one JSON document adds the shape of that document under `output`.
//!
//! The schema is offered only to a client that negotiated revision `2025-06-18` or a later one, the
//! first that defines `outputSchema` and structured results; a client on an earlier revision gets the
//! tool list it always got. The text copy of the result is the same document, as before.
use serde_json::{Value, json};

/// The first protocol revision that defines `outputSchema`.
const FIRST_REVISION: &str = "2025-06-18";

/// Whether a session on `revision` is offered output schemas. Revisions are dates in ISO form, so
/// the text order is the date order.
pub(crate) fn offered(revision: &str) -> bool {
    revision >= FIRST_REVISION
}

fn counter() -> Value {
    json!({"type": "integer", "minimum": 0})
}

/// The keys every result may carry. `output` is whatever the command printed on standard output.
fn envelope(output: Option<Value>) -> Value {
    let mut properties = json!({
        "exit_code": {
            "type": ["integer", "null"],
            "description": "The exit code of the command, `null` when it was stopped."
        },
        "diagnostics": {
            "type": "array",
            "description": "What the command or the server refused or warned about. Each has a registered `code`.",
            "items": {
                "type": "object",
                "properties": {
                    "code": {"type": "string"},
                    "path": {"type": "string"},
                    "message": {"type": "string"}
                },
                "required": ["code"],
                "additionalProperties": true
            }
        },
        "events": {
            "type": "array",
            "description": "Structured log events the command wrote to standard error.",
            "items": {"type": "object"}
        },
        "messages": {
            "type": "array",
            "description": "Lines of standard error that are neither diagnostics nor events.",
            "items": {"type": "string"}
        },
        "truncated": {"type": "boolean", "description": "The output was cut at the server's limit."},
        "timed_out": {"type": "boolean", "description": "The command passed its deadline and was stopped."}
    });
    if let Some(output) = output {
        properties["output"] = output;
    }
    json!({
        "type": "object",
        "properties": properties,
        "additionalProperties": true
    })
}

/// The shape of what `runnel-enrich plan --json` prints.
fn enrich_plan() -> Value {
    let operation = json!({
        "type": "object",
        "properties": {
            "operation": {"type": "string"},
            "model": {"type": ["string", "null"], "description": "The model the operation will call."},
            "cost": {
                "type": ["object", "null"],
                "description": "The price per million tokens that applies to the operation's model, online and batch apart; `null` for a mode without a declared price.",
                "properties": {
                    "model": {"type": "string"},
                    "model_overridden": {"type": "boolean"},
                    "mode": {"type": "string"},
                    "online": {"type": ["object", "null"]},
                    "batch": {"type": ["object", "null"]},
                    "price_source": {"type": ["string", "null"]}
                }
            },
            "calls": counter(),
            "cache_hits": counter(),
            "input_tokens": counter(),
            "max_output_tokens": counter(),
            "usd": {"type": "number", "minimum": 0}
        },
        "required": ["operation", "calls", "cache_hits"]
    });
    json!({
        "type": "object",
        "properties": {
            "pipeline": {"type": "string"},
            "items": counter(),
            "skipped": counter(),
            "calls": counter(),
            "cache_hits": counter(),
            "input_tokens": counter(),
            "max_output_tokens": counter(),
            "estimated_tokens": counter(),
            "estimated_usd": {"type": "number", "minimum": 0},
            "tables": {
                "type": "array",
                "items": {
                    "type": "object",
                    "properties": {
                        "table": {"type": "string"},
                        "items": counter(),
                        "calls": counter(),
                        "cache_hits": counter(),
                        "operations": {"type": "array", "items": operation}
                    },
                    "required": ["table", "operations"]
                }
            }
        },
        "required": ["items", "calls", "cache_hits"]
    })
}

/// The shape of what `runnel-enrich status --json` prints.
fn enrich_status() -> Value {
    json!({
        "type": "object",
        "properties": {
            "schema_version": {"const": 1},
            "stage": {"type": "string"},
            "mode": {"type": "string"},
            "observed_at": {"type": "string"},
            "limits": {"type": "object"},
            "batch": {"type": ["object", "null"]},
            "jobs": {
                "type": "array",
                "items": {
                    "type": "object",
                    "properties": {
                        "id": {"type": "string"},
                        "phase": {"enum": ["created", "open", "succeeded", "failed"]},
                        "model": {"type": ["string", "null"]},
                        "calls": counter(),
                        "estimated_tokens": counter(),
                        "reserved_in": {"type": ["string", "null"]}
                    },
                    "required": ["id", "phase"]
                }
            },
            "reservations": {
                "type": ["array", "null"],
                "items": {
                    "type": "object",
                    "properties": {
                        "entry": {"type": "string"},
                        "kind": {"enum": ["batch_job", "invocation"]},
                        "reserved": counter(),
                        "used": counter()
                    },
                    "required": ["entry", "kind"]
                }
            }
        },
        "required": ["schema_version", "stage", "mode", "jobs"]
    })
}

/// The output schema of tool `name`.
pub(crate) fn schema(name: &str) -> Value {
    envelope(match name {
        "enrich_plan" => Some(enrich_plan()),
        "enrich_status" => Some(enrich_status()),
        _ => None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn schemas_are_offered_from_the_revision_that_defines_them() {
        assert!(offered("2025-06-18"));
        assert!(offered("2025-11-25"));
        assert!(!offered("2025-03-26"));
        assert!(!offered("2024-11-05"));
    }

    #[test]
    fn every_schema_is_an_object_that_requires_no_envelope_key() {
        for name in ["help", "enrich_plan", "enrich_status"] {
            let schema = schema(name);
            assert_eq!(schema["type"], "object", "{name}");
            assert!(schema.get("required").is_none(), "{name}");
            assert!(schema["properties"]["diagnostics"]["items"]["required"] == json!(["code"]));
        }
    }

    #[test]
    fn only_the_tools_with_a_known_document_describe_their_output() {
        assert!(schema("enrich_plan")["properties"]["output"].is_object());
        assert!(schema("enrich_status")["properties"]["output"].is_object());
        assert!(schema("validate")["properties"].get("output").is_none());
    }
}
