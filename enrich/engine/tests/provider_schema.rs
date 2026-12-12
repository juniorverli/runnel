//! The conversion of a structured operation's JSON schema to the provider's dialect.

use runnel_enrich::to_provider_schema;
use serde_json::json;

#[test]
fn types_become_upper_case_and_a_union_with_null_becomes_nullable() {
    let schema = json!({
        "type": "object",
        "additionalProperties": false,
        "properties": {
            "greeted": {"type": "boolean"},
            "score": {"type": ["integer", "null"], "minimum": 1, "maximum": 5},
            "note": {"type": "string", "description": "free text"},
            "topics": {"type": "array", "items": {"type": "string", "enum": ["permit", "pay"]}},
            "details": {"type": "object", "properties": {"deep": {"type": "number"}}},
        },
        "required": ["greeted"],
    });
    assert_eq!(
        to_provider_schema(&schema),
        json!({
            "type": "OBJECT",
            "properties": {
                "greeted": {"type": "BOOLEAN"},
                "score": {"type": "INTEGER", "nullable": true, "minimum": 1, "maximum": 5},
                "note": {"type": "STRING", "description": "free text"},
                "topics": {"type": "ARRAY", "items": {"type": "STRING", "enum": ["permit", "pay"]}},
                "details": {"type": "OBJECT", "properties": {"deep": {"type": "NUMBER"}}},
            },
            "required": ["greeted"],
        })
    );
}

#[test]
fn only_schema_positions_are_converted() {
    // A property named `type` and an enum value `object` stay as they are.
    let schema = json!({
        "type": "object",
        "properties": {
            "type": {"type": "string", "enum": ["object", "array"]},
            "required": {"type": "boolean"},
        },
    });
    let converted = to_provider_schema(&schema);
    assert_eq!(converted["properties"]["type"]["type"], "STRING");
    assert_eq!(
        converted["properties"]["type"]["enum"],
        json!(["object", "array"])
    );
    assert_eq!(converted["properties"]["required"]["type"], "BOOLEAN");
}

#[test]
fn keys_the_provider_does_not_accept_are_dropped() {
    let converted = to_provider_schema(&json!({
        "type": "object",
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "additionalProperties": false,
        "properties": {"a": {"type": "string", "pattern": "^x$", "default": "x"}},
    }));
    assert_eq!(
        converted,
        json!({"type": "OBJECT", "properties": {"a": {"type": "STRING"}}})
    );
}
