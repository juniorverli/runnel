//! Pins the additive rule's verdicts for Mapper documents. Judging raw JSON Schema
//! documents must leave every one of these answers unchanged.
use super::*;
use serde_json::json;

fn document(properties: Value, required: &[&str]) -> Value {
    Mapper::compile_with_metadata(
        &json!({"type":"object","required":required,"properties":properties}),
        "avro",
    )
    .unwrap()
    .identity_document()
    .clone()
}

#[test]
fn mapper_documents_keep_their_additive_verdicts() {
    let base = document(json!({"id":{"type":"integer"}}), &["id"]);
    let added = document(
        json!({"id":{"type":"integer"},"note":{"type":"string"}}),
        &["id"],
    );
    let retyped = document(json!({"id":{"type":"string"}}), &["id"]);
    let required = document(
        json!({"id":{"type":"integer"},"note":{"type":"string"}}),
        &["id", "note"],
    );
    let ordered = document(
        json!({"id":{"type":"integer"},"title":{"type":"string"}}),
        &["id", "title"],
    );
    let reordered = document(
        json!({"id":{"type":"integer","description":"The key."},"title":{"type":"string"}}),
        &["title", "id"],
    );
    let nested = document(
        json!({"id":{"type":"integer"},"address":{"type":"object","properties":{"street":{"type":"string"}}}}),
        &["id"],
    );
    let nested_added = document(
        json!({"id":{"type":"integer"},"address":{"type":"object","properties":{"street":{"type":"string"},"zip":{"type":"string"}}}}),
        &["id"],
    );
    let plain = Mapper::compile(
        &json!({"type":"object","required":["id"],"properties":{"id":{"type":"integer"}}}),
        "avro",
    )
    .unwrap()
    .identity_document()
    .clone();
    let raw = json!({"type":"object","required":["id"],"properties":{"id":{"type":"integer"}}});
    let cases: [(&str, &Value, &Value, bool); 9] = [
        ("optional property added", &base, &added, true),
        ("optional property removed", &added, &base, false),
        ("property retyped", &base, &retyped, false),
        ("required property added", &base, &required, false),
        (
            "required order and annotations changed",
            &ordered,
            &reordered,
            true,
        ),
        ("nested property added", &nested, &nested_added, false),
        ("metadata opt-out changed", &base, &plain, false),
        ("mapper document to raw document", &base, &raw, false),
        ("raw document to mapper document", &raw, &base, false),
    ];
    for (name, previous, current, expected) in cases {
        assert_eq!(
            additive_schema_change(previous, current),
            expected,
            "{name}"
        );
    }
}
