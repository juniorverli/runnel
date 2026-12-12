use super::*;
use crate::documents::default_output_schemas as fill;
use serde_json::json;

fn integer() -> Value {
    json!({"type": "object", "properties": {"id": {"type": "integer"}}})
}

fn text() -> Value {
    json!({"type": "object", "properties": {"id": {"type": "string"}}})
}

fn destination() -> Value {
    json!({"type": "gcs", "bucket": "example", "format": "parquet", "write_mode": "append"})
}

#[test]
fn one_declared_schema_becomes_the_schema_of_the_destination() {
    let mut filled = destination();
    assert!(fill(&mut filled, &["items"], &[Some(integer())], true));
    assert_eq!(filled["schema"], integer());
    assert!(filled.get("stream_schemas").is_none());

    // Streams that declare the same schema share it, also where one schema is all there is.
    let mut shared = destination();
    let declared = [Some(integer()), Some(integer())];
    assert!(fill(&mut shared, &["items", "orders"], &declared, false));
    assert_eq!(shared["schema"], integer());
}

#[test]
fn different_declared_schemas_need_a_destination_with_a_schema_per_stream() {
    let declared = [Some(integer()), Some(text())];
    let mut per_stream = destination();
    assert!(fill(&mut per_stream, &["items", "orders"], &declared, true));
    assert_eq!(per_stream["stream_schemas"]["items"], integer());
    assert_eq!(per_stream["stream_schemas"]["orders"], text());
    assert_eq!(per_stream["schema"], integer());

    let mut one_schema = destination();
    assert!(!fill(
        &mut one_schema,
        &["items", "orders"],
        &declared,
        false
    ));
    assert!(one_schema.get("schema").is_none());
}

#[test]
fn what_the_connection_declares_is_kept() {
    let mut whole = destination();
    whole["schema"] = text();
    assert!(!fill(&mut whole, &["items"], &[Some(integer())], true));
    assert_eq!(whole["schema"], text());

    // A stream with a schema of its own keeps it; the other stream takes the declared one.
    let mut own = destination();
    own["stream_schemas"] = json!({"items": text()});
    let declared = [Some(integer()), Some(integer())];
    assert!(fill(&mut own, &["items", "orders"], &declared, true));
    assert_eq!(own["stream_schemas"]["items"], text());
    assert_eq!(own["stream_schemas"]["orders"], integer());
    assert_eq!(own["schema"], text());
}

#[test]
fn a_stream_without_any_schema_leaves_the_destination_to_report_it() {
    let mut missing = destination();
    assert!(!fill(
        &mut missing,
        &["items", "orders"],
        &[Some(integer()), None],
        true
    ));
    assert_eq!(missing, destination());
    // Two selected streams of one name cannot be told apart by name.
    let mut twins = destination();
    let declared = [Some(integer()), Some(text())];
    assert!(!fill(&mut twins, &["items", "items"], &declared, true));
}

#[test]
fn a_manifest_schema_is_a_default_only_when_a_destination_can_compile_it() {
    let stream =
        |schema: Value| json!({"schema_loader": {"type": "InlineSchemaLoader", "schema": schema}});
    assert_eq!(manifest_schema(&stream(integer())), Some(integer()));
    assert_eq!(manifest_schema(&stream(json!({"type": "array"}))), None);
    assert_eq!(
        manifest_schema(&stream(
            json!({"type": "object", "properties": {"id": {"type": "int"}}})
        )),
        None
    );
    assert_eq!(manifest_schema(&json!({"name": "items"})), None);
    assert_eq!(
        manifest_schema(&json!({"schema_loader": {"type": "DynamicSchemaLoader"}})),
        None
    );
}

#[test]
fn only_columns_whose_types_share_no_value_contradict() {
    let declared = json!({"type": "object", "properties": {
        "id": {"type": "integer"},
        "price": {"type": ["number", "null"]},
        "name": {"type": ["string", "null"]},
        "tags": {"type": "array"},
        "owner": {"type": "object", "properties": {"id": {"type": "integer"}}},
        "free": {}
    }});
    let written = json!({"type": "object", "properties": {
        "id": {"type": "string"},
        "price": {"type": "integer"},
        "name": {"type": "string"},
        "tags": {"type": ["array", "null"]},
        "owner": {"type": "object", "properties": {"id": {"type": "boolean"}}},
        "free": {"type": "string"},
        "added": {"type": "string"}
    }});
    let mut paths = Vec::new();
    contradictions(&declared, &written, "/output/schema", &mut paths);
    assert_eq!(
        paths,
        [
            "/output/schema/properties/id",
            "/output/schema/properties/owner/properties/id"
        ]
    );
}
