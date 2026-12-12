use super::*;
use serde_json::json;

/// A valid object destination whose schema has money columns, with `options` added to it.
fn document(format: &str, options: Value) -> Value {
    let mut document = json!({
        "type": "gcs",
        "bucket": "example",
        "prefix": "base",
        "format": format,
        "write_mode": "append",
        "schema": {
            "type": "object",
            "required": ["id", "price"],
            "properties": {
                "id": {"type": "integer"},
                "price": {"type": "number"},
                "discount": {"type": "number", "nullable": true},
                "name": {"type": "string"}
            }
        }
    });
    if let Value::Object(entries) = options {
        document.as_object_mut().unwrap().extend(entries);
    }
    document
}

fn identity(format: &str, options: Value) -> mapping::OutputIdentity {
    ObjectDestinationContract::new("gcs")
        .load(&document(format, options))
        .unwrap()
        .output_identity()
}

#[test]
fn default_identity_is_unchanged() {
    let avro = identity("avro", json!({}));
    let parquet = identity("parquet", json!({}));
    // Pinned under mapping policy v8 with the control columns: a schema without the `decimal`
    // setting keeps this identity.
    assert_eq!(
        avro.schema,
        "08ede970723f39af2d99ac84c3132c085c11504ee71b43a3a6a5ee0e5c78a2c9"
    );
    assert_eq!(
        avro.format,
        "87546002d52cbaeb977609fa0f47d859fc24300f1b27f68bfdbd1dde055fd858"
    );
    assert_eq!(parquet.schema, avro.schema);
    assert_eq!(
        parquet.format,
        "e54a1a226ca751b5f60b214c42af08fbf552aa84fe62f1f1fdf6ce94ed564dbd"
    );
}

#[test]
fn decimal_changes_identity_and_default_does_not() {
    let plain = identity("avro", json!({}));
    let decimal = identity("avro", json!({"decimal": {"precision": 38, "scale": 9}}));
    let narrower = identity("avro", json!({"decimal": {"precision": 38, "scale": 2}}));
    assert_ne!(decimal.schema, plain.schema);
    assert_ne!(decimal.schema, narrower.schema);
    // Pinned under mapping policy v8 with the control columns: the decimal setting is part of
    // the identity.
    assert_eq!(
        decimal.schema,
        "8472d957bf32e35f885e01adffb05611b4d9e85950af36ecefab062fd43a0322"
    );
    assert_eq!(decimal.format, plain.format, "the format is still avro");
    assert_eq!(
        identity("avro", json!({"decimal": {"precision": 38, "scale": 9}})),
        decimal,
        "the same decimal setting keeps its identity"
    );
}

fn streams() -> Vec<StreamSelection> {
    vec![StreamSelection {
        index: 0,
        name: Some("items".into()),
        sync_mode: Some("full_refresh".into()),
        primary_key: Ok(None),
        cursor: None,
    }]
}

#[test]
fn decimal_validation() {
    let refused = [
        json!({"precision": 0, "scale": 0}),
        json!({"precision": 39, "scale": 0}),
        json!({"precision": 5, "scale": 6}),
        json!({"precision": 5, "scale": -1}),
        json!({"precision": 5.0, "scale": 2}),
        json!({"precision": 5, "scale": 2.5}),
        json!({"precision": "5", "scale": 2}),
        json!({"precision": 5}),
        json!({"precision": 5, "scale": 2, "rounding": "up"}),
        json!("5,2"),
    ];
    for setting in refused {
        let document = document("avro", json!({"decimal": setting}));
        let diagnostics = ObjectDestinationContract::new("gcs").validate(&document, &streams());
        let codes: Vec<(&str, &str)> = diagnostics
            .iter()
            .map(|diagnostic| (diagnostic.code, diagnostic.path.as_str()))
            .collect();
        assert_eq!(
            codes,
            [("RNL-DESTINATION-DECIMAL-INVALID", "/decimal")],
            "{setting}"
        );
    }
    for setting in [
        json!({"precision": 38, "scale": 9}),
        json!({"precision": 1, "scale": 0}),
        json!({"precision": 38, "scale": 38}),
    ] {
        let document = document("parquet", json!({"decimal": setting}));
        assert!(
            ObjectDestinationContract::new("gcs")
                .validate(&document, &streams())
                .is_empty(),
            "{setting}"
        );
    }
}

#[test]
fn a_decimal_format_without_the_setting_keeps_its_mapping() {
    // Only objects write precision and scale with the format. Elsewhere `decimal` is an
    // unknown format, as it always was; a malformed shape on a number is refused.
    let schema = |property: Value| json!({"type": "object", "properties": {"text": property}});
    let loaded = ObjectDestinationContract::new("gcs")
        .load(&document(
            "avro",
            json!({"schema": schema(json!({"type": "string", "format": "decimal"}))}),
        ))
        .unwrap();
    assert_eq!(
        loaded.object_configuration().unwrap().config.schema["properties"]["text"],
        json!({"type": "string"})
    );
    let plain = ObjectDestinationContract::new("gcs")
        .load(&document(
            "avro",
            json!({"schema": schema(json!({"type": "number", "format": "decimal"}))}),
        ))
        .unwrap();
    assert_eq!(
        plain.object_configuration().unwrap().config.schema["properties"]["text"],
        json!({"type": "number"})
    );
    let malformed = ObjectDestinationContract::new("gcs").load(&document(
        "avro",
        json!({"schema": schema(json!({
            "type": "number", "format": "decimal",
            "x-runnel-precision": 50, "x-runnel-scale": 2
        }))}),
    ));
    assert_eq!(
        malformed.err().map(|error| error.code),
        Some("RNL-DESTINATION-MAPPING-UNSUPPORTED")
    );
}

#[test]
fn decimal_rewrites_only_number_properties() {
    // A nullable union is the `null` Airbyte catalogs write; it keeps its null.
    let schema = json!({
        "type": "object",
        "required": ["id", "price"],
        "properties": {
            "id": {"type": "integer"},
            "price": {"type": "number"},
            "discount": {"type": ["number", "null"]},
            "name": {"type": "string"}
        }
    });
    let loaded = ObjectDestinationContract::new("gcs")
        .load(&document(
            "avro",
            json!({"decimal": {"precision": 38, "scale": 9}, "schema": schema}),
        ))
        .unwrap();
    let schema = &loaded.object_configuration().unwrap().config.schema;
    assert_eq!(
        schema["properties"]["price"],
        json!({"type": "number", "format": "decimal", "x-runnel-precision": 38, "x-runnel-scale": 9})
    );
    assert_eq!(
        schema["properties"]["discount"],
        json!({"type": "number", "format": "decimal", "x-runnel-precision": 38, "x-runnel-scale": 9, "nullable": true})
    );
    assert_eq!(schema["properties"]["id"], json!({"type": "integer"}));
}
