//! A Source's `network.client_certificate` names one secret: the client certificate chain and its
//! private key as one PEM bundle. The pipeline schema declares it as a bounded string.
mod common;

use serde_json::{Value, json};
use std::path::Path;

#[test]
fn the_pipeline_schema_declares_the_field_as_a_bounded_string() {
    let path =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../schemas/runnel-pipeline.schema.json");
    let text = std::fs::read_to_string(&path).expect("the pipeline schema");
    let schema: Value = serde_json::from_str(&text).expect("the pipeline schema is JSON");
    let field = &schema["properties"]["source"]["properties"]["network"]["properties"]["client_certificate"];
    assert_eq!(field["type"], "string");
    assert_eq!(field["minLength"], 1);
    assert_eq!(field["maxLength"], 128);

    let validator = common::compile_schema(&schema);
    let document = |value: Value| {
        let mut document = json!({
            "api_version": "runnel/v1",
            "kind": "pipeline",
            "id": "mtls-example",
            "source": {"manifest": "mtls-source"},
            "streams": [{"name": "items", "sync_mode": "full_refresh"}],
        });
        document["source"]["network"]["client_certificate"] = value;
        document
    };
    assert!(validator.is_valid(&document(json!("client_pem"))));
    for refused in [json!(7), json!(""), json!("a".repeat(129))] {
        assert!(!validator.is_valid(&document(refused.clone())), "{refused}");
    }
}
