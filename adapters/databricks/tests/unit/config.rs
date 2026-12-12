//! The destination document: what it accepts, what it refuses, and how target names are formed.

use serde_json::{Value, json};

use crate::control::Config;

pub(super) fn document() -> Value {
    json!({
        "type": "databricks",
        "host": "https://workspace.example.test",
        "warehouse_id": "warehouse-1",
        "catalog": "main",
        "target_schema": "runnel",
        "staging_bucket": "staging-bucket",
        "staging_prefix": "runnel/staging",
        "pat_secret": "databricks-pat",
        "schema": {"type": "object", "properties": {"id": {"type": "integer"}}, "required": ["id"]}
    })
}

#[test]
fn a_complete_document_parses() {
    let config = Config::parse(&document()).expect("the document parses");
    assert_eq!(config.catalog, "main");
    assert_eq!(config.bucket, "staging-bucket");
    assert!(config.volume.is_none());
    assert!(config.reject_empty_overwrite);
    let mut opted_out = document();
    opted_out["reject_empty_overwrite"] = json!(false);
    assert!(!Config::parse(&opted_out).unwrap().reject_empty_overwrite);
}

#[test]
fn the_host_must_be_a_bare_https_origin() {
    let mut doc = document();
    doc["host"] = json!("http://workspace.example.test");
    assert_eq!(Config::parse(&doc).err(), Some("RNL-DATABRICKS-HOST"));
    doc["host"] = json!("https://workspace.example.test/sql");
    assert_eq!(Config::parse(&doc).err(), Some("RNL-DATABRICKS-HOST"));
}

#[test]
fn exactly_one_credential_source_is_accepted() {
    let mut both = document();
    both["client_id_secret"] = json!("id-ref");
    both["client_secret"] = json!("secret-ref");
    assert_eq!(
        Config::parse(&both).err(),
        Some("RNL-DATABRICKS-AUTH-CONFIG")
    );
    let mut neither = document();
    neither
        .as_object_mut()
        .expect("object")
        .remove("pat_secret");
    assert_eq!(
        Config::parse(&neither).err(),
        Some("RNL-DATABRICKS-AUTH-CONFIG")
    );
    let mut oauth = document();
    oauth.as_object_mut().expect("object").remove("pat_secret");
    oauth["client_id_secret"] = json!("id-ref");
    oauth["client_secret"] = json!("secret-ref");
    assert!(Config::parse(&oauth).is_ok());
}

#[test]
fn staging_and_publication_settings_are_checked() {
    let mut doc = document();
    doc["staging_bucket"] = json!("Bad_Bucket!");
    assert_eq!(Config::parse(&doc).err(), Some("RNL-DATABRICKS-STAGING"));
    let mut doc = document();
    doc["staging_volume"] = json!("/Volumes/main/runnel");
    assert_eq!(Config::parse(&doc).err(), Some("RNL-DATABRICKS-STAGING"));
    let mut doc = document();
    doc["publication"] = json!("eventually");
    assert_eq!(
        Config::parse(&doc).err(),
        Some("RNL-DATABRICKS-PUBLICATION")
    );
    let mut doc = document();
    doc["write_mode"] = json!("upsert");
    assert_eq!(Config::parse(&doc).err(), Some("RNL-DATABRICKS-WRITE-MODE"));
}

#[test]
fn target_names_are_stable_and_per_stream() {
    let config = Config::parse(&document()).expect("the document parses");
    let first = config.target("connection", "[null,\"orders\"]");
    assert!(first.starts_with("runnel_orders_"), "{first}");
    assert_eq!(first.len(), "runnel_orders_".len() + 24);
    assert_eq!(first, config.target("connection", "[null,\"orders\"]"));
    assert_ne!(first, config.target("other", "[null,\"orders\"]"));
}

#[test]
fn an_earlier_contract_layout_has_another_format_identity() {
    use runnel_core::destinations::LoadedDestination;

    for nested in ["string", "variant"] {
        let mut doc = document();
        doc["nested_type"] = json!(nested);
        let config = Config::parse(&doc).unwrap();
        assert_ne!(
            config.output_identity().format,
            crate::control::digest(&format!("databricks-{nested}"))
        );
    }
}
