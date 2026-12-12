//! `config_normalization` of a native manifest: rules over the Connection's config that run once
//! when the Connection loads, before the config is checked, and that `inspect` shows.
//! The feature is experimental.
mod common;

use serde_json::{Value, json};
use std::path::{Path, PathBuf};

const SCHEMA: &str = r#"{
    "type": "object",
    "additionalProperties": false,
    "required": ["region"],
    "properties": {
        "region": {"type": "string", "enum": ["eu", "us"]},
        "environment": {"type": "string", "enum": ["production", "development"]},
        "organization": {"type": "string"},
        "org": {"type": "string"},
        "location": {"type": "string"},
        "page_size": {"type": "integer"},
        "token": {"type": "string", "secret": true}
    }
}"#;

fn manifest(rules: Value) -> Value {
    json!({
        "api_version": "runnel/v1", "kind": "manifest", "id": "normalizing", "version": "0.1.0",
        "base_url": "https://api.example.com/",
        "config_schema": serde_json::from_str::<Value>(SCHEMA).unwrap(),
        "config_normalization": rules,
        "streams": [{"name": "items", "path": "items", "schema": {"type": "object"}}]
    })
}

fn stage(tag: &str, manifest: &Value, config: &Value) -> PathBuf {
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join("native-config-normalization")
        .join(tag);
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(dir.join("manifests/normalizing")).unwrap();
    std::fs::create_dir_all(dir.join("connections")).unwrap();
    let write = |name: &str, value: &Value| {
        std::fs::write(dir.join(name), serde_json::to_vec_pretty(value).unwrap()).unwrap();
    };
    write("manifests/normalizing/manifest.yaml", manifest);
    write(
        "connections/connection.json",
        &json!({
            "api_version": "runnel/v1", "kind": "connection", "id": "normalizing",
            "source": {"manifest": "normalizing", "config": config},
            "destination": {
                "manifest": "gcs", "config": {"bucket": "example-bucket", "format": "parquet"}
            },
            "streams": [{"name": "items", "sync_mode": "full_refresh"}],
            "output": {"write_mode": "append"}
        }),
    );
    dir.join("connections/connection.json")
}

fn load(
    tag: &str,
    rules: Value,
    config: Value,
) -> Result<runnel_core::ValidatedConfiguration, runnel_core::ValidationFailure> {
    common::register_objects();
    let path = stage(tag, &manifest(rules), &config);
    runnel_core::load_connection(&path, runnel_core::LoadScope::All, None)
}

fn codes(failure: &runnel_core::ValidationFailure) -> Vec<(String, String)> {
    failure
        .0
        .iter()
        .map(|diagnostic| (diagnostic.code.to_owned(), diagnostic.path.clone()))
        .collect()
}

#[test]
fn a_default_derived_from_another_field_is_added_and_the_config_validates() {
    // `region` is required: the old Connections wrote `location`.
    let rules = json!([
        {"add_fields": {"region": "{{ config.get('location') }}"},
            "when": "{{ config.get('region') is none and value is not none }}"},
        {"remove_fields": ["location"]}
    ]);
    let loaded = load("default", rules, json!({"location": "eu"})).expect("loads");
    assert_eq!(loaded.normalized_config, json!({"region": "eu"}));
}

#[test]
fn a_renamed_key_keeps_the_old_name_working() {
    let rules = json!([
        {"add_fields": {"organization": "{{ config.get('org') }}"},
            "when": "{{ config.get('organization') is none and value is not none }}"},
        {"remove_fields": ["org"]}
    ]);
    let loaded = load(
        "rename",
        rules.clone(),
        json!({"region": "us", "org": "acme"}),
    )
    .unwrap();
    assert_eq!(
        loaded.normalized_config,
        json!({"region": "us", "organization": "acme"})
    );
    // The new name wins when both are written.
    let both = load(
        "rename-both",
        rules,
        json!({"region": "us", "org": "old", "organization": "new"}),
    )
    .unwrap();
    assert_eq!(
        both.normalized_config,
        json!({"region": "us", "organization": "new"})
    );
}

#[test]
fn a_value_mapping_replaces_a_string_and_leaves_others_alone() {
    let rules = json!([
        {"remap": {"field": "environment", "values": {"prod": "production", "dev": "development"}}}
    ]);
    let mapped = load(
        "map",
        rules.clone(),
        json!({"region": "eu", "environment": "prod"}),
    )
    .unwrap();
    assert_eq!(mapped.normalized_config["environment"], "production");
    let kept = load(
        "map-kept",
        rules.clone(),
        json!({"region": "eu", "environment": "development"}),
    )
    .unwrap();
    assert_eq!(kept.normalized_config["environment"], "development");
    let absent = load("map-absent", rules, json!({"region": "eu"})).unwrap();
    assert_eq!(absent.normalized_config, json!({"region": "eu"}));
}

#[test]
fn a_literal_number_is_added_with_its_type() {
    let rules = json!([
        {"add_fields": {"page_size": {"value": 50, "value_type": "integer"}},
            "when": "{{ config.get('page_size') is none }}"}
    ]);
    let loaded = load("number", rules, json!({"region": "eu"})).unwrap();
    assert_eq!(loaded.normalized_config["page_size"], 50);
}

#[test]
fn validation_runs_on_the_normalized_form() {
    // Without the rule the config is refused: the old spelling is not in the enum.
    let rules = json!([{"remap": {"field": "region", "values": {"europe": "eu"}}}]);
    let loaded = load("validated", rules, json!({"region": "europe"})).unwrap();
    assert_eq!(loaded.normalized_config["region"], "eu");
    let refused = load(
        "refused",
        json!([{"remove_fields": ["environment"]}]),
        json!({"region": "europe"}),
    );
    let failure = refused.err().expect("the unmapped spelling is refused");
    assert!(
        codes(&failure).contains(&(
            "RNL-VALUE-INVALID".to_owned(),
            "/source/config/region".to_owned()
        )),
        "{failure}"
    );
}

#[test]
fn a_secret_is_a_reference_and_never_appears_in_the_normalized_config() {
    common::register_objects();
    let rules = json!([{"remove_fields": ["environment"]}]);
    let path = stage("secret", &manifest(rules), &json!({"region": "eu"}));
    let mut connection: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    connection["source"]["secrets"] =
        json!({"token": "projects/12345/secrets/token-canary/versions/latest"});
    std::fs::write(&path, serde_json::to_vec(&connection).unwrap()).unwrap();
    let loaded = runnel_core::load_connection(&path, runnel_core::LoadScope::All, None).unwrap();
    let text = loaded.normalized_config.to_string();
    assert!(
        !text.contains("canary") && !text.contains("token"),
        "{text}"
    );
}

#[test]
fn malformed_declarations_are_refused_with_registered_codes() {
    let cases = [
        (
            json!([{"remap": {"field": "a..b", "values": {"x": "y"}}}]),
            "/config_normalization/0/remap/field",
        ),
        (
            json!([{"remove_fields": ["a.*"]}]),
            "/config_normalization/0/remove_fields/0",
        ),
        (
            json!([{"add_fields": {"a.": "x"}}]),
            "/config_normalization/0/add_fields/a.",
        ),
        (
            json!([{"add_fields": {"a": ["list"]}}]),
            "/config_normalization/0",
        ),
        (
            json!([{"add_fields": {"a": "x"}, "remove_fields": ["b"]}]),
            "/config_normalization/0",
        ),
        (json!([]), "/config_normalization"),
    ];
    for (index, (rules, path)) in cases.into_iter().enumerate() {
        let failure = load(
            &format!("malformed-{index}"),
            rules,
            json!({"region": "eu"}),
        )
        .err()
        .unwrap_or_else(|| panic!("case {index} must be refused"));
        assert!(
            failure
                .0
                .iter()
                .any(|diagnostic| diagnostic.code == "RNL-MANIFEST-INVALID"
                    && diagnostic.path.starts_with(path)),
            "case {index}: {failure}"
        );
        assert!(
            failure
                .0
                .iter()
                .all(
                    |diagnostic| runnel_core::diagnostic_registry::lookup(diagnostic.code)
                        .is_some()
                ),
            "case {index}: an unregistered code in {failure}"
        );
    }
}

#[test]
fn rules_without_a_config_schema_are_refused() {
    common::register_objects();
    let mut document = manifest(json!([{"remove_fields": ["a"]}]));
    document.as_object_mut().unwrap().remove("config_schema");
    let path = stage("no-schema", &document, &json!({}));
    let failure = runnel_core::load_connection(&path, runnel_core::LoadScope::All, None)
        .err()
        .expect("refused");
    assert!(
        codes(&failure).contains(&(
            "RNL-MANIFEST-INVALID".to_owned(),
            "/config_normalization".to_owned()
        )),
        "{failure}"
    );
}
