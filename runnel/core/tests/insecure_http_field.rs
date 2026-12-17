//! A Source's `network.insecure_http_hosts` names the hosts it may reach over plain `http://`,
//! and `network.extra_ca_file` adds trust roots for HTTPS with a private CA. Both are Source fields
//! beside `network.allow_hosts`: carried through the three-document form, read
//! before the pipeline loads, and declared by the pipeline schema. No field switches the
//! check of a certificate off.
mod common;

use runnel_core::read_pipeline_transport;
use serde_json::{Value, json};
use std::path::{Path, PathBuf};

fn fixture_dir(name: &str) -> PathBuf {
    let dir = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join("insecure-http-field")
        .join(name);
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("a test directory");
    dir
}

fn write(path: &Path, text: &str) -> PathBuf {
    std::fs::write(path, text).expect("a test file");
    path.to_path_buf()
}

fn manifest(base_url: &str) -> String {
    json!({
        "api_version": "runnel/v1",
        "kind": "manifest",
        "id": "insecure-source",
        "version": "0.1.0",
        "base_url": base_url,
        "check": {"stream_names": ["items"]},
        "streams": [{
            "name": "items",
            "path": "items",
            "records_path": ["items"],
            "schema": {"type": "object", "properties": {"id": {"type": "integer"}}}
        }]
    })
    .to_string()
}

/// A Pipeline document named `<name>.json` in the bundle `dir`, whose `source.network` block is
/// `network`.
fn linked(dir: &Path, name: &str, network: Value) -> PathBuf {
    let manifests = dir.join("manifests/insecure-source");
    std::fs::create_dir_all(&manifests).expect("a manifests folder");
    std::fs::create_dir_all(dir.join("pipelines")).expect("a pipelines folder");
    write(
        &manifests.join("manifest.yaml"),
        &manifest("https://assets.example.internal/api/v1"),
    );
    write(
        &dir.join(format!("pipelines/{name}.json")),
        &json!({
            "api_version": "runnel/v1",
            "kind": "pipeline",
            "id": "insecure-example",
            "source": {"manifest": "insecure-source", "network": network},
            "destination": {"manifest": "gcs", "config": {"bucket": "example-bucket", "format": "avro"}},
            "streams": [{"name": "items", "sync_mode": "full_refresh"}]
        })
        .to_string(),
    )
}

#[test]
fn the_pre_load_reader_gives_the_strict_default_when_unreadable_or_invalid() {
    let dir = fixture_dir("reader");
    let path = linked(
        &dir,
        "valid",
        json!({
            "allow_hosts": ["10.1.2.3"],
            "insecure_http_hosts": ["Assets.Example.Internal", "10.1.2.3:8080"],
            "extra_ca_file": "/etc/runnel/private-ca.pem"
        }),
    );
    let settings = read_pipeline_transport(Some(&path));
    assert_eq!(settings.egress_allow_hosts, ["10.1.2.3"]);
    assert_eq!(
        settings.insecure_http_hosts.entries(),
        ["10.1.2.3:8080", "assets.example.internal"]
    );
    assert_eq!(
        settings.extra_ca_file,
        Some(PathBuf::from("/etc/runnel/private-ca.pem"))
    );

    let missing = read_pipeline_transport(Some(&dir.join("missing.json")));
    assert!(missing.insecure_http_hosts.is_empty() && missing.extra_ca_file.is_none());
    let invalid = linked(
        &dir,
        "invalid",
        json!({"insecure_http_hosts": ["https://x"], "extra_ca_file": "ca.pem"}),
    );
    let settings = read_pipeline_transport(Some(&invalid));
    assert!(settings.insecure_http_hosts.is_empty() && settings.extra_ca_file.is_none());
}

#[test]
fn the_pipeline_schema_declares_both_fields() {
    let path =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../schemas/runnel-pipeline.schema.json");
    let text = std::fs::read_to_string(&path).expect("the pipeline schema");
    let schema: Value = serde_json::from_str(&text).expect("the pipeline schema is JSON");
    let hosts = &schema["properties"]["source"]["properties"]["network"]["properties"]["insecure_http_hosts"];
    assert_eq!(hosts["type"], "array");
    assert_eq!(hosts["maxItems"], 16);
    assert_eq!(hosts["items"]["type"], "string");
    let ca =
        &schema["properties"]["source"]["properties"]["network"]["properties"]["extra_ca_file"];
    assert_eq!(ca["type"], "string");

    let validator = common::compile_schema(&schema);
    let document = |extra: Value| {
        let mut document = json!({
            "api_version": "runnel/v1",
            "kind": "pipeline",
            "id": "insecure-example",
            "source": {"manifest": "insecure-source"},
            "streams": [{"name": "items", "sync_mode": "full_refresh"}],
        });
        for (key, value) in extra.as_object().expect("an object") {
            document["source"][key] = value.clone();
        }
        document
    };
    assert!(validator.is_valid(&document(json!({
        "network": {
            "insecure_http_hosts": ["assets.example.internal", "10.0.0.5:8080", "[::1]:9000"],
            "extra_ca_file": "/etc/runnel/private-ca.pem"
        }
    }))));
    let seventeen: Vec<String> = (0..17).map(|n| format!("h{n}.example.com")).collect();
    for refused in [
        json!({"network": {"insecure_http_hosts": "assets.example.internal"}}),
        json!({"network": {"insecure_http_hosts": seventeen}}),
        json!({"network": {"insecure_http_hosts": ["http://assets.example.internal"]}}),
        json!({"network": {"insecure_http_hosts": ["assets internal"]}}),
        json!({"network": {"extra_ca_file": 7}}),
        json!({"network": {"insecure_skip_verify": true}}),
        json!({"insecure_skip_verify": true}),
    ] {
        assert!(!validator.is_valid(&document(refused.clone())), "{refused}");
    }
}
