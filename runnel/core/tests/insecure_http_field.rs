//! A Source's `network.insecure_http_hosts` names the hosts it may reach over plain `http://`,
//! and `network.extra_ca_file` adds trust roots for HTTPS with a private CA. Both are Source fields
//! beside `network.allow_hosts`: validated offline, carried through the three-document form, read
//! before the connection loads, and declared by the connection schema. No field switches the
//! check of a certificate off.
#![cfg_attr(not(feature = "airbyte-import"), allow(dead_code, unused_imports))]
#[path = "../../../dev/test-fixtures/src/connection.rs"]
mod fixture_connection;

mod common;

use runnel_core::{ValidationFailure, read_connection_transport};
use serde_json::{Value, json};
use std::path::{Path, PathBuf};

const HOSTS_INVALID: &str = "RNL-EGRESS-INSECURE-HTTP-HOSTS-INVALID";
const CA_INVALID: &str = "RNL-EGRESS-EXTRA-CA-FILE-INVALID";
const NOT_LISTED: &str = "RNL-EGRESS-INSECURE-HTTP-HOST-NOT-LISTED";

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

fn manifest(url_base: &str) -> String {
    json!({
        "type": "DeclarativeSource",
        "version": "7.28.0",
        "check": {"type": "CheckStream", "stream_names": ["items"]},
        "streams": [{
            "type": "DeclarativeStream",
            "name": "items",
            "retriever": {
                "type": "SimpleRetriever",
                "requester": {"type": "HttpRequester", "url_base": url_base, "path": "items"},
                "record_selector": {
                    "type": "RecordSelector",
                    "extractor": {"type": "DpathExtractor", "field_path": ["items"]}
                }
            },
            "schema_loader": {
                "type": "InlineSchemaLoader",
                "schema": {"type": "object", "properties": {"id": {"type": "integer"}}}
            }
        }]
    })
    .to_string()
}

fn destination() -> String {
    json!({
        "type": "gcs",
        "bucket": "example-bucket",
        "format": "avro",
        "write_mode": "append",
        "schema": {"type": "object", "properties": {"id": {"type": "integer"}}}
    })
    .to_string()
}

fn connection(extra: Value) -> String {
    let mut document = json!({
        "id": "insecure-example",
        "streams": [{"name": "items", "sync_mode": "full_refresh"}],
    });
    for (key, value) in extra.as_object().expect("an object") {
        document[key] = value.clone();
    }
    document.to_string()
}

fn validate_with(name: &str, url_base: &str, extra: Value) -> Result<(), ValidationFailure> {
    common::register_objects();
    let dir = fixture_dir(name);
    let source = write(&dir.join("manifest.json"), &manifest(url_base));
    let destination = write(&dir.join("destination.json"), &destination());
    let connection = write(&dir.join("connection.json"), &connection(extra));
    fixture_connection::load(&source, &connection, &destination).map(|_| ())
}

fn found(failure: &ValidationFailure) -> Vec<(&'static str, &'static str, String)> {
    failure
        .0
        .iter()
        .map(|error| (error.code, error.document, error.path.clone()))
        .collect()
}

#[cfg(feature = "airbyte-import")]
#[test]
fn an_http_url_is_refused_without_the_list_and_accepted_with_it() {
    let refused = validate_with(
        "refused",
        "http://assets.example.internal/api/v1",
        json!({}),
    )
    .expect_err("plain HTTP needs the host listed");
    assert_eq!(
        found(&refused),
        [(
            NOT_LISTED,
            "source",
            "/streams/0/retriever/requester/url_base".to_owned()
        )],
        "{refused}"
    );
    let text = refused.to_string();
    assert!(text.contains("insecure_http_hosts"), "{text}");
    assert!(
        !text.contains("assets.example.internal"),
        "the host is not echoed: {text}"
    );

    validate_with(
        "accepted",
        "http://assets.example.internal/api/v1",
        json!({"network": {"insecure_http_hosts": ["assets.example.internal"]}}),
    )
    .unwrap_or_else(|failure| panic!("a listed host must validate: {failure}"));
    // The port is part of an entry only when it is written.
    validate_with(
        "accepted-port",
        "http://assets.example.internal:8080/api/v1",
        json!({"network": {"insecure_http_hosts": ["assets.example.internal:8080"]}}),
    )
    .unwrap_or_else(|failure| panic!("a listed host and port must validate: {failure}"));
    assert!(
        validate_with(
            "other-port",
            "http://assets.example.internal:8081/api/v1",
            json!({"network": {"insecure_http_hosts": ["assets.example.internal:8080"]}}),
        )
        .is_err()
    );
}

#[cfg(feature = "airbyte-import")]
#[test]
fn the_list_never_changes_what_https_may_do_and_https_needs_no_list() {
    validate_with("https", "https://assets.example.internal/api/v1", json!({}))
        .unwrap_or_else(|failure| panic!("HTTPS stays the default: {failure}"));
    validate_with(
        "https-listed",
        "https://assets.example.internal/api/v1",
        json!({"network": {"insecure_http_hosts": ["assets.example.internal"]}}),
    )
    .unwrap_or_else(|failure| panic!("a listed host may still use HTTPS: {failure}"));
}

#[cfg(feature = "airbyte-import")]
#[test]
fn a_malformed_entry_is_reported_at_its_index_and_nothing_else_is() {
    let failure = validate_with(
        "malformed",
        "https://assets.example.internal/api/v1",
        json!({"network": {"insecure_http_hosts": ["assets.example.internal", "http://assets.example.internal"]}}),
    )
    .expect_err("a URL is not a host entry");
    assert_eq!(
        found(&failure),
        [(
            HOSTS_INVALID,
            "connection",
            "/source/network/insecure_http_hosts/1".to_owned()
        )],
        "{failure}"
    );
    assert!(failure.to_string().contains("insecure_http_hosts"));
}

#[cfg(feature = "airbyte-import")]
#[test]
fn a_relative_or_malformed_extra_ca_file_is_reported() {
    for bad in [json!("ca.pem"), json!(""), json!(7)] {
        let failure = validate_with(
            "bad-ca",
            "https://assets.example.internal/api/v1",
            json!({"network": {"extra_ca_file": bad}}),
        )
        .expect_err("an absolute path is required");
        assert_eq!(
            found(&failure),
            [(
                CA_INVALID,
                "connection",
                "/source/network/extra_ca_file".to_owned()
            )],
            "{failure}"
        );
    }
    validate_with(
        "good-ca",
        "https://assets.example.internal/api/v1",
        json!({"network": {"extra_ca_file": "/etc/runnel/private-ca.pem"}}),
    )
    .unwrap_or_else(|failure| panic!("an absolute path validates offline: {failure}"));
}

#[cfg(feature = "airbyte-import")]
#[test]
fn no_field_disables_certificate_verification() {
    // The unknown-field rule is what keeps a switch from being added by accident.
    for key in [
        "insecure_skip_verify",
        "danger_accept_invalid_certs",
        "verify_ssl",
        "tls_verify",
        "insecure",
    ] {
        let failure = validate_with(
            "no-switch",
            "https://assets.example.internal/api/v1",
            json!({ key: true }),
        )
        .expect_err(key);
        assert_eq!(
            found(&failure),
            [(
                "RNL-DOCUMENT-UNKNOWN-FIELD",
                "connection",
                format!("/{key}")
            )],
            "{key}"
        );
        let failure = validate_with(
            "no-switch-in-network",
            "https://assets.example.internal/api/v1",
            json!({"network": { key: true }}),
        )
        .expect_err(key);
        assert_eq!(
            found(&failure),
            [(
                "RNL-DOCUMENT-UNKNOWN-FIELD",
                "connection",
                format!("/source/network/{key}")
            )],
            "{key}"
        );
    }
}

/// A Connection document named `<name>.json` in the bundle `dir`, whose `source.network` block is
/// `network`.
fn linked(dir: &Path, name: &str, network: Value) -> PathBuf {
    let manifests = dir.join("manifests/insecure-source");
    std::fs::create_dir_all(&manifests).expect("a manifests folder");
    std::fs::create_dir_all(dir.join("connections")).expect("a connections folder");
    write(
        &manifests.join("manifest.yaml"),
        &manifest("https://assets.example.internal/api/v1"),
    );
    write(
        &dir.join(format!("connections/{name}.json")),
        &json!({
            "api_version": "runnel/v1",
            "kind": "connection",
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
    let settings = read_connection_transport(Some(&path));
    assert_eq!(settings.egress_allow_hosts, ["10.1.2.3"]);
    assert_eq!(
        settings.insecure_http_hosts.entries(),
        ["10.1.2.3:8080", "assets.example.internal"]
    );
    assert_eq!(
        settings.extra_ca_file,
        Some(PathBuf::from("/etc/runnel/private-ca.pem"))
    );

    let missing = read_connection_transport(Some(&dir.join("missing.json")));
    assert!(missing.insecure_http_hosts.is_empty() && missing.extra_ca_file.is_none());
    let invalid = linked(
        &dir,
        "invalid",
        json!({"insecure_http_hosts": ["https://x"], "extra_ca_file": "ca.pem"}),
    );
    let settings = read_connection_transport(Some(&invalid));
    assert!(settings.insecure_http_hosts.is_empty() && settings.extra_ca_file.is_none());
}

#[test]
fn the_connection_schema_declares_both_fields() {
    let path =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../schemas/runnel-connection.schema.json");
    let text = std::fs::read_to_string(&path).expect("the connection schema");
    let schema: Value = serde_json::from_str(&text).expect("the connection schema is JSON");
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
            "kind": "connection",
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
