//! A Source's `network.allow_hosts` names the private hosts that source may reach. It is a Source
//! field: validated offline, carried through the three-document form, read before the
//! connection loads, and declared by the source schema.
#![cfg_attr(not(feature = "airbyte-import"), allow(dead_code, unused_imports))]
#[path = "../../../dev/test-fixtures/src/connection.rs"]
mod fixture_connection;

mod common;

use runnel_core::{ValidationFailure, read_connection_egress_allow_hosts};
use serde_json::{Value, json};
use std::path::{Path, PathBuf};

const INVALID: &str = "RNL-EGRESS-ALLOW-HOSTS-INVALID";

/// A fresh directory for one test, under the test target's temporary directory.
fn fixture_dir(name: &str) -> PathBuf {
    let dir = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join("egress-field")
        .join(name);
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("a test directory");
    dir
}

fn write(path: &Path, text: &str) -> PathBuf {
    std::fs::write(path, text).expect("a test file");
    path.to_path_buf()
}

fn manifest() -> String {
    json!({
        "type": "DeclarativeSource",
        "version": "7.28.0",
        "check": {"type": "CheckStream", "stream_names": ["items"]},
        "streams": [{
            "type": "DeclarativeStream",
            "name": "items",
            "retriever": {
                "type": "SimpleRetriever",
                "requester": {"type": "HttpRequester", "url": "https://example.invalid/items"},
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

fn connection(hosts: Value) -> String {
    json!({
        "id": "egress-example",
        "streams": [{"name": "items", "sync_mode": "full_refresh"}],
        "network": {"allow_hosts": hosts}
    })
    .to_string()
}

/// Validates a connection whose settings name `hosts`, and returns the failure, if any.
fn validate_with(name: &str, hosts: Value) -> Result<(), ValidationFailure> {
    common::register_objects();
    let dir = fixture_dir(name);
    let source = write(&dir.join("manifest.json"), &manifest());
    let destination = write(&dir.join("destination.json"), &destination());
    let connection = write(&dir.join("connection.json"), &connection(hosts));
    fixture_connection::load(&source, &connection, &destination).map(|_| ())
}

#[cfg(feature = "airbyte-import")]
#[test]
fn a_connection_that_names_its_hosts_validates() {
    validate_with("validates", json!(["intranet.example.com", "10.1.2.3"]))
        .unwrap_or_else(|failure| panic!("the connection must validate: {failure}"));
}

#[cfg(feature = "airbyte-import")]
#[test]
fn a_malformed_host_is_reported_at_its_entry_and_nothing_else_is() {
    let failure =
        validate_with("malformed", json!(["https://x"])).expect_err("a URL is not a host");
    let found: Vec<(&str, &str, &str)> = failure
        .0
        .iter()
        .map(|error| (error.code, error.document, error.path.as_str()))
        .collect();
    assert_eq!(
        found,
        [(INVALID, "connection", "/source/network/allow_hosts/0")],
        "{failure}"
    );
    assert_eq!(
        failure.to_string(),
        "RNL-EGRESS-ALLOW-HOSTS-INVALID [connection] network.allow_hosts must be a list of at most 16 entries, each a bare DNS name or IP address with no scheme, port, path, wildcard or whitespace. at /source/network/allow_hosts/0\n"
    );
}

/// A Connection document named `<name>.json` in the bundle `dir`, whose `source.network.allow_hosts`
/// is `hosts`.
fn linked(dir: &Path, name: &str, hosts: Value) -> PathBuf {
    let manifests = dir.join("manifests/egress-source");
    std::fs::create_dir_all(&manifests).expect("a manifests folder");
    std::fs::create_dir_all(dir.join("connections")).expect("a connections folder");
    write(&manifests.join("manifest.yaml"), &manifest());
    write(
        &dir.join(format!("connections/{name}.json")),
        &json!({
            "api_version": "runnel/v1",
            "kind": "connection",
            "id": "egress-example",
            "source": {"manifest": "egress-source", "network": {"allow_hosts": hosts}},
            "destination": {"manifest": "gcs", "config": {"bucket": "example-bucket", "format": "avro"}},
            "streams": [{"name": "items", "sync_mode": "full_refresh"}]
        })
        .to_string(),
    )
}

#[test]
fn the_pre_load_reader_follows_the_connection_and_gives_nothing_when_unreadable() {
    let dir = fixture_dir("reader");
    let connection_path = linked(
        &dir,
        "valid",
        json!(["B.example.com", "b.example.com", "10.1.2.3"]),
    );
    assert_eq!(
        read_connection_egress_allow_hosts(Some(&connection_path)),
        ["10.1.2.3", "b.example.com"]
    );

    assert!(
        read_connection_egress_allow_hosts(Some(&dir.join("missing.json"))).is_empty(),
        "a missing file gives no hosts"
    );
    assert!(
        read_connection_egress_allow_hosts(None).is_empty(),
        "an absent connection gives no hosts"
    );
    let invalid = linked(&dir, "invalid", json!(["https://x"]));
    assert!(
        read_connection_egress_allow_hosts(Some(&invalid)).is_empty(),
        "an invalid field gives no hosts"
    );
}

#[test]
fn the_connection_schema_declares_the_host_list() {
    let path =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../schemas/runnel-connection.schema.json");
    let text = std::fs::read_to_string(&path).expect("the connection schema");
    let schema: Value = serde_json::from_str(&text).expect("the connection schema is JSON");
    let field =
        &schema["properties"]["source"]["properties"]["network"]["properties"]["allow_hosts"];
    assert_eq!(field["type"], "array");
    assert_eq!(field["maxItems"], 16);
    assert_eq!(field["items"]["type"], "string");
    assert_eq!(field["items"]["pattern"], "^[A-Za-z0-9.:-]{1,253}$");

    let validator = common::compile_schema(&schema);
    let document = |value: Value| {
        json!({
            "api_version": "runnel/v1",
            "kind": "connection",
            "id": "egress-example",
            "source": {"manifest": "egress-source", "network": {"allow_hosts": value}},
            "streams": [{"name": "items", "sync_mode": "full_refresh"}],
        })
    };
    assert!(validator.is_valid(&document(json!(["intranet.example.com", "10.1.2.3"]))));
    let seventeen: Vec<String> = (0..17).map(|n| format!("h{n}.example.com")).collect();
    for refused in [
        json!("intranet.example.com"),
        json!(seventeen),
        json!([7]),
        json!(["https://x"]),
    ] {
        assert!(!validator.is_valid(&document(refused.clone())), "{refused}");
    }
}
