//! Several streams of one connection under a date-partitioned object destination: a plain
//! listing and two children of hidden parents. A child's output identity binds its routing and
//! the connection config, and each stream keeps an identity of its own.
#[path = "../../../dev/test-fixtures/src/connection.rs"]
mod fixture_connection;

mod common;

use chrono::{DateTime, Utc};
use common::scripted::Documents;
use runnel_core::{ValidatedConfiguration, ValidationFailure, mapping::OutputIdentity};
use serde_json::{Value, json};

const PLAIN: &str = "orders";
const ITEMS: &str = "order_items";
const NOTES: &str = "customer_notes";
const ALL: [&str; 3] = [PLAIN, ITEMS, NOTES];
const PINNED: &str = "projects/12345/secrets/example-api-key/versions/1";
const MUTABLE: &str = "projects/12345/secrets/example-api-key/versions/latest";
const COMPOSITION_POLICY: &str = "partition-scope-composition-v3";
const INVALID_DATE_PARTITIONING: &str = "RNL-DESTINATION-DATE-PARTITIONING-INVALID";

fn auth() -> Value {
    json!({
        "type": "ApiKeyAuthenticator",
        "api_token": "Token {{ config['api_key'] }}",
        "inject_into": {"type": "RequestOption", "inject_into": "header", "field_name": "Authorization"}
    })
}

fn stream(name: &str, path: &str) -> Value {
    json!({
        "type": "DeclarativeStream",
        "name": name,
        "retriever": {
            "type": "SimpleRetriever",
            "requester": {
                "type": "HttpRequester",
                "url_base": "https://api.example.com/v1/",
                "path": path,
                "http_method": "GET",
                "request_headers": {"X-Account": "{{ config['account'] }}"},
                "authenticator": auth()
            },
            "record_selector": {
                "type": "RecordSelector",
                "extractor": {"type": "DpathExtractor", "field_path": ["records"]}
            }
        },
        "schema_loader": {
            "type": "InlineSchemaLoader",
            "schema": {"type": "object", "additionalProperties": true}
        }
    })
}

/// A child read once per listed parent id. Its transformation writes the partition scope into
/// each record, so the output depends on the routing, on the config and on the secrets.
fn child(name: &str, parent: &str, field: &str) -> Value {
    let mut child = stream(
        name,
        &format!("{parent}/{{{{ stream_partition['{field}'] }}}}/{name}"),
    );
    child["retriever"]["partition_router"] = json!({
        "type": "SubstreamPartitionRouter",
        "parent_stream_configs": [{
            "type": "ParentStreamConfig",
            "stream": stream(parent, parent),
            "parent_key": "id",
            "partition_field": field,
            "extra_fields": [["id"]]
        }]
    });
    child["transformations"] = json!([{
        "type": "AddFields",
        "fields": [
            {"type": "AddedFieldDefinition", "path": [field], "value": format!("{{{{ stream_partition['{field}'] }}}}")},
            {"type": "AddedFieldDefinition", "path": ["parent_ref"], "value": "{{ stream_slice.extra_fields['id'] }}"}
        ]
    }]);
    child
}

fn source_manifest() -> Value {
    json!({
        "type": "DeclarativeSource",
        "version": "0.1.0",
        "spec": {
            "type": "Spec",
            "connection_specification": {
                "type": "object",
                "additionalProperties": false,
                "required": ["api_key"],
                "properties": {
                    "api_key": {"type": "string", "secret": true},
                    "account": {"type": "string"},
                    "unused": {"type": "string"}
                }
            }
        },
        "check": {"type": "CheckStream", "stream_names": [PLAIN]},
        "streams": [
            stream(PLAIN, "orders"),
            child(ITEMS, "orders", "order_id"),
            child(NOTES, "customers", "customer_id")
        ]
    })
}

fn destination(format: &str) -> Value {
    json!({
        "type": "gcs",
        "bucket": "example-bucket",
        "prefix": "scoped/",
        "format": format,
        "write_mode": "append",
        "date_partitioning": {
            "source_path": ["updated_at"],
            "source_type": "date-time",
            "fallback_invalid": true
        },
        "schema": {"type": "object", "additionalProperties": true, "properties": {}}
    })
}

struct Project {
    documents: Documents,
    source: Value,
    connection: Value,
    destination: Value,
}

impl Project {
    fn new(format: &str, streams: &[&str]) -> Self {
        let connection = json!({
            "id": "scoped-date-partition-example",
            "streams": streams
                .iter()
                .map(|name| json!({"name": name, "sync_mode": "full_refresh"}))
                .collect::<Vec<_>>(),
            "config": {"account": "one"},
            "secrets": {"api_key": PINNED}
        });
        Self {
            documents: Documents::new(),
            source: source_manifest(),
            connection,
            destination: destination(format),
        }
    }

    fn load(&self) -> Result<ValidatedConfiguration, ValidationFailure> {
        fixture_connection::load(
            &self.documents.write("source", &self.source),
            &self.documents.write("connection", &self.connection),
            &self.documents.write("destination", &self.destination),
        )
    }

    fn router(&mut self, stream: &str) -> &mut Value {
        let index = if stream == ITEMS { 1 } else { 2 };
        &mut self.source["streams"][index]["retriever"]["partition_router"]["parent_stream_configs"]
            [0]
    }
}

fn identity(loaded: &ValidatedConfiguration, name: &str) -> OutputIdentity {
    let index = loaded
        .plan
        .discover_streams()
        .iter()
        .position(|stream| stream.name == name)
        .unwrap();
    loaded.plan.output_identity_of(index).unwrap().clone()
}

fn identities(loaded: &ValidatedConfiguration) -> Vec<OutputIdentity> {
    ALL.iter().map(|name| identity(loaded, name)).collect()
}

fn codes(failure: &ValidationFailure) -> Vec<String> {
    failure.0.iter().map(|d| d.code.to_string()).collect()
}

#[test]
fn each_selected_stream_binds_its_own_scope_for_both_formats() {
    common::register_objects();
    for format in ["avro", "parquet"] {
        let mut project = Project::new(format, &ALL);
        let original = identities(&project.load().unwrap());
        assert_ne!(original[0], original[1], "{format}: plain and composed");
        assert_ne!(
            original[1], original[2],
            "{format}: two composed streams of one shape keep their own identity"
        );

        // A composed stream binds only the config keys and source definition that it references;
        // the plain stream binds neither, and unreferenced config keys bind nothing.
        project.connection["config"]["unused"] = json!("ignored");
        assert_eq!(
            identities(&project.load().unwrap()),
            original,
            "{format}: unreferenced config"
        );
        project.connection["config"]["account"] = json!("two");
        let changed = identities(&project.load().unwrap());
        assert_eq!(changed[0], original[0], "{format}: plain stream, config");
        assert_ne!(changed[1], original[1], "{format}: items, config");
        assert_ne!(changed[2], original[2], "{format}: notes, config");
        project.connection["config"]["account"] = json!("one");
        assert_eq!(identities(&project.load().unwrap()), original, "{format}");

        // A routing change of one child rebinds only that child, never unrelated streams.
        project.router(ITEMS)["extra_fields"] = json!([["id"], ["status"]]);
        let changed = identities(&project.load().unwrap());
        assert_eq!(changed[0], original[0], "{format}: plain stream, routing");
        assert_ne!(changed[1], original[1], "{format}: items, routing");
        assert_eq!(
            changed[2], original[2],
            "{format}: notes isolated from items routing"
        );
        project.router(ITEMS)["extra_fields"] = json!([["id"]]);
        assert_eq!(identities(&project.load().unwrap()), original, "{format}");

        // The scope a hidden parent adds counts only for its own child stream.
        project.router(NOTES)["stream"]["transformations"] = json!([{
            "type": "AddFields",
            "fields": [{"type": "AddedFieldDefinition", "path": ["scope"], "value": "{{ 'other/' ~ record['id'] }}"}]
        }]);
        let changed = identities(&project.load().unwrap());
        assert_eq!(changed[0], original[0], "{format}: plain stream, parent");
        assert_eq!(
            changed[1], original[1],
            "{format}: items isolated from notes parent"
        );
        assert_ne!(changed[2], original[2], "{format}: notes, parent");
    }
}

#[test]
fn composed_streams_carry_the_scope_policy_and_every_stream_falls_back_to_the_extraction_date() {
    common::register_objects();
    let extracted = DateTime::parse_from_rfc3339("2026-11-05T12:00:00Z")
        .unwrap()
        .with_timezone(&Utc);
    for format in ["avro", "parquet"] {
        let loaded = Project::new(format, &ALL).load().unwrap();
        assert_eq!(loaded.report.selected_streams, 3);
        for name in ALL {
            let index = loaded
                .plan
                .discover_streams()
                .iter()
                .position(|stream| stream.name == name)
                .unwrap();
            let policy =
                &loaded.plan.mapper_of(index).unwrap().identity_document()["composition"]["policy"];
            if name == PLAIN {
                assert_eq!(*policy, Value::Null, "{format} {name}");
            } else {
                assert_eq!(*policy, COMPOSITION_POLICY, "{format} {name}");
            }

            let partitioning = loaded
                .plan
                .destination()
                .unwrap()
                .date_partitioning_of(index)
                .unwrap();
            for record in [
                json!({}),
                json!({"updated_at": null}),
                json!({"updated_at": "invalid"}),
            ] {
                assert_eq!(
                    partitioning
                        .partition_with_extracted_at(&record, extracted)
                        .unwrap()
                        .column_value(),
                    "2026-11-05",
                    "{format} {name} {record}"
                );
            }
            assert_eq!(
                partitioning
                    .partition_with_extracted_at(
                        &json!({"updated_at": "2026-10-02T10:00:00Z"}),
                        extracted
                    )
                    .unwrap()
                    .column_value(),
                "2026-10-02",
                "{format} {name}: a valid timestamp keeps its own date"
            );
        }
    }
}

#[test]
fn mutable_secret_versions_are_refused_when_a_selected_stream_binds_its_scope() {
    common::register_objects();
    for format in ["avro", "parquet"] {
        let admitted = |streams: &[&str]| {
            let mut project = Project::new(format, streams);
            project.connection["secrets"]["api_key"] = json!(MUTABLE);
            project.load()
        };
        // A plain stream binds no scope, so a mutable reference stays admitted for it.
        admitted(&[PLAIN]).unwrap_or_else(|failure| panic!("{format}: {failure:?}"));
        for streams in [&[ITEMS][..], &[NOTES], &ALL] {
            let failure = admitted(streams)
                .err()
                .unwrap_or_else(|| panic!("{format} {streams:?}: mutable reference admitted"));
            assert_eq!(
                codes(&failure),
                [INVALID_DATE_PARTITIONING],
                "{format} {streams:?}"
            );
        }
    }
}

#[test]
fn each_stream_is_admitted_alone_with_pinned_secrets() {
    common::register_objects();
    for format in ["avro", "parquet"] {
        for name in ALL {
            let loaded = Project::new(format, &[name])
                .load()
                .unwrap_or_else(|failure| panic!("{name} {format} not admitted: {failure:?}"));
            assert_eq!(loaded.report.selected_streams, 1);
        }
    }
}
