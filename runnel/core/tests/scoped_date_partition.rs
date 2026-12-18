//! Several streams of one pipeline under a date-partitioned object destination: a plain
//! listing and two children of hidden parents. A child's output identity binds its routing and
//! the config its transformations read, and each stream keeps an identity of its own.
#[path = "../../../dev/test-fixtures/src/pipeline.rs"]
mod fixture_pipeline;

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
const COMPOSITION_POLICY: &str = "partition-scope-composition-v4";

fn headers() -> Value {
    json!({"X-Account": "{{ config['account'] }}"})
}

fn stream(name: &str, path: &str) -> Value {
    json!({
        "name": name,
        "path": path,
        "headers": headers(),
        "records_path": ["records"],
        "schema": {"type": "object", "additionalProperties": true}
    })
}

/// The listing a child reads its partitions from. It is declared under `parent_streams`: no
/// pipeline selects it, and its name differs from every stream name.
fn parent(name: &str, path: &str) -> Value {
    json!({
        "name": name,
        "path": path,
        "headers": headers(),
        "records_path": ["records"]
    })
}

/// A child read once per listed parent id. Its transformation writes the partition scope into
/// each record, so the output depends on the routing, on the config and on the secrets.
fn child(name: &str, parent: &str, parent_path: &str, field: &str) -> Value {
    let mut child = stream(
        name,
        &format!("{parent_path}/{{{{ stream_partition.{field} }}}}/{name}"),
    );
    child["partitions"] = json!({"resolve": {
        "parent_stream": parent,
        "parent_key": "id",
        "param": field,
        "inject_into": "path",
        "extra_fields": [["id"]]
    }});
    child["transformations"] = json!({"add_fields": {
        field: format!("{{{{ stream_partition.{field} }}}}"),
        "parent_ref": "{{ stream_slice.extra_fields['id'] }}"
    }});
    child
}

fn source_manifest() -> Value {
    json!({
        "api_version": "runnel/v1",
        "kind": "manifest",
        "id": "scoped-date-partition-example",
        "version": "0.1.0",
        "base_url": "https://api.example.com/v1/",
        "config_schema": {
            "type": "object",
            "additionalProperties": false,
            "required": ["api_key"],
            "properties": {
                "api_key": {"type": "string", "secret": true},
                "account": {"type": "string"},
                "unused": {"type": "string"}
            }
        },
        "auth": {"type": "api_key", "token": "{{ config['api_key'] }}", "header": "Authorization", "prefix": "Token "},
        "check": {"stream_names": [PLAIN]},
        "parent_streams": [
            parent("orders_parent", "orders"),
            parent("customers_parent", "customers")
        ],
        "streams": [
            stream(PLAIN, "orders"),
            child(ITEMS, "orders_parent", "orders", "order_id"),
            child(NOTES, "customers_parent", "customers", "customer_id")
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
    pipeline: Value,
    destination: Value,
}

impl Project {
    fn new(format: &str, streams: &[&str]) -> Self {
        let pipeline = json!({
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
            pipeline,
            destination: destination(format),
        }
    }

    fn load(&self) -> Result<ValidatedConfiguration, ValidationFailure> {
        fixture_pipeline::load(
            &self.documents.write("source", &self.source),
            &self.documents.write("pipeline", &self.pipeline),
            &self.documents.write("destination", &self.destination),
        )
    }

    fn router(&mut self, stream: &str) -> &mut Value {
        let index = if stream == ITEMS { 1 } else { 2 };
        &mut self.source["streams"][index]["partitions"]["resolve"]
    }

    /// The hidden parent listing of a child stream.
    fn parent_of(&mut self, stream: &str) -> &mut Value {
        let index = if stream == ITEMS { 0 } else { 1 };
        &mut self.source["parent_streams"][index]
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

fn selected(loaded: &ValidatedConfiguration, names: &[&str]) -> Vec<OutputIdentity> {
    names.iter().map(|name| identity(loaded, name)).collect()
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

        // A composed stream binds its partitions and the config its transformations read; the
        // plain stream binds neither, and config that only authentication or the request reads
        // (here the account header) binds nothing, so editing it keeps the partition outputs.
        project.pipeline["config"]["unused"] = json!("ignored");
        assert_eq!(
            identities(&project.load().unwrap()),
            original,
            "{format}: unreferenced config"
        );
        project.pipeline["config"]["account"] = json!("two");
        assert_eq!(
            identities(&project.load().unwrap()),
            original,
            "{format}: config the request reads"
        );
        project.pipeline["config"]["account"] = json!("one");
        assert_eq!(identities(&project.load().unwrap()), original, "{format}");

        // Editing authentication, headers or a path keeps the partition outputs of every stream.
        project.source["streams"][1]["headers"] = json!({"X-Account": "fixed", "X-Extra": "1"});
        project.source["streams"][1]["path"] =
            json!("other/{{ stream_partition.order_id }}/order_items");
        assert_eq!(
            identities(&project.load().unwrap()),
            original,
            "{format}: request settings"
        );
        project.source["streams"][1]["headers"] = headers();
        project.source["streams"][1]["path"] =
            json!("orders/{{ stream_partition.order_id }}/order_items");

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
        project.parent_of(NOTES)["transformations"] =
            json!({"add_fields": {"scope": "{{ 'other/' ~ record['id'] }}"}});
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
fn a_mutable_secret_version_is_admitted_because_authentication_is_not_in_the_identity() {
    common::register_objects();
    for format in ["avro", "parquet"] {
        for streams in [&[PLAIN][..], &[ITEMS], &[NOTES], &ALL] {
            let mut project = Project::new(format, streams);
            let pinned = selected(&project.load().unwrap(), streams);
            project.pipeline["secrets"]["api_key"] = json!(MUTABLE);
            let mutable = project
                .load()
                .unwrap_or_else(|failure| panic!("{format} {streams:?}: {failure:?}"));
            assert_eq!(selected(&mutable, streams), pinned, "{format} {streams:?}");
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
