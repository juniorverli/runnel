//! A stream of a Runnel manifest under a date-partitioned object destination: a record filter
//! that reads only the record, and window fields written from the request interval, leave the
//! stream partitionable. Their output identity holds the composition and the partitions, not
//! authentication or request settings, as `scoped_date_partition.rs` shows for streams that read a
//! parent.
#[path = "../../../dev/test-fixtures/src/pipeline.rs"]
mod fixture_pipeline;

mod common;

use common::scripted::Documents;
use runnel_core::{ValidatedConfiguration, ValidationFailure, mapping::OutputIdentity};
use serde_json::{Value, json};

const PLAIN: &str = "orders";
const PINNED: &str = "projects/12345/secrets/example-api-key/versions/1";
const MUTABLE: &str = "projects/12345/secrets/example-api-key/versions/latest";
const COMPOSITION_POLICY: &str = "partition-scope-composition-v4";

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
        "streams": [{
            "name": PLAIN,
            "path": "orders",
            "headers": {"X-Account": "{{ config['account'] }}"},
            "records_path": ["records"],
            "schema": {"type": "object", "additionalProperties": true}
        }]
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

#[test]
fn record_string_filters_and_window_fields_are_partitionable() {
    common::register_objects();
    let mut project = Project::new("avro", &[PLAIN]);
    project.source["streams"][0]["transformations"] =
        json!({"filter": "{{ record.get('media') == 'audio' }}"});
    project
        .load()
        .expect("record-only string filter is deterministic");
    project.source["streams"][0]["transformations"] = json!({"add_fields": {
        "window_start": "{{ stream_interval.start_time }}",
        "window_end": "{{ stream_interval.end_time }}"
    }});
    let loaded = project
        .load()
        .expect("direct window fields are partitionable");
    assert_eq!(
        loaded.plan.mapper_of(0).unwrap().identity_document()["composition"]["policy"],
        COMPOSITION_POLICY
    );
    let original = identity(&loaded, PLAIN);
    // The account only reaches a request header, and the secret only authentication.
    project.pipeline["config"]["account"] = json!("two");
    assert_eq!(identity(&project.load().unwrap(), PLAIN), original);
    project.pipeline["secrets"]["api_key"] = json!(MUTABLE);
    assert_eq!(identity(&project.load().unwrap(), PLAIN), original);
    // The composition itself is in it.
    project.source["streams"][0]["transformations"] = json!({"add_fields": {
        "window_start": "{{ stream_interval.start_time }}"
    }});
    assert_ne!(identity(&project.load().unwrap(), PLAIN), original);
}
