//! Admission and output identity for mixed per-stream object policies.
#[path = "../../../dev/test-fixtures/src/connection.rs"]
mod fixture_connection;

mod common;

use runnel_core::{ValidatedConfiguration, ValidationFailure, commit::WriteMode};
use serde_json::{Value, json};
use std::path::PathBuf;

fn documents() -> (Value, Value, Value) {
    let schema = json!({
        "type":"object", "additionalProperties":true,
        "properties":{"id":{"type":"integer"},"updated_at":{"type":"string","format":"date-time"}},
        "required":["id","updated_at"]
    });
    let stream = |name: &str| {
        json!({
            "type":"DeclarativeStream", "name":name,
            "retriever":{"type":"SimpleRetriever",
                "requester":{"type":"HttpRequester","url_base":"https://example.invalid/","path":name},
                "record_selector":{"type":"RecordSelector","extractor":{"type":"DpathExtractor","field_path":["records"]}}},
            "schema_loader":{"type":"InlineSchemaLoader","schema":{"type":"object","additionalProperties":true}}
        })
    };
    let mut delta = stream("delta");
    delta["primary_key"] = json!("id");
    delta["schema_loader"]["schema"] = schema.clone();
    delta["incremental_sync"] = json!({
        "type":"DatetimeBasedCursor","cursor_field":"updated_at",
        "datetime_format":"%Y-%m-%dT%H:%M:%SZ","start_datetime":"2024-01-01T00:00:00Z"
    });
    let source = json!({"type":"DeclarativeSource","version":"0.1.0",
        "check":{"type":"CheckStream","stream_names":["delta"]},
        "streams":[delta,stream("snapshot")]});
    // The connection settings carry what each stream is written with; the fixture moves the
    // connection-wide output fields of the destination settings into the `output` block.
    let connection = json!({"id":"fixture",
        "streams":[{"name":"delta","sync_mode":"incremental","schema":schema,
                    "write_mode":"append_deduped",
                    "date_partitioning":{"source_path":["updated_at"],"source_type":"date-time"}},
                   {"name":"snapshot","sync_mode":"full_refresh"}]});
    let destination = json!({"type":"gcs","bucket":"fixture-bucket","prefix":"fixture/",
        "format":"parquet","write_mode":"overwrite","schema":{"type":"object","additionalProperties":true,"properties":{}}});
    (source, connection, destination)
}

fn load(
    name: &str,
    documents: &(Value, Value, Value),
) -> Result<ValidatedConfiguration, ValidationFailure> {
    common::register_objects();
    let dir: PathBuf =
        std::env::temp_dir().join(format!("runnel-overrides-{}-{name}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    for (file, document) in [
        ("source.json", &documents.0),
        ("connection.json", &documents.1),
        ("destination.json", &documents.2),
    ] {
        std::fs::write(dir.join(file), serde_json::to_vec(document).unwrap()).unwrap();
    }
    fixture_connection::load(
        &dir.join("source.json"),
        &dir.join("connection.json"),
        &dir.join("destination.json"),
    )
}

fn indexes(config: &ValidatedConfiguration) -> (usize, usize) {
    let streams = config.plan.discover_streams();
    let index = |name: &str| {
        streams
            .iter()
            .position(|stream| stream.name == name)
            .unwrap()
    };
    (index("delta"), index("snapshot"))
}

#[test]
fn mixed_modes_and_date_rules_bind_to_distinct_writer_schemas_and_identities() {
    let mut docs = documents();
    let loaded = load("mixed", &docs).unwrap();
    let (delta, snapshot) = indexes(&loaded);
    let config = loaded.plan.destination().unwrap();
    assert!(config.date_partitioning_of(delta).is_some());
    assert!(config.date_partitioning_of(snapshot).is_none());
    assert_eq!(
        loaded.plan.selected_destination_write_modes(),
        &[WriteMode::AppendDeduped, WriteMode::Overwrite]
    );
    assert_eq!(
        config.schema_of(delta)["properties"]["_runnel_partition_date"]["format"],
        "date"
    );
    assert!(
        config.schema_of(snapshot)["properties"]
            .get("_runnel_partition_date")
            .is_none()
    );
    assert_ne!(
        loaded.plan.output_identity_of(delta),
        loaded.plan.output_identity_of(snapshot)
    );
    let inherited = loaded.plan.output_identity_of(snapshot).unwrap().clone();
    let mut same_mode = docs.clone();
    same_mode.1["streams"][1]["write_mode"] = json!("overwrite");
    let same = load("same-effective-mode", &same_mode).unwrap();
    assert_eq!(
        same.plan.output_identity_of(indexes(&same).1),
        Some(&inherited)
    );
    let mut changed_default = docs.clone();
    changed_default.2["write_mode"] = json!("append");
    let changed_default = load("changed-default", &changed_default).unwrap();
    assert_ne!(
        changed_default
            .plan
            .output_identity_of(indexes(&changed_default).1),
        Some(&inherited)
    );
    let original = loaded.plan.output_identity_of(delta).unwrap().clone();
    let original_document = loaded
        .plan
        .mapper_of(delta)
        .unwrap()
        .identity_document()
        .clone();
    let mut changed_mode = docs.clone();
    changed_mode.1["streams"][0]["write_mode"] = json!("append");
    let changed = load("changed-mode", &changed_mode).unwrap();
    let changed_delta = indexes(&changed).0;
    assert_ne!(
        changed.plan.output_identity_of(changed_delta),
        Some(&original)
    );
    assert!(!runnel_core::mapping::additive_schema_change(
        &original_document,
        changed
            .plan
            .mapper_of(changed_delta)
            .unwrap()
            .identity_document(),
    ));

    // A null stream override disables a destination-wide date policy.
    docs.2["date_partitioning"] = json!({"source_path":["updated_at"],"source_type":"date-time"});
    docs.1["streams"][1]["date_partitioning"] = json!(null);
    let loaded = load("disabled", &docs).unwrap();
    let (delta, snapshot) = indexes(&loaded);
    let config = loaded.plan.destination().unwrap();
    assert!(config.date_partitioning_of(delta).is_some());
    assert!(config.date_partitioning_of(snapshot).is_none());
    assert!(
        config.schema_of(snapshot)["properties"]
            .get("_runnel_partition_date")
            .is_none()
    );
}

#[test]
fn override_admission_fails_closed() {
    let valid = documents();
    let mut incompatible = valid.clone();
    incompatible.1["streams"][0]["write_mode"] = json!("overwrite");
    assert!(load("incompatible", &incompatible).is_err());
    let mut malformed = valid.clone();
    malformed.1["streams"][0]["write_mode"] = json!("other");
    assert!(load("malformed", &malformed).is_err());
    let mut no_key = valid.clone();
    no_key.0["streams"][0]
        .as_object_mut()
        .unwrap()
        .remove("primary_key");
    assert!(load("no-key", &no_key).is_err());

    let mut ambiguous = valid.clone();
    ambiguous.0["streams"][1]["namespace"] = json!("one");
    let mut second = ambiguous.0["streams"][1].clone();
    second["namespace"] = json!("two");
    ambiguous.0["streams"].as_array_mut().unwrap().push(second);
    ambiguous.1["streams"] = json!([
        {"name":"snapshot","namespace":"one","sync_mode":"full_refresh","write_mode":"overwrite"},
        {"name":"snapshot","namespace":"two","sync_mode":"full_refresh"}
    ]);
    let errors = load("ambiguous", &ambiguous)
        .err()
        .expect("ambiguous name must fail");
    assert!(
        errors
            .0
            .iter()
            .any(|item| item.code == "RNL-CONNECTION-STREAM-POLICY-AMBIGUOUS")
    );

    let mut old = documents();
    // A connection whose streams set nothing of their own binds no stream policy.
    old.1["streams"] = json!([{"name":"snapshot","sync_mode":"full_refresh"}]);
    let baseline = load("baseline", &old).unwrap();
    assert!(
        baseline
            .plan
            .destination()
            .unwrap()
            .stream_overrides
            .is_empty()
    );
}

#[test]
fn checkpoint_admission_uses_the_selected_stream_mode() {
    let mut docs = documents();
    docs.1["streams"].as_array_mut().unwrap().truncate(1);
    docs.1["commit_granularity"] = json!("window");
    docs.0["streams"][0]["incremental_sync"]["step"] = json!("P1D");
    docs.0["streams"][0]["incremental_sync"]["cursor_granularity"] = json!("P1D");
    docs.0["streams"][0]["incremental_sync"]["start_time_option"] = json!({
        "type":"RequestOption","inject_into":"request_parameter","field_name":"start"
    });
    docs.1["streams"][0]
        .as_object_mut()
        .unwrap()
        .remove("date_partitioning");
    docs.1["streams"][0]["write_mode"] = json!("append");
    let accepted = load("checkpoint-append", &docs).unwrap();
    assert_eq!(
        accepted.plan.selected_destination_write_modes(),
        &[WriteMode::Append]
    );

    docs.1.as_object_mut().unwrap().remove("commit_granularity");
    let automatic = load("automatic-checkpoint-append", &docs).unwrap();
    assert_eq!(
        automatic.commit_granularity,
        runnel_core::CommitGranularity::Window
    );
    docs.1["commit_granularity"] = json!("run");
    let run = load("explicit-run-append", &docs).unwrap();
    assert_eq!(run.commit_granularity, runnel_core::CommitGranularity::Run);
    docs.1.as_object_mut().unwrap().remove("commit_granularity");
    docs.1["streams"][0]["write_mode"] = json!("append_deduped");
    let deduped = load("default-run-dedup", &docs).unwrap();
    assert_eq!(
        deduped.commit_granularity,
        runnel_core::CommitGranularity::Run
    );
    docs.1["commit_granularity"] = json!("window");

    docs.2["write_mode"] = json!("append");
    docs.1["streams"][0]["write_mode"] = json!("append_deduped");
    let failure = load("checkpoint-dedup", &docs)
        .err()
        .expect("dedup checkpoints must fail");
    assert!(
        failure
            .0
            .iter()
            .any(|item| item.code == "RNL-COMMIT-GRANULARITY-INVALID")
    );
}

#[test]
fn disabling_the_partition_rule_of_a_stream_leaves_it_unpartitioned() {
    let mut docs = documents();
    docs.1["streams"] =
        json!([{"name":"snapshot","sync_mode":"full_refresh","date_partitioning":null}]);
    docs.2["date_partitioning"] = json!({"source_path":["updated_at"],"source_type":"date-time"});
    let loaded = load("disabled-partition", &docs).unwrap();
    let snapshot = indexes(&loaded).1;
    assert!(
        loaded
            .plan
            .destination()
            .unwrap()
            .date_partitioning_of(snapshot)
            .is_none()
    );
}

#[test]
fn an_unused_default_mode_is_not_applied_to_the_overridden_streams() {
    let mut docs = documents();
    docs.2["write_mode"] = json!("append_deduped");
    docs.1["streams"][0]
        .as_object_mut()
        .unwrap()
        .remove("date_partitioning");
    docs.1["streams"][0]["write_mode"] = json!("append");
    docs.1["streams"][1]["write_mode"] = json!("append");
    let loaded = load("unused-default", &docs).unwrap();
    assert_eq!(
        loaded.plan.selected_destination_write_modes(),
        &[WriteMode::Append, WriteMode::Append]
    );
}

#[test]
fn matching_write_policy_allows_only_additive_schema_evolution() {
    let mut docs = documents();
    docs.1["streams"][0]
        .as_object_mut()
        .unwrap()
        .remove("date_partitioning");
    let old = load("evolution-old", &docs).unwrap();
    let old_index = indexes(&old).0;
    let old_document = old
        .plan
        .mapper_of(old_index)
        .unwrap()
        .identity_document()
        .clone();
    docs.1["streams"][0]["schema"]["properties"]["note"] = json!({"type":"string"});
    let added = load("evolution-added", &docs).unwrap();
    let added_index = indexes(&added).0;
    let added_document = added
        .plan
        .mapper_of(added_index)
        .unwrap()
        .identity_document();
    assert!(runnel_core::mapping::additive_schema_change(
        &old_document,
        added_document
    ));
    assert!(!runnel_core::mapping::additive_schema_change(
        &old_document["base_output"],
        added_document
    ));
    docs.1["streams"][0]["write_mode"] = json!("append");
    let changed = load("evolution-mode", &docs).unwrap();
    let changed_index = indexes(&changed).0;
    assert!(!runnel_core::mapping::additive_schema_change(
        &old_document,
        changed
            .plan
            .mapper_of(changed_index)
            .unwrap()
            .identity_document()
    ));
}
