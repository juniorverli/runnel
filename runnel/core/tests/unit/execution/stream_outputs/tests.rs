use super::*;

#[test]
fn a_stream_dir_is_one_safe_segment_unique_per_stream_key() {
    assert_eq!(named_stream_dir(None, "orders"), "stream=orders");
    assert_eq!(
        named_stream_dir(Some("sales"), "orders v2/é"),
        "stream=sales.orders%20v2%2F%C3%A9"
    );
    // A dot in a name is encoded, so the namespace separator stays unambiguous.
    assert_ne!(
        named_stream_dir(Some("a"), "b"),
        named_stream_dir(None, "a.b")
    );
    let dirs = BTreeMap::from([(1, named_stream_dir(None, "orders"))]);
    assert_eq!(stream_dir(&dirs, 1), "stream=orders");
    assert_eq!(stream_dir(&dirs, 2), "stream-00002");
}

#[test]
fn golden_declarations_sha256_is_fixed_for_record_and_scope_composition() {
    use crate::date_partitioning::{DateFieldKind, DatePartitionPolicy};
    use crate::execution::plan::{DestinationFormat, WriteMode};
    let destination = || DestinationConfig {
        date_partitioning: Some(
            DatePartitionPolicy::new(vec!["updated_at".into()], DateFieldKind::DateTime).unwrap(),
        ),
        bucket: "fixture-bucket".into(),
        prefix: "partitioned".into(),
        format: DestinationFormat::Avro,
        write_mode: WriteMode::Append,
        schema: json!({"type":"object","properties":{"id":{"type":"integer"}}}),
        stream_schemas: BTreeMap::new(),
        stream_overrides: Default::default(),
        stream_dirs: BTreeMap::new(),
        compact_every_runs: 1,
        incremental_merge: false,
        compression: crate::execution::Compression::Default,
        reject_empty_overwrite: false,
    };
    let mapper = || {
        Mapper::compile(
            &json!({"type":"object","properties":{"id":{"type":"integer"}}}),
            "avro",
        )
        .unwrap()
    };
    let composition = |plan: &ExecutionPlan| {
        plan.mapper_of(0).unwrap().identity_document()["composition"].clone()
    };
    let declarations = |plan: &ExecutionPlan| {
        composition(plan)["declarations_sha256"]
            .as_str()
            .unwrap()
            .to_owned()
    };
    // A record-only transformation is composed without scope binding (policy v1).
    let (mut source, connection) = super::super::tests::documents();
    source["streams"][0]["transformations"] = json!([{
        "type":"AddFields",
        "fields":[{"type":"AddedFieldDefinition", "path":["original"], "value":"{{ record }}"}]
    }]);
    let mut record_plan = super::super::compile::compile_with_mapper(
        &source,
        &connection,
        Some(mapper()),
        Some(destination()),
    )
    .unwrap();
    record_plan
        .bind_partition_composition(&source, &connection, false)
        .unwrap();
    // Parent routing and scope-bound values bind the stream's resolved definition and used config (policy v3).
    let (mut source, mut connection) = super::super::tests::documents();
    let mut parent = source["streams"][0].clone();
    parent["name"] = json!("parents");
    parent["retriever"]["requester"]["path"] = json!("parents");
    source["streams"][0]["retriever"]["partition_router"] = json!({
        "type":"SubstreamPartitionRouter",
        "parent_stream_configs":[{
            "type":"ParentStreamConfig", "stream":parent,
            "parent_key":"id", "partition_field":"parent_id",
            "extra_fields":[["id"]]
        }]
    });
    source["streams"][0]["transformations"] = json!([{
        "type":"AddFields", "fields":[
            {"type":"AddedFieldDefinition", "path":["original"], "value":"{{ record }}"},
            {"type":"AddedFieldDefinition", "path":["scope"], "value":"{{ {'version': 1} }}"},
            {"type":"AddedFieldDefinition", "path":["scope", "parent"], "value":"{{ stream_partition['parent_id'] }}"},
            {"type":"AddedFieldDefinition", "path":["scope", "extra"], "value":"{{ stream_slice.extra_fields['id'] }}"}
        ]
    }]);
    connection["config"] = json!({"account":"one"});
    connection["secrets"] = json!({"token":"projects/p/secrets/s/versions/1"});
    let mut scope_plan = super::super::compile::compile_with_mapper(
        &source,
        &connection,
        Some(mapper()),
        Some(destination()),
    )
    .unwrap();
    scope_plan
        .bind_partition_composition(&source, &connection, false)
        .unwrap();
    assert_eq!(
        composition(&record_plan)["policy"],
        "partition-record-composition-v1"
    );
    assert_eq!(
        composition(&scope_plan)["policy"],
        "partition-scope-composition-v3"
    );
    let got = [declarations(&record_plan), declarations(&scope_plan)];
    assert_eq!(
        got,
        [
            "018425a2a62883483348ff230f702c1c5c8f145101b5a5c2abb3b188984ecde9",
            "9eef83971d37ad9673f59ed9d0a6513b338747d18d36a953cba80d4d28fa6786",
        ]
    );
}
