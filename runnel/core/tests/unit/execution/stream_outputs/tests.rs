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
    let (mut source, pipeline) = super::super::tests::documents();
    source["streams"][0]["transformations"] = json!([{
        "type":"FieldAdd",
        "fields":[{"type":"FieldSpec", "path":["original"], "value":"{{ record }}"}]
    }]);
    let mut record_plan = super::super::compile::compile_with_mapper(
        &source,
        &pipeline,
        Some(mapper()),
        Some(destination()),
    )
    .unwrap();
    record_plan
        .bind_partition_composition(&source, &pipeline, false)
        .unwrap();
    // Parent routing and scope-bound values bind the partitions and the config its transformations read (policy v4).
    let (mut source, mut pipeline) = super::super::tests::documents();
    let mut parent = source["streams"][0].clone();
    parent["name"] = json!("parents");
    parent["reader"]["request"]["path"] = json!("parents");
    source["streams"][0]["reader"]["partition_by"] = json!({
        "type":"ParentPartitions",
        "parent_links":[{
            "type":"ParentLink", "stream":parent,
            "parent_key":"id", "partition_field":"parent_id",
            "extra_fields":[["id"]]
        }]
    });
    source["streams"][0]["transformations"] = json!([{
        "type":"FieldAdd", "fields":[
            {"type":"FieldSpec", "path":["original"], "value":"{{ record }}"},
            {"type":"FieldSpec", "path":["scope"], "value":"{{ {'version': 1} }}"},
            {"type":"FieldSpec", "path":["scope", "parent"], "value":"{{ stream_partition['parent_id'] }}"},
            {"type":"FieldSpec", "path":["scope", "extra"], "value":"{{ stream_slice.extra_fields['id'] }}"}
        ]
    }]);
    pipeline["config"] = json!({"account":"one"});
    pipeline["secrets"] = json!({"token":"projects/p/secrets/s/versions/1"});
    let mut scope_plan = super::super::compile::compile_with_mapper(
        &source,
        &pipeline,
        Some(mapper()),
        Some(destination()),
    )
    .unwrap();
    scope_plan
        .bind_partition_composition(&source, &pipeline, false)
        .unwrap();
    assert_eq!(
        composition(&record_plan)["policy"],
        "partition-record-composition-v1"
    );
    assert_eq!(
        composition(&scope_plan)["policy"],
        "partition-scope-composition-v4"
    );
    // A view committed in the forms 0.1.5 and earlier wrote continues once: each plan names them.
    for plan in [&record_plan, &scope_plan] {
        let predecessors = &plan.scope_tuning_predecessors[&0];
        assert!(!predecessors.is_empty());
        assert!(
            predecessors
                .iter()
                .all(|p| *p != *plan.output_identity_of(0).unwrap())
        );
    }
    let got = [declarations(&record_plan), declarations(&scope_plan)];
    // re-record after the Gate: both digests hash the transformation declarations and the
    // stream's resolved definition, which carry the component names. Those were renamed to Runnel's
    // own (0.1.6), so these two values are stale until a build records them again. The test
    // pins a digest on purpose: a change of what the digest covers must be seen, so it is not
    // computed from the document here.
    assert_eq!(
        got,
        [
            "cd686180da6dfecba31d881c44e97bd9b5b6c48b6cea5dcfac90605bc2720583",
            "527f5779779db23ab36561e62e9f2357b10ba7078cbdd1d1d418cbc1113ae913",
        ]
    );
}
