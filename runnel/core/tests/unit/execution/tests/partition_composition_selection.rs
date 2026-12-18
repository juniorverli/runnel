//! Partition output admission applies to selected rows, not traversal helpers.
use super::*;
use crate::date_partitioning::{DateFieldKind, DatePartitionPolicy};

fn partitioned_destination() -> DestinationConfig {
    DestinationConfig {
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
    }
}

fn unsafe_transform() -> Value {
    json!([{
        "type":"FieldAdd",
        "fields":[{"type":"FieldSpec", "path":["scope"], "value":"{{ config['scope'] }}"}]
    }])
}

fn compile_partitioned(source: &Value, pipeline: &Value) -> Result<ExecutionPlan> {
    compile_with_mapper(source, pipeline, None, Some(partitioned_destination()))
}

#[test]
fn unrelated_and_hidden_parent_transformations_do_not_block_partitioned_output() {
    let (mut source, mut pipeline) = documents();
    pipeline["config"] = json!({"scope":"fixture"});
    let mut parent = stream("parents");
    parent["transformations"] = unsafe_transform();
    let mut child = stream("other");
    child["reader"]["partition_by"] = json!({
        "type":"ParentPartitions",
        "parent_links":[{
            "type":"ParentLink", "stream":parent,
            "parent_key":"id", "partition_field":"parent_id"
        }]
    });
    source["streams"] = json!([stream("items"), child]);

    compile_partitioned(&source, &pipeline).expect("an unrelated hidden parent is not output");
    pipeline["streams"] = json!([{"name":"other", "sync_mode":"full_refresh"}]);
    compile_partitioned(&source, &pipeline)
        .expect("a traversal parent still does not transform the selected child output");

    source["streams"][1]["transformations"] = unsafe_transform();
    assert!(matches!(
        compile_partitioned(&source, &pipeline),
        Err(ExecutionError::Configuration)
    ));
}

#[test]
fn partitioned_output_checks_both_branches_only_when_the_delegate_is_selected() {
    let (mut source, mut pipeline) = documents();
    pipeline["config"] = json!({"scope":"fixture"});
    let mut full = stream("other");
    full["cursor_sync"] = json!({
        "type":"DatetimeCursor", "cursor_field":"updated_at",
        "datetime_format":"%Y-%m-%d", "start_datetime":"2026-01-01"
    });
    let mut incremental = full.clone();
    incremental["transformations"] = unsafe_transform();
    source["streams"] = json!([stream("items"), {
        "type":"StateSwitchStream", "name":"other",
        "full_refresh_stream":full, "incremental_stream":incremental
    }]);

    compile_partitioned(&source, &pipeline)
        .expect("an unselected delegate's branch does not determine output admission");
    pipeline["streams"] = json!([{"name":"other", "sync_mode":"full_refresh"}]);
    assert!(matches!(
        compile_partitioned(&source, &pipeline),
        Err(ExecutionError::Configuration)
    ));
    source["streams"][1]["incremental_stream"]
        .as_object_mut()
        .unwrap()
        .remove("transformations");
    source["streams"][1]["full_refresh_stream"]["transformations"] = unsafe_transform();
    assert!(matches!(
        compile_partitioned(&source, &pipeline),
        Err(ExecutionError::Configuration)
    ));
}

#[test]
fn scoped_composition_binds_the_partitions_and_what_its_transformations_read() {
    let (mut source, mut pipeline) = documents();
    let parent = stream("parents");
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
    source["streams"][0]["reader"]["request"]["request_headers"] = json!({
        "X-Account": "{{ config['account'] }}",
        "Authorization": "Bearer {{ config['token'] }}"
    });
    pipeline["config"] = json!({"account":"one", "unused":"ignored"});
    pipeline["secrets"] = json!({"token":"projects/p/secrets/s/versions/1"});
    let bind = |source: &Value, pipeline: &Value, dynamic: bool| {
        let mapper = crate::mapping::Mapper::compile(
            &json!({"type":"object","properties":{"id":{"type":"integer"}}}),
            "avro",
        )
        .unwrap();
        let mut plan = compile_with_mapper(
            source,
            pipeline,
            Some(mapper),
            Some(partitioned_destination()),
        )?;
        plan.bind_partition_composition(source, pipeline, dynamic)?;
        Ok::<_, ExecutionError>(plan.output_identity_of(0).unwrap().clone())
    };
    let original = bind(&source, &pipeline, false).unwrap();
    assert_eq!(original, bind(&source, &pipeline, false).unwrap());
    let mut unchanged = pipeline.clone();
    unchanged["config"]["unused"] = json!("still-ignored");
    assert_eq!(original, bind(&source, &unchanged, false).unwrap());
    // Authentication and request settings are not in the identity: a changed config value or
    // secret version they read keeps the partition outputs, and a mutable version is admitted.
    let mut changed = pipeline.clone();
    changed["config"]["account"] = json!("two");
    assert_eq!(original, bind(&source, &changed, false).unwrap());
    changed = pipeline.clone();
    changed["secrets"]["token"] = json!("projects/p/secrets/s/versions/2");
    assert_eq!(original, bind(&source, &changed, false).unwrap());
    changed["secrets"]["token"] = json!("projects/p/secrets/s/versions/latest");
    assert_eq!(original, bind(&source, &changed, false).unwrap());
    // Nor are authentication and paging in the definition.
    let mut edited = source.clone();
    // The authentication moves from a header to the authenticator (both cannot set it).
    edited["streams"][0]["reader"]["request"]["request_headers"]
        .as_object_mut()
        .unwrap()
        .remove("Authorization");
    edited["streams"][0]["reader"]["request"]["request_auth"] =
        json!({"type":"BearerAuth","api_token":"{{ config['token'] }}"});
    edited["streams"][0]["reader"]["paging_rule"] = paginator("PageNumberPaging");
    assert_eq!(original, bind(&edited, &pipeline, false).unwrap());
    // A config value or secret reference that a transformation reads does bind it.
    // (The `original` field: `scope` is an object that the next two fields write into.)
    let mut reading = source.clone();
    reading["streams"][0]["transformations"][0]["fields"][0]["value"] =
        json!("{{ config['account'] }}");
    let read_original = bind(&reading, &pipeline, false).unwrap();
    let mut read_changed = pipeline.clone();
    read_changed["config"]["account"] = json!("two");
    assert_ne!(read_original, bind(&reading, &read_changed, false).unwrap());
    assert!(bind(&source, &pipeline, true).is_err());
    let mut changed_source = source.clone();
    changed_source["streams"][0]["reader"]["partition_by"]["parent_links"][0]["extra_fields"] =
        json!([["name"]]);
    assert_ne!(original, bind(&changed_source, &pipeline, false).unwrap());
    changed_source["streams"][0]["reader"]["partition_by"]["parent_links"][0]["stream"]["transformations"] =
        unsafe_transform();
    assert!(bind(&changed_source, &pipeline, false).is_err());
    let mut parent_only = source.clone();
    parent_only["streams"][0]
        .as_object_mut()
        .unwrap()
        .remove("transformations");
    let legacy_identity = bind(&parent_only, &pipeline, false).unwrap();
    parent_only["streams"][0]["reader"]["partition_by"]["parent_links"][0]["stream"]["transformations"] = json!([{
        "type":"FieldAdd", "fields":[{"type":"FieldSpec", "path":["copy"], "value":"{{ record }}"}]
    }]);
    // Legacy untransformed selected streams keep their existing identity; v2
    // binds parent routing only for newly admitted selected transformations.
    assert_eq!(
        legacy_identity,
        bind(&parent_only, &pipeline, false).unwrap()
    );
}
