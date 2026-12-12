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
        "type":"AddFields",
        "fields":[{"type":"AddedFieldDefinition", "path":["scope"], "value":"{{ config['scope'] }}"}]
    }])
}

fn compile_partitioned(source: &Value, connection: &Value) -> Result<ExecutionPlan> {
    compile_with_mapper(source, connection, None, Some(partitioned_destination()))
}

#[test]
fn unrelated_and_hidden_parent_transformations_do_not_block_partitioned_output() {
    let (mut source, mut connection) = documents();
    connection["config"] = json!({"scope":"fixture"});
    let mut parent = stream("parents");
    parent["transformations"] = unsafe_transform();
    let mut child = stream("other");
    child["retriever"]["partition_router"] = json!({
        "type":"SubstreamPartitionRouter",
        "parent_stream_configs":[{
            "type":"ParentStreamConfig", "stream":parent,
            "parent_key":"id", "partition_field":"parent_id"
        }]
    });
    source["streams"] = json!([stream("items"), child]);

    compile_partitioned(&source, &connection).expect("an unrelated hidden parent is not output");
    connection["streams"] = json!([{"name":"other", "sync_mode":"full_refresh"}]);
    compile_partitioned(&source, &connection)
        .expect("a traversal parent still does not transform the selected child output");

    source["streams"][1]["transformations"] = unsafe_transform();
    assert!(matches!(
        compile_partitioned(&source, &connection),
        Err(ExecutionError::Configuration)
    ));
}

#[test]
fn partitioned_output_checks_both_branches_only_when_the_delegate_is_selected() {
    let (mut source, mut connection) = documents();
    connection["config"] = json!({"scope":"fixture"});
    let mut full = stream("other");
    full["incremental_sync"] = json!({
        "type":"DatetimeBasedCursor", "cursor_field":"updated_at",
        "datetime_format":"%Y-%m-%d", "start_datetime":"2026-01-01"
    });
    let mut incremental = full.clone();
    incremental["transformations"] = unsafe_transform();
    source["streams"] = json!([stream("items"), {
        "type":"StateDelegatingStream", "name":"other",
        "full_refresh_stream":full, "incremental_stream":incremental
    }]);

    compile_partitioned(&source, &connection)
        .expect("an unselected delegate's branch does not determine output admission");
    connection["streams"] = json!([{"name":"other", "sync_mode":"full_refresh"}]);
    assert!(matches!(
        compile_partitioned(&source, &connection),
        Err(ExecutionError::Configuration)
    ));
    source["streams"][1]["incremental_stream"]
        .as_object_mut()
        .unwrap()
        .remove("transformations");
    source["streams"][1]["full_refresh_stream"]["transformations"] = unsafe_transform();
    assert!(matches!(
        compile_partitioned(&source, &connection),
        Err(ExecutionError::Configuration)
    ));
}

#[test]
fn scoped_composition_binds_parent_routing_config_and_immutable_versions() {
    let (mut source, mut connection) = documents();
    let parent = stream("parents");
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
    source["streams"][0]["retriever"]["requester"]["request_headers"] = json!({
        "X-Account": "{{ config['account'] }}",
        "Authorization": "Bearer {{ config['token'] }}"
    });
    connection["config"] = json!({"account":"one", "unused":"ignored"});
    connection["secrets"] = json!({"token":"projects/p/secrets/s/versions/1"});
    let bind = |source: &Value, connection: &Value, dynamic: bool| {
        let mapper = crate::mapping::Mapper::compile(
            &json!({"type":"object","properties":{"id":{"type":"integer"}}}),
            "avro",
        )
        .unwrap();
        let mut plan = compile_with_mapper(
            source,
            connection,
            Some(mapper),
            Some(partitioned_destination()),
        )?;
        plan.bind_partition_composition(source, connection, dynamic)?;
        Ok::<_, ExecutionError>(plan.output_identity_of(0).unwrap().clone())
    };
    let original = bind(&source, &connection, false).unwrap();
    assert_eq!(original, bind(&source, &connection, false).unwrap());
    let mut unchanged = connection.clone();
    unchanged["config"]["unused"] = json!("still-ignored");
    assert_eq!(original, bind(&source, &unchanged, false).unwrap());
    let mut changed = connection.clone();
    changed["config"]["account"] = json!("two");
    assert_ne!(original, bind(&source, &changed, false).unwrap());
    changed = connection.clone();
    changed["secrets"]["token"] = json!("projects/p/secrets/s/versions/2");
    assert_ne!(original, bind(&source, &changed, false).unwrap());
    changed["secrets"]["token"] = json!("projects/p/secrets/s/versions/latest");
    assert!(bind(&source, &changed, false).is_err());
    assert!(bind(&source, &connection, true).is_err());
    let mut changed_source = source.clone();
    changed_source["streams"][0]["retriever"]["partition_router"]["parent_stream_configs"][0]["extra_fields"] =
        json!([["name"]]);
    assert_ne!(original, bind(&changed_source, &connection, false).unwrap());
    changed_source["streams"][0]["retriever"]["partition_router"]["parent_stream_configs"][0]["stream"]
        ["transformations"] = unsafe_transform();
    assert!(bind(&changed_source, &connection, false).is_err());
    let mut parent_only = source.clone();
    parent_only["streams"][0]
        .as_object_mut()
        .unwrap()
        .remove("transformations");
    let legacy_identity = bind(&parent_only, &connection, false).unwrap();
    parent_only["streams"][0]["retriever"]["partition_router"]["parent_stream_configs"][0]["stream"]
        ["transformations"] = json!([{
        "type":"AddFields", "fields":[{"type":"AddedFieldDefinition", "path":["copy"], "value":"{{ record }}"}]
    }]);
    // Legacy untransformed selected streams keep their existing identity; v2
    // binds parent routing only for newly admitted selected transformations.
    assert_eq!(
        legacy_identity,
        bind(&parent_only, &connection, false).unwrap()
    );
}
