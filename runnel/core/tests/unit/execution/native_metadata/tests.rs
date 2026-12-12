use super::*;
use crate::mapping::Mapper;
use serde_json::json;

#[derive(Default)]
struct Rows(Vec<Value>);
impl RecordSink for Rows {
    fn page(&mut self, _: usize, rows: &[Value]) -> Result<()> {
        self.0.extend_from_slice(rows);
        Ok(())
    }
}

fn plan(metadata: bool, native: bool) -> ExecutionPlan {
    let source = json!({
        "type":"DeclarativeSource", "version":"7.28.0",
        "check":{"type":"CheckStream","stream_names":["items"]},
        "streams":[{"type":"DeclarativeStream","name":"items","primary_key":"id",
            "retriever":{"type":"SimpleRetriever",
                "requester":{"type":"HttpRequester","url":"https://example.invalid/items"},
                "record_selector":{"type":"RecordSelector","extractor":{"type":"DpathExtractor","field_path":["items"]}}},
            "schema_loader":{"type":"InlineSchemaLoader","schema":{"type":"object","properties":{"id":{"type":"integer"},"amount":{"type":"number"}}}}
        }]
    });
    let connection =
        json!({"id":"native", "streams":[{"name":"items","sync_mode":"full_refresh"}]});
    let schema =
        json!({"type":"object","properties":{"id":{"type":"integer"},"amount":{"type":"number"}}});
    let mapper = if metadata {
        Mapper::compile_with_metadata(&schema, "avro")
    } else {
        Mapper::compile(&schema, "avro")
    }
    .unwrap();
    let mut plan =
        super::super::compile_with_mapper(&source, &connection, Some(mapper), None).unwrap();
    if native {
        plan.manifest_inputs.source_type = Some("native-test".into());
    }
    plan
}

fn context(plan: &ExecutionPlan) -> BTreeMap<String, RecordContext> {
    let stream = plan.selected_stream_descriptors()[0].stream_key.clone();
    BTreeMap::from([(
        stream.clone(),
        RecordContext {
            connection_id: "native".into(),
            stream_key: stream,
            record_offset: 4,
            generation_id: 2,
            extracted_at: chrono::DateTime::parse_from_rfc3339("2026-10-01T03:00:00+03:00")
                .unwrap()
                .to_utc(),
            loaded_at: chrono::DateTime::parse_from_rfc3339("2026-10-01T03:00:00+03:00")
                .unwrap()
                .to_utc(),
            run_id: "run".into(),
            attempt_id: "attempt".into(),
        },
    )])
}

#[test]
fn native_rows_receive_durable_metadata_and_preserve_payload_without_an_invented_load_time() {
    let plan = plan(true, true);
    let contexts = context(&plan);
    let context = contexts.values().next().unwrap().clone();
    let mut rows = Rows::default();
    let mut bridge = NativeMetadataSink::new(&plan, &mut rows, contexts);
    bridge
        .page(
            0,
            &[json!({"id":1,"amount":"bad","extra":{"source":"kept"}})],
        )
        .unwrap();
    bridge.page(0, &[json!({"id":2})]).unwrap();
    assert_eq!(rows.0[0]["_runnel_generation_id"], 2);
    assert_eq!(
        rows.0[0]["_runnel_extracted_at"],
        "2026-10-01T00:00:00+00:00"
    );
    let meta: Value =
        serde_json::from_str(rows.0[0]["_runnel_metadata_json"].as_str().unwrap()).unwrap();
    assert_eq!(meta["run_id"], "run");
    assert_eq!(meta["origin_type"], "run");
    assert_eq!(meta["field_changes"][0]["field_name"], "amount");
    let payload: Value =
        serde_json::from_str(rows.0[0]["_runnel_data_json"].as_str().unwrap()).unwrap();
    assert_eq!(payload["extra"], json!({"source":"kept"}));
    assert!(rows.0[0]["amount"].is_null());
    let mapper = plan.mapper_of(0).unwrap();
    for (offset, row) in rows.0.iter().enumerate() {
        let expected = mapper
            .map_record_with_context(0, 4 + offset, &json!({"id":offset+1}), &context, &[])
            .unwrap();
        assert_eq!(row["_runnel_raw_id"], expected["_runnel_raw_id"]);
    }
}

#[test]
fn native_key_errors_fail_before_delivery_and_missing_context_fails_closed() {
    let plan = plan(true, true);
    let mut rows = Rows::default();
    let mut bridge = NativeMetadataSink::new(&plan, &mut rows, context(&plan));
    assert!(matches!(
        bridge.page(0, &[json!({"id":"bad"})]),
        Err(ExecutionError::Mapping(_))
    ));
    assert!(rows.0.is_empty());
    let mut bridge = NativeMetadataSink::new(&plan, &mut rows, BTreeMap::new());
    assert_eq!(
        bridge.page(0, &[json!({"id":1})]),
        Err(ExecutionError::Configuration)
    );
    assert!(rows.0.is_empty());
}

#[test]
fn builtin_rows_and_native_rows_without_a_mapper_are_passed_through_unchanged() {
    let row = json!({"id":1,"extra":{"unchanged":true}});
    for (metadata, native) in [(true, false), (false, false), (false, true)] {
        let mut plan = plan(metadata, native);
        if native {
            plan.mapper = None;
        }
        let mut rows = Rows::default();
        let mut bridge = NativeMetadataSink::new(&plan, &mut rows, BTreeMap::new());
        bridge.page(0, std::slice::from_ref(&row)).unwrap();
        assert_eq!(rows.0, vec![row.clone()]);
    }
}

#[test]
fn native_rows_without_metadata_receive_the_physical_payload_projection_once() {
    let plan = plan(false, true);
    let mut rows = Rows::default();
    let mut bridge = NativeMetadataSink::new(&plan, &mut rows, BTreeMap::new());
    let source: Value = serde_json::from_str(
        r#"{"id":1,"amount":1.25,"extra":{"huge":18446744073709551617,"precise":1.10}}"#,
    )
    .unwrap();
    bridge.page(0, &[source]).unwrap();
    assert_eq!(rows.0.len(), 1);
    assert_eq!(rows.0[0]["id"], 1);
    assert_eq!(rows.0[0]["amount"], json!(1.25));
    assert_eq!(
        rows.0[0]["_runnel_data_json"],
        r#"{"extra":{"huge":18446744073709551617,"precise":1.10}}"#
    );
    assert!(rows.0[0].get("extra").is_none());
    assert!(rows.0[0].get("_runnel_raw_id").is_none());
    let mut rows = Rows::default();
    let mut bridge = NativeMetadataSink::new(&plan, &mut rows, BTreeMap::new());
    assert!(matches!(
        bridge.page(0, &[json!({"id":1,"amount":"wrong-type"})]),
        Err(ExecutionError::Mapping(_))
    ));
    assert!(rows.0.is_empty());
}

#[test]
fn native_date_projection_uses_context_without_requiring_metadata_columns() {
    use crate::date_partitioning::{DateFieldKind, DatePartitionPolicy, PARTITION_COLUMN};
    for metadata in [false, true] {
        let mut plan = plan(metadata, true);
        let policy =
            DatePartitionPolicy::new(vec!["modified".into()], DateFieldKind::DateTime).unwrap();
        let schema = policy
            .output_schema(&json!({"type":"object","properties":{"id":{"type":"integer"}}}))
            .unwrap();
        let mapper = if metadata {
            Mapper::compile_with_metadata(&schema, "avro")
        } else {
            Mapper::compile(&schema, "avro")
        }
        .unwrap()
        .with_date_partitioning(&policy)
        .unwrap();
        plan.destination = Some(super::super::DestinationConfig {
            date_partitioning: Some(policy),
            bucket: "fixture".into(),
            prefix: String::new(),
            format: super::super::DestinationFormat::Avro,
            write_mode: super::super::WriteMode::Append,
            schema: mapper.format_schema().clone(),
            stream_schemas: BTreeMap::new(),
            stream_overrides: Default::default(),
            stream_dirs: BTreeMap::new(),
            compact_every_runs: 1,
            incremental_merge: false,
            compression: crate::execution::Compression::Default,
            reject_empty_overwrite: false,
        });
        plan.mapper = Some(mapper);
        let contexts = context(&plan);
        let mut rows = Rows::default();
        let mut bridge = NativeMetadataSink::new(&plan, &mut rows, contexts);
        bridge
            .page(
                0,
                &[
                    json!({"id":1}),
                    json!({"id":2,"modified":"2026-10-01T00:30:00+02:00"}),
                ],
            )
            .unwrap();
        assert_eq!(rows.0[0][PARTITION_COLUMN], "2026-10-01");
        assert_eq!(rows.0[1][PARTITION_COLUMN], "2026-09-30");
        assert_eq!(rows.0[0].get("_runnel_raw_id").is_some(), metadata);
        let mut rows = Rows::default();
        let mut bridge = NativeMetadataSink::new(&plan, &mut rows, BTreeMap::new());
        assert_eq!(
            bridge.page(0, &[json!({"id":1})]),
            Err(ExecutionError::Configuration)
        );
        assert!(rows.0.is_empty());
    }
}
