//! Actual configured native-run mapping/writing/publication, host-only and bounded.
use runnel_core::{
    commit::*,
    date_partitioning::{self, PARTITION_COLUMN},
    execution::{DestinationFormat, ExecutionError, NeverCancelled, ObjectPort},
    mapping::Mapper,
};
use runnel_formats::{BatchLimits, ConfiguredRecordSink};
use serde_json::{Value, json};
#[allow(dead_code)] // Ports shared with the historical contract fixtures include extra helpers.
#[path = "date_partitioning/support.rs"]
mod support;
use support::*;
#[path = "date_partitioning/execution.rs"]
mod execution;
use execution::*;

fn formats() -> [(DestinationFormat, &'static str); 2] {
    [
        (DestinationFormat::Avro, "avro"),
        (DestinationFormat::Parquet, "parquet"),
    ]
}
fn row(id: i64, revision: i64, date: Option<&str>) -> Value {
    let mut row = json!({"id":id,"revision":revision});
    if let Some(date) = date {
        row["modified"] = json!(date);
    }
    row
}

fn assert_failed(result: Result<(RunManifest, bool), RunFailure>) {
    // This entrypoint returns a materialized failed/cancelled manifest when
    // terminalization succeeds; transport Err is reserved for unresolved outcomes.
    if let Ok((manifest, _)) = result {
        assert!(matches!(
            manifest.status,
            TerminalStatus::Failed | TerminalStatus::Cancelled
        ));
        assert!(manifest.safe_error_code.is_some());
    }
}
fn assert_files(store: &mut Store, format: DestinationFormat) {
    for object in store.visible().objects {
        let bytes = store.output_bytes(&object);
        match format {
            DestinationFormat::Csv => unreachable!("this test covers Avro and Parquet only"),
            DestinationFormat::Orc => unreachable!("this test covers Avro and Parquet only"),
            DestinationFormat::Jsonl => unreachable!("this test covers Avro and Parquet only"),
            DestinationFormat::Avro => {
                let reader = apache_avro::Reader::new(bytes.as_slice()).unwrap();
                let apache_avro::Schema::Record(schema) = reader.writer_schema() else {
                    panic!("record schema")
                };
                assert_eq!(
                    schema
                        .fields
                        .iter()
                        .find(|field| field.name == PARTITION_COLUMN)
                        .unwrap()
                        .schema,
                    apache_avro::Schema::Date
                );
            }
            DestinationFormat::Parquet => {
                let reader =
                    parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
                        bytes::Bytes::copy_from_slice(&bytes),
                    )
                    .unwrap();
                let field = reader.schema().field_with_name(PARTITION_COLUMN).unwrap();
                assert_eq!(field.data_type(), &arrow_schema::DataType::Date32);
                assert!(!field.is_nullable());
                let field = reader
                    .metadata()
                    .file_metadata()
                    .schema_descr()
                    .columns()
                    .iter()
                    .find(|field| field.name() == PARTITION_COLUMN)
                    .unwrap();
                assert_eq!(
                    field.logical_type_ref(),
                    Some(&parquet::basic::LogicalType::Date)
                );
            }
        }
        for row in decode(format, &bytes) {
            assert!(object.path.contains(&format!(
                "/partition_date={}/",
                row[PARTITION_COLUMN].as_str().unwrap()
            )));
        }
    }
}

#[test]
fn partition_date_uses_original_before_source_mutations_and_filters() {
    for (format, name) in formats() {
        for (label, transformation) in [
            (
                "replace",
                json!({"add_fields":{"modified":"{{ record['replacement_date'] }}"}}),
            ),
            ("remove", json!({"remove_fields":["modified"]})),
        ] {
            let mut project = Project::new(label, name, "overwrite", false, false);
            let mut transformation = transformation;
            transformation["filter"] = json!("{{ record['keep'] == true }}");
            project.source["streams"][0]["transformations"] = transformation;
            let mut store = Store::new(&format!("source-mutation-{name}-{label}"));
            let loaded = project.load().unwrap();
            let mut time = Time::new("2026-10-31T23:59:59Z");
            let mut keep = row(1, 1, Some("2026-11-01T00:30:00+02:00"));
            keep["keep"] = json!(true);
            keep["replacement_date"] = json!("2026-11-03T00:00:00Z");
            let mut fallback = row(2, 2, None);
            fallback["keep"] = json!(true);
            fallback["replacement_date"] = json!("2026-11-03T00:00:00Z");
            let mut filtered = row(3, 3, Some("invalid"));
            filtered["keep"] = json!(false);
            run(
                &loaded,
                &mut store,
                "source",
                "attempt",
                &mut Http::rows(vec![keep, fallback, filtered]),
                &mut time,
                &NeverCancelled,
            )
            .unwrap();
            let rows = visible_rows(&mut store, format);
            assert_eq!(rows.len(), 2);
            assert!(rows.iter().all(|row| row[PARTITION_COLUMN] == "2026-10-31"));
            if label == "replace" {
                assert_eq!(rows[0]["modified"], "2026-11-03T00:00:00Z");
            }
            assert_files(&mut store, format);
        }
    }
}

#[test]
fn partition_composition_rejects_original_and_introduced_reserved_column() {
    for (format, name) in formats() {
        for introduced in [false, true] {
            let mut project = Project::new("collision-composition", name, "append", true, false);
            project.source["streams"][0]["transformations"] = if introduced {
                json!({"add_fields":{PARTITION_COLUMN:"{{ record['name'] }}"}})
            } else {
                json!({"remove_fields":[PARTITION_COLUMN]})
            };
            let mut store = Store::new(&format!("collision-composition-{name}-{introduced}"));
            let loaded = project.load().unwrap();
            let mut time = Time::new("2026-10-31T23:59:59Z");
            run(
                &loaded,
                &mut store,
                "empty",
                "attempt",
                &mut Http::rows(vec![]),
                &mut time,
                &NeverCancelled,
            )
            .unwrap();
            let before = store.pointer();
            let mut record = row(1, 1, Some("2026-11-01T00:00:00Z"));
            record["name"] = json!("spoofed");
            if !introduced {
                record[PARTITION_COLUMN] = json!("spoofed");
            }
            assert_failed(run(
                &loaded,
                &mut store,
                "collision",
                "attempt",
                &mut Http::rows(vec![record]),
                &mut time,
                &NeverCancelled,
            ));
            assert_eq!(store.pointer().streams, before.streams);
            assert_eq!(store.pointer().cursor_states, before.cursor_states);
            assert!(visible_rows(&mut store, format).is_empty());
        }
    }
}

#[test]
fn selected_composition_loads_and_executes_with_an_inline_hidden_parent() {
    let mut store = Store::new("composition-hidden-parent");
    let mut project = Project::new("composition-hidden-parent", "avro", "append", false, false);
    // The parent is declared only as a parent: no pipeline selects it.
    let mut parent = project.source["streams"][0].clone();
    parent["name"] = json!("parents");
    parent["path"] = json!("parents");
    parent.as_object_mut().unwrap().remove("incremental");
    parent["transformations"] = json!({"add_fields":{"scope":"{{ config['scope'] }}"}});
    project.pipeline["config"] = json!({"scope":"fixture"});
    project.source["parent_streams"] = json!([parent]);
    project.source["streams"][0]["partitions"] = json!({"resolve":{
        "parent_stream":"parents", "parent_key":"id", "param":"parent_id"
    }});
    let plain = project
        .load()
        .expect("an internal parent can enumerate IDs");
    let plain_identity = plain.plan.output_identity_of(0).unwrap().clone();

    project.source["streams"][0]["transformations"] =
        json!({"add_fields":{"copy_id":"{{ record['id'] }}"}});
    let composed = project
        .load()
        .expect("a selected record-only composition admits a hidden parent");
    assert_ne!(
        &plain_identity,
        composed.plan.output_identity_of(0).unwrap()
    );
    let mut http = Http {
        replies: std::collections::VecDeque::from([
            json!({"items":[{"id":9}], "next":null}),
            json!({"items":[row(1, 1, Some("2026-11-01T00:00:00Z"))], "next":null}),
        ]),
        calls: 0,
        expire_at: None,
    };
    let mut time = Time::new("2026-11-01T01:00:00Z");
    run(
        &composed,
        &mut store,
        "hidden-parent",
        "attempt",
        &mut http,
        &mut time,
        &NeverCancelled,
    )
    .unwrap();
    assert_eq!(http.calls, 2);
    let rows = visible_rows(&mut store, DestinationFormat::Avro);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][PARTITION_COLUMN], "2026-11-01");
    let payload: Value =
        serde_json::from_str(rows[0]["_runnel_record_json"].as_str().unwrap()).unwrap();
    assert_eq!(payload["copy_id"], 1);
}

#[test]
fn filter_only_partition_composition_binds_identity_and_rejects_non_record_context() {
    let mut store = Store::new("filter-only-partition-composition");
    let mut project = Project::new("filter-only", "avro", "append", false, false);
    project.pipeline["config"] = json!({"include":true});
    let plain = project.load().unwrap();
    let plain_identity = plain.plan.output_identity_of(0).unwrap().clone();
    project.source["streams"][0]["transformations"] =
        json!({"filter":"{{ record['keep'] == true }}"});
    let filtered = project.load().expect("record-only filter is supported");
    let filtered_identity = filtered.plan.output_identity_of(0).unwrap().clone();
    assert_ne!(plain_identity, filtered_identity);

    let mut keep = row(1, 1, Some("2026-11-01T00:00:00Z"));
    keep["keep"] = json!(true);
    let mut drop = row(2, 2, Some("2026-11-01T00:00:00Z"));
    drop["keep"] = json!(false);
    run(
        &filtered,
        &mut store,
        "filter",
        "attempt",
        &mut Http::rows(vec![keep, drop]),
        &mut Time::new("2026-11-01T01:00:00Z"),
        &NeverCancelled,
    )
    .unwrap();
    let rows = visible_rows(&mut store, DestinationFormat::Avro);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["id"], 1);

    project.source["streams"][0]["transformations"]["filter"] =
        json!("{{ record['keep'] == false }}");
    let changed = project.load().unwrap();
    assert_ne!(
        &filtered_identity,
        changed.plan.output_identity_of(0).unwrap()
    );
    for condition in [
        "{{ config['include'] == true }}",
        "{{ stream_partition['include'] == true }}",
    ] {
        project.source["streams"][0]["transformations"]["filter"] = json!(condition);
        let failure = project
            .load()
            .err()
            .expect("non-record filter must be rejected");
        assert!(
            failure
                .0
                .iter()
                .any(|error| { error.code == "RNL-DESTINATION-DATE-PARTITIONING-INVALID" })
        );
    }
}

#[test]
fn partition_column_checks_selected_and_delegated_output_schemas_only() {
    let _store = Store::new("selected-partition-schema");
    let mut project = Project::new("selected-partition-schema", "avro", "append", false, false);
    let mut unrelated = project.source["streams"][0].clone();
    unrelated["name"] = json!("other");
    unrelated["schema"]["properties"][PARTITION_COLUMN] = json!({"type":"string"});
    project.source["streams"]
        .as_array_mut()
        .unwrap()
        .push(unrelated);
    project
        .load()
        .expect("an unselected schema cannot collide with selected output");
    project.pipeline["streams"] = json!([{"name":"other", "sync_mode":"full_refresh"}]);
    let failure = project.load().err().expect("selected collision must fail");
    assert!(
        failure
            .0
            .iter()
            .any(|error| { error.code == "RNL-DESTINATION-DATE-PARTITIONING-INVALID" })
    );
    // A native stream has one definition for every sync mode: a manifest cannot delegate to a
    // second branch (`StateSwitchStream` is not offered), so no delegated branch is checked.
}

#[test]
fn partition_composition_identity_changes_reject_append_before_source() {
    for (_, name) in formats() {
        for case in ["source", "normalization"] {
            let mut project = Project::new("composition-identity", name, "append", true, false);
            if case == "source" {
                project.source["streams"][0]["transformations"] = json!({"remove_fields":["name"]});
            }
            let mut store = Store::new(&format!("composition-identity-{name}-{case}"));
            let first = project.load().unwrap();
            let first_identity = first.plan.output_identity_of(0).unwrap().clone();
            let mut time = Time::new("2026-10-31T23:59:59Z");
            run(
                &first,
                &mut store,
                "first",
                "attempt",
                &mut Http::rows(vec![row(1, 1, None)]),
                &mut time,
                &NeverCancelled,
            )
            .unwrap();
            let before = store.pointer();
            let schema_path = format!("pipelines/conn/schemas/{}.json", first_identity.schema);
            assert!(store.read(&schema_path, TIMEOUT).unwrap().is_some());
            match case {
                "source" => {
                    project.source["streams"][0]["transformations"]["remove_fields"] =
                        json!(["modified"])
                }
                _ => project.source["streams"][0]["schema_normalization"] = json!("default"),
            }
            let changed = project.load().unwrap();
            assert_ne!(&first_identity, changed.plan.output_identity_of(0).unwrap());
            let mut http = Http::rows(vec![row(2, 2, None)]);
            assert_failed(run(
                &changed,
                &mut store,
                "changed",
                "attempt",
                &mut http,
                &mut time,
                &NeverCancelled,
            ));
            assert_eq!(http.calls, 0);
            assert_eq!(store.pointer().streams, before.streams);
            assert_eq!(store.pointer().cursor_states, before.cursor_states);
        }
    }
}

#[test]
fn composed_stream_identities_and_physical_schemas_are_independent() {
    for (format, name) in formats() {
        // Two streams that share a name and differ by namespace cannot be declared in a native
        // manifest: its check lists names only, and a name that two streams carry is ambiguous.
        {
            let mut project = Project::new("multi-composition", name, "overwrite", false, false);
            let mut second = project.source["streams"][0].clone();
            second["name"] = json!("others");
            let (first_name, second_name) = ("items", "others");
            project.source["streams"]
                .as_array_mut()
                .unwrap()
                .push(second);
            project.pipeline["streams"] = json!([
                {"name":"items","sync_mode":"full_refresh"},
                {"name":"others","sync_mode":"full_refresh"}
            ]);
            // Only `items` composes: its manifest transformation drops `name`, `others` stays plain.
            project.source["streams"][0]["transformations"] = json!({"remove_fields":["name"]});
            let mut second_schema = schema(false);
            second_schema["properties"]["id"] = json!({"type":"string"});
            // The manifest declares the same type: a column no value of the manifest's
            // schema can have is refused when the pipeline loads.
            project.source["streams"][1]["schema"]["properties"]["id"] = json!({"type":"string"});
            project.pipeline["streams"][1]["schema"] = second_schema;
            let mut store = Store::new(&format!("multi-composition-{name}"));
            let loaded = project.load().unwrap();
            let first_identity = loaded.plan.output_identity_of(0).unwrap().clone();
            let second_identity = loaded.plan.output_identity_of(1).unwrap().clone();
            let mut time = Time::new("2026-10-31T23:59:59Z");
            let first = row(1, 1, Some("2026-10-30T00:00:00Z"));
            let second = json!({"id":"two","revision":2,"modified":"2026-11-01T00:00:00Z"});
            let mut http = Http {
                replies: std::collections::VecDeque::from([
                    json!({"items":[first],"next":null}),
                    json!({"items":[second],"next":null}),
                ]),
                calls: 0,
                expire_at: None,
            };
            let (manifest, _) = run(
                &loaded,
                &mut store,
                "multi",
                "attempt",
                &mut http,
                &mut time,
                &NeverCancelled,
            )
            .unwrap();
            assert_eq!(manifest.status, TerminalStatus::Succeeded);
            for (stream_name, expected_id, day) in [
                (first_name, json!(1), "2026-10-30"),
                (second_name, json!("two"), "2026-11-01"),
            ] {
                let key = serde_json::to_string(&(None::<&str>, stream_name)).unwrap();
                let view = resolve_stream_view(&mut store, "conn", &key, TIMEOUT)
                    .unwrap()
                    .unwrap();
                assert_eq!(view.objects.len(), 1);
                let object = &view.objects[0];
                assert!(object.path.contains(&format!("/partition_date={day}/")));
                let rows = decode(format, &store.output_bytes(object));
                assert_eq!(rows[0]["id"], expected_id);
                assert_eq!(rows[0][PARTITION_COLUMN], day);
            }
            project.source["streams"][0]["transformations"]["remove_fields"] = json!(["modified"]);
            let changed = project.load().unwrap();
            assert_ne!(changed.plan.output_identity_of(0).unwrap(), &first_identity);
            assert_eq!(
                changed.plan.output_identity_of(1).unwrap(),
                &second_identity
            );
        }
    }
}

#[test]
fn composed_retry_keeps_ingestion_day_across_midnight() {
    for (format, name) in formats() {
        for metadata in [false, true] {
            let mut store = Store::new(&format!("composed-retry-{name}-{metadata}"));
            let mut project = Project::new("composed-retry", name, "overwrite", false, metadata);
            project.source["streams"][0]["transformations"] = json!({"remove_fields":["modified"]});
            let loaded = project.load().unwrap();
            let mut time = Time::new("2026-10-31T23:59:59Z");
            let input = vec![row(1, 1, None)];
            let mut http = Http::pages(vec![input.clone(), vec![row(2, 2, None)]]);
            http.expire_at = Some(time.clone());
            assert!(
                run(
                    &loaded,
                    &mut store,
                    "retry",
                    "attempt-1",
                    &mut http,
                    &mut time,
                    &NeverCancelled
                )
                .is_err()
            );
            assert!(store.pointer().streams.is_empty());
            assert!(store.pointer().cursor_states.is_empty());
            let original = store.pointer().metadata_generations[STREAM]
                .reservation
                .clone();
            let path = format!(
                "fixture/_runnel/staging/conn/retry/attempt-1/stream=items/partition_date=2026-10-31/part-00000.{name}"
            );
            let abandoned = store.read(&path, TIMEOUT).unwrap().unwrap();
            let (manifest, reused) = run(
                &loaded,
                &mut store,
                "retry",
                "attempt-2",
                &mut Http::rows(input),
                &mut time,
                &NeverCancelled,
            )
            .unwrap();
            assert!(!reused);
            assert_eq!(manifest.status, TerminalStatus::Succeeded);
            let current = store.pointer().metadata_generations[STREAM]
                .reservation
                .clone();
            assert_eq!(original.extracted_at, current.extracted_at);
            assert_eq!(original.generation_id, current.generation_id);
            let rows = visible_rows(&mut store, format);
            assert_eq!(rows[0][PARTITION_COLUMN], "2026-10-31");
            if metadata {
                assert_eq!(
                    rows[0]["_runnel_raw_id"],
                    decode(format, &abandoned.bytes)[0]["_runnel_raw_id"]
                );
            }
            assert_files(&mut store, format);
        }
    }
}

#[test]
fn composed_overwrite_replaces_all_days_and_empty_input_uses_existing_policy() {
    for (format, name) in formats() {
        let mut store = Store::new(&format!("composed-overwrite-{name}"));
        let mut project = Project::new("composed-overwrite", name, "overwrite", false, false);
        let loaded = project.load().unwrap();
        let mut time = Time::new("2026-10-31T23:59:59Z");
        run(
            &loaded,
            &mut store,
            "first",
            "attempt",
            &mut Http::rows(vec![
                row(1, 1, Some("2026-10-29T00:00:00Z")),
                row(2, 2, Some("2026-10-30T00:00:00Z")),
            ]),
            &mut time,
            &NeverCancelled,
        )
        .unwrap();
        let old = store.visible().objects;
        run(
            &loaded,
            &mut store,
            "replacement",
            "attempt",
            &mut Http::rows(vec![row(3, 3, Some("2026-11-01T00:00:00Z"))]),
            &mut time,
            &NeverCancelled,
        )
        .unwrap();
        let rows = visible_rows(&mut store, format);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["id"], 3);
        assert_eq!(rows[0][PARTITION_COLUMN], "2026-11-01");
        let before = store.visible();
        project.destination["reject_empty_overwrite"] = json!(true);
        let guarded = project.load().unwrap();
        assert_failed(run(
            &guarded,
            &mut store,
            "empty-rejected",
            "attempt",
            &mut Http::rows(vec![]),
            &mut time,
            &NeverCancelled,
        ));
        assert_eq!(store.visible(), before);
        // The default refuses an empty overwrite: the run fails and the view stays as it was.
        let (refused, _) = run(
            &loaded,
            &mut store,
            "empty-default",
            "attempt",
            &mut Http::rows(vec![]),
            &mut time,
            &NeverCancelled,
        )
        .unwrap();
        assert!(matches!(refused.status, TerminalStatus::Failed));
        assert_eq!(
            refused.safe_error_code.as_deref(),
            Some("empty_overwrite_rejected")
        );
        assert_eq!(store.visible(), before);
        // The explicit allow publishes the empty overwrite: every day is replaced by nothing.
        project.destination["reject_empty_overwrite"] = json!(false);
        let allowed = project.load().unwrap();
        run(
            &allowed,
            &mut store,
            "empty",
            "attempt",
            &mut Http::rows(vec![]),
            &mut time,
            &NeverCancelled,
        )
        .unwrap();
        assert!(store.visible().objects.is_empty());
        assert!(old.iter().all(|object| store.contains(&object.path)));
    }
}

#[test]
fn configured_run_routes_interleaved_pages_to_real_date_files_and_filters_visible_rows() {
    for (format, name) in formats() {
        let mut store = Store::new(&format!("configured-{name}"));
        let project = Project::new("configured", name, "overwrite", false, true);
        let loaded = project.load().unwrap();
        let mut http = Http::pages(vec![
            vec![
                row(1, 1, None),
                row(2, 2, Some("2026-11-01T00:30:00+02:00")),
            ],
            vec![
                row(3, 3, Some("2026-10-31T23:30:00-02:00")),
                row(4, 4, None),
            ],
        ]);
        let mut time = Time::new("2026-10-31T23:59:59Z");
        let (manifest, reused) = run(
            &loaded,
            &mut store,
            "configured",
            "attempt",
            &mut http,
            &mut time,
            &NeverCancelled,
        )
        .unwrap();
        assert!(!reused);
        assert_eq!(manifest.counts.records, 4);
        assert_eq!(http.calls, 2);
        assert_eq!(store.visible().objects.len(), 4);
        assert_files(&mut store, format);
        let rows = visible_rows(&mut store, format);
        assert_eq!(
            rows.iter()
                .filter(|row| row[PARTITION_COLUMN] == "2026-11-01")
                .map(|row| row["id"].clone())
                .collect::<Vec<_>>(),
            vec![json!(3)]
        );
        assert!(rows.iter().all(|row| row.get("_runnel_raw_id").is_some()));
        assert_eq!(
            store.pointer().metadata_generations[STREAM]
                .reservation
                .extracted_at,
            at("2026-10-31T23:59:59Z")
        );
        // Day reappears after another day and a page boundary: counter never resets.
        assert!(store.visible().objects.iter().any(|object| {
            object
                .path
                .ends_with(&format!("partition_date=2026-10-31/part-00002.{name}"))
        }));
        let calls = http.calls;
        let objects = store.visible().objects;
        let (_, reused) = run(
            &loaded,
            &mut store,
            "configured",
            "repeat",
            &mut http,
            &mut time,
            &NeverCancelled,
        )
        .unwrap();
        assert!(reused);
        assert_eq!(http.calls, calls);
        assert_eq!(store.visible().objects, objects);
    }
}

#[test]
fn configured_global_dedup_moves_keys_and_retains_unchanged_ingestion_day() {
    for (format, name) in formats() {
        for incremental in [false, true] {
            for mode in ["append", "append_deduped"] {
                let mut store =
                    Store::new(&format!("configured-moved-{name}-{mode}-{incremental}"));
                let project = Project::new("moved", name, mode, incremental, false);
                if !incremental && mode == "append_deduped" {
                    assert!(
                        project.load().is_err(),
                        "existing five-mode contract must not be expanded"
                    );
                    continue;
                }
                let loaded = project.load().unwrap();
                let mut time = Time::new("2026-10-31T23:59:59Z");
                run(
                    &loaded,
                    &mut store,
                    "first",
                    "attempt",
                    &mut Http::rows(vec![
                        row(1, 1, Some("2026-10-31T00:00:00Z")),
                        row(2, 1, None),
                        row(3, 5, Some("2026-10-29T00:00:00Z")),
                    ]),
                    &mut time,
                    &NeverCancelled,
                )
                .unwrap();
                let old = store.visible().objects;
                *time.0.lock().unwrap() = at("2026-11-01T12:00:00Z");
                run(
                    &loaded,
                    &mut store,
                    "second",
                    "attempt",
                    &mut Http::rows(vec![
                        row(1, 6, Some("2026-10-30T00:00:00Z")),
                        row(3, 4, Some("2026-11-02T00:00:00Z")),
                    ]),
                    &mut time,
                    &NeverCancelled,
                )
                .unwrap();
                let rows = visible_rows(&mut store, format);
                if mode == "append_deduped" {
                    assert_eq!(rows.len(), 3);
                    for (id, day) in [(1, "2026-10-30"), (2, "2026-10-31"), (3, "2026-10-29")] {
                        assert_eq!(
                            rows.iter().find(|row| row["id"] == id).unwrap()[PARTITION_COLUMN],
                            day
                        );
                    }
                    assert!(
                        store
                            .visible()
                            .objects
                            .iter()
                            .all(|object| !old.contains(object))
                    );
                } else {
                    assert_eq!(rows.iter().filter(|row| row["id"] == 1).count(), 2);
                }
                assert!(old.iter().all(|object| store.contains(&object.path)));
                if incremental {
                    assert_eq!(store.pointer().cursor_states[STREAM].value, json!(6));
                }
                assert_files(&mut store, format);
            }
        }
    }
}

#[test]
fn configured_overwrite_replaces_all_partition_dates_and_deduplicates_refreshed_input() {
    for (format, name) in formats() {
        for mode in ["overwrite", "overwrite_deduped"] {
            let mut store = Store::new(&format!("configured-overwrite-{name}-{mode}"));
            let project = Project::new("overwrite", name, mode, false, true);
            let loaded = project.load().unwrap();
            let mut time = Time::new("2026-10-31T23:59:59Z");
            run(
                &loaded,
                &mut store,
                "first",
                "attempt",
                &mut Http::rows(vec![
                    row(1, 1, None),
                    row(2, 2, Some("2026-10-29T00:00:00Z")),
                ]),
                &mut time,
                &NeverCancelled,
            )
            .unwrap();
            let old = store.visible().objects;
            run(
                &loaded,
                &mut store,
                "refresh",
                "attempt",
                &mut Http::rows(vec![
                    row(3, 3, Some("2026-11-01T00:00:00Z")),
                    row(3, 2, None),
                ]),
                &mut time,
                &NeverCancelled,
            )
            .unwrap();
            let rows = visible_rows(&mut store, format);
            assert!(rows.iter().all(|row| row["id"] == 3));
            assert_eq!(rows.len(), if mode == "overwrite_deduped" { 1 } else { 2 });
            if mode == "overwrite_deduped" {
                assert_eq!(rows[0][PARTITION_COLUMN], "2026-11-01");
            }
            assert!(
                store
                    .visible()
                    .objects
                    .iter()
                    .all(|object| !old.contains(object))
            );
            assert!(old.iter().all(|object| store.contains(&object.path)));
            assert_files(&mut store, format);
        }
    }
}

#[test]
fn actual_expiry_recovery_retries_original_clock_across_midnight_with_and_without_metadata() {
    for (format, name) in formats() {
        for metadata in [false, true] {
            let mut store = Store::new(&format!("configured-retry-{name}-{metadata}"));
            let project = Project::new("retry", name, "overwrite", false, metadata);
            let loaded = project.load().unwrap();
            let mut time = Time::new("2026-10-31T23:59:59Z");
            let input = vec![row(1, 1, None)];
            let mut http = Http::pages(vec![input.clone(), vec![row(2, 2, None)]]);
            http.expire_at = Some(time.clone());
            assert!(
                run(
                    &loaded,
                    &mut store,
                    "retry",
                    "attempt-1",
                    &mut http,
                    &mut time,
                    &NeverCancelled
                )
                .is_err()
            );
            assert!(store.pointer().streams.is_empty());
            assert!(store.pointer().cursor_states.is_empty());
            assert!(store.pointer().active_run.is_some());
            let original = store.pointer().metadata_generations[STREAM]
                .reservation
                .clone();
            let path = format!(
                "fixture/_runnel/staging/conn/retry/attempt-1/stream=items/partition_date=2026-10-31/part-00000.{name}"
            );
            let abandoned = store
                .read(&path, TIMEOUT)
                .unwrap()
                .expect("first attempt staged actual source row");
            let mut http = Http::rows(input);
            let (manifest, reused) = run(
                &loaded,
                &mut store,
                "retry",
                "attempt-2",
                &mut http,
                &mut time,
                &NeverCancelled,
            )
            .unwrap();
            assert!(!reused);
            assert_eq!(manifest.status, TerminalStatus::Succeeded);
            let current = store.pointer().metadata_generations[STREAM]
                .reservation
                .clone();
            assert_eq!(original.extracted_at, current.extracted_at);
            assert_eq!(original.generation_id, current.generation_id);
            let rows = visible_rows(&mut store, format);
            assert_eq!(rows[0][PARTITION_COLUMN], "2026-10-31");
            if metadata {
                assert_eq!(
                    rows[0]["_runnel_raw_id"],
                    decode(format, &abandoned.bytes)[0]["_runnel_raw_id"]
                );
            }
            assert!(
                store
                    .visible()
                    .objects
                    .iter()
                    .all(|object| object.path.contains("/attempt-2/"))
            );
            assert!(store.contains(&path));
        }
    }
}

#[test]
fn unsupported_configurations_and_identity_changes_refuse_before_source_or_output() {
    let store = Store::new("configured-refusal");
    for option in [
        json!(null),
        json!({"source_path":[],"source_type":"date"}),
        json!({"source_path":["modified"],"source_type":"epoch"}),
        json!({"source_path":["modified"],"source_type":"date","unknown":1}),
    ] {
        let mut project = Project::new("invalid", "avro", "append", false, false);
        project.destination["date_partitioning"] = option;
        assert!(project.load().is_err());
    }
    for (field, value) in [
        ("record_layout", json!("direct")),
        ("resume_full_refresh", json!(true)),
        ("compact_every_runs", json!(2)),
    ] {
        let mut project = Project::new("unsupported", "avro", "append_deduped", true, true);
        project.destination[field] = value;
        assert!(project.load().is_err());
    }
    let mut project = Project::new("pipeline", "avro", "append", true, false);
    project.pipeline["commit_granularity"] = json!("window");
    assert!(project.load().is_err());
    let mut collision = Project::new("collision", "avro", "append", false, false);
    collision.destination["schema"]["properties"][PARTITION_COLUMN] = json!({"type":"string"});
    assert!(collision.load().is_err());
    let mut collision = Project::new("source-collision", "avro", "append", false, false);
    collision.source["streams"][0]["schema"]["properties"][PARTITION_COLUMN] =
        json!({"type":"string"});
    assert!(collision.load().is_err());
    assert_eq!(store.object_count(), 0);
    for (format, name) in formats() {
        let mut store = Store::new(&format!("configured-migration-{name}"));
        let mut project = Project::new("migration", name, "append", false, false);
        project
            .destination
            .as_object_mut()
            .unwrap()
            .remove("date_partitioning");
        let default = project.load().unwrap();
        let mut time = Time::new("2026-10-31T23:59:59Z");
        run(
            &default,
            &mut store,
            "default",
            "attempt",
            &mut Http::rows(vec![row(1, 1, None)]),
            &mut time,
            &NeverCancelled,
        )
        .unwrap();
        let old = store.visible();
        assert!(
            old.objects[0]
                .path
                .ends_with(&format!("/stream=items/part-00000.{name}"))
        );
        project.destination["date_partitioning"] =
            json!({"source_path":["modified"],"source_type":"date-time"});
        let partitioned = project.load().unwrap();
        let mut http = Http::rows(vec![row(2, 2, None)]);
        assert_failed(run(
            &partitioned,
            &mut store,
            "incompatible",
            "attempt",
            &mut http,
            &mut time,
            &NeverCancelled,
        ));
        assert_eq!(http.calls, 0);
        assert_eq!(store.visible(), old);
        project.destination["write_mode"] = json!("overwrite");
        let migration = project.load().unwrap();
        run(
            &migration,
            &mut store,
            "migration",
            "attempt",
            &mut http,
            &mut time,
            &NeverCancelled,
        )
        .unwrap();
        assert_eq!(visible_rows(&mut store, format)[0]["id"], 2);
        assert_files(&mut store, format);
    }
}

#[test]
fn real_publication_faults_preserve_old_view_or_reconcile_one_new_view() {
    for (format, name) in formats() {
        for fault in [
            Fault::Verify,
            Fault::VerifyTransient,
            Fault::Fence,
            Fault::Cancel,
            Fault::LostReply,
        ] {
            let mut store = Faults::new(Store::new(&format!("configured-fault-{name}-{fault:?}")));
            let project = Project::new("fault", name, "append_deduped", true, false);
            let loaded = project.load().unwrap();
            let mut time = Time::new("2026-10-31T23:59:59Z");
            run(
                &loaded,
                &mut store,
                "first",
                "attempt",
                &mut Http::rows(vec![row(1, 1, None)]),
                &mut time,
                &NeverCancelled,
            )
            .unwrap();
            let before = store.store.pointer();
            store.arm(fault);
            let cancellation = store.clone();
            let result = run(
                &loaded,
                &mut store,
                "second",
                "attempt",
                &mut Http::rows(vec![row(1, 2, Some("2026-11-01T00:00:00Z"))]),
                &mut time,
                &cancellation,
            );
            assert!(store.triggered());
            if matches!(fault, Fault::LostReply | Fault::VerifyTransient) {
                assert!(result.is_ok());
                let rows = visible_rows(&mut store.store, format);
                assert_eq!(rows.len(), 1);
                assert_eq!(rows[0][PARTITION_COLUMN], "2026-11-01");
                assert_eq!(store.store.pointer().cursor_states[STREAM].value, json!(2));
            } else {
                assert_failed(result);
                assert_eq!(store.store.pointer().streams, before.streams);
                assert_eq!(store.store.pointer().cursor_states, before.cursor_states);
            }
        }
    }
}

#[test]
fn stored_date_key_and_bookkeeping_admission_are_bounded() {
    use runnel_core::{
        date_partitioning::{DateFieldKind, DatePartitionPolicy, MAX_PARTITION_DAYS},
        execution::RecordSink,
    };
    for (format, name) in formats() {
        let store = Store::new(&format!("routing-bound-{name}"));
        let project = Project::new("bound", name, "append", false, false);
        let loaded = project.load().unwrap();
        let mut sink = ConfiguredRecordSink::new(
            store,
            loaded.plan.destination().unwrap(),
            "conn".into(),
            "bound".into(),
            "attempt".into(),
            BatchLimits {
                records: 1,
                bytes: MAX_BYTES,
                upload_timeout: TIMEOUT,
            },
        )
        .unwrap()
        .with_buffer_limit(1)
        .unwrap();
        let policy =
            DatePartitionPolicy::new(vec!["modified".into()], DateFieldKind::DateTime).unwrap();
        let mapper = Mapper::compile(&policy.output_schema(&schema(false)).unwrap(), name).unwrap();
        let prepared = policy.prepare_record(&row(1, 1, None), &context()).unwrap();
        let mapped = mapper.map_record(0, 0, &prepared).unwrap();
        assert!(matches!(
            sink.page(0, &[mapped]),
            Err(ExecutionError::Budget)
        ));
        assert_eq!(MAX_PARTITION_DAYS, 4096);
        assert!(date_partitioning::PartitionDate::from_column(Some(&json!("invalid"))).is_err());
        let _ = format;
    }
}

#[test]
fn configured_date_only_nested_field_routes_without_provider_or_field_name_inference() {
    for (format, name) in formats() {
        let mut store = Store::new(&format!("configured-date-{name}"));
        let mut project = Project::new("date", name, "overwrite", false, false);
        project.destination["date_partitioning"] =
            json!({"source_path":["details","changed_on"],"source_type":"date"});
        let loaded = project.load().unwrap();
        let mut time = Time::new("2026-10-31T23:59:59Z");
        run(
            &loaded,
            &mut store,
            "date",
            "attempt",
            &mut Http::rows(vec![
                json!({"id":1,"revision":1,"details":{"changed_on":"2024-02-29"}}),
                json!({"id":2,"revision":2,"details":{}}),
            ]),
            &mut time,
            &NeverCancelled,
        )
        .unwrap();
        let rows = visible_rows(&mut store, format);
        assert_eq!(
            rows.iter().find(|row| row["id"] == 1).unwrap()[PARTITION_COLUMN],
            "2024-02-29"
        );
        assert_eq!(
            rows.iter().find(|row| row["id"] == 2).unwrap()[PARTITION_COLUMN],
            "2026-10-31"
        );
        assert_files(&mut store, format);
    }
}

#[test]
fn invalid_source_dates_fail_actual_execution_after_staging_without_publishing() {
    for (format, name) in formats() {
        for (case, bad) in [
            ("null", Value::Null),
            ("invalid", json!("not-a-date")),
            ("naive", json!("2026-10-31T00:00:00")),
        ] {
            let mut store = Store::new(&format!("configured-bad-{name}-{case}"));
            let project = Project::new("bad", name, "append", true, true);
            let loaded = project.load().unwrap();
            let mut time = Time::new("2026-10-31T23:59:59Z");
            run(
                &loaded,
                &mut store,
                "first",
                "attempt",
                &mut Http::rows(vec![row(1, 1, None)]),
                &mut time,
                &NeverCancelled,
            )
            .unwrap();
            let old = store.pointer();
            let mut bad_row = row(3, 3, None);
            bad_row["modified"] = bad;
            let mut http = Http::pages(vec![vec![row(2, 2, None)], vec![bad_row]]);
            assert_failed(run(
                &loaded,
                &mut store,
                "bad",
                "attempt",
                &mut http,
                &mut time,
                &NeverCancelled,
            ));
            assert_eq!(http.calls, 2);
            assert_eq!(store.pointer().streams, old.streams);
            assert_eq!(store.pointer().cursor_states, old.cursor_states);
            assert_eq!(visible_rows(&mut store, format).len(), 1);
            assert!(store.contains(&format!("fixture/_runnel/staging/conn/bad/attempt/stream=items/partition_date=2026-10-31/part-00000.{name}")));
        }
    }
}

#[test]
fn append_then_global_dedup_preserves_last_extraction_tie_across_reversed_dates() {
    for (format, name) in formats() {
        let mut store = Store::new(&format!("configured-tie-{name}"));
        let mut project = Project::new("tie", name, "append", true, false);
        let loaded = project.load().unwrap();
        let mut time = Time::new("2026-10-31T23:59:59Z");
        run_parts(
            &loaded,
            &mut store,
            ("append", "attempt"),
            &mut Http::rows(vec![
                row(1, 1, Some("2026-11-01T00:00:00Z")),
                row(1, 1, Some("2026-10-30T00:00:00Z")),
            ]),
            &mut time,
            &NeverCancelled,
            8,
        )
        .unwrap();
        project.destination["write_mode"] = json!("append_deduped");
        let compact = project.load().unwrap();
        let (manifest, _) = run(
            &compact,
            &mut store,
            "compact",
            "attempt",
            &mut Http::rows(vec![]),
            &mut time,
            &NeverCancelled,
        )
        .unwrap();
        assert_eq!(manifest.status, TerminalStatus::Succeeded);
        let rows = visible_rows(&mut store, format);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0][PARTITION_COLUMN], "2026-10-30");
    }
}

#[test]
fn partition_writer_json_budget_cuts_parts_before_record_limit() {
    for (format, name) in formats() {
        let mut store = Store::new(&format!("configured-pressure-{name}"));
        let project = Project::new("pressure", name, "overwrite", false, false);
        let loaded = project.load().unwrap();
        let rows = (1..=3)
            .map(|id| {
                let mut row = row(id, id, None);
                row["name"] = json!("x".repeat(20_000));
                row
            })
            .collect();
        let mut time = Time::new("2026-10-31T23:59:59Z");
        run_parts(
            &loaded,
            &mut store,
            ("pressure", "attempt"),
            &mut Http::rows(rows),
            &mut time,
            &NeverCancelled,
            100,
        )
        .unwrap();
        let view = store.visible();
        assert_eq!(view.objects.len(), 3);
        assert!(view.objects.iter().all(|object| object.records == 1));
        assert_eq!(visible_rows(&mut store, format).len(), 3);
        assert_files(&mut store, format);
    }
}

#[test]
fn empty_partitioned_overwrite_obeys_existing_explicit_rejection_policy() {
    for (format, name) in formats() {
        let mut store = Store::new(&format!("configured-empty-{name}"));
        let mut project = Project::new("empty", name, "overwrite", false, false);
        let loaded = project.load().unwrap();
        let mut time = Time::new("2026-10-31T23:59:59Z");
        run(
            &loaded,
            &mut store,
            "first",
            "attempt",
            &mut Http::rows(vec![row(1, 1, None)]),
            &mut time,
            &NeverCancelled,
        )
        .unwrap();
        let old = store.visible();
        project.destination["reject_empty_overwrite"] = json!(true);
        let guarded = project.load().unwrap();
        assert_failed(run(
            &guarded,
            &mut store,
            "rejected",
            "attempt",
            &mut Http::rows(vec![]),
            &mut time,
            &NeverCancelled,
        ));
        assert_eq!(store.visible(), old);
        // The default refuses the same empty overwrite, so the view stays as it was.
        let (refused, _) = run(
            &loaded,
            &mut store,
            "empty-default",
            "attempt",
            &mut Http::rows(vec![]),
            &mut time,
            &NeverCancelled,
        )
        .unwrap();
        assert!(matches!(refused.status, TerminalStatus::Failed));
        assert_eq!(
            refused.safe_error_code.as_deref(),
            Some("empty_overwrite_rejected")
        );
        assert_eq!(store.visible(), old);
        // The explicit allow publishes the empty overwrite.
        project.destination["reject_empty_overwrite"] = json!(false);
        let allowed = project.load().unwrap();
        run(
            &allowed,
            &mut store,
            "empty",
            "attempt",
            &mut Http::rows(vec![]),
            &mut time,
            &NeverCancelled,
        )
        .unwrap();
        assert!(store.visible().objects.is_empty());
        assert!(
            old.objects
                .iter()
                .all(|object| store.contains(&object.path))
        );
        assert!(visible_rows(&mut store, format).is_empty());
    }
}

#[test]
fn unsupported_source_transformations_and_nonminimal_normalization_are_refused() {
    let store = Store::new("source-mutations");
    for transformation in [
        json!({"add_fields":{"modified":"2026-11-01T00:00:00Z"}}),
        json!({"keys":{"to_lower":true}}),
    ] {
        let mut project = Project::new("source-transform", "avro", "append", false, false);
        project.source["streams"][0]["transformations"] = transformation;
        let policy = project
            .destination
            .as_object_mut()
            .unwrap()
            .remove("date_partitioning")
            .unwrap();
        project
            .load()
            .expect("the source transform remains supported without date partitioning");
        project.destination["date_partitioning"] = policy;
        assert!(project.load().is_err());
    }
    let mut project = Project::new("normalization", "parquet", "append", false, false);
    project.source["streams"][0]["schema"]["properties"]["name"]["default"] = json!("default");
    project.source["streams"][0]["schema_normalization"] = json!("default");
    let policy = project
        .destination
        .as_object_mut()
        .unwrap()
        .remove("date_partitioning")
        .unwrap();
    project
        .load()
        .expect("default source normalization remains supported without partitioning");
    project.destination["date_partitioning"] = policy;
    assert!(project.load().is_err());
    assert_eq!(store.object_count(), 0);
}

#[test]
fn partition_composition_rejects_unsafe_added_expressions() {
    let store = Store::new("unsafe-partition-composition");
    for value in ["fixed", "{{ config['secret'] }}", "{{ now_utc() }}"] {
        let mut project = Project::new("unsafe-add", "avro", "append", false, false);
        project.source["streams"][0]["transformations"] = json!({"add_fields":{"modified":value}});
        assert!(project.load().is_err());
    }
    assert_eq!(store.object_count(), 0);
}

#[test]
fn partition_identity_and_recorded_schema_preserve_adjacent_large_number_constraints() {
    use runnel_core::date_partitioning::{DateFieldKind, DatePartitionPolicy};
    let mut store = Store::new("exact-number-schema");
    for (_, name) in formats() {
        let mut identities = Vec::new();
        for minimum in ["9007199254740992", "9007199254740993"] {
            let mut project = Project::new("numeric-identity", name, "append", false, false);
            project.destination["schema"]["properties"]["id"]["minimum"] =
                serde_json::from_str(minimum).unwrap();
            let loaded = project.load().unwrap();
            let identity = loaded.plan.output_identity().unwrap();
            let policy =
                DatePartitionPolicy::new(vec!["modified".into()], DateFieldKind::DateTime).unwrap();
            let mapper = Mapper::compile_with_metadata(
                &policy
                    .output_schema(&project.destination["schema"])
                    .unwrap(),
                name,
            )
            .unwrap();
            assert_eq!(policy.output_identity(&mapper).unwrap(), identity);
            record_output_schema(
                &mut store,
                "conn",
                &identity,
                &policy.identity_document(&mapper),
                TIMEOUT,
            )
            .unwrap();
            let schema = store
                .read(
                    &format!("pipelines/conn/schemas/{}.json", identity.schema),
                    TIMEOUT,
                )
                .unwrap()
                .unwrap();
            assert!(
                String::from_utf8(schema.bytes)
                    .unwrap()
                    .contains(&format!("\"minimum\":{minimum}"))
            );
            identities.push(identity);
        }
        assert_ne!(identities[0], identities[1]);
    }
}

#[test]
fn empty_incremental_append_and_dedup_retain_validated_checkpoint_for_default_and_partitioned_output()
 {
    for (format, name) in formats() {
        for partitioned in [false, true] {
            for mode in ["append", "append_deduped"] {
                let mut store = Store::new(&format!("empty-cursor-{name}-{partitioned}-{mode}"));
                let mut project = Project::new("empty-cursor", name, mode, true, false);
                if !partitioned {
                    project
                        .destination
                        .as_object_mut()
                        .unwrap()
                        .remove("date_partitioning");
                }
                let loaded = project.load().unwrap();
                let mut time = Time::new("2026-10-31T23:59:59Z");
                run(
                    &loaded,
                    &mut store,
                    "first",
                    "attempt",
                    &mut Http::rows(vec![row(1, 7, None)]),
                    &mut time,
                    &NeverCancelled,
                )
                .unwrap();
                let before = store.pointer().cursor_states[STREAM].clone();
                let (manifest, _) = run(
                    &loaded,
                    &mut store,
                    "empty",
                    "attempt",
                    &mut Http::rows(vec![]),
                    &mut time,
                    &NeverCancelled,
                )
                .unwrap();
                assert_eq!(manifest.status, TerminalStatus::Succeeded);
                assert_eq!(store.pointer().cursor_states[STREAM], before);
                let rows = visible_rows(&mut store, format);
                assert_eq!(rows.len(), 1);
                assert_eq!(rows[0]["id"], 1);
            }
        }
    }
}

#[test]
fn initial_empty_incremental_read_never_invents_a_cursor() {
    for (_, name) in formats() {
        for partitioned in [false, true] {
            let mut store = Store::new(&format!("empty-initial-{name}-{partitioned}"));
            let mut project = Project::new("empty-initial", name, "append", true, false);
            if !partitioned {
                project
                    .destination
                    .as_object_mut()
                    .unwrap()
                    .remove("date_partitioning");
            }
            let loaded = project.load().unwrap();
            let mut time = Time::new("2026-10-31T23:59:59Z");
            let (manifest, _) = run(
                &loaded,
                &mut store,
                "empty",
                "attempt",
                &mut Http::rows(vec![]),
                &mut time,
                &NeverCancelled,
            )
            .unwrap();
            assert_eq!(manifest.status, TerminalStatus::Succeeded);
            assert!(store.pointer().cursor_states.is_empty());
            assert!(store.visible().objects.is_empty());
        }
    }
}

#[test]
fn scoped_record_filter_routes_the_original_child_date() {
    for (format, name) in formats() {
        let mut project = Project::new("child-string-filter", name, "append", false, false);
        let mut parent = project.source["streams"][0].clone();
        parent["name"] = json!("parents");
        parent.as_object_mut().unwrap().remove("incremental");
        project.source["parent_streams"] = json!([parent]);
        project.source["streams"][0]["partitions"] = json!({"resolve":{
            "parent_stream":"parents", "parent_key":"id", "param":"parent_id"
        }});
        project.source["streams"][0]["transformations"] = json!({
            "filter":"{{ record.get('media') == 'audio' }}",
            "add_fields":{"parent_id":"{{ stream_partition.parent_id }}"}
        });
        let mut store = Store::new(&format!("child-string-filter-{name}"));
        let loaded = project.load().expect("child record filter is safe");
        let mut child = row(1, 1, Some("2026-10-30T23:00:00-02:00"));
        child["media"] = json!("audio");
        let mut http = Http {
            replies: std::collections::VecDeque::from([
                json!({"items":[{"id":9}],"next":null}),
                json!({"items":[child],"next":null}),
            ]),
            calls: 0,
            expire_at: None,
        };
        run(
            &loaded,
            &mut store,
            "run",
            "attempt",
            &mut http,
            &mut Time::new("2026-11-02T00:00:00Z"),
            &NeverCancelled,
        )
        .unwrap();
        let rows = visible_rows(&mut store, format);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0][PARTITION_COLUMN], "2026-10-31");
        let payload: Value =
            serde_json::from_str(rows[0]["_runnel_record_json"].as_str().unwrap()).unwrap();
        assert_eq!(payload["parent_id"], 9);
        assert_files(&mut store, format);
    }
}

#[test]
fn window_label_routes_to_its_day_after_later_ingestion() {
    for (format, name) in formats() {
        let mut project = Project::new("window-label", name, "append", true, false);
        project.source["streams"][0]["schema"]["properties"]["window_end"] =
            json!({"type":"string", "format":"date-time"});
        project.source["streams"][0]["incremental"] = json!({
            "cursor_field":"window_end", "format":"%Y-%m-%dT%H:%M:%SZ",
            "start":"2026-07-08T00:00:00Z", "end":"2026-07-09T00:00:00Z"
        });
        project.source["streams"][0]["transformations"] = json!({"add_fields":{
            "_runnel_scope_interval_start":"{{ stream_interval.start_time }}",
            "window_end":"{{ stream_interval.end_time }}"
        }});
        project.destination["date_partitioning"] = json!({
            "source_path":["_runnel_scope_interval_start"], "source_type":"date-time"
        });
        let loaded = project.load().unwrap();
        let mut store = Store::new(&format!("window-label-{name}"));
        run(
            &loaded,
            &mut store,
            "run",
            "attempt",
            &mut Http::rows(vec![row(1, 1, None)]),
            &mut Time::new("2026-11-02T00:00:00Z"),
            &NeverCancelled,
        )
        .unwrap();
        let rows = visible_rows(&mut store, format);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0][PARTITION_COLUMN], "2026-07-08");
        assert_files(&mut store, format);
    }
}

#[test]
fn window_scope_uses_original_record_date_or_durable_ingestion_fallback() {
    for (format, name) in formats() {
        let mut project = Project::new("window-scope", name, "append", true, false);
        project.source["streams"][0]["schema"]["properties"]["window_end"] =
            json!({"type":"string", "format":"date-time"});
        project.source["streams"][0]["incremental"] = json!({
            "cursor_field":"window_end", "format":"%Y-%m-%dT%H:%M:%SZ",
            "start":"2026-10-30T00:00:00Z", "end":"2026-10-31T00:00:00Z"
        });
        project.source["streams"][0]["transformations"] = json!({"add_fields":{
            "window_start":"{{ stream_interval.start_time }}",
            "window_end":"{{ stream_interval.end_time }}"
        }});
        let mut store = Store::new(&format!("window-scope-{name}"));
        let policy = project
            .destination
            .as_object_mut()
            .unwrap()
            .remove("date_partitioning")
            .unwrap();
        project
            .load()
            .expect("unpartitioned window fixture is valid");
        project.destination["date_partitioning"] = policy;
        let loaded = project.load().expect("window scope is supported");
        run(
            &loaded,
            &mut store,
            "run",
            "attempt",
            &mut Http::rows(vec![
                row(1, 1, Some("2026-10-29T23:00:00Z")),
                row(2, 2, None),
            ]),
            &mut Time::new("2026-11-02T00:00:00Z"),
            &NeverCancelled,
        )
        .unwrap();
        let rows = visible_rows(&mut store, format);
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0][PARTITION_COLUMN], "2026-10-29");
        assert_eq!(rows[1][PARTITION_COLUMN], "2026-11-02");
        let payload: Value =
            serde_json::from_str(rows[1]["_runnel_record_json"].as_str().unwrap()).unwrap();
        assert_eq!(payload["window_start"], "2026-10-30T00:00:00Z");
        assert_files(&mut store, format);
        for (label, value) in [("null", Value::Null), ("invalid", json!("invalid"))] {
            let mut invalid_store = Store::new(&format!("window-scope-{name}-{label}"));
            run(
                &loaded,
                &mut invalid_store,
                "empty",
                "attempt",
                &mut Http::rows(vec![]),
                &mut Time::new("2026-11-02T00:00:00Z"),
                &NeverCancelled,
            )
            .unwrap();
            let before = invalid_store.pointer();
            let mut invalid = row(3, 3, None);
            invalid["modified"] = value;
            let mut http = Http::rows(vec![invalid]);
            assert_failed(run(
                &loaded,
                &mut invalid_store,
                label,
                "attempt",
                &mut http,
                &mut Time::new("2026-11-02T00:00:00Z"),
                &NeverCancelled,
            ));
            assert_eq!(http.calls, 1);
            assert_eq!(invalid_store.pointer().streams, before.streams);
            assert_eq!(invalid_store.pointer().cursor_states, before.cursor_states);
        }
    }
}

#[test]
fn window_scope_retry_keeps_durable_ingestion_day_and_raw_id() {
    for (format, name) in formats() {
        let mut project = Project::new("window-retry", name, "append", true, true);
        project.source["streams"][0]["schema"]["properties"]["window_end"] =
            json!({"type":"string", "format":"date-time"});
        project.source["streams"][0]["incremental"] = json!({
            "cursor_field":"window_end", "format":"%Y-%m-%dT%H:%M:%SZ",
            "start":"2026-10-30T00:00:00Z", "end":"2026-10-31T00:00:00Z"
        });
        project.source["streams"][0]["transformations"] = json!({"add_fields":{
            "window_start":"{{ stream_interval.start_time }}",
            "window_end":"{{ stream_interval.end_time }}"
        }});
        let mut store = Store::new(&format!("window-retry-{name}"));
        let loaded = project.load().unwrap();
        let mut time = Time::new("2026-10-31T23:59:59Z");
        let input = vec![row(1, 1, None)];
        let mut http = Http::pages(vec![input.clone(), vec![row(2, 2, None)]]);
        http.expire_at = Some(time.clone());
        assert!(
            run(
                &loaded,
                &mut store,
                "retry",
                "attempt-1",
                &mut http,
                &mut time,
                &NeverCancelled
            )
            .is_err()
        );
        let original = store.pointer().metadata_generations[STREAM]
            .reservation
            .clone();
        let path = format!(
            "fixture/_runnel/staging/conn/retry/attempt-1/stream=items/partition_date=2026-10-31/part-00000.{name}"
        );
        let staged = store.read(&path, TIMEOUT).unwrap().unwrap();
        let (manifest, reused) = run(
            &loaded,
            &mut store,
            "retry",
            "attempt-2",
            &mut Http::rows(input),
            &mut time,
            &NeverCancelled,
        )
        .unwrap();
        assert!(!reused);
        assert_eq!(manifest.status, TerminalStatus::Succeeded);
        let current = store.pointer().metadata_generations[STREAM]
            .reservation
            .clone();
        assert_eq!(original.extracted_at, current.extracted_at);
        assert_eq!(original.generation_id, current.generation_id);
        let rows = visible_rows(&mut store, format);
        assert_eq!(rows[0][PARTITION_COLUMN], "2026-10-31");
        assert_eq!(
            rows[0]["_runnel_raw_id"],
            decode(format, &staged.bytes)[0]["_runnel_raw_id"]
        );
        assert_files(&mut store, format);
    }
}
