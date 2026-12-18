use super::*;
use clap::Parser;

#[test]
fn command_accepts_plan_and_apply_without_source_execution() {
    assert!(
        crate::Cli::try_parse_from([
            "runnel",
            "repartition",
            "plan",
            "--pipeline",
            "pipeline.yaml",
            "--plan",
            "plan.json",
            "--stream",
            "items"
        ])
        .is_ok()
    );
    assert!(
        crate::Cli::try_parse_from([
            "runnel",
            "repartition",
            "plan",
            "--pipeline",
            "pipeline.yaml",
            "--plan",
            "plan.json"
        ])
        .is_ok()
    );
    assert!(
        crate::Cli::try_parse_from([
            "runnel",
            "repartition",
            "apply",
            "--pipeline",
            "pipeline.yaml",
            "--plan",
            "plan.json"
        ])
        .is_ok()
    );
    assert!(
        crate::Cli::try_parse_from([
            "runnel",
            "repartition",
            "apply",
            "--pipeline",
            "pipeline.yaml"
        ])
        .is_err()
    );
}

#[test]
fn limit_bounds_reject_zero_and_unreasonable_requests() {
    let mut limits = Limits {
        max_objects: 1,
        max_object_bytes: 1024,
        max_input_bytes: 1024,
        max_records: 1,
        memory_bytes: 4_194_304,
        max_output_objects: 1,
        timeout_seconds: 20,
    };
    assert!(limits.valid());
    limits.max_objects = 0;
    assert!(!limits.valid());
    limits.max_objects = 1;
    limits.max_output_objects = 100_000_001;
    assert!(!limits.valid());
    limits.max_objects = 4097;
    limits.max_output_objects = 4097;
    limits.max_input_bytes = 4_294_967_297;
    assert!(limits.valid());
    limits.max_output_objects = 1;
    limits.memory_bytes = 268_435_457;
    assert!(!limits.valid());
}

#[cfg(feature = "gcs")]
#[test]
fn preflight_calls_share_deadline_and_reject_late_results() {
    use std::time::{Duration, Instant};
    let deadline = Deadline {
        started: Instant::now().checked_sub(Duration::from_secs(2)).unwrap(),
        budget: Duration::from_secs(10),
    };
    let first = deadline.call(Ok::<_, &'static str>).unwrap();
    let second = deadline.call(Ok::<_, &'static str>).unwrap();
    assert!(first <= Duration::from_secs(8));
    assert!(second <= first);
    let deadline = Deadline::new(Duration::from_millis(10));
    assert_eq!(
        deadline.call(|_| {
            std::thread::sleep(Duration::from_millis(20));
            Ok(())
        }),
        Err("repartition_deadline_exceeded")
    );
}

#[cfg(feature = "gcs")]
struct Fixture {
    dir: PathBuf,
    source: serde_json::Value,
    pipeline: serde_json::Value,
    destination: serde_json::Value,
}

#[cfg(feature = "gcs")]
impl Fixture {
    fn new() -> Self {
        use serde_json::json;
        let schema = json!({"type":"object","properties":{"id":{"type":"integer"},
                "obsolete":{"type":"string"},"modified":{"type":"string","format":"date-time"}}});
        let stream = |name: &str| json!({"name":name,"path":"items","records_path":["items"],"schema":schema});
        let dir =
            std::env::temp_dir().join(format!("runnel-repartition-cli-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&dir).unwrap();
        Self {
            dir,
            source: json!({"api_version":"runnel/v1","kind":"manifest","id":"fixture-source",
                "version":"0.1.0","base_url":"https://fixture.invalid/",
                "streams":[stream("other"),stream("items")]}),
            pipeline: json!({"id":"fixture","streams":[{"name":"items","sync_mode":"full_refresh",
                "schema":{"type":"object","properties":{"id":{"type":"integer"},"extra":{"type":"string"}}}}]}),
            destination: json!({"type":"gcs","bucket":"fixture-bucket","prefix":"fixture",
                    "format":"avro","write_mode":"append","schema":{"type":"object","properties":{"id":{"type":"integer"}}},
                    "date_partitioning":{"source_path":["modified"],"source_type":"date-time"}}),
        }
    }
    /// Writes the bundle of the fixture and loads it: the Pipeline holds the source block, which
    /// names the manifest, and the destination block with the destination's own values. The fields
    /// a Pipeline owns go under `output`.
    fn load(&self) -> Result<runnel_core::ValidatedConfiguration, super::Refusal> {
        use runnel_core::documents::PIPELINE_OWNED_DESTINATION_FIELDS;
        use serde_json::json;
        let mut pipeline = self.pipeline.clone();
        let mut config = self.destination.clone();
        if let (Some(conn), Some(dest)) = (pipeline.as_object_mut(), config.as_object_mut()) {
            conn.insert("api_version".into(), json!("runnel/v1"));
            conn.insert("kind".into(), json!("pipeline"));
            conn.insert("source".into(), json!({"manifest": "fixture-source"}));
            for field in PIPELINE_OWNED_DESTINATION_FIELDS {
                if let Some(value) = dest.remove(*field) {
                    conn.entry("output").or_insert_with(|| json!({}))[field] = value;
                }
            }
            let manifest = dest.remove("type").expect("a destination type");
            conn.insert(
                "destination".into(),
                json!({"manifest": manifest, "config": dest.clone()}),
            );
        }
        for (path, value) in [
            ("manifests/fixture-source/manifest.yaml", &self.source),
            ("pipelines/pipeline.json", &pipeline),
        ] {
            let path = self.dir.join(path);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, serde_json::to_vec(value).unwrap()).unwrap();
        }
        load_target(&ConfigArgs {
            pipeline: Some(self.dir.join("pipelines/pipeline.json")),
        })
    }
}

#[cfg(feature = "gcs")]
impl Drop for Fixture {
    fn drop(&mut self) {
        std::fs::remove_dir_all(&self.dir).unwrap();
    }
}

#[cfg(feature = "gcs")]
#[test]
fn offline_admission_rejects_dynamic_and_transformed_source() {
    let mut fixture = Fixture::new();
    let mut loaded = fixture.load().unwrap();
    let (position, stream) = select_stream(&loaded, None).unwrap();
    assert!(source_supported(&loaded, stream.source_index));
    loaded.report.dynamic_source_origin = true;
    assert!(!source_supported(&loaded, stream.source_index));
    fixture.source["streams"][1]["transformations"] =
        serde_json::json!({"remove_fields": ["obsolete"]});
    let loaded = fixture.load().unwrap();
    assert_eq!(
        validate_selected_target(&loaded, position, &stream).err(),
        Some("repartition_source_provenance_unsupported")
    );
}

#[cfg(feature = "gcs")]
#[test]
fn offline_admission_uses_selected_stream_mapper_and_schema() {
    let loaded = Fixture::new().load().unwrap();
    let selected = loaded.plan.selected_stream_descriptors();
    assert_eq!(selected[0].source_index, 1);
    let mapper = loaded.plan.mapper_of(selected[0].source_index).unwrap();
    assert_eq!(
        loaded.plan.output_identity_of(selected[0].source_index),
        Some(&mapper.identity())
    );
    assert!(
        loaded
            .plan
            .destination()
            .unwrap()
            .schema_of(selected[0].source_index)["properties"]
            .get("extra")
            .is_some()
    );
}

#[cfg(feature = "gcs")]
#[test]
fn chooses_one_stream_without_changing_multi_stream_pipeline() {
    let mut fixture = Fixture::new();
    fixture.pipeline["streams"] = serde_json::json!([
            {"name":"other","sync_mode":"full_refresh"},
            {"name":"items","sync_mode":"full_refresh"}]);
    let loaded = fixture.load().unwrap();
    let original_hash = loaded.report.pipeline_semantic_sha256.clone();
    assert_eq!(
        select_stream(&loaded, None).unwrap_err(),
        "repartition_stream_required"
    );
    for name in ["other", "items"] {
        let (position, stream) = select_stream(&loaded, Some(name)).unwrap();
        validate_selected_target(&loaded, position, &stream).unwrap();
        assert_eq!(
            select_stream(&loaded, Some(&stream.stream_key)).unwrap().1,
            stream
        );
        assert_eq!(loaded.report.pipeline_semantic_sha256, original_hash);
    }
    assert_eq!(
        select_stream(&loaded, Some("missing")).unwrap_err(),
        "repartition_stream_not_selected"
    );
    // `--stream` names a stream as people write it; the stored key is not a name.
    for label in ["other", "items"] {
        let (_, stream) = select_labelled_stream(&loaded, Some(label)).unwrap();
        assert_eq!(runnel_core::commit::stream_label(&stream.stream_key), label);
        assert_eq!(
            select_labelled_stream(&loaded, Some(&stream.stream_key)).unwrap_err(),
            "repartition_stream_not_selected"
        );
    }
    assert_eq!(
        select_labelled_stream(&loaded, Some("ns/items")).unwrap_err(),
        "repartition_stream_not_selected"
    );
    assert_eq!(
        select_labelled_stream(&loaded, None).unwrap_err(),
        "repartition_stream_required"
    );
    assert_eq!(
        fixture.load().unwrap().report.pipeline_semantic_sha256,
        original_hash
    );
}

#[cfg(feature = "gcs")]
#[test]
fn duplicate_selected_names_require_exact_stream_key() {
    use runnel_core::{commit::SourceSyncMode, execution::SelectedStreamDescriptor};
    let stream = |key: &str, source_index| SelectedStreamDescriptor {
        stream_key: key.into(),
        source_index,
        source_mode: SourceSyncMode::FullRefresh,
        primary_key_paths: vec![],
        cursor_field: None,
    };
    let streams = vec![stream(r#"[null,"same"]"#, 0), stream(r#"["ns","same"]"#, 1)];
    assert_eq!(
        choose_stream(streams.clone(), Some("same")).unwrap_err(),
        "repartition_stream_ambiguous"
    );
    assert_eq!(
        choose_stream(streams, Some(r#"["ns","same"]"#))
            .unwrap()
            .1
            .source_index,
        1
    );
}

#[cfg(feature = "gcs")]
#[test]
fn tampered_plan_config_and_bounds_are_rejected_offline() {
    use runnel_core::commit::RepartitionPlan;
    let loaded = Fixture::new().load().unwrap();
    let destination = loaded.plan.destination().unwrap();
    let selected = loaded.plan.selected_stream_descriptors();
    let identity = loaded
        .plan
        .output_identity_of(selected[0].source_index)
        .unwrap()
        .clone();
    let mut file = PlanFile {
        version: 2,
        run_id: uuid::Uuid::new_v4().to_string(),
        limits: Limits {
            max_objects: 1,
            max_object_bytes: 1024,
            max_input_bytes: 1024,
            max_records: 1,
            memory_bytes: 4_194_304,
            max_output_objects: 1,
            timeout_seconds: 20,
        },
        evidence: RepartitionPlan {
            version: 2,
            pipeline_id: loaded.pipeline_id.clone(),
            stream: selected[0].stream_key.clone(),
            source_semantic_sha256: loaded.report.source_semantic_sha256.clone(),
            pipeline_semantic_sha256: loaded.report.pipeline_semantic_sha256.clone(),
            target_destination_semantic_sha256: loaded.report.destination_semantic_sha256.clone(),
            target_destination_type: loaded.destination_type.clone(),
            target_bucket: destination.bucket.clone(),
            target_prefix: destination.prefix.clone(),
            expected_mode: loaded.plan.selected_destination_write_modes()[0],
            source_identity: identity.clone(),
            target_identity: identity.clone(),
            source_objects: Vec::new(),
            snapshot: Some(runnel_core::commit::RepartitionSnapshot {
                view: runnel_core::commit::StreamView {
                    identity: identity.clone(),
                    objects: vec![runnel_core::commit::ObjectRef {
                        path: "fixture/staging/conn/original/attempt/stream=items/part-00000.avro"
                            .into(),
                        generation: 1,
                        sha256: "e".repeat(64),
                        bytes: 128,
                        records: 1,
                    }],
                    segments: Vec::new(),
                    previous_identities: Vec::new(),
                    identity_reset: false,
                },
                objects: 1,
                bytes: 128,
                records: 1,
                max_object_bytes: 128,
            }),
            view_sha256: "a".repeat(64),
            checkpoint_sha256: "b".repeat(64),
            metadata_sha256: "c".repeat(64),
        },
    };
    assert!(file.validate().is_ok());
    assert!(matches_target(&loaded, &file.evidence));
    file.evidence.target_prefix.push_str("-changed");
    assert!(!matches_target(&loaded, &file.evidence));
    file.evidence.target_prefix = destination.prefix.clone();
    file.evidence.target_identity.schema = "d".repeat(64);
    assert!(!matches_target(&loaded, &file.evidence));
    file.version = 1;
    assert!(file.validate().is_err());
    file.version = 2;
    file.limits.max_output_objects = 0;
    assert!(file.validate().is_err());
    file.limits.max_output_objects = 1;

    // The reference reservation covers a complete segment even when a retry would
    // receive only its last object; confirmation reads that segment in full again.
    file.evidence.snapshot = Some(runnel_core::commit::RepartitionSnapshot {
        view: runnel_core::commit::StreamView {
            identity: file.evidence.source_identity.clone(),
            objects: Vec::new(),
            segments: vec![runnel_core::commit::ViewSegmentRef {
                path: String::new(),
                generation: 1,
                sha256: "a".repeat(64),
                bytes: 100,
                objects: 10,
            }],
            previous_identities: Vec::new(),
            identity_reset: false,
        },
        objects: 10,
        bytes: 10,
        records: 10,
        max_object_bytes: 1,
    });
    assert!(source_reference_batches_fit(&file.evidence, 4_194_304));
    file.evidence.snapshot.as_mut().unwrap().view.segments[0].bytes = 524_288;
    assert!(!source_reference_batches_fit(&file.evidence, 4_194_304));
}
