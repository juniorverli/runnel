use super::*;

struct MetadataClock(Rc<Cell<DateTime<Utc>>>);
impl Clock for MetadataClock {
    fn now(&self) -> DateTime<Utc> {
        self.0.get()
    }
    fn elapsed(&self) -> Duration {
        Duration::ZERO
    }
    fn sleep(&mut self, _: Duration) {}
}

struct MetadataHttp {
    inner: Http,
    clock: Rc<Cell<DateTime<Utc>>>,
    at: DateTime<Utc>,
}
impl HttpPort for MetadataHttp {
    fn send(
        &mut self,
        request: &HttpRequest,
        bytes: usize,
        timeout: Duration,
    ) -> Result<HttpResponse> {
        self.clock.set(self.at);
        self.inner.send(request, bytes, timeout)
    }
}

struct MetadataSink {
    run: String,
    rows: Rc<std::cell::RefCell<Vec<Value>>>,
    clock: Rc<Cell<DateTime<Utc>>>,
    finished_at: DateTime<Utc>,
    fail: bool,
}
impl RecordSink for MetadataSink {
    fn page(&mut self, _: usize, records: &[Value]) -> Result<()> {
        self.rows.borrow_mut().extend_from_slice(records);
        Ok(())
    }
}
impl CompletingRecordSink for MetadataSink {
    fn finish(self) -> Result<Vec<crate::commit::ObjectRef>> {
        self.clock.set(self.finished_at);
        if self.fail {
            return Err(ExecutionError::Sink);
        }
        Ok(vec![crate::commit::ObjectRef {
            path: format!("staging/test/{}/attempt/stream-00000/data.avro", self.run),
            generation: 1,
            sha256: "a".repeat(64),
            bytes: 64,
            records: self.rows.borrow().len() as u64,
        }])
    }
}

pub(super) fn metadata_plan(overwrite: bool) -> ExecutionPlan {
    let (source, pipeline) = documents();
    let mapper = crate::mapping::Mapper::compile_with_metadata(
        &json!({"type":"object","properties":{"id":{"type":"integer"}}}),
        "avro",
    )
    .unwrap();
    compile_with_mapper(
        &source,
        &pipeline,
        Some(mapper.clone()),
        Some(DestinationConfig {
            date_partitioning: None,
            bucket: "test-bucket".into(),
            prefix: "".into(),
            format: DestinationFormat::Avro,
            write_mode: if overwrite {
                WriteMode::Overwrite
            } else {
                WriteMode::Append
            },
            schema: mapper.format_schema().clone(),
            stream_schemas: Default::default(),
            stream_overrides: Default::default(),
            stream_dirs: Default::default(),
            compact_every_runs: 1,
            incremental_merge: false,
            compression: crate::execution::Compression::Default,
            reject_empty_overwrite: false,
        }),
    )
    .unwrap()
}

#[test]
fn committed_metadata_separates_extraction_write_and_publication_and_failed_refresh() {
    let mut store = CommitStore::default();
    let initial = parse_datetime("2026-10-01T12:00:00+02:00").unwrap();
    let policy = crate::commit::LeasePolicy::new(
        Duration::from_secs(60),
        Duration::from_secs(5),
        Duration::from_secs(1),
        Duration::from_secs(30),
        Duration::from_secs(5),
    )
    .unwrap();
    let mut last_row = Value::Null;
    for (position, run, overwrite, fail, expected_generation) in [
        (0, "refresh-1", true, false, 1),
        (1, "append-snapshot", false, false, 2),
        (2, "refresh-2", true, false, 3),
        (3, "failed-refresh", true, true, 4),
    ] {
        let plan = metadata_plan(overwrite);
        let started = initial + chrono::Duration::hours(position);
        let write_at = started + chrono::Duration::seconds(5);
        let published_at = started + chrono::Duration::seconds(10);
        let time = Rc::new(Cell::new(started));
        let rows = Rc::new(std::cell::RefCell::new(Vec::new()));
        let before = store
            .objects
            .get("pipelines/test/commit-pointer.json")
            .map(|object| crate::commit::decode_pointer(&object.bytes).unwrap());
        let result = plan.execute_and_commit_selected_streams(
            &mut store,
            "test",
            run.into(),
            "attempt".into(),
            "worker",
            policy,
            &NeverCancelled,
            &mut MetadataHttp {
                inner: Http::new(vec![(200, json!({"items":[{"id":1,"extra":true}]}))]),
                clock: time.clone(),
                at: write_at,
            },
            &mut Secrets::default(),
            &mut MetadataClock(time.clone()),
            MetadataSink {
                run: run.into(),
                rows: rows.clone(),
                clock: time,
                finished_at: published_at,
                fail,
            },
            &Limits::default(),
            &BTreeMap::new(),
        );
        let row = rows.borrow()[0].clone();
        assert_eq!(row["_runnel_generation_id"], expected_generation);
        assert_eq!(row["_runnel_extracted_at"], started.to_rfc3339());
        let metadata: Value =
            serde_json::from_str(row["_runnel_metadata_json"].as_str().unwrap()).unwrap();
        assert_eq!(metadata["run_id"], run);
        assert_eq!(metadata["origin_type"], "run");
        assert!(metadata.get("sync_id").is_none());
        let pointer = crate::commit::decode_pointer(
            &store.objects["pipelines/test/commit-pointer.json"].bytes,
        )
        .unwrap();
        let key = &plan.selected_stream_keys[0];
        if fail {
            assert!(result.is_err());
            let before = before.unwrap();
            assert_eq!(pointer.streams, before.streams);
            assert_eq!(pointer.cursor_states, before.cursor_states);
            assert_eq!(pointer.metadata_generations[key].published_id, 3);
            assert_eq!(last_row["_runnel_generation_id"], 3);
        } else {
            result.unwrap();
            assert_eq!(
                pointer.metadata_generations[key].published_id,
                expected_generation
            );
            let manifest =
                crate::commit::read_run_manifest(&mut store, "test", run, Duration::from_secs(1))
                    .unwrap();
            assert_eq!(manifest.finished_at, published_at);
            last_row = row;
        }
    }
}

#[test]
fn metadata_contract_upgrade_refuses_append_and_keeps_opt_out_identity() {
    use crate::mapping::Mapper;
    let schema = json!({"type":"object","properties":{"id":{"type":"integer"}}});
    let plain = Mapper::compile(&schema, "avro").unwrap();
    let plain_document = plain.identity_document().clone();
    // These hashes are the byte-level identities under mapping policy v8.
    assert_eq!(
        plain.identity().schema,
        "c5a20afb4139bd0e0cfe3d83d2f769f183f636945429ebf031231977c6510b13"
    );
    assert_eq!(
        plain.identity().format,
        "87546002d52cbaeb977609fa0f47d859fc24300f1b27f68bfdbd1dde055fd858"
    );

    assert!(
        plain_document["mapping_policy"]
            .as_str()
            .unwrap()
            .starts_with("runnel-output-mapping-v9:")
    );
    assert_eq!(
        crate::mapping::schema_document_identity(&plain_document),
        Some(plain.identity().schema)
    );
    let current = Mapper::compile_with_metadata(&schema, "avro").unwrap();
    let mut previous = current.identity_document().clone();
    previous["mapping_policy"] = plain_document["mapping_policy"].clone();
    let previous_identity = crate::mapping::OutputIdentity {
        schema: crate::mapping::schema_document_identity(&previous).unwrap(),
        format: current.identity().format,
    };
    assert!(!current.append_compatible_with(&previous_identity));
    assert!(!crate::mapping::additive_schema_change(
        &previous,
        current.identity_document()
    ));
}

struct NativeControlSource;
impl crate::sources::SourceAdapter for NativeControlSource {
    fn source_type(&self) -> &'static str {
        "test-native-control-columns"
    }
    fn execute(&self, context: crate::sources::SourceRunContext<'_>) -> Result<ExecutionOutcome> {
        context
            .sink
            .page(0, &[json!({"id":77,"undeclared":{"retained":true}})])?;
        let mut outcome = ExecutionOutcome::new();
        outcome.report.records = 1;
        Ok(outcome)
    }
}

#[test]
fn native_source_metadata_uses_the_same_fenced_publication() {
    crate::sources::register(Arc::new(NativeControlSource)).unwrap();
    let mut plan = metadata_plan(true);
    plan.manifest_inputs.source_type = Some("test-native-control-columns".into());
    let start = parse_datetime("2026-10-01T10:00:00Z").unwrap();
    let time = Rc::new(Cell::new(start));
    let rows = Rc::new(std::cell::RefCell::new(Vec::new()));
    let mut store = CommitStore::default();
    plan.execute_and_commit_selected_streams(
        &mut store,
        "test",
        "native".into(),
        "attempt".into(),
        "worker",
        crate::commit::LeasePolicy::new(
            Duration::from_secs(60),
            Duration::from_secs(5),
            Duration::from_secs(1),
            Duration::from_secs(30),
            Duration::from_secs(5),
        )
        .unwrap(),
        &NeverCancelled,
        &mut Http::new(vec![]),
        &mut Secrets::default(),
        &mut MetadataClock(time.clone()),
        MetadataSink {
            run: "native".into(),
            rows: rows.clone(),
            clock: time,
            finished_at: start + chrono::Duration::seconds(5),
            fail: false,
        },
        &Limits::default(),
        &BTreeMap::new(),
    )
    .unwrap();
    let row = rows.borrow()[0].clone();
    assert_eq!(row["_runnel_generation_id"], 1);
    assert_eq!(row["_runnel_extracted_at"], start.to_rfc3339());
    assert_eq!(
        serde_json::from_str::<Value>(row["_runnel_data_json"].as_str().unwrap()).unwrap()["undeclared"],
        json!({"retained":true})
    );
    let pointer =
        crate::commit::decode_pointer(&store.objects["pipelines/test/commit-pointer.json"].bytes)
            .unwrap();
    assert_eq!(
        pointer.metadata_generations[&plan.selected_stream_keys[0]].published_id,
        1
    );
}

#[test]
fn full_refresh_append_then_incremental_then_full_refresh_allocates_snapshot_generations() {
    let (mut source, mut pipeline) = documents();
    source["streams"][0]["cursor_sync"] = json!({
        "type":"DatetimeCursor","cursor_field":"date","datetime_format":"%Y-%m-%d",
        "start_datetime":"2026-09-01","end_datetime":"2026-09-28",
        "start_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"start"}
    });
    let schema =
        json!({"type":"object","properties":{"id":{"type":"integer"},"date":{"type":"string"}}});
    let mut store = CommitStore::default();
    let started = parse_datetime("2026-09-27T00:00:00Z").unwrap();
    for (run, incremental, generation) in [
        ("initial", false, 1),
        ("incremental", true, 1),
        ("replacement", false, 2),
    ] {
        pipeline["streams"][0]["sync_mode"] = json!(if incremental {
            "incremental"
        } else {
            "full_refresh"
        });
        let mapper = crate::mapping::Mapper::compile_with_metadata(&schema, "avro").unwrap();
        let mut plan = compile_with_mapper(
            &source,
            &pipeline,
            Some(mapper.clone()),
            Some(DestinationConfig {
                date_partitioning: None,
                bucket: "test-bucket".into(),
                prefix: "".into(),
                format: DestinationFormat::Avro,
                write_mode: WriteMode::Append,
                schema: mapper.format_schema().clone(),
                stream_schemas: Default::default(),
                stream_overrides: Default::default(),
                stream_dirs: Default::default(),
                compact_every_runs: 1,
                incremental_merge: false,
                compression: crate::execution::Compression::Default,
                reject_empty_overwrite: false,
            }),
        )
        .unwrap();
        plan.set_cursor_identity(crate::commit::CursorIdentity {
            manifest_version: "fixture".into(),
            manifest_sha256: "a".repeat(64),
            cursor_definition_sha256: "b".repeat(64),
            cursor_meaning: None,
            accepts: None,
        });
        let rows = Rc::new(std::cell::RefCell::new(Vec::new()));
        let time = Rc::new(Cell::new(started));
        let mut http = Http::new(vec![(200, json!({"items":[{"id":1,"date":"2026-09-26"}]}))]);
        let result = plan
            .execute_and_commit_selected_streams(
                &mut store,
                "test",
                run.into(),
                "attempt".into(),
                "worker",
                crate::commit::LeasePolicy::new(
                    Duration::from_secs(60),
                    Duration::from_secs(5),
                    Duration::from_secs(1),
                    Duration::from_secs(30),
                    Duration::from_secs(5),
                )
                .unwrap(),
                &NeverCancelled,
                &mut http,
                &mut Secrets::default(),
                &mut MetadataClock(time.clone()),
                MetadataSink {
                    run: run.into(),
                    rows: rows.clone(),
                    clock: time,
                    finished_at: started + chrono::Duration::seconds(1),
                    fail: false,
                },
                &Limits::default(),
                &BTreeMap::new(),
            )
            .unwrap();
        assert_eq!(result.outcome.report.records, 1);
        assert_eq!(rows.borrow()[0]["_runnel_generation_id"], generation);
        let pointer = crate::commit::decode_pointer(
            &store.objects["pipelines/test/commit-pointer.json"].bytes,
        )
        .unwrap();
        let key = &plan.selected_stream_keys[0];
        assert_eq!(pointer.metadata_generations[key].published_id, generation);
        if incremental {
            assert!(http.requests[0].url.contains("start=2026-09-01"));
            assert_eq!(pointer.cursor_states[key].value, json!("2026-09-26"));
            assert_eq!(pointer.streams[key].objects.len(), 2);
        } else {
            if run == "initial" {
                assert!(!pointer.cursor_states.contains_key(key));
            } else {
                assert_eq!(pointer.cursor_states[key].value, json!("2026-09-26"));
            }
            assert_eq!(
                pointer.streams[key].objects.len(),
                if run == "initial" { 1 } else { 3 }
            );
        }
    }
}

struct CheckpointMetadataSink {
    run: &'static str,
    attempt: &'static str,
    part: usize,
    pending: Vec<Value>,
    staged: Rc<std::cell::RefCell<BTreeMap<String, Vec<u8>>>>,
}
impl CheckpointMetadataSink {
    fn stage(&mut self) -> Vec<crate::commit::ObjectRef> {
        use sha2::Digest;
        if self.pending.is_empty() {
            return Vec::new();
        }
        let records = self.pending.len() as u64;
        let bytes = serde_json::to_vec(&std::mem::take(&mut self.pending)).unwrap();
        let path = format!(
            "staging/test/{}/{}/stream-00000/part-{}.avro",
            self.run, self.attempt, self.part
        );
        self.part += 1;
        let object = crate::commit::ObjectRef {
            path: path.clone(),
            generation: self.part as u64,
            sha256: hex::encode(sha2::Sha256::digest(&bytes)),
            bytes: bytes.len() as u64,
            records,
        };
        assert!(self.staged.borrow_mut().insert(path, bytes).is_none());
        vec![object]
    }
}
impl RecordSink for CheckpointMetadataSink {
    fn page(&mut self, _: usize, records: &[Value]) -> Result<()> {
        self.pending.extend_from_slice(records);
        Ok(())
    }
    fn wants_checkpoints(&self) -> bool {
        true
    }
    fn take_checkpoint_objects(
        &mut self,
        _: usize,
    ) -> Result<Option<Vec<crate::commit::ObjectRef>>> {
        Ok(Some(self.stage()))
    }
}
impl CompletingRecordSink for CheckpointMetadataSink {
    fn finish(mut self) -> Result<Vec<crate::commit::ObjectRef>> {
        Ok(self.stage())
    }
}

struct CheckpointMetadataHttp {
    crash_after_published_prefix: bool,
    requested: Vec<String>,
}
impl HttpPort for CheckpointMetadataHttp {
    fn send(&mut self, request: &HttpRequest, _: usize, _: Duration) -> Result<HttpResponse> {
        let url = url::Url::parse(&request.url).unwrap();
        let query = url.query_pairs().collect::<BTreeMap<_, _>>();
        let day = query["start"].to_string();
        self.requested.push(day.clone());
        if self.crash_after_published_prefix && day == "2026-09-02" {
            panic!("simulated process loss after the first checkpoint was published");
        }
        let id = if day == "2026-09-01" { 1 } else { 3 };
        Ok(HttpResponse {
            status: 200,
            headers: BTreeMap::new(),
            body: serde_json::to_vec(&json!({
                "items":[{"id":id,"date":day},{"id":id+1,"date":day}]
            }))
            .unwrap(),
        })
    }
}

#[test]
fn an_empty_overlap_failure_keeps_the_durable_checkpoint_then_a_later_window_advances() {
    let (mut source, mut pipeline) = documents();
    source["streams"][0]["cursor_sync"] = json!({
        "type":"DatetimeCursor", "cursor_field":"date", "datetime_format":"%Y-%m-%d",
        "start_datetime":"2026-09-23", "end_datetime":"2026-09-27",
        "step":"P1D", "cursor_granularity":"PT0S", "lookback_window":"P2D",
        "is_compare_strictly":true,
        "start_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"start"},
        "end_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"end"}
    });
    pipeline["streams"][0]["sync_mode"] = json!("incremental");
    let schema =
        json!({"type":"object","properties":{"id":{"type":"integer"},"date":{"type":"string"}}});
    let mapper = crate::mapping::Mapper::compile_with_metadata(&schema, "avro").unwrap();
    let mut plan = compile_with_mapper(
        &source,
        &pipeline,
        Some(mapper.clone()),
        Some(DestinationConfig {
            date_partitioning: None,
            bucket: "test-bucket".into(),
            prefix: "".into(),
            format: DestinationFormat::Avro,
            write_mode: WriteMode::Append,
            schema: mapper.format_schema().clone(),
            stream_schemas: Default::default(),
            stream_overrides: Default::default(),
            stream_dirs: Default::default(),
            compact_every_runs: 1,
            incremental_merge: false,
            compression: crate::execution::Compression::Default,
            reject_empty_overwrite: false,
        }),
    )
    .unwrap();
    plan.set_cursor_identity(crate::commit::CursorIdentity {
        manifest_version: "fixture".into(),
        manifest_sha256: "a".repeat(64),
        cursor_definition_sha256: "b".repeat(64),
        cursor_meaning: None,
        accepts: None,
    });
    let policy = crate::commit::LeasePolicy::new(
        Duration::from_secs(60),
        Duration::from_secs(5),
        Duration::from_secs(1),
        Duration::from_secs(30),
        Duration::from_secs(5),
    )
    .unwrap();
    let now = parse_datetime("2026-09-27T00:00:00Z").unwrap();
    let staged = Rc::new(std::cell::RefCell::new(BTreeMap::new()));
    let mut store = CommitStore::default();
    let pointer_path = "pipelines/test/commit-pointer.json";
    let key = &plan.selected_stream_keys[0];
    let empty = || (200, json!({"items":[]}));

    for (run, replies, failed, expected_start, expected_end, expected_cursor, expected_objects) in [
        (
            "seed",
            vec![empty(), empty(), (403, json!({}))],
            true,
            "2026-09-23",
            "2026-09-24",
            "2026-09-25",
            0,
        ),
        (
            "failed-overlap",
            vec![empty(), (403, json!({}))],
            true,
            "2026-09-23",
            "2026-09-24",
            "2026-09-25",
            0,
        ),
        (
            "timestamp-less-overlap",
            vec![
                empty(),
                (200, json!({"items":[{"id":7}]})),
                (403, json!({})),
            ],
            true,
            "2026-09-23",
            "2026-09-24",
            "2026-09-25",
            1,
        ),
        (
            "advanced-before-failure",
            vec![empty(), empty(), empty(), (403, json!({}))],
            true,
            "2026-09-23",
            "2026-09-24",
            "2026-09-26",
            1,
        ),
        (
            "completed-overlap",
            vec![empty(), empty(), empty()],
            false,
            "2026-09-24",
            "2026-09-25",
            "2026-09-27",
            1,
        ),
    ] {
        let expected_requests = replies.len();
        let mut http = Http::new(replies);
        let result = plan.execute_and_commit_selected_streams(
            &mut store,
            "test",
            run.into(),
            "attempt".into(),
            "worker",
            policy,
            &NeverCancelled,
            &mut http,
            &mut Secrets::default(),
            &mut MetadataClock(Rc::new(Cell::new(now))),
            CheckpointMetadataSink {
                run,
                attempt: "attempt",
                part: 0,
                pending: Vec::new(),
                staged: staged.clone(),
            },
            &Limits::default(),
            &BTreeMap::new(),
        );
        if failed {
            assert!(matches!(
                &result,
                Err(crate::execution::CommittedExecutionError::Execution(error))
                    if error.source_http_diagnostic().is_some_and(|http| http.status == Some(403))
            ));
        } else {
            result.unwrap();
        }
        assert_eq!(http.requests.len(), expected_requests, "{run}");
        let first = url::Url::parse(&http.requests[0].url).unwrap();
        let query = first.query_pairs().collect::<BTreeMap<_, _>>();
        assert_eq!(
            query.get("start").map(|value| value.as_ref()),
            Some(expected_start)
        );
        assert_eq!(
            query.get("end").map(|value| value.as_ref()),
            Some(expected_end)
        );
        let pointer = crate::commit::decode_pointer(&store.objects[pointer_path].bytes).unwrap();
        assert_eq!(
            pointer.cursor_states[key].value,
            json!(expected_cursor),
            "{run}"
        );
        assert!(pointer.active_run.is_none(), "{run}");
        assert_eq!(
            pointer.streams[key].objects.len(),
            expected_objects,
            "{run}"
        );
        if expected_objects == 1 {
            let path = &pointer.streams[key].objects[0].path;
            let rows: Vec<Value> = serde_json::from_slice(&staged.borrow()[path]).unwrap();
            assert_eq!(rows.len(), 1, "{run}");
            assert_eq!(rows[0]["id"], 7, "{run}");
            assert!(rows[0]["date"].is_null(), "{run}");
        }
    }
    assert_eq!(staged.borrow().len(), 1);
}

#[test]
fn runner_retry_resumes_published_checkpoint_ordinal_without_colliding_or_rewriting_prefix() {
    let (mut source, mut pipeline) = documents();
    source["streams"][0]["cursor_sync"] = json!({
        "type":"DatetimeCursor","cursor_field":"date","datetime_format":"%Y-%m-%d",
        "cursor_granularity":"P1D","step":"P1D","start_datetime":"2026-09-01","end_datetime":"2026-09-02",
        "start_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"start"},
        "end_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"end"}
    });
    pipeline["streams"][0]["sync_mode"] = json!("incremental");
    let schema =
        json!({"type":"object","properties":{"id":{"type":"integer"},"date":{"type":"string"}}});
    let mapper = crate::mapping::Mapper::compile_with_metadata(&schema, "avro").unwrap();
    let mut plan = compile_with_mapper(
        &source,
        &pipeline,
        Some(mapper.clone()),
        Some(DestinationConfig {
            date_partitioning: None,
            bucket: "test-bucket".into(),
            prefix: "".into(),
            format: DestinationFormat::Avro,
            write_mode: WriteMode::Append,
            schema: mapper.format_schema().clone(),
            stream_schemas: Default::default(),
            stream_overrides: Default::default(),
            stream_dirs: Default::default(),
            compact_every_runs: 1,
            incremental_merge: false,
            compression: crate::execution::Compression::Default,
            reject_empty_overwrite: false,
        }),
    )
    .unwrap();
    plan.set_cursor_identity(crate::commit::CursorIdentity {
        manifest_version: "fixture".into(),
        manifest_sha256: "a".repeat(64),
        cursor_definition_sha256: "b".repeat(64),
        cursor_meaning: None,
        accepts: None,
    });
    let policy = crate::commit::LeasePolicy::new(
        Duration::from_secs(60),
        Duration::from_secs(5),
        Duration::from_secs(1),
        Duration::from_secs(30),
        Duration::from_secs(5),
    )
    .unwrap();
    let extracted_at = parse_datetime("2026-09-27T00:00:00Z").unwrap();
    let staged = Rc::new(std::cell::RefCell::new(BTreeMap::new()));
    let mut store = CommitStore::default();
    let mut first_http = CheckpointMetadataHttp {
        crash_after_published_prefix: true,
        requested: Vec::new(),
    };
    let crash = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        plan.execute_and_commit_selected_streams(
            &mut store,
            "test",
            "checkpoint-retry".into(),
            "attempt-1".into(),
            "worker",
            policy,
            &NeverCancelled,
            &mut first_http,
            &mut Secrets::default(),
            &mut MetadataClock(Rc::new(Cell::new(extracted_at))),
            CheckpointMetadataSink {
                run: "checkpoint-retry",
                attempt: "attempt-1",
                part: 0,
                pending: Vec::new(),
                staged: staged.clone(),
            },
            &Limits::default(),
            &BTreeMap::new(),
        )
    }));
    assert!(
        crash.is_err(),
        "fixture must stop the real Runner after publication"
    );
    let pointer_path = "pipelines/test/commit-pointer.json";
    let prefix = crate::commit::decode_pointer(&store.objects[pointer_path].bytes).unwrap();
    let key = &plan.selected_stream_keys[0];
    assert!(prefix.active_run.is_some());
    assert_eq!(prefix.cursor_states[key].value, json!("2026-09-01"));
    assert_eq!(prefix.cursor_states[key].boundary_records.len(), 2);
    assert_eq!(prefix.metadata_generations[key].reservation.next_ordinal, 2);
    let prefix_objects = prefix.streams[key].objects.clone();
    assert_eq!(prefix_objects.len(), 1);
    let prefix_bytes = staged.borrow()[&prefix_objects[0].path].clone();
    let prefix_rows: Vec<Value> = serde_json::from_slice(&prefix_bytes).unwrap();
    let prefix_ids = prefix_rows
        .iter()
        .map(|row| row["_runnel_raw_id"].as_str().unwrap().to_owned())
        .collect::<BTreeSet<_>>();
    assert_eq!(prefix_ids.len(), 2);
    let retry_at = extracted_at + chrono::Duration::seconds(61);
    let expired =
        crate::commit::recover_expired_run(&mut store, "test", retry_at, Duration::from_secs(1))
            .unwrap()
            .unwrap();
    assert!(expired.ended_by_expiry);
    let mut retry_http = CheckpointMetadataHttp {
        crash_after_published_prefix: false,
        requested: Vec::new(),
    };
    plan.execute_and_commit_selected_streams(
        &mut store,
        "test",
        "checkpoint-retry".into(),
        "attempt-2".into(),
        "worker",
        policy,
        &NeverCancelled,
        &mut retry_http,
        &mut Secrets::default(),
        &mut MetadataClock(Rc::new(Cell::new(retry_at))),
        CheckpointMetadataSink {
            run: "checkpoint-retry",
            attempt: "attempt-2",
            part: 0,
            pending: Vec::new(),
            staged: staged.clone(),
        },
        &Limits::default(),
        &BTreeMap::new(),
    )
    .unwrap();
    assert_eq!(
        retry_http.requested,
        ["2026-09-01", "2026-09-02"],
        "retry resumes the published cursor, including its boundary"
    );
    let published = crate::commit::decode_pointer(&store.objects[pointer_path].bytes).unwrap();
    assert_eq!(published.metadata_generations[key].published_id, 1);
    assert_eq!(
        published.metadata_generations[key].reservation.next_ordinal,
        4
    );
    assert_eq!(published.cursor_states[key].value, json!("2026-09-02"));
    assert!(published.active_run.is_none());
    assert_eq!(
        &published.streams[key].objects[..prefix_objects.len()],
        prefix_objects.as_slice()
    );
    assert_eq!(
        staged.borrow()[&prefix_objects[0].path],
        prefix_bytes,
        "previously published row bytes are immutable"
    );
    let all_rows = published.streams[key]
        .objects
        .iter()
        .flat_map(|object| {
            serde_json::from_slice::<Vec<Value>>(&staged.borrow()[&object.path]).unwrap()
        })
        .collect::<Vec<_>>();
    assert_eq!(all_rows.len(), 4);
    let all_ids = all_rows
        .iter()
        .map(|row| row["_runnel_raw_id"].as_str().unwrap())
        .collect::<BTreeSet<_>>();
    assert_eq!(
        all_ids.len(),
        4,
        "new retry rows must not restart at published ordinals zero and one"
    );
    assert_eq!(&all_rows[..2], prefix_rows.as_slice());
    for row in &all_rows[2..] {
        assert!(!prefix_ids.contains(row["_runnel_raw_id"].as_str().unwrap()));
        assert_eq!(row["_runnel_extracted_at"], extracted_at.to_rfc3339());
        let meta: Value =
            serde_json::from_str(row["_runnel_metadata_json"].as_str().unwrap()).unwrap();
        assert_eq!(meta["run_id"], "checkpoint-retry");
        assert!(meta.get("attempt_id").is_none() && meta.get("runnel").is_none());
    }
}

/// A port that reads its bodies as they arrive, so a page is mapped in batches of the plan's size.
struct StreamingMetadataHttp(MetadataHttp);
impl HttpPort for StreamingMetadataHttp {
    fn send(
        &mut self,
        request: &HttpRequest,
        bytes: usize,
        timeout: Duration,
    ) -> Result<HttpResponse> {
        self.0.send(request, bytes, timeout)
    }
    fn send_streaming(
        &mut self,
        request: &HttpRequest,
        bytes: usize,
        timeout: Duration,
    ) -> Result<crate::execution::HttpStreamResponse> {
        self.send(request, bytes, timeout)
            .map(crate::execution::HttpStreamResponse::buffered)
    }
    fn streams_bodies(&self) -> bool {
        true
    }
}

/// The control store is a network round trip in a process. A run maps its records in batches (a
/// thousand records, or a megabyte, whichever comes first), so a read of the commit pointer per
/// batch ties the speed of a run of wide records to the store's latency: 7,000 reads for 50,000
/// records of 2 KB of tiny objects, which took 20 s of idle waiting per 3,000 records on the
/// Linux gate. The pointer is read once for a stream and again after the lease renews.
#[test]
fn the_pointer_is_not_read_again_for_each_batch_of_a_stream() {
    fn pointer_reads(batch_records: usize) -> usize {
        let mut plan = metadata_plan(false);
        plan.set_resources(ResourceLimits {
            batch_records,
            ..ResourceLimits::default()
        })
        .unwrap();
        let started = parse_datetime("2026-10-01T12:00:00+02:00").unwrap();
        let time = Rc::new(Cell::new(started));
        let rows = Rc::new(std::cell::RefCell::new(Vec::new()));
        let mut store = CommitStore::default();
        let items: Vec<Value> = (0..120).map(|id| json!({"id": id})).collect();
        plan.execute_and_commit_selected_streams(
            &mut store,
            "test",
            "run".into(),
            "attempt".into(),
            "worker",
            crate::commit::LeasePolicy::new(
                Duration::from_secs(60),
                Duration::from_secs(5),
                Duration::from_secs(1),
                Duration::from_secs(30),
                Duration::from_secs(5),
            )
            .unwrap(),
            &NeverCancelled,
            &mut StreamingMetadataHttp(MetadataHttp {
                inner: Http::new(vec![(200, json!({ "items": items }))]),
                clock: time.clone(),
                at: started,
            }),
            &mut Secrets::default(),
            &mut MetadataClock(time.clone()),
            MetadataSink {
                run: "run".into(),
                rows: rows.clone(),
                clock: time,
                finished_at: started,
                fail: false,
            },
            &Limits::default(),
            &BTreeMap::new(),
        )
        .unwrap();
        assert_eq!(rows.borrow().len(), 120);
        store.pointer_reads
    }
    // 120 records in batches of 60 and in batches of 2: thirty times the batches.
    let few = pointer_reads(60);
    let many = pointer_reads(2);
    assert_eq!(
        few, many,
        "pointer reads must not grow with the number of batches"
    );
}
