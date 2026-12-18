//! Exercise the shared preparation through native coordinators and external writes.
use super::*;
use crate::commit::{CommitControlPort, CommitError, SourceSyncMode};
use std::cell::RefCell;

fn policy() -> crate::commit::LeasePolicy {
    crate::commit::LeasePolicy::new(
        Duration::from_secs(60),
        Duration::from_secs(5),
        Duration::from_secs(1),
        Duration::from_secs(30),
        Duration::from_secs(5),
    )
    .unwrap()
}

fn plan(incremental: bool, delegating: bool) -> ExecutionPlan {
    let base = super::control_metadata::metadata_plan(false);
    let (mut source, mut pipeline) = documents();
    let mut full = stream("items");
    full["cursor_sync"] = json!({
        "type":"DatetimeCursor", "cursor_field":"date",
        "datetime_format":"%Y-%m-%d", "start_datetime":"2026-09-01",
        "start_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"start"}
    });
    source["streams"][0] = if delegating {
        let mut delta = full.clone();
        delta["reader"]["request"]["path"] = json!("delta");
        json!({"type":"StateSwitchStream", "name":"items", "full_refresh_stream":full,
            "incremental_stream":delta, "api_retention_period":"P7D"})
    } else {
        full
    };
    pipeline["streams"][0]["sync_mode"] = json!(if incremental {
        "incremental"
    } else {
        "full_refresh"
    });
    let mut plan = compile_with_mapper(
        &source,
        &pipeline,
        base.mapper_of(0).cloned(),
        base.destination.clone(),
    )
    .unwrap();
    plan.set_cursor_identity(crate::commit::CursorIdentity {
        manifest_version: "preparation-test".into(),
        manifest_sha256: "a".repeat(64),
        cursor_definition_sha256: "b".repeat(64),
        cursor_meaning: None,
        accepts: None,
    });
    plan
}

#[derive(Clone)]
struct PreparedSink {
    run: String,
    rows: Rc<RefCell<Vec<Value>>>,
}
impl RecordSink for PreparedSink {
    fn page(&mut self, _: usize, records: &[Value]) -> Result<()> {
        self.rows.borrow_mut().extend_from_slice(records);
        Ok(())
    }
}
impl CompletingRecordSink for PreparedSink {
    fn finish(self) -> Result<Vec<crate::commit::ObjectRef>> {
        Ok(vec![crate::commit::ObjectRef {
            path: format!("staging/test/{}/attempt/stream-00000/part.avro", self.run),
            generation: 1,
            sha256: "a".repeat(64),
            bytes: 64,
            records: self.rows.borrow().len() as u64,
        }])
    }
}
impl DestinationRecordSink for PreparedSink {
    type Input = Self;
    fn finish_selected(self, _: &BTreeMap<usize, crate::commit::CursorCheckpoint>) -> Result<Self> {
        Ok(self)
    }
}

fn pointer(store: &CommitStore) -> crate::commit::CommitPointer {
    crate::commit::decode_pointer(&store.objects["pipelines/test/commit-pointer.json"].bytes)
        .unwrap()
}

fn native_run(
    plan: &ExecutionPlan,
    store: &mut impl CommitControlPort,
    run: &str,
    date: &str,
) -> (CommittedExecution, Vec<Value>) {
    let rows = Rc::new(RefCell::new(Vec::new()));
    let result = plan
        .execute_and_commit_selected_streams(
            store,
            "test",
            run.into(),
            "attempt".into(),
            "worker",
            policy(),
            &NeverCancelled,
            &mut Http::new(vec![(200, json!({"items":[{"id":1,"date":date}]}))]),
            &mut Secrets::default(),
            &mut Time::default(),
            PreparedSink {
                run: run.into(),
                rows: rows.clone(),
            },
            &Limits::default(),
            &BTreeMap::new(),
        )
        .unwrap();
    let captured = rows.borrow().clone();
    (result, captured)
}

#[test]
fn delegating_fallback_keeps_the_configured_incremental_generation_policy() {
    let mut store = CommitStore::default();
    native_run(&plan(false, false), &mut store, "snapshot", "2026-09-01");
    for (run, date, branch) in [
        ("missing-state", "2026-09-10", "full_refresh"),
        ("expired-state", "2026-09-26", "full_refresh"),
        ("recent-state", "2026-09-27", "incremental"),
    ] {
        let plan = plan(true, true);
        assert_eq!(
            plan.selected_stream_descriptors()[0].source_mode,
            SourceSyncMode::Incremental
        );
        let (result, rows) = native_run(&plan, &mut store, run, date);
        assert_eq!(result.outcome.report.state_delegations[&0], branch);
        assert_eq!(rows[0]["_runnel_generation_id"], 1);
        let state = pointer(&store);
        let key = &plan.selected_stream_keys()[0];
        assert_eq!(state.metadata_generations[key].published_id, 1);
        assert_eq!(state.cursor_states[key].value, json!(date));
    }
}

#[derive(Default)]
struct ReservationStore {
    inner: CommitStore,
    fail_allocation: bool,
    fail_reservation: bool,
    lose_responses: bool,
    reservation_pending: bool,
}
impl CommitControlPort for ReservationStore {
    fn read(
        &mut self,
        path: &str,
        timeout: Duration,
    ) -> std::result::Result<Option<crate::commit::VersionedObject>, CommitError> {
        self.inner.read(path, timeout)
    }
    fn create_immutable(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> std::result::Result<u64, CommitError> {
        if path.contains("/record-metadata/") {
            if self.fail_allocation {
                return Err(CommitError::StoreFailure);
            }
            self.reservation_pending = true;
            let result = self.inner.create_immutable(path, bytes, timeout);
            if self.lose_responses {
                return Err(CommitError::StoreFailure);
            }
            return result;
        }
        self.inner.create_immutable(path, bytes, timeout)
    }
    fn compare_and_swap(
        &mut self,
        path: &str,
        expected: Option<u64>,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> std::result::Result<crate::commit::CasResult, CommitError> {
        if std::mem::take(&mut self.reservation_pending) {
            if self.fail_reservation {
                return Err(CommitError::StoreFailure);
            }
            let result = self.inner.compare_and_swap(path, expected, bytes, timeout);
            if self.lose_responses {
                return Err(CommitError::StoreFailure);
            }
            return result;
        }
        self.inner.compare_and_swap(path, expected, bytes, timeout)
    }
    fn verify_output(
        &mut self,
        object: &crate::commit::ObjectRef,
        timeout: Duration,
    ) -> std::result::Result<(), CommitError> {
        self.inner.verify_output(object, timeout)
    }
}

#[test]
fn reservation_failure_in_both_native_coordinators_keeps_visible_data_and_cursor() {
    for registered in [false, true] {
        for allocation in [false, true] {
            let plan = plan(true, false);
            let mut store = ReservationStore::default();
            native_run(&plan, &mut store, "initial", "2026-09-26");
            let before = pointer(&store.inner);
            store.fail_allocation = allocation;
            store.fail_reservation = !allocation;
            // The commit coordinator reserves when the first record asks for its context, so
            // its source answers one record; the publishing coordinator reserves before reading.
            let mut http = Http::new(if registered {
                vec![]
            } else {
                vec![(200, json!({"items":[{"id":2,"date":"2026-09-27"}]}))]
            });
            let rows = Rc::new(RefCell::new(Vec::new()));
            let sink = PreparedSink {
                run: "failed".into(),
                rows: rows.clone(),
            };
            let error = if registered {
                plan.execute_and_publish_selected_streams(
                    &mut store,
                    "test",
                    "failed".into(),
                    "attempt".into(),
                    "worker",
                    policy(),
                    &NeverCancelled,
                    &mut http,
                    &mut Secrets::default(),
                    &mut Time::default(),
                    sink,
                    &Limits::default(),
                    &BTreeMap::new(),
                    |_, _, _| -> std::result::Result<(), CommittedExecutionError> {
                        panic!("preparation must prevent publication")
                    },
                )
                .unwrap_err()
            } else {
                match plan.execute_and_commit_selected_streams(
                    &mut store,
                    "test",
                    "failed".into(),
                    "attempt".into(),
                    "worker",
                    policy(),
                    &NeverCancelled,
                    &mut http,
                    &mut Secrets::default(),
                    &mut Time::default(),
                    sink,
                    &Limits::default(),
                    &BTreeMap::new(),
                ) {
                    Ok(_) => panic!("preparation must fail"),
                    Err(error) => error,
                }
            };
            if registered {
                assert_eq!(
                    error,
                    CommittedExecutionError::Commit(if allocation {
                        CommitError::StoreFailure
                    } else {
                        CommitError::ConcurrentModification
                    })
                );
                assert!(http.requests.is_empty());
            } else {
                assert!(
                    matches!(
                        &error,
                        CommittedExecutionError::Execution(error)
                            if matches!(error.primary_error(), ExecutionError::Lease)
                    ),
                    "{error:?}"
                );
                assert_eq!(http.requests.len(), 1);
            }
            assert!(rows.borrow().is_empty());
            let after = pointer(&store.inner);
            assert!(after.active_run.is_none());
            assert_eq!(after.streams, before.streams);
            assert_eq!(after.cursor_states, before.cursor_states);
            assert_eq!(after.metadata_generations, before.metadata_generations);
            let terminal: crate::commit::TerminalOutcome = serde_json::from_slice(
                &store.inner.objects[&after.terminal_outcomes.last().unwrap().path].bytes,
            )
            .unwrap();
            assert_eq!(
                terminal.safe_error_code.as_deref(),
                Some(if registered {
                    "commit_failed"
                } else {
                    "execution_failed"
                })
            );
        }
    }
}

#[test]
fn shared_preparation_reconciles_lost_allocation_and_cas_responses() {
    let plan = plan(false, false);
    let key = plan.selected_stream_keys()[0].clone();
    let mut store = ReservationStore {
        lose_responses: true,
        ..Default::default()
    };
    native_run(&plan, &mut store, "response-loss", "2026-09-26");
    let state = pointer(&store.inner);
    assert_eq!(state.metadata_generations[&key].published_id, 1);
    assert_eq!(
        store
            .inner
            .objects
            .keys()
            .filter(|path| path.contains("/record-metadata/"))
            .count(),
        1
    );
}

#[test]
fn shared_preparation_preserves_retry_identity_and_refuses_expired_or_fenced_owners() {
    let plan = plan(false, false);
    let key = plan.selected_stream_keys()[0].clone();
    let now = Time::default().now();
    let mut inputs = plan.manifest_inputs.clone();
    inputs.selected_stream_names = vec![key.clone()];
    let mut store = CommitStore::default();
    let (generation, fence) = crate::commit::claim_run_with_manifest_inputs(
        &mut store,
        "test",
        "retry",
        "attempt",
        "worker",
        now,
        policy(),
        policy().renewal_timeout,
        inputs.clone(),
    )
    .unwrap();
    let original = store.objects["pipelines/test/commit-pointer.json"].clone();
    let (unchanged, empty) = prepare_record_metadata(
        &mut store,
        "test",
        "retry",
        "attempt",
        "worker",
        fence,
        generation,
        now,
        policy().renewal_timeout,
        [],
    )
    .unwrap();
    assert!(empty.is_empty());
    assert_eq!(unchanged, generation);
    assert_eq!(
        store.objects["pipelines/test/commit-pointer.json"],
        original
    );
    for (stale_fence, time, error) in [
        (fence + 1, now, CommitError::FencedOwner),
        (
            fence,
            now + chrono::Duration::seconds(60),
            CommitError::LeaseExpired,
        ),
    ] {
        assert_eq!(
            prepare_record_metadata(
                &mut store,
                "test",
                "retry",
                "attempt",
                "worker",
                stale_fence,
                generation,
                time,
                policy().renewal_timeout,
                [(key.as_str(), SourceSyncMode::FullRefresh)],
            )
            .unwrap_err(),
            error
        );
        assert_eq!(
            store.objects["pipelines/test/commit-pointer.json"],
            original
        );
    }
    let (_, first) = prepare_record_metadata(
        &mut store,
        "test",
        "retry",
        "attempt",
        "worker",
        fence,
        generation,
        now,
        policy().renewal_timeout,
        [(key.as_str(), SourceSyncMode::FullRefresh)],
    )
    .unwrap();
    crate::commit::release_run_for_retry(
        &mut store,
        "test",
        "retry",
        "attempt",
        "worker",
        fence,
        now,
        policy().renewal_timeout,
    )
    .unwrap();
    let retry_at = now + chrono::Duration::seconds(1);
    let (generation, fence) = crate::commit::claim_run_with_manifest_inputs(
        &mut store,
        "test",
        "retry",
        "second-attempt",
        "worker",
        retry_at,
        policy(),
        policy().renewal_timeout,
        inputs,
    )
    .unwrap();
    let (_, retried) = prepare_record_metadata(
        &mut store,
        "test",
        "retry",
        "second-attempt",
        "worker",
        fence,
        generation,
        retry_at,
        policy().renewal_timeout,
        [(key.as_str(), SourceSyncMode::FullRefresh)],
    )
    .unwrap();
    assert_eq!(retried[&key].generation_id, first[&key].generation_id);
    assert_eq!(retried[&key].extracted_at, first[&key].extracted_at);
    assert_eq!(retried[&key].attempt_id, "second-attempt");
    let state = pointer(&store);
    assert_eq!(state.metadata_generations[&key].published_id, 0);
    assert!(state.streams.is_empty());
    assert!(state.cursor_states.is_empty());
}

#[cfg(feature = "otel")]
#[test]
fn the_destination_publication_runs_under_one_span_that_fails_with_the_commit_class() {
    use opentelemetry::global::BoxedTracer;
    use opentelemetry::trace::{Status, TraceContextExt, Tracer, TracerProvider};
    use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider};

    let exporter = InMemorySpanExporter::default();
    let provider = SdkTracerProvider::builder()
        .with_simple_exporter(exporter.clone())
        .build();
    let tracer = provider.tracer("publication-span-test");
    let context = opentelemetry::Context::new().with_span(tracer.start("run"));
    let parent = context.span().span_context().clone();
    let context = crate::telemetry::with_phase_tracer(context, BoxedTracer::new(Box::new(tracer)));
    let _guard = context.attach();

    for fail in [false, true] {
        let mut store = CommitStore::default();
        let result = plan(false, false).execute_and_publish_selected_streams(
            &mut store,
            "test",
            format!("publish-{fail}"),
            "attempt".into(),
            "worker",
            policy(),
            &NeverCancelled,
            &mut Http::new(vec![(200, json!({"items":[{"id":1,"date":"2026-09-01"}]}))]),
            &mut Secrets::default(),
            &mut Time::default(),
            PreparedSink {
                run: format!("publish-{fail}"),
                rows: Rc::new(RefCell::new(Vec::new())),
            },
            &Limits::default(),
            &BTreeMap::new(),
            |_, _, _| -> std::result::Result<(), CommittedExecutionError> {
                if fail {
                    Err(CommittedExecutionError::Commit(
                        CommitError::ConcurrentModification,
                    ))
                } else {
                    Ok(())
                }
            },
        );
        assert_eq!(result.is_err(), fail, "{result:?}");
    }
    let spans = exporter.get_finished_spans().unwrap();
    let publishes: Vec<_> = spans
        .iter()
        .filter(|span| span.name == "runnel.commit.publish")
        .collect();
    assert_eq!(publishes.len(), 2, "{spans:?}");
    for span in &publishes {
        assert_eq!(span.parent_span_id, parent.span_id());
    }
    assert_eq!(publishes[0].status, Status::Unset);
    assert!(publishes[0].attributes.is_empty());
    assert_eq!(publishes[1].status, Status::error(""));
    assert_eq!(
        publishes[1].attributes,
        [opentelemetry::KeyValue::new(
            "reason",
            "commit_concurrent_modification"
        )]
    );
}
