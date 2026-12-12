use super::*;
use std::{cell::RefCell, rc::Rc};

/// A sink that stages one object per checkpoint.
struct Staging;

impl RecordSink for Staging {
    fn page(&mut self, _: usize, _: &[Value]) -> Result<(), ExecutionError> {
        Ok(())
    }

    fn take_checkpoint_objects(
        &mut self,
        _: usize,
    ) -> Result<Option<Vec<runnel_core::commit::ObjectRef>>, ExecutionError> {
        Ok(Some(Vec::new()))
    }
}

impl CompletingRecordSink for Staging {
    fn finish(self) -> Result<Vec<runnel_core::commit::ObjectRef>, ExecutionError> {
        Ok(Vec::new())
    }
}

/// A deduplicating run the destination refuses says so under the registered code, with the buffer
/// and the remedy, though its outcome code is `execution_failed`; any other failure is silent here.
#[test]
fn a_dedup_refusal_is_an_error_event_with_the_registered_code() {
    struct Refusing(ExecutionError);
    impl RecordSink for Refusing {
        fn page(&mut self, _: usize, _: &[Value]) -> Result<(), ExecutionError> {
            Err(self.0.clone())
        }
        fn destination_buffer_metrics(&self) -> runnel_core::execution::DestinationBufferMetrics {
            runnel_core::execution::DestinationBufferMetrics {
                buffered_bytes: 0,
                peak_buffered_bytes: 0,
                limit_bytes: 67_108_864,
            }
        }
    }
    for (error, code, expected) in [
        (
            ExecutionError::DedupBufferExceeded,
            "RNL-EXECUTION-DEDUP-BUFFER-EXCEEDED",
            true,
        ),
        (
            ExecutionError::DedupSpillCapExceeded,
            "RNL-EXECUTION-DEDUP-SPILL-CAP-EXCEEDED",
            true,
        ),
        (ExecutionError::Sink, "", false),
    ] {
        let events = Rc::new(RefCell::new(Vec::new()));
        let captured = Rc::clone(&events);
        let mut sink = ProgressSink::new(
            Refusing(error.clone()),
            "run-1",
            "conn",
            [(0, "[null,\"items\"]")],
            Box::new(move |event| captured.borrow_mut().push(event)),
        );
        assert_eq!(sink.page(0, &[]), Err(error));
        let events = events.borrow();
        if !expected {
            assert!(events.is_empty(), "{events:?}");
            continue;
        }
        let [event] = events.as_slice() else {
            panic!("one event: {events:?}");
        };
        assert_eq!(event["severity"], "ERROR");
        assert_eq!(event["message"], "runnel_run_dedup_refused");
        assert_eq!(event["code"], code);
        assert_eq!(event["dedup_buffer_limit_bytes"], 67_108_864);
        assert!(event["remedy"].as_str().unwrap().contains("DEDUP_SPILL_"));
        if code == "RNL-EXECUTION-DEDUP-BUFFER-EXCEEDED" {
            assert!(
                event["remedy"]
                    .as_str()
                    .unwrap()
                    .contains("RUNNEL_DEDUP_SPILL_DIR")
            );
        }
    }
}

#[test]
fn progress_wrapper_preserves_consuming_normal_and_compaction_metrics() {
    use runnel_core::execution::{DestinationBufferMetrics, SinkCompletion};
    struct Measured;
    impl RecordSink for Measured {
        fn page(&mut self, _: usize, _: &[Value]) -> Result<(), ExecutionError> {
            Ok(())
        }
    }
    impl CompletingRecordSink for Measured {
        fn finish(self) -> Result<Vec<runnel_core::commit::ObjectRef>, ExecutionError> {
            Ok(Vec::new())
        }
        fn finish_with_metrics(self) -> Result<SinkCompletion, ExecutionError> {
            Ok(SinkCompletion {
                objects: Vec::new(),
                buffer_metrics: DestinationBufferMetrics {
                    buffered_bytes: 0,
                    peak_buffered_bytes: 1234,
                    limit_bytes: 1000,
                },
                incremental: std::collections::BTreeMap::new(),
            })
        }
        fn finish_deduplicated_supervised_with_metrics(
            self,
            _: DeduplicationInput,
            _: &mut dyn DeduplicationProgress,
        ) -> Result<SinkCompletion, ExecutionError> {
            Ok(SinkCompletion {
                objects: Vec::new(),
                buffer_metrics: DestinationBufferMetrics {
                    buffered_bytes: 0,
                    peak_buffered_bytes: 5678,
                    limit_bytes: 5000,
                },
                incremental: std::collections::BTreeMap::new(),
            })
        }
    }
    struct Progress;
    impl DeduplicationProgress for Progress {
        fn checkpoint(&mut self) -> Result<(), ExecutionError> {
            Ok(())
        }
        fn bound_write_timeout(&mut self, timeout: Duration) -> Result<Duration, ExecutionError> {
            Ok(timeout)
        }
    }
    let make = || ProgressSink::new(Measured, "run", "conn", [], Box::new(|_| {}));
    assert_eq!(
        make()
            .finish_with_metrics()
            .unwrap()
            .buffer_metrics
            .peak_buffered_bytes,
        1234
    );
    let input = DeduplicationInput {
        committed_objects: BTreeMap::new(),
        primary_keys: BTreeMap::new(),
        cursors: BTreeMap::new(),
        max_records: 1,
        max_bytes: 1,
    };
    assert_eq!(
        make()
            .finish_deduplicated_supervised_with_metrics(input, &mut Progress)
            .unwrap()
            .buffer_metrics
            .peak_buffered_bytes,
        5678
    );
}

#[test]
fn a_stream_reports_its_counts_at_each_checkpoint_and_at_the_end() {
    let events = Rc::new(RefCell::new(Vec::new()));
    let captured = Rc::clone(&events);
    let mut sink = ProgressSink::new(
        Staging,
        "run-1",
        "conn",
        [(3, "[null,\"items\"]")],
        Box::new(move |event| captured.borrow_mut().push(event)),
    )
    .with_stream_context([(3, "items".into(), "source".into(), "raw_items".into())]);
    sink.page(3, &[Value::Null, Value::Null]).unwrap();
    sink.page(3, &[Value::Null]).unwrap();
    // Within the interval, pages alone do not report.
    assert!(events.borrow().is_empty());
    sink.take_checkpoint_objects(3).unwrap();
    assert!(events.borrow().is_empty());
    sink.checkpoint_published(3);
    sink.finish().unwrap();
    let events = events.borrow();
    assert_eq!(events.len(), 2);
    assert_eq!(events[0]["message"], "runnel_run_progress");
    assert_eq!(events[0]["run_id"], "run-1");
    assert_eq!(events[0]["records"], 3);
    assert_eq!(events[0]["pages"], 2);
    assert_eq!(events[0]["checkpoints"], 1);
    assert_eq!(
        events[0]["stream_sha256"],
        hex::encode(sha2::Sha256::digest(b"[null,\"items\"]"))
    );
    assert_eq!(events[0]["connection_id"], "conn");
    assert_eq!(events[0]["stream"], "items");
    assert_eq!(events[0]["raw_path"], "source");
    assert_eq!(events[0]["raw_name"], "raw_items");
    // The serialized stream key itself is not logged.
    assert!(!events[0].to_string().contains("[null"));
}

#[test]
fn an_admission_refusal_is_an_error_event_naming_destination_buffer() {
    use runnel_core::execution::AdmissionRefusal;
    let events = Rc::new(RefCell::new(Vec::new()));
    let captured = Rc::clone(&events);
    let mut sink = ProgressSink::new(
        Staging,
        "run-256",
        "conn",
        [(0, "[null,\"items\"]")],
        Box::new(move |event| captured.borrow_mut().push(event)),
    );
    sink.admission_refused(&AdmissionRefusal {
        memory_limit_bytes: 72 * 1024 * 1024,
        destination_buffer_bytes: 64 * 1024 * 1024,
        head_reserve_bytes: 18 * 1024 * 1024,
        batch_bytes: 1024 * 1024,
        record_bytes: 8 * 1024 * 1024,
    });
    let events = events.borrow();
    let [event] = events.as_slice() else {
        panic!("one event: {events:?}");
    };
    assert_eq!(event["severity"], "ERROR");
    assert_eq!(event["message"], "runnel_run_budget_refused");
    assert_eq!(event["code"], "RNL-RUN-BUDGET");
    assert_eq!(event["run_id"], "run-256");
    assert_eq!(event["limit"], "destination_buffer");
    assert_eq!(event["destination_buffer_bytes"], 64 * 1024 * 1024);
    assert_eq!(event["head_reserve_bytes"], 18 * 1024 * 1024);
    assert_eq!(event["required_memory_bytes"], 82 * 1024 * 1024);
    assert!(
        event["remedy"]
            .as_str()
            .unwrap()
            .contains("--memory-limit-bytes")
    );
}

#[test]
fn progress_reports_partition_bounds_file_counts_and_dedup_stream_correlation() {
    let events = Rc::new(RefCell::new(Vec::new()));
    let captured = Rc::clone(&events);
    let mut sink = ProgressSink::new(
        Staging,
        "run-obs",
        "conn-obs",
        [(2, "[null,\"memos\"]")],
        Box::new(move |event| captured.borrow_mut().push(event)),
    )
    .with_partitioned_streams([2]);
    sink.page(
        2,
        &[
            serde_json::json!({"_runnel_partition_date": "2026-09-01", "_runnel_file_status": "reused"}),
            serde_json::json!({"_runnel_partition_date": "2026-10-15", "_runnel_file_status": "stored"}),
            serde_json::json!({"_runnel_partition_date": "2026-10-15", "_runnel_file_status": "skipped"}),
        ],
    )
    .unwrap();
    sink.finish().unwrap();
    let events = events.borrow();
    assert_eq!(events[0]["dt_partition_count"], 2);
    assert_eq!(events[0]["dt_min"], "2026-09-01");
    assert_eq!(events[0]["dt_max"], "2026-10-15");
    assert_eq!(events[0]["files_reused"], 1);
    assert_eq!(events[0]["files_stored"], 1);
    assert_eq!(events[0]["files_skipped"], 1);
}

#[test]
fn owned_pages_are_forwarded_and_only_successes_count_toward_progress() {
    struct OwnedOnly;
    impl RecordSink for OwnedOnly {
        fn page(&mut self, _: usize, _: &[Value]) -> Result<(), ExecutionError> {
            panic!("expected an owned page")
        }

        fn owned_page(&mut self, _: usize, records: Vec<Value>) -> Result<(), ExecutionError> {
            if records.iter().any(Value::is_null) {
                return Err(ExecutionError::Sink);
            }
            Ok(())
        }
    }

    let mut sink = ProgressSink::new(OwnedOnly, "run", "conn", [], Box::new(|_| {}));
    sink.owned_page(0, vec![Value::Bool(true)]).unwrap();
    assert_eq!(
        sink.owned_page(0, vec![Value::Null]),
        Err(ExecutionError::Sink)
    );
    assert_eq!(sink.streams[&0].pages, 1);
    assert_eq!(sink.streams[&0].records, 1);
}
