use super::*;
use crate::commands::log::{LogLevel, enabled_at};
use runnel_core::execution::{InstanceLimits, ResourceLimits};
#[cfg(feature = "gcs")]
use runnel_runtime::progress;
#[cfg(feature = "gcs")]
use std::{cell::RefCell, rc::Rc};

fn assert_run_id(event: &serde_json::Value, name: &str) {
    let run_id = event["run_id"].as_str().unwrap_or_default();
    assert!(!run_id.is_empty(), "{name} carries no run_id: {event}");
}

fn lifecycle(state: &str, error_code: Option<&str>) -> serde_json::Value {
    run_lifecycle_event(
        "conn",
        "source-sha",
        "stream-sha",
        "run-1",
        "invocation-1",
        None,
        "run",
        state,
        error_code,
        None,
        None,
        None,
        None,
    )
}

/// A sink that accepts pages and discards them: the progress event needs only its inner sink.
#[cfg(feature = "gcs")]
struct Discard;

#[cfg(feature = "gcs")]
impl runnel_core::execution::RecordSink for Discard {
    fn page(
        &mut self,
        _: usize,
        _: &[serde_json::Value],
    ) -> Result<(), runnel_core::execution::ExecutionError> {
        Ok(())
    }
}

/// One progress event of a stream, reported by a window boundary.
#[cfg(feature = "gcs")]
fn progress_event(run_id: &str) -> serde_json::Value {
    let events = Rc::new(RefCell::new(Vec::new()));
    let captured = Rc::clone(&events);
    let mut sink = progress::ProgressSink::new(
        Discard,
        run_id,
        "conn",
        [(3, "[null,\"items\"]")],
        Box::new(move |event| captured.borrow_mut().push(event)),
    );
    runnel_core::execution::RecordSink::windows_remaining(&mut sink, 3);
    let events = events.borrow();
    assert_eq!(events.len(), 1, "one progress event per window boundary");
    events[0].clone()
}

#[test]
fn every_run_scoped_event_carries_run_id() {
    assert_run_id(&lifecycle("succeeded", None), "runnel_run_lifecycle");
    assert_run_id(
        &crate::commands::telemetry::partition_retry_event(
            "run-1",
            "conn",
            "[null,\"memos\"]",
            &runnel_core::partition_retry::PartitionRetryReport::default(),
        ),
        "runnel_partition_retries",
    );
    assert_run_id(
        &crate::commands::quality::event(
            "run-1",
            "conn",
            &runnel_core::quality::QualityReport::default(),
        ),
        "runnel_quality_checks",
    );
    let mut undeclared = runnel_core::schema_drift::UndeclaredFields::default();
    undeclared.observe(0, ["extra"]);
    assert_run_id(
        &crate::commands::telemetry::schema_undeclared_event(
            "run-1",
            "conn",
            &undeclared
                .diagnostic("memos", runnel_core::schema_drift::UndeclaredPolicy::Warn)
                .expect("a field was observed"),
        ),
        "runnel_schema_undeclared",
    );
    assert_run_id(
        &crate::commands::telemetry::schema_coerced_event("run-1", "conn", "memos", 3),
        "runnel_schema_coerced",
    );
    assert_run_id(
        &crate::commands::telemetry::stream_definition_changed_event(
            "run-1",
            "conn",
            &runnel_core::commit::identity_change::DefinitionChange {
                stream: "memos".to_owned(),
                previous_version: "1".to_owned(),
                current_version: "2".to_owned(),
                previous_digest: "aaaaaaaaaaaa".to_owned(),
                current_digest: "bbbbbbbbbbbb".to_owned(),
                cursor: "unchanged",
                changed_parts: Vec::new(),
            },
        ),
        "runnel_stream_definition_changed",
    );
    assert_run_id(
        &crate::commands::schema_validation::event(
            "run-1",
            "conn",
            "[null,\"items\"]",
            &runnel_core::execution::SchemaValidation::default(),
        ),
        "runnel_schema_validation",
    );
    assert_run_id(
        &run_resources_event("run-1", None, ResourceLimits::default()),
        "runnel_run_resources",
    );
    #[cfg(feature = "gcs")]
    assert_run_id(&progress_event("run-1"), "runnel_run_progress");
}

/// A run a budget stopped reports which limit it was, under the registered budget code, with
/// the settings that change it: its outcome code is `execution_failed` whatever stopped it.
#[cfg(feature = "gcs")]
#[test]
fn a_budget_refusal_is_an_error_event_naming_the_limit_and_its_settings() {
    use runnel_core::execution::{BudgetLimit, BudgetRefusal, RecordSink};
    let events = Rc::new(RefCell::new(Vec::new()));
    let captured = Rc::clone(&events);
    let mut sink = progress::ProgressSink::new(
        Discard,
        "run-1",
        "conn",
        [(3, "[null,\"items\"]")],
        Box::new(move |event| captured.borrow_mut().push(event)),
    );
    sink.budget_refused(
        3,
        &BudgetRefusal {
            limit: BudgetLimit::Memory,
            memory_limit_bytes: 134_217_728,
            memory_held_bytes: 100_000_000,
            memory_peak_bytes: 120_000_000,
            batch_bytes: 1_048_576,
            record_bytes: 8_388_608,
            page_size: Some(1000),
            records: 5000,
            pages: 5,
            requests: 6,
        },
    );
    let events = events.borrow();
    let [event] = events.as_slice() else {
        panic!("one event: {events:?}");
    };
    assert_eq!(event["severity"], "ERROR");
    assert_eq!(event["message"], "runnel_run_budget_refused");
    assert_eq!(event["code"], "RNL-RUN-BUDGET");
    assert_eq!(event["run_id"], "run-1");
    assert_eq!(event["limit"], "memory");
    assert_eq!(event["page_size"], 1000);
    assert_eq!(event["memory_limit_bytes"], 134_217_728);
    assert_eq!(event["record_bytes"], 8_388_608);
    assert_eq!(event["stream_index"], 3);
    assert!(
        event["remedy"]
            .as_str()
            .unwrap()
            .contains("--memory-limit-bytes")
    );
    assert!(event["stream_sha256"].is_string());
}

/// A stream that evicted cursor entries, or whose cursor state does not fit its bound, says so in
/// its own event: the closed fields are top-level keys of the line that is printed.
#[cfg(feature = "gcs")]
#[test]
fn evicted_and_unfit_cursor_states_are_events_with_their_fields_at_the_top_level() {
    use runnel_core::execution::{PartitionEvictions, RecordSink};
    let events = Rc::new(RefCell::new(Vec::new()));
    let captured = Rc::clone(&events);
    let mut sink = progress::ProgressSink::new(
        Discard,
        "run-1",
        "conn",
        [(3, "[null,\"items\"]")],
        Box::new(move |event| captured.borrow_mut().push(event)),
    )
    .with_stream_context([(3, "items".to_owned(), "path".to_owned(), "raw".to_owned())]);
    sink.partition_state_evictions(
        3,
        PartitionEvictions {
            unresolved: 5,
            oldest: 2,
            state_bytes: 60_000,
        },
    );
    // A stream that evicted nothing reports nothing.
    sink.partition_state_evictions(3, PartitionEvictions::default());
    sink.partition_state_budget_exceeded(3, 70_000, 65_536);
    let events = events.borrow();
    assert_eq!(events.len(), 2, "one event each: {events:?}");

    let evicted = runnel_runtime::log::format_event(&events[0]);
    assert_eq!(evicted["event"], "runnel_partition_states_evicted");
    assert_eq!(evicted["severity"], "WARNING");
    assert_eq!(evicted["run_id"], "run-1");
    assert_eq!(evicted["pipeline_id"], "conn");
    assert_eq!(evicted["stream"], "items");
    assert_eq!(evicted["unresolved"], 5);
    assert_eq!(evicted["oldest"], 2);
    assert_eq!(evicted["state_bytes"], 60_000);
    assert_eq!(
        evicted["limit_bytes"],
        runnel_core::commit::MAX_CURSOR_STATE_BYTES
    );
    // The event says unresolved entries can drop a cursor the run needs, and what to do.
    let warning = evicted["warning"].as_str().unwrap();
    assert!(warning.contains("Evicting unresolved entries can drop a cursor"));
    assert!(warning.contains("incremental.step"));

    let exceeded = runnel_runtime::log::format_event(&events[1]);
    assert_eq!(exceeded["event"], "runnel_partition_state_budget_exceeded");
    assert_eq!(exceeded["severity"], "ERROR");
    assert_eq!(exceeded["pipeline_id"], "conn");
    assert_eq!(exceeded["stream"], "items");
    assert_eq!(exceeded["state_bytes"], 70_000);
    assert_eq!(exceeded["limit_bytes"], 65_536);
}

/// A response an `IGNORE` rule dropped is an event with its closed fields at the top level of the
/// line, the first page and a later one apart, and a count of nothing reports nothing.
#[cfg(feature = "gcs")]
#[test]
fn ignored_responses_are_events_with_their_fields_at_the_top_level() {
    use runnel_core::execution::RecordSink;
    let events = Rc::new(RefCell::new(Vec::new()));
    let captured = Rc::clone(&events);
    let mut sink = progress::ProgressSink::new(
        Discard,
        "run-1",
        "conn",
        [(3, "[null,\"items\"]")],
        Box::new(move |event| captured.borrow_mut().push(event)),
    )
    .with_stream_context([(3, "items".to_owned(), "path".to_owned(), "raw".to_owned())]);
    sink.response_ignored(3, "4xx", true, 12);
    sink.response_ignored(3, "4xx", true, 0);
    sink.response_ignored(3, "5xx", false, 1);
    let events = events.borrow();
    assert_eq!(events.len(), 2, "one event each: {events:?}");
    assert_run_id(&events[0], "runnel_response_ignored");
    let first = runnel_runtime::log::format_event(&events[0]);
    assert_eq!(first["event"], "runnel_response_ignored");
    assert_eq!(first["severity"], "WARNING");
    assert_eq!(first["pipeline_id"], "conn");
    assert_eq!(first["stream"], "items");
    assert_eq!(first["status_class"], "4xx");
    assert_eq!(first["position"], "first_page");
    assert_eq!(first["count"], 12);
    let later = runnel_runtime::log::format_event(&events[1]);
    assert_eq!(later["status_class"], "5xx");
    assert_eq!(later["position"], "later_page");
    assert_eq!(later["count"], 1);
    assert!(
        later["warning"]
            .as_str()
            .unwrap()
            .contains("RNL-EXECUTION-INCOMPLETE-PAGINATION")
    );
}

#[test]
fn at_error_level_a_successful_run_is_silent_and_a_failed_run_is_kept() {
    let succeeded = lifecycle("succeeded", None);
    let failed = lifecycle("failed", Some("execution_failed"));
    let severity = |event: &serde_json::Value| event["severity"].as_str().unwrap().to_owned();
    assert_eq!(severity(&succeeded), "INFO");
    assert_eq!(severity(&failed), "ERROR");
    assert!(!enabled_at(LogLevel::Error, &severity(&succeeded)));
    assert!(enabled_at(LogLevel::Error, &severity(&failed)));
    assert!(enabled_at(LogLevel::Info, &severity(&succeeded)));
    assert!(!enabled_at(LogLevel::Info, "DEBUG"));
}

#[test]
fn run_resources_event_names_the_envelope_at_debug() {
    let event = run_resources_event(
        "run-1",
        Some(InstanceLimits {
            memory_bytes: 1 << 30,
            cpus: 2,
        }),
        ResourceLimits {
            memory_bytes: 256 << 20,
            batch_records: 1000,
            batch_bytes: 1 << 20,
            record_bytes: 8 << 20,
            parent_cache_bytes: 256 << 20,
        },
    );
    assert_eq!(event["severity"], "DEBUG");
    assert_eq!(event["message"], "runnel_run_resources");
    assert_eq!(event["instance_memory_bytes"], 1u64 << 30);
    assert_eq!(event["run_memory_bytes"], 256u64 << 20);
    assert_eq!(event["batch_bytes"], 1u64 << 20);
    assert_eq!(event["record_bytes"], 8u64 << 20);
    assert_eq!(event["parent_cache_bytes"], 256u64 << 20);
    let unknown = run_resources_event("run-1", None, ResourceLimits::default());
    assert!(unknown["instance_memory_bytes"].is_null());
}

#[test]
fn failed_lifecycle_event_carries_component_step_and_diagnostic_without_values() {
    let failed = lifecycle("failed", Some("execution_failed"));
    assert_eq!(failed["component"], "run");
    assert_eq!(failed["step"], "unrecorded");
    assert_eq!(failed["diagnostic"], "execution_failed");

    let noted = runnel_core::sources::failure::StepFailure {
        component: "api",
        step: "file_land",
        code: "RNL-RUN-BUDGET".to_owned(),
        reason: None,
        file_key: None,
        storage_class: None,
        worker_errors: 0,
        record: None,
    };
    let with_step = run_lifecycle_event(
        "conn",
        "source-sha",
        "stream-sha",
        "run-1",
        "invocation-1",
        None,
        "run",
        "failed",
        Some("execution_failed"),
        None,
        None,
        None,
        Some(&noted),
    );
    assert_eq!(with_step["component"], "api");
    assert_eq!(with_step["step"], "file_land");
    assert_eq!(with_step["diagnostic"], "RNL-RUN-BUDGET");
}

#[test]
fn run_terminal_event_emits_counts_duration_and_transport_kind() {
    use runnel_runtime::result::{RunTerminalEvent, run_terminal_event};

    let ok = run_terminal_event(
        "conn",
        "source-sha",
        &RunTerminalEvent {
            run_id: "run-1",
            invocation_id: "inv-1",
            committed_attempt_id: Some("att-1"),
            state: "succeeded",
            reused: false,
            idle: false,
            streams_selected: 3,
            records: 150,
            output_objects: 2,
            duration_ms: 912,
            error_code: None,
            http_error: None,
            execution_failure: None,
            step_failure: None,
            history_error: None,
            execution_reference: None,
            published: None,
        },
    );
    assert_eq!(ok["severity"], "INFO");
    assert_eq!(ok["message"], "runnel_run_terminal");
    assert_eq!(ok["streams_selected"], 3);
    assert_eq!(ok["records"], 150);
    assert_eq!(ok["output_objects"], 2);
    assert_eq!(ok["duration_ms"], 912);
    assert!(ok.get("transport_kind").is_none());

    let noted = runnel_core::sources::failure::StepFailure {
        component: "http",
        step: "fetch",
        code: "RNL-SOURCE-HTTP".to_owned(),
        reason: None,
        file_key: None,
        storage_class: None,
        worker_errors: 0,
        record: None,
    };
    let failed = run_terminal_event(
        "conn",
        "source-sha",
        &RunTerminalEvent {
            run_id: "run-2",
            invocation_id: "inv-2",
            committed_attempt_id: None,
            state: "failed",
            reused: false,
            idle: false,
            streams_selected: 1,
            records: 0,
            output_objects: 0,
            duration_ms: 45,
            error_code: Some("execution_failed"),
            http_error: None,
            execution_failure: None,
            step_failure: Some(&noted),
            history_error: None,
            execution_reference: None,
            published: None,
        },
    );
    assert_eq!(failed["severity"], "ERROR");
    assert_eq!(failed["transport_kind"], "transport");
    assert_eq!(failed["component"], "http");
    assert_eq!(failed["step"], "fetch");
    assert_eq!(failed["diagnostic"], "RNL-SOURCE-HTTP");
}

fn failed_terminal(
    noted: Option<&runnel_core::sources::failure::StepFailure>,
) -> serde_json::Value {
    use runnel_runtime::result::{RunTerminalEvent, run_terminal_event};

    run_terminal_event(
        "conn",
        "source-sha",
        &RunTerminalEvent {
            run_id: "run-3",
            invocation_id: "inv-3",
            committed_attempt_id: None,
            state: "failed",
            reused: false,
            idle: false,
            streams_selected: 1,
            records: 0,
            output_objects: 0,
            duration_ms: 31_000,
            error_code: Some("execution_failed"),
            http_error: None,
            execution_failure: None,
            step_failure: noted,
            history_error: None,
            execution_reference: None,
            published: None,
        },
    )
}

fn landing_failure(
    reason: Option<&'static str>,
    file_key: Option<&str>,
) -> runnel_core::sources::failure::StepFailure {
    runnel_core::sources::failure::StepFailure {
        component: "sink",
        step: "file_land",
        code: "RNL-FILES-WRITE-FAILED".to_owned(),
        reason,
        file_key: file_key.map(str::to_owned),
        storage_class: None,
        worker_errors: 0,
        record: None,
    }
}

#[test]
fn a_failed_landing_names_its_reason_and_its_file_in_the_terminal_event() {
    let noted = landing_failure(Some("sink_deadline"), Some("c1/r1.opus"));
    let failed = failed_terminal(Some(&noted));
    assert_eq!(failed["diagnostic"], "RNL-FILES-WRITE-FAILED");
    assert_eq!(failed["step"], "file_land");
    assert_eq!(failed["transport_kind"], "sink");
    assert_eq!(failed["reason"], "sink_deadline");
    assert_eq!(failed["file_key"], "c1/r1.opus");
}

#[test]
fn a_failed_landing_names_its_reason_and_its_file_in_the_lifecycle_event() {
    let noted = landing_failure(Some("sink_storage"), Some("c1/r1.opus"));
    let failed = run_lifecycle_event(
        "conn",
        "source-sha",
        "stream-sha",
        "run-1",
        "invocation-1",
        None,
        "run",
        "failed",
        Some("execution_failed"),
        None,
        None,
        None,
        Some(&noted),
    );
    assert_eq!(failed["reason"], "sink_storage");
    assert_eq!(failed["file_key"], "c1/r1.opus");
    // Another failure, and a run that did not fail, carry neither field.
    assert!(
        lifecycle("failed", Some("execution_failed"))
            .get("reason")
            .is_none()
    );
    assert!(lifecycle("succeeded", None).get("file_key").is_none());
}

#[test]
fn a_terminal_event_without_a_landing_fault_carries_neither_field() {
    for noted in [None, Some(landing_failure(None, None))] {
        let failed = failed_terminal(noted.as_ref());
        assert!(failed.get("reason").is_none(), "{failed}");
        assert!(failed.get("file_key").is_none(), "{failed}");
    }
}

#[test]
fn a_key_that_is_not_short_printable_ascii_is_left_out_of_the_terminal_event() {
    for key in [
        "c1/line\nbreak.opus".to_owned(),
        "c1/nul\0.opus".to_owned(),
        "c1/m\u{e9}mo.opus".to_owned(),
        "a".repeat(257),
        String::new(),
    ] {
        let noted = landing_failure(Some("sink_storage"), Some(&key));
        let failed = failed_terminal(Some(&noted));
        assert!(failed.get("file_key").is_none(), "{key:?}");
        assert_eq!(failed["reason"], "sink_storage", "the reason stays");
    }
    // A key at the limit is kept whole.
    let long = "a".repeat(256);
    let noted = landing_failure(Some("sink_storage"), Some(&long));
    assert_eq!(failed_terminal(Some(&noted))["file_key"], long.as_str());
}

#[test]
fn a_reason_that_is_not_a_closed_token_is_left_out_of_the_terminal_event() {
    let noted = landing_failure(Some("https://canary.invalid/x?sig=1"), Some("c1/r1.opus"));
    let failed = failed_terminal(Some(&noted));
    assert!(failed.get("reason").is_none(), "{failed}");
    assert!(!failed.to_string().contains("canary"), "{failed}");
}

#[test]
fn a_failed_landing_names_the_class_of_the_answer_and_the_workers_that_failed() {
    let mut noted = landing_failure(Some("sink_storage"), Some("c1/r1.opus"));
    noted.storage_class = Some("rate_limited");
    noted.worker_errors = 3;
    let failed = failed_terminal(Some(&noted));
    assert_eq!(failed["storage_class"], "rate_limited");
    assert_eq!(failed["worker_errors"], 3);
    // Both are top-level keys of the line the logger prints, beside `reason` and `file_key`.
    let line = runnel_runtime::log::format_event(&failed);
    for (key, value) in [
        ("reason", serde_json::json!("sink_storage")),
        ("file_key", serde_json::json!("c1/r1.opus")),
        ("storage_class", serde_json::json!("rate_limited")),
        ("worker_errors", serde_json::json!(3)),
    ] {
        assert_eq!(line[key], value, "{key}");
    }
}

#[test]
fn a_terminal_event_leaves_out_a_class_that_is_not_a_token_and_a_count_of_zero() {
    let mut noted = landing_failure(Some("sink_storage"), Some("c1/r1.opus"));
    noted.storage_class = Some("https://canary.invalid/x?sig=1");
    let failed = failed_terminal(Some(&noted));
    assert!(failed.get("storage_class").is_none(), "{failed}");
    assert!(failed.get("worker_errors").is_none(), "{failed}");
    assert!(!failed.to_string().contains("canary"), "{failed}");
    let other = failed_terminal(Some(&landing_failure(None, None)));
    assert!(other.get("storage_class").is_none(), "{other}");
}

#[test]
fn a_refused_record_names_its_stream_field_and_ordinal_and_no_value() {
    let mut noted = landing_failure(None, None);
    noted.code = "RNL-MAPPING-INCOMPATIBLE".to_owned();
    noted.record = Some(runnel_core::sources::failure::RecordLocation {
        stream: "orders".to_owned(),
        field: "/items/0/id".to_owned(),
        ordinal: 41,
    });
    let failed = failed_terminal(Some(&noted));
    assert_eq!(failed["diagnostic"], "RNL-MAPPING-INCOMPATIBLE");
    assert_eq!(failed["stream"], "orders");
    assert_eq!(failed["field"], "/items/0/id");
    assert_eq!(failed["record_ordinal"], 41);
    // A refusal of the whole record has no field; any other failure has none of the three.
    noted.record.as_mut().expect("a record").field.clear();
    let whole = failed_terminal(Some(&noted));
    assert!(whole.get("field").is_none(), "{whole}");
    assert_eq!(whole["record_ordinal"], 41);
    let other = failed_terminal(Some(&landing_failure(None, None)));
    for key in ["stream", "field", "record_ordinal"] {
        assert!(other.get(key).is_none(), "{key}: {other}");
    }
}

#[test]
fn a_run_without_progress_writes_one_warning_event_for_each_stalled_stream() {
    let progress = runnel_core::run_progress::assess(
        0,
        &[
            runnel_core::run_progress::StreamFacts {
                name: "items".into(),
                incremental: true,
                cursor_advanced: false,
                reason: runnel_core::run_progress::Reason::SteppedWindow,
            },
            runnel_core::run_progress::StreamFacts {
                name: "children".into(),
                incremental: true,
                cursor_advanced: false,
                reason: runnel_core::run_progress::Reason::ParentWindow,
            },
            runnel_core::run_progress::StreamFacts {
                name: "quiet".into(),
                incremental: true,
                cursor_advanced: false,
                reason: runnel_core::run_progress::Reason::CaughtUp,
            },
        ],
    );
    let events = crate::commands::telemetry::no_progress_events("run-1", "conn", &progress);
    assert_eq!(events.len(), 2);
    for event in &events {
        assert_eq!(event["severity"], "WARNING");
        assert_eq!(event["message"], "runnel_run_no_progress");
        assert_eq!(event["code"], "RNL-RUN-NO-PROGRESS");
        assert_eq!(event["pipeline_id"], "conn");
        assert_run_id(event, "runnel_run_no_progress");
    }
    assert_eq!(events[0]["stream"], "items");
    assert_eq!(events[0]["reason"], "stepped_window");
    assert_eq!(events[1]["stream"], "children");
    assert_eq!(events[1]["reason"], "parent_window");
    // A run that moved something writes none.
    let moved = runnel_core::run_progress::assess(4, &[]);
    assert!(crate::commands::telemetry::no_progress_events("run-1", "conn", &moved).is_empty());
}
