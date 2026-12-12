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
