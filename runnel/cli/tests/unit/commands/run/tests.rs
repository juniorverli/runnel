//! Run command tests. BigQuery and GCS run tests compile only with their
//! destination feature and `http` (every configuration needs it to validate);
//! the rest run in every build.
#![allow(dead_code, unused_imports)]
use super::*;
use chrono::DateTime;
use runnel_core::commit::{safe_commit_error, safe_execution_error};
#[cfg(all(feature = "http", any(feature = "gcs", feature = "bigquery")))]
use runnel_core::execution::Limits;
use runnel_core::execution::PipelineLimits;
use sha2::Digest;
use std::time::Duration;
#[cfg(all(feature = "gcs", feature = "http"))]
use {
    crate::commands::execute::mode,
    runnel_core::commit::{CommitControlPort, PriorRun, prior_terminal},
};
#[cfg(all(feature = "http", any(feature = "gcs", feature = "bigquery")))]
use {
    crate::tests::*,
    chrono::Utc,
    runnel_core::execution::{Clock, ExecutionError, HttpPort, HttpRequest, HttpResponse},
};
#[cfg(all(feature = "bigquery", feature = "http"))]
use {runnel_bigquery::run_bigquery_with_ports, std::sync::Arc};

#[cfg(all(feature = "gcs", feature = "http"))]
struct CancelOnCheck {
    checks: std::cell::Cell<usize>,
    cancel_at: usize,
}
#[cfg(all(feature = "gcs", feature = "http"))]
impl CancellationPort for CancelOnCheck {
    fn is_cancelled(&self) -> bool {
        let check = self.checks.get() + 1;
        self.checks.set(check);
        check >= self.cancel_at
    }
}

#[test]
fn idempotency_keys_are_validated_and_logical_ids_follow_pipeline_identity() {
    assert!(valid_idempotency_key("manual:2026-09-28"));
    assert!(!valid_idempotency_key(""));
    assert!(!valid_idempotency_key("contains space"));
    assert!(!valid_idempotency_key(&"x".repeat(129)));
    let first = logical_run_id("pipeline-a", "retry-1");
    assert_eq!(first, logical_run_id("pipeline-a", "retry-1"));
    assert_ne!(first, logical_run_id("pipeline-a", "retry-2"));
    assert_ne!(first, logical_run_id("pipeline-b", "retry-1"));
    assert!(Uuid::parse_str(&first).is_ok());
}

#[test]
fn a_run_chain_continues_only_while_each_run_succeeds_leaving_windows() {
    // The first run keeps the idempotency key's ID; the next ones derive theirs from it.
    assert_eq!(
        chained_run_id("pipeline-a", "backfill", 1),
        logical_run_id("pipeline-a", "backfill")
    );
    let second = chained_run_id("pipeline-a", "backfill", 2);
    assert_eq!(second, chained_run_id("pipeline-a", "backfill", 2));
    assert_ne!(second, chained_run_id("pipeline-a", "backfill", 1));
    assert_ne!(second, chained_run_id("pipeline-a", "backfill", 3));
    let manifest = |status, windows_remaining| runnel_core::commit::RunManifest {
        destination_buffer_peak_bytes: None,
        memory_estimate: None,
        continuation: Default::default(),
        source_schema_observations: Default::default(),
        schema_version: runnel_core::commit::POINTER_SCHEMA_VERSION,
        pipeline_id: "pipeline-a".into(),
        run_id: second.clone(),
        attempt_id: "attempt".into(),
        status,
        created_at: chrono::DateTime::UNIX_EPOCH,
        finished_at: chrono::DateTime::UNIX_EPOCH,
        configuration: Default::default(),
        counts: Default::default(),
        outputs: Vec::new(),
        external_outputs: Vec::new(),
        cursor_boundaries: Default::default(),
        safe_error_code: None,
        http_error: None,
        execution_failure: None,
        ended_by_expiry: false,
        windows_remaining,
        partition_states_evicted: 0,
        checkpoint_outputs: Vec::new(),
        dedup_deltas: false,
        idle: None,
        publication_warnings: Vec::new(),
        partition_retries: Default::default(),
        repair_stop: None,
        step_failure: None,
        transport_kind: None,
    };
    use runnel_core::commit::TerminalStatus::{Failed, Succeeded};
    assert!(runs_again(&manifest(Succeeded, true), 1, 3, false));
    assert!(runs_again(&manifest(Succeeded, true), 2, 3, false));
    // The chain's last run, a backfill done, a failed run, or a stop request end it.
    assert!(!runs_again(&manifest(Succeeded, true), 3, 3, false));
    assert!(!runs_again(&manifest(Succeeded, false), 1, 3, false));
    assert!(!runs_again(&manifest(Failed, true), 1, 3, false));
    assert!(!runs_again(&manifest(Succeeded, true), 1, 3, true));
}

#[test]
fn a_stored_failure_answers_with_its_registered_code() {
    let manifest = runnel_core::commit::RunManifest {
        destination_buffer_peak_bytes: None,
        memory_estimate: None,
        continuation: Default::default(),
        source_schema_observations: Default::default(),
        schema_version: runnel_core::commit::POINTER_SCHEMA_VERSION,
        pipeline_id: "pipeline-a".into(),
        run_id: "run-1".into(),
        attempt_id: "attempt-1".into(),
        status: runnel_core::commit::TerminalStatus::Failed,
        created_at: chrono::DateTime::UNIX_EPOCH,
        finished_at: chrono::DateTime::UNIX_EPOCH,
        configuration: Default::default(),
        counts: Default::default(),
        outputs: Vec::new(),
        external_outputs: Vec::new(),
        cursor_boundaries: Default::default(),
        safe_error_code: Some("RNL-SOURCE-HTTP".into()),
        http_error: None,
        execution_failure: None,
        ended_by_expiry: false,
        windows_remaining: false,
        partition_states_evicted: 0,
        checkpoint_outputs: Vec::new(),
        dedup_deltas: false,
        idle: None,
        publication_warnings: Vec::new(),
        partition_retries: Default::default(),
        repair_stop: None,
        step_failure: None,
        transport_kind: None,
    };
    let value = run_result_value(&manifest, true, Some("same-key"));
    assert_eq!(value["status"], "failed");
    assert_eq!(value["reused"], true);
    assert_eq!(value["code"], "RNL-SOURCE-HTTP");
    assert_eq!(value["error_code"], "RNL-SOURCE-HTTP");
}

#[test]
fn an_idle_run_answers_succeeded_and_idle_with_no_manifest() {
    let manifest = runnel_core::commit::RunManifest {
        destination_buffer_peak_bytes: None,
        memory_estimate: None,
        continuation: Default::default(),
        source_schema_observations: Default::default(),
        schema_version: runnel_core::commit::POINTER_SCHEMA_VERSION,
        pipeline_id: "pipeline-a".into(),
        run_id: Uuid::new_v4().to_string(),
        attempt_id: "attempt".into(),
        status: runnel_core::commit::TerminalStatus::Succeeded,
        created_at: chrono::DateTime::UNIX_EPOCH,
        finished_at: chrono::DateTime::UNIX_EPOCH,
        configuration: runnel_core::commit::ManifestInputs {
            destination_type: "gcs".into(),
            destination_bucket: "safe-bucket".into(),
            ..Default::default()
        },
        counts: Default::default(),
        outputs: Vec::new(),
        external_outputs: Vec::new(),
        cursor_boundaries: Default::default(),
        safe_error_code: None,
        http_error: None,
        execution_failure: None,
        ended_by_expiry: false,
        windows_remaining: false,
        partition_states_evicted: 0,
        checkpoint_outputs: Vec::new(),
        dedup_deltas: false,
        idle: Some(Default::default()),
        publication_warnings: Vec::new(),
        partition_retries: Default::default(),
        repair_stop: None,
        step_failure: None,
        transport_kind: None,
    };
    let value = run_result_value(&manifest, false, None);
    assert_eq!(value["status"], "succeeded");
    assert_eq!(value["idle"], true);
    assert_eq!(value["reused"], false);
    assert_eq!(value["run_record"], serde_json::Value::Null);
    assert_eq!(value["outputs"], serde_json::json!([]));
    // The flag is never stored: a stored manifest cannot carry it.
    assert!(!serde_json::to_string(&manifest).unwrap().contains("idle"));
    // Nothing was published for earlier runs: the answer and the event say only that it was idle.
    assert!(value.get("published").is_none());
    assert_eq!(idle_published(&manifest), None);
    // The idle run committed nothing, so its terminal lifecycle event names no committed attempt.
    assert_eq!(committed_attempt(&Ok((manifest.clone(), false))), None);
    let mut committed = manifest.clone();
    committed.idle = None;
    assert_eq!(committed_attempt(&Ok((committed, false))), Some("attempt"));
    // An idle run that published what earlier runs left pending says so, and stays idle.
    let mut caught_up = manifest.clone();
    caught_up.idle = Some(runnel_core::commit::IdleRun {
        newest_committed_run: Some("earlier".into()),
        table_snapshots: 1,
        events_published: 3,
    });
    let published = serde_json::json!({"iceberg_snapshots": 1, "events": 3});
    let value = run_result_value(&caught_up, false, None);
    assert_eq!(value["idle"], true);
    assert_eq!(value["published"], published);
    assert_eq!(idle_published(&caught_up), Some(published));
    // The chain stops on an idle run: it left no windows.
    assert!(!runs_again(&manifest, 1, 3, false));
    assert_eq!(
        runnel_core::commit::run_outcome_state(&Ok((manifest, false))),
        ("idle", None)
    );
}

#[test]
fn a_run_names_the_streams_that_answered_not_modified_and_an_idle_one_still_does() {
    // The streams are noted by the core, taken by `runnel run` and added to the result of a
    // succeeded run, which is idle when nothing else was read.
    let manifest = runnel_core::commit::RunManifest {
        destination_buffer_peak_bytes: None,
        memory_estimate: None,
        continuation: Default::default(),
        source_schema_observations: Default::default(),
        schema_version: runnel_core::commit::POINTER_SCHEMA_VERSION,
        pipeline_id: "pipeline-a".into(),
        run_id: Uuid::new_v4().to_string(),
        attempt_id: "attempt".into(),
        status: runnel_core::commit::TerminalStatus::Succeeded,
        created_at: chrono::DateTime::UNIX_EPOCH,
        finished_at: chrono::DateTime::UNIX_EPOCH,
        configuration: runnel_core::commit::ManifestInputs {
            destination_type: "gcs".into(),
            destination_bucket: "safe-bucket".into(),
            ..Default::default()
        },
        counts: Default::default(),
        outputs: Vec::new(),
        external_outputs: Vec::new(),
        cursor_boundaries: Default::default(),
        safe_error_code: None,
        http_error: None,
        execution_failure: None,
        ended_by_expiry: false,
        windows_remaining: false,
        partition_states_evicted: 0,
        checkpoint_outputs: Vec::new(),
        dedup_deltas: false,
        idle: Some(Default::default()),
        publication_warnings: Vec::new(),
        partition_retries: Default::default(),
        repair_stop: None,
        step_failure: None,
        transport_kind: None,
    };
    let streams = vec!["vehicle_positions".to_owned(), "alerts".to_owned()];
    let mut value = run_result_value(&manifest, false, None);
    assert!(value.get("not_modified").is_none());
    mark_not_modified(&mut value, &manifest, &streams);
    assert_eq!(value["idle"], true);
    assert_eq!(
        value["not_modified"],
        serde_json::json!(["vehicle_positions", "alerts"])
    );
    // No stream answered `304`: nothing is added.
    let mut value = run_result_value(&manifest, false, None);
    mark_not_modified(&mut value, &manifest, &[]);
    assert!(value.get("not_modified").is_none());
    // A run that did not succeed reports no stream as not modified.
    let mut failed = manifest.clone();
    failed.status = runnel_core::commit::TerminalStatus::Failed;
    let mut value = run_result_value(&failed, false, None);
    mark_not_modified(&mut value, &failed, &streams);
    assert!(value.get("not_modified").is_none());
}

#[test]
fn signal_cancellation_adapter_observes_the_installed_handler_callback() {
    cancellation::reset();
    assert!(!SignalCancellation.is_cancelled());
    cancellation::mark_cancelled();
    assert!(SignalCancellation.is_cancelled());
    cancellation::reset();
}

#[test]
fn cli_failure_projection_never_advertises_partial_outputs() {
    let mut manifest = runnel_core::commit::RunManifest {
        destination_buffer_peak_bytes: None,
        memory_estimate: None,
        continuation: Default::default(),
        source_schema_observations: Default::default(),
        schema_version: runnel_core::commit::POINTER_SCHEMA_VERSION,
        pipeline_id: "safe-pipeline".into(),
        run_id: Uuid::new_v4().to_string(),
        attempt_id: Uuid::new_v4().to_string(),
        status: runnel_core::commit::TerminalStatus::Failed,
        created_at: DateTime::from_timestamp(1_700_000_000, 0).unwrap(),
        finished_at: DateTime::from_timestamp(1_700_000_001, 0).unwrap(),
        configuration: runnel_core::commit::ManifestInputs {
            destination_bucket: "safe-bucket".into(),
            ..Default::default()
        },
        counts: Default::default(),
        outputs: vec![runnel_core::commit::ManifestOutput {
            stream: "items".into(),
            uri: "gs://safe-bucket/staging/private".into(),
            generation: 1,
            sha256: "a".repeat(64),
            bytes: 3,
            records: 1,
        }],
        external_outputs: Vec::new(),
        cursor_boundaries: Default::default(),
        safe_error_code: Some("execution_failed".into()),
        execution_failure: None,
        http_error: Some(runnel_core::execution::SourceHttpDiagnostic {
            status: Some(429),
            category: runnel_core::execution::SourceHttpFailureCategory::TransientError,
            action: runnel_core::execution::SourceHttpAction::RateLimited,
            attempts: 4,
            retry_exhausted: true,
            stop_reason: None,
            request_id: None,
        }),
        ended_by_expiry: false,
        windows_remaining: false,
        partition_states_evicted: 0,
        checkpoint_outputs: Vec::new(),
        dedup_deltas: false,
        idle: None,
        publication_warnings: Vec::new(),
        partition_retries: Default::default(),
        repair_stop: None,
        step_failure: None,
        transport_kind: None,
    };
    let value = run_result_value(&manifest, false, Some("generated-test-key"));
    assert_eq!(value["status"], "failed");
    assert_eq!(value["outputs"], serde_json::json!([]));
    assert_eq!(value["error_code"], "execution_failed");
    assert_eq!(value["http_error"]["status"], 429);
    assert_eq!(value["http_error"]["category"], "transient_error");
    assert_eq!(value["http_error"]["action"], "RATE_LIMITED");
    assert_eq!(value["http_error"]["attempts"], 4);
    assert_eq!(value["http_error"]["retry_exhausted"], true);
    assert_eq!(value["idempotency_key"], "generated-test-key");
    assert!(value.get("partition_states_evicted").is_none());
    assert!(value.get("partition_state_warning").is_none());
    assert!(value.get("destination_buffer_peak_bytes").is_none());
    manifest.destination_buffer_peak_bytes = Some(34_290);
    assert_eq!(
        run_result_value(&manifest, false, None)["destination_buffer_peak_bytes"],
        34_290
    );
    // The estimate is its own block, beside (never inside) the kernel's figure, and absent for a
    // run that has none (an older record, or a run that failed).
    assert!(value.get("memory_estimate").is_none());
    manifest.memory_estimate = Some(runnel_core::execution::MemoryMetrics {
        limit_bytes: 268_435_456,
        peak_bytes: 1_048_576,
        streamed_pages: 3,
        ..Default::default()
    });
    let with_estimate = run_result_value(&manifest, false, None);
    assert_eq!(with_estimate["memory_estimate"]["peak_bytes"], 1_048_576);
    assert_eq!(with_estimate["memory_estimate"]["limit_bytes"], 268_435_456);
    assert_eq!(with_estimate["memory_estimate"]["streamed_pages"], 3);
    assert!(with_estimate.get("process_peak_rss_kib").is_none());
    assert!(
        with_estimate["memory_estimate"]
            .as_object()
            .unwrap()
            .values()
            .all(serde_json::Value::is_u64),
        "counters only: nothing from the source can appear"
    );
    manifest.source_schema_observations.insert(
        "items".into(),
        runnel_core::execution::SourceSchemaObservation {
            examined: 5,
            matching: 3,
            mismatching: 2,
        },
    );
    assert_eq!(
        run_result_value(&manifest, false, None)["source_schema_observations"]["items"],
        serde_json::json!({"examined":5,"matching":3,"mismatching":2})
    );
    manifest.partition_states_evicted = 27;
    let warned = run_result_value(&manifest, true, Some("generated-test-key"));
    assert_eq!(warned["partition_states_evicted"], 27);
    assert_eq!(
        warned["partition_state_warning"],
        runnel_core::execution::PARTITION_STATE_EVICTION_WARNING
    );
    assert!(
        run_result_value(&manifest, false, None)
            .get("idempotency_key")
            .is_none()
    );
    // `partition_retry` counts, by stream key, only when a stream had something to report.
    assert!(
        run_result_value(&manifest, false, None)
            .get("partition_retries")
            .is_none()
    );
    manifest.partition_retries.insert(
        r#"[null,"memos"]"#.into(),
        runnel_core::partition_retry::PartitionRetryReport {
            retried: 2,
            landed_late: 1,
            pending: 1,
            dropped: [("retention".to_owned(), 1)].into(),
            ..Default::default()
        },
    );
    assert_eq!(
        run_result_value(&manifest, false, None)["partition_retries"][r#"[null,"memos"]"#],
        serde_json::json!({"retried": 2, "landed_late": 1, "owed": 0, "postponed": 0,
            "pending": 1, "dropped": {"retention": 1}})
    );
    assert_eq!(
        safe_commit_error(&runnel_core::commit::CommitError::InvalidPointer),
        "control_state_invalid"
    );
    assert_eq!(
        safe_commit_error(&runnel_core::commit::CommitError::StoreFailure),
        "storage_failed"
    );
    assert_eq!(
        safe_execution_error(&runnel_core::execution::CommittedExecutionError::Commit(
            runnel_core::commit::CommitError::FencedOwner
        )),
        "lease_lost"
    );
}

#[test]
fn lifecycle_logs_correlate_safe_run_fields_without_configuration_values() {
    let private_stream = "https://api.invalid/items?token=supersecret";
    let diagnostic = runnel_core::execution::SourceHttpDiagnostic {
        status: Some(401),
        category: runnel_core::execution::SourceHttpFailureCategory::ConfigError,
        action: runnel_core::execution::SourceHttpAction::Fail,
        attempts: 1,
        retry_exhausted: false,
        stop_reason: None,
        request_id: None,
    };
    let event = run_lifecycle_event(
        "orders-prod",
        &"a".repeat(64),
        &hex::encode(sha2::Sha256::digest(private_stream.as_bytes())),
        &Uuid::new_v4().to_string(),
        &Uuid::new_v4().to_string(),
        Some("attempt-1"),
        "run",
        "failed",
        Some("execution_failed"),
        Some("job:runnel-job/execution:runnel-job-abc"),
        Some(&diagnostic),
        None,
        None,
    );
    assert_eq!(event["http_error"], serde_json::json!(diagnostic));
    assert_eq!(event["severity"], "ERROR");
    assert_eq!(event["pipeline_id"], "orders-prod");
    assert_eq!(
        event["stream_sha256"],
        hex::encode(sha2::Sha256::digest(private_stream.as_bytes()))
    );
    assert_eq!(event["phase"], "run");
    assert_eq!(event["error_code"], "execution_failed");
    let serialized = event.to_string();
    assert!(!serialized.contains("https://"));
    assert!(!serialized.contains("supersecret"));
    assert!(!serialized.contains("authorization"));
    assert!(!serialized.contains("cursor"));
    assert!(!serialized.contains("secret-value"));
}

/// A failed terminal lifecycle event names its error kind, from the HTTP evidence when there is
/// some. Other events carry no error object.
#[test]
fn failed_lifecycle_events_name_their_stable_error_kind() {
    use runnel_core::execution::{
        SourceHttpAction, SourceHttpDiagnostic, SourceHttpFailureCategory,
    };
    let transient = SourceHttpFailureCategory::TransientError;
    let evidence = |status| SourceHttpDiagnostic {
        status,
        category: transient,
        action: SourceHttpAction::Retry,
        attempts: 1,
        retry_exhausted: true,
        stop_reason: None,
        request_id: None,
    };
    let event = |state, error_code, diagnostic: Option<&SourceHttpDiagnostic>| {
        run_lifecycle_event(
            "orders-prod",
            &"a".repeat(64),
            &"b".repeat(64),
            &Uuid::new_v4().to_string(),
            &Uuid::new_v4().to_string(),
            None,
            "run",
            state,
            error_code,
            None,
            diagnostic,
            None,
            None,
        )
    };
    for (status, kind) in [
        (Some(401), "auth"),
        (Some(403), "permission"),
        (Some(404), "not_found"),
        (Some(429), "rate_limited"),
        (Some(503), "server"),
        (Some(400), "rejected"),
        (Some(302), "redirect"),
        (None, "transport"),
    ] {
        let diagnostic = evidence(status);
        let failed = event("failed", Some("execution_failed"), Some(&diagnostic));
        assert_eq!(
            failed["error"],
            serde_json::json!({"kind": kind}),
            "{status:?}"
        );
    }
    let without_evidence = event("failed", Some("execution_failed"), None);
    assert_eq!(
        without_evidence["error"],
        serde_json::json!({"kind": "other"})
    );
    assert!(
        event("cancelled", Some("cancelled"), None)
            .get("error")
            .is_none()
    );
    assert!(event("succeeded", None, None).get("error").is_none());
}

#[test]
fn cloud_run_execution_reference_uses_job_execution_or_service_revision() {
    assert_eq!(
        cloud_run_execution_reference_from(Some("runnel-job"), Some("runnel-job-abc"), None, None)
            .as_deref(),
        Some("job:runnel-job/execution:runnel-job-abc")
    );
    assert_eq!(
        cloud_run_execution_reference_from(
            None,
            None,
            Some("runnel-service"),
            Some("runnel-service-00001-abc"),
        )
        .as_deref(),
        Some("service:runnel-service/revision:runnel-service-00001-abc")
    );
    assert_eq!(
        cloud_run_execution_reference_from(None, None, None, None),
        None
    );
    assert_eq!(
        cloud_run_execution_reference_from(Some("unsafe job"), Some("run"), None, None),
        None
    );
}

#[cfg(all(feature = "gcs", feature = "http"))]
struct DuplicateReplies;
#[cfg(all(feature = "gcs", feature = "http"))]
impl HttpPort for DuplicateReplies {
    fn send(
        &mut self,
        request: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        assert!(request.url.starts_with("https://example.invalid/items"));
        Ok(HttpResponse {
                status: 200,
                headers: Default::default(),
                body: br#"{"items":[{"id":1,"value":"old"},{"id":1,"value":"new"},{"id":2,"value":"other"}]}"#.to_vec(),
            })
    }
}

#[cfg(all(feature = "http", any(feature = "gcs", feature = "bigquery")))]
struct CursorReplies {
    calls: usize,
}
#[cfg(all(feature = "http", any(feature = "gcs", feature = "bigquery")))]
impl HttpPort for CursorReplies {
    fn send(
        &mut self,
        request: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        self.calls += 1;
        let body = if request.url.starts_with("https://example.invalid/metrics") {
            br#"{"metrics":[{"id":2,"date":"2026-09-27"}]}"#.to_vec()
        } else {
            assert!(request.url.starts_with("https://example.invalid/items"));
            br#"{"items":[{"id":1,"date":"2026-09-27"}]}"#.to_vec()
        };
        Ok(HttpResponse {
            status: 200,
            headers: Default::default(),
            body,
        })
    }
}

#[cfg(all(feature = "gcs", feature = "http"))]
struct IncrementalDuplicateReplies;
#[cfg(all(feature = "gcs", feature = "http"))]
impl HttpPort for IncrementalDuplicateReplies {
    fn send(
        &mut self,
        request: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        assert!(request.url.starts_with("https://example.invalid/items"));
        Ok(HttpResponse {
                status: 200,
                headers: Default::default(),
                body: br#"{"items":[{"id":1,"date":"2026-09-27","value":"new"},{"id":2,"date":"2026-09-28","value":"other"}]}"#.to_vec(),
            })
    }
}

#[cfg(all(feature = "gcs", feature = "http"))]
struct FailedReplies;
#[cfg(all(feature = "gcs", feature = "http"))]
impl HttpPort for FailedReplies {
    fn send(
        &mut self,
        _: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        // A failure the default error mapping does not retry.
        Ok(HttpResponse {
            status: 400,
            headers: Default::default(),
            body: b"{}".to_vec(),
        })
    }
}

#[cfg(all(feature = "bigquery", feature = "http"))]
type CapturedBigQueryRequests =
    Arc<std::sync::Mutex<Vec<(runnel_bigquery::BigQueryHttpMethod, String, Option<Vec<u8>>)>>>;

#[cfg(all(feature = "bigquery", feature = "http"))]
/// Routes BigQuery REST calls by method and URL. Jobs are keyed by ID
/// like the provider: a second insert with a known ID is a 409 duplicate.
#[derive(Default)]
struct BigQueryReplies {
    jobs: Arc<std::sync::Mutex<std::collections::BTreeMap<String, String>>>,
    requests: CapturedBigQueryRequests,
    running_polls: usize,
    cancel_after_job_poll: Option<Arc<std::sync::atomic::AtomicBool>>,
    /// Inserts that never reach BigQuery (the worker stalls or crashes).
    drop_job_inserts: usize,
    /// Inserts BigQuery accepts but whose response is lost.
    lose_job_insert_responses: usize,
    /// `jobs.get` calls that report 404 although the job may exist.
    hide_job_gets: usize,
    /// Every table already exists with this ownership label value
    /// (`None`: tables are absent and get created).
    existing_table_label: Option<String>,
    /// Load jobs by ID, with the rows each loaded: the lines of its source object in this
    /// control store (`staging_method: load_job`).
    load_jobs: Arc<std::sync::Mutex<std::collections::BTreeMap<String, (serde_json::Value, u64)>>>,
    control: Option<Arc<std::sync::Mutex<crate::tests::ControlObjects>>>,
}

#[cfg(all(feature = "bigquery", feature = "http"))]
impl runnel_bigquery::BigQueryHttpPort for BigQueryReplies {
    fn send(
        &mut self,
        method: runnel_bigquery::BigQueryHttpMethod,
        url: &str,
        _: &runnel_gcp_auth::BigQueryAccessToken,
        body: Option<Vec<u8>>,
        _: Duration,
    ) -> Result<runnel_bigquery::BigQueryHttpResponse, runnel_bigquery::BigQueryApiError> {
        self.requests
            .lock()
            .unwrap()
            .push((method, url.to_owned(), body.clone()));
        let response = match (
            method,
            url.contains("/jobs"),
            url.ends_with("/tables"),
            url.contains("/insertAll"),
        ) {
            (runnel_bigquery::BigQueryHttpMethod::Get, false, false, false) => {
                match &self.existing_table_label {
                    Some(label) => runnel_bigquery::BigQueryHttpResponse {
                        status: 200,
                        body: serde_json::json!({
                            "schema":{"fields":[]},
                            "labels":{"runnel-pipeline":label}
                        })
                        .to_string()
                        .into_bytes(),
                    },
                    None => runnel_bigquery::BigQueryHttpResponse {
                        status: 404,
                        body: Vec::new(),
                    },
                }
            }
            (runnel_bigquery::BigQueryHttpMethod::Get, true, false, false) => {
                let job_id = url
                    .split("/jobs/")
                    .nth(1)
                    .unwrap()
                    .split('?')
                    .next()
                    .unwrap()
                    .to_owned();
                if let Some((load, rows)) = self.load_jobs.lock().unwrap().get(&job_id).cloned() {
                    return Ok(runnel_bigquery::BigQueryHttpResponse {
                        status: 200,
                        body: serde_json::json!({
                            "jobReference": load["jobReference"],
                            "configuration": load["configuration"],
                            "status": {"state": "DONE"},
                            "statistics": {"load": {"outputRows": rows.to_string()}}
                        })
                        .to_string()
                        .into_bytes(),
                    });
                }
                let query = self.jobs.lock().unwrap().get(&job_id).cloned();
                let Some(query) = query.filter(|_| {
                    if self.hide_job_gets > 0 {
                        self.hide_job_gets -= 1;
                        false
                    } else {
                        true
                    }
                }) else {
                    return Ok(runnel_bigquery::BigQueryHttpResponse {
                        status: 404,
                        body: Vec::new(),
                    });
                };
                let state = if self.running_polls > 0 {
                    self.running_polls -= 1;
                    "RUNNING"
                } else {
                    "DONE"
                };
                if state == "RUNNING"
                    && let Some(cancelled) = &self.cancel_after_job_poll
                {
                    cancelled.store(true, std::sync::atomic::Ordering::SeqCst);
                }
                runnel_bigquery::BigQueryHttpResponse {
                    status: 200,
                    body: serde_json::json!({
                        "jobReference":{"projectId":"test-project","jobId":job_id,"location":"US"},
                        "configuration":{"query":{"query":query}},
                        "status":{"state":state}
                    })
                    .to_string()
                    .into_bytes(),
                }
            }
            (runnel_bigquery::BigQueryHttpMethod::Post, false, true, false) => {
                let value: serde_json::Value =
                    serde_json::from_slice(body.as_ref().unwrap()).unwrap();
                runnel_bigquery::BigQueryHttpResponse {
                    status: 200,
                    body: value.to_string().into_bytes(),
                }
            }
            (runnel_bigquery::BigQueryHttpMethod::Post, false, false, true) => {
                runnel_bigquery::BigQueryHttpResponse {
                    status: 200,
                    body: br#"{"insertErrors":[]}"#.to_vec(),
                }
            }
            (runnel_bigquery::BigQueryHttpMethod::Post, false, false, false) => {
                // Destination metadata preflight uses a BigQuery dry-run query
                // through the same endpoint, without creating a provider job.
                runnel_bigquery::BigQueryHttpResponse {
                    status: 200,
                    body: br#"{"totalBytesProcessed":"0"}"#.to_vec(),
                }
            }
            (runnel_bigquery::BigQueryHttpMethod::Post, true, false, false) => {
                let value: serde_json::Value =
                    serde_json::from_slice(body.as_ref().unwrap()).unwrap();
                if self.drop_job_inserts > 0 {
                    self.drop_job_inserts -= 1;
                    return Err(runnel_bigquery::BigQueryApiError::Transport);
                }
                let job_id = value
                    .pointer("/jobReference/jobId")
                    .and_then(serde_json::Value::as_str)
                    .unwrap()
                    .to_owned();
                if let Some(source) = value
                    .pointer("/configuration/load/sourceUris/0")
                    .and_then(serde_json::Value::as_str)
                {
                    let mut loads = self.load_jobs.lock().unwrap();
                    if loads.contains_key(&job_id) {
                        return Ok(runnel_bigquery::BigQueryHttpResponse {
                            status: 409,
                            body: br#"{"error":{"status":"ALREADY_EXISTS"}}"#.to_vec(),
                        });
                    }
                    let path = source.splitn(4, '/').nth(3).unwrap();
                    let control = self.control.as_ref().unwrap().lock().unwrap();
                    let rows = control.objects[path]
                        .bytes
                        .iter()
                        .filter(|byte| **byte == b'\n')
                        .count() as u64;
                    loads.insert(job_id, (value.clone(), rows));
                    if self.lose_job_insert_responses > 0 {
                        self.lose_job_insert_responses -= 1;
                        return Err(runnel_bigquery::BigQueryApiError::Transport);
                    }
                    return Ok(runnel_bigquery::BigQueryHttpResponse {
                        status: 200,
                        body: serde_json::json!({"jobReference":value["jobReference"]})
                            .to_string()
                            .into_bytes(),
                    });
                }
                let query = value
                    .pointer("/configuration/query/query")
                    .and_then(serde_json::Value::as_str)
                    .unwrap()
                    .to_owned();
                let mut jobs = self.jobs.lock().unwrap();
                if jobs.contains_key(&job_id) {
                    return Ok(runnel_bigquery::BigQueryHttpResponse {
                        status: 409,
                        body: br#"{"error":{"status":"ALREADY_EXISTS"}}"#.to_vec(),
                    });
                }
                jobs.insert(job_id, query);
                if self.lose_job_insert_responses > 0 {
                    self.lose_job_insert_responses -= 1;
                    return Err(runnel_bigquery::BigQueryApiError::Transport);
                }
                runnel_bigquery::BigQueryHttpResponse {
                    status: 200,
                    body: serde_json::json!({"jobReference":value["jobReference"]})
                        .to_string()
                        .into_bytes(),
                }
            }
            (runnel_bigquery::BigQueryHttpMethod::Delete, _, _, _) => {
                runnel_bigquery::BigQueryHttpResponse {
                    status: 404,
                    body: Vec::new(),
                }
            }
            _ => return Err(runnel_bigquery::BigQueryApiError::InvalidRequest),
        };
        Ok(response)
    }
}

#[cfg(all(feature = "bigquery", feature = "http"))]
struct BigQueryTestAuth;
#[cfg(all(feature = "bigquery", feature = "http"))]
impl runnel_gcp_auth::GoogleTokenPort for BigQueryTestAuth {
    fn access_token(
        &mut self,
        _: Duration,
    ) -> Result<runnel_gcp_auth::BigQueryAccessToken, runnel_gcp_auth::BigQueryAuthError> {
        runnel_gcp_auth::BigQueryAccessToken::from_value("test-token")
    }
}

#[cfg(all(feature = "bigquery", feature = "http"))]
struct SharedCancellation(Arc<std::sync::atomic::AtomicBool>);
#[cfg(all(feature = "bigquery", feature = "http"))]
impl CancellationPort for SharedCancellation {
    fn is_cancelled(&self) -> bool {
        self.0.load(std::sync::atomic::Ordering::SeqCst)
    }
}

#[cfg(all(feature = "bigquery", feature = "http"))]
struct AtClock(DateTime<Utc>);
#[cfg(all(feature = "bigquery", feature = "http"))]
impl Clock for AtClock {
    fn now(&self) -> DateTime<Utc> {
        self.0
    }
    fn elapsed(&self) -> Duration {
        Duration::ZERO
    }
    fn sleep(&mut self, _: Duration) {
        panic!("no retry is expected")
    }
}

#[cfg(all(feature = "bigquery", feature = "http"))]
/// The fixed placeholder SQL recovery uses to burn a job ID.
const JOB_ID_CLAIM_SQL: &str = "SELECT 1 AS runnel_job_id_claim";

#[cfg(all(feature = "bigquery", feature = "http"))]
fn bigquery_incremental_fixture(
    fixture: &FixtureDir,
    pipeline_id: &str,
) -> runnel_core::ValidatedConfiguration {
    bigquery_incremental_fixture_in_project(fixture, pipeline_id, "test-project")
}

#[cfg(all(feature = "bigquery", feature = "http"))]
fn bigquery_incremental_fixture_in_project(
    fixture: &FixtureDir,
    pipeline_id: &str,
    project_id: &str,
) -> runnel_core::ValidatedConfiguration {
    let source = fixture.write(
            "manifest.json",
            r#"{
              "type":"DeclarativeSource","version":"7.28.0",
              "check":{"type":"CheckStream","stream_names":["items"]},
              "streams":[{"type":"DeclarativeStream","name":"items",
                "retriever":{"type":"SimpleRetriever",
                  "requester":{"type":"HttpRequester","url":"https://example.invalid/items"},
                  "record_selector":{"type":"RecordSelector","extractor":{"type":"DpathExtractor","field_path":["items"]}}},
                "incremental_sync":{"type":"DatetimeBasedCursor","cursor_field":"date","datetime_format":"%Y-%m-%d","start_datetime":"2020-01-01"},
                "schema_loader":{"type":"InlineSchemaLoader","schema":{"type":"object","required":["id","date"],"properties":{"id":{"type":"integer"},"date":{"type":"string","format":"date"}}}}}]
            }"#,
        );
    let pipeline = fixture.write(
        "pipeline.yaml",
        &format!("id: {pipeline_id}\nstreams:\n  - name: items\n    sync_mode: incremental\n"),
    );
    let destination = fixture.write(
            "destination.yaml",
            &format!("type: bigquery\nproject_id: {project_id}\ndataset_id: test_dataset\nlocation: US\ntable_prefix: runnel\nwrite_mode: append\nschema:\n  type: object\n  required: [id, date]\n  properties:\n    id: {{type: integer}}\n    date: {{type: string, format: date}}\n"),
        );
    load_files(&source, &pipeline, &destination).unwrap()
}

#[cfg(all(feature = "bigquery", feature = "http"))]
fn bigquery_test_policy() -> runnel_core::commit::LeasePolicy {
    runnel_core::commit::LeasePolicy::new(
        Duration::from_secs(60),
        Duration::from_secs(5),
        Duration::from_secs(1),
        Duration::from_secs(30),
        Duration::from_secs(5),
    )
    .unwrap()
}

#[cfg(all(feature = "bigquery", feature = "http"))]
fn job_inserts(requests: &CapturedBigQueryRequests) -> Vec<(String, String)> {
    requests
        .lock()
        .unwrap()
        .iter()
        .filter(|(method, url, _)| {
            *method == runnel_bigquery::BigQueryHttpMethod::Post && url.ends_with("/jobs")
        })
        .map(|(_, _, body)| {
            let body: serde_json::Value = serde_json::from_slice(body.as_ref().unwrap()).unwrap();
            (
                body["jobReference"]["jobId"].as_str().unwrap().to_owned(),
                body["configuration"]["query"]["query"]
                    .as_str()
                    .unwrap()
                    .to_owned(),
            )
        })
        .collect()
}

/// Read the BigQuery terminal failure evidence with the history context the real caller uses.
#[cfg(all(feature = "bigquery", feature = "http"))]
fn read_bq_failure<S: runnel_core::commit::CommitControlPort + ?Sized>(
    store: &mut S,
    pipeline: &str,
    run: &str,
    attempt: &str,
) -> Result<
    Option<runnel_bigquery::bigquery_control::BigQueryQueryFailure>,
    runnel_core::commit::CommitError,
> {
    let mut history = runnel_core::commit::HistoryReadContext::new(Duration::from_secs(1), None);
    runnel_bigquery::bigquery_control::read_bigquery_query_failure_with_history(
        store,
        pipeline,
        run,
        attempt,
        Duration::from_secs(1),
        &mut history,
    )
}

#[cfg(all(feature = "gcs", feature = "http"))]
struct SharedClock(SharedTime);
#[cfg(all(feature = "gcs", feature = "http"))]
impl Clock for SharedClock {
    fn now(&self) -> DateTime<Utc> {
        *self.0.lock().unwrap()
    }
    fn elapsed(&self) -> Duration {
        Duration::ZERO
    }
    fn sleep(&mut self, _: Duration) {
        panic!("no retry is expected")
    }
    fn fork_for_worker(&self) -> Option<Box<dyn Clock + Send>> {
        Some(Box::new(Self(self.0.clone())))
    }
}

#[cfg(all(feature = "gcs", feature = "http"))]
struct BodyReplies(&'static [u8]);
#[cfg(all(feature = "gcs", feature = "http"))]
impl HttpPort for BodyReplies {
    fn send(
        &mut self,
        request: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        assert!(request.url.starts_with("https://example.invalid/items"));
        Ok(HttpResponse {
            status: 200,
            headers: Default::default(),
            body: self.0.to_vec(),
        })
    }
}

#[cfg(all(feature = "gcs", feature = "http"))]
/// Records whether, and how, GCS compaction (`finish_deduplicated`) ran.
struct CompactionProbe<S> {
    inner: S,
    compaction: std::rc::Rc<std::cell::RefCell<Option<Result<(), ExecutionError>>>>,
}
#[cfg(all(feature = "gcs", feature = "http"))]
impl<S: runnel_core::execution::RecordSink> runnel_core::execution::RecordSink
    for CompactionProbe<S>
{
    fn page(&mut self, index: usize, records: &[serde_json::Value]) -> Result<(), ExecutionError> {
        self.inner.page(index, records)
    }
}
#[cfg(all(feature = "gcs", feature = "http"))]
impl<S: runnel_core::execution::CompletingRecordSink> runnel_core::execution::CompletingRecordSink
    for CompactionProbe<S>
{
    fn finish(self) -> Result<Vec<runnel_core::commit::ObjectRef>, ExecutionError> {
        self.inner.finish()
    }
    fn finish_deduplicated(
        self,
        input: runnel_core::execution::DeduplicationInput,
    ) -> Result<Vec<runnel_core::commit::ObjectRef>, ExecutionError> {
        let result = self.inner.finish_deduplicated(input);
        *self.compaction.borrow_mut() = Some(result.as_ref().map(|_| ()).map_err(Clone::clone));
        result
    }
}

/// A source that answers its first page, refuses the second as too large, and would answer the
/// halves of the window with the first page's records again.
#[cfg(all(feature = "gcs", feature = "http"))]
struct SplitAfterFirstPage {
    calls: usize,
}
#[cfg(all(feature = "gcs", feature = "http"))]
impl HttpPort for SplitAfterFirstPage {
    fn send(
        &mut self,
        _: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        self.calls += 1;
        let (status, body): (u16, &[u8]) = match self.calls {
            1 => (
                200,
                br#"{"items":[{"id":1,"date":"2020-01-01","value":"a"},{"id":2,"date":"2020-01-02","value":"b"}]}"#,
            ),
            2 => (400, br#"{"error":"window too large"}"#),
            3 => (
                200,
                br#"{"items":[{"id":1,"date":"2020-01-01","value":"a"},{"id":2,"date":"2020-01-02","value":"b"}]}"#,
            ),
            _ => (200, br#"{"items":[]}"#),
        };
        Ok(HttpResponse {
            status,
            headers: Default::default(),
            body: body.to_vec(),
        })
    }
}

/// One version of record 1 per run (`value` names the run, its date grows), and one new
/// record per run.
#[cfg(all(feature = "gcs", feature = "http"))]
struct VersionReplies {
    run: u32,
}

#[cfg(all(feature = "gcs", feature = "http"))]
impl HttpPort for VersionReplies {
    fn send(
        &mut self,
        _: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        let run = self.run;
        Ok(HttpResponse {
            status: 200,
            headers: std::collections::BTreeMap::new(),
            body: format!(
                r#"{{"items":[{{"id":1,"date":"2023-01-0{run}","value":"v{run}"}},{{"id":{},"date":"2023-01-0{run}","value":"new"}}]}}"#,
                run + 1
            )
            .into_bytes(),
        })
    }
}

#[cfg(all(feature = "gcs", feature = "http"))]
struct CommittedReadLeaseRun {
    result: Result<(runnel_core::commit::RunManifest, bool), RunFailure>,
    prior: runnel_core::commit::CommitPointer,
    after: runnel_core::commit::CommitPointer,
    read_cas_calls: Vec<usize>,
    read_timeouts: Vec<Duration>,
    staged_before: usize,
    staged_after: usize,
}

#[cfg(all(feature = "gcs", feature = "http"))]
/// Commits a two-object append view, then runs incremental append_deduped
/// with a clock that advances `read_step` after each committed-object read.
fn committed_read_lease_run(
    read_step: chrono::Duration,
    fence_renewal: bool,
) -> CommittedReadLeaseRun {
    let fixture = FixtureDir::new();
    let source = fixture.write(
            "manifest.json",
            r#"{
              "type":"DeclarativeSource","version":"7.28.0",
              "check":{"type":"CheckStream","stream_names":["items"]},
              "streams":[{"type":"DeclarativeStream","name":"items",
                "retriever":{"type":"SimpleRetriever",
                  "requester":{"type":"HttpRequester","url":"https://example.invalid/items"},
                  "record_selector":{"type":"RecordSelector","extractor":{"type":"DpathExtractor","field_path":["items"]}}},
                "primary_key":"id",
                "incremental_sync":{"type":"DatetimeBasedCursor","cursor_field":"date","datetime_format":"%Y-%m-%d","start_datetime":"2020-01-01"},
                "schema_loader":{"type":"InlineSchemaLoader","schema":{"type":"object","required":["id"],"properties":{"id":{"type":"integer"},"date":{"type":"string","format":"date"},"value":{"type":"string"}}}}}]
            }"#,
        );
    let destination_schema = "schema:\n  type: object\n  required: [id]\n  properties:\n    id: {type: integer}\n    date: {type: string, format: date}\n    value: {type: string}\n";
    let full_pipeline = fixture.write(
        "full-pipeline.yaml",
        "id: synthetic\nstreams:\n  - name: items\n    sync_mode: full_refresh\n",
    );
    let full_destination = fixture.write(
            "full-destination.yaml",
            &format!("type: gcs\nbucket: example-bucket\nformat: avro\nwrite_mode: append\n{destination_schema}"),
        );
    let full_loaded = load_files(&source, &full_pipeline, &full_destination).unwrap();
    let store = Store::default();
    let mut control = store.clone();
    // The run deadline covers the slowest scenario (two reads of 40 s): a renewal never extends
    // a lease past `run_deadline + tolerated_clock_skew` from the claim, so a shorter one would
    // end the attempt with `lease_lost` however often it renewed.
    let lease = runnel_core::commit::LeasePolicy::new(
        Duration::from_secs(60),
        Duration::from_secs(5),
        Duration::from_secs(1),
        Duration::from_secs(600),
        Duration::from_secs(5),
    )
    .unwrap();
    // Two append runs leave a two-object committed view to read back.
    for run in ["old-run-1", "old-run-2"] {
        run_with_ports(
            &full_loaded,
            run,
            "old-attempt",
            "test-worker",
            &Limits::default(),
            store.clone(),
            &mut control,
            &mut Replies { calls: 0 },
            &mut NoSecrets,
            &mut FixedClock,
            &runnel_core::execution::NeverCancelled,
            lease,
        )
        .unwrap();
    }
    let pointer_path = "pipelines/synthetic/commit-pointer.json";
    let read_pointer = |control: &mut Store| -> runnel_core::commit::CommitPointer {
        serde_json::from_slice(
            &control
                .read(pointer_path, Duration::from_secs(5))
                .unwrap()
                .unwrap()
                .bytes,
        )
        .unwrap()
    };
    let prior = read_pointer(&mut control);
    assert_eq!(prior.streams["[null,\"items\"]"].objects.len(), 2);

    let incremental_pipeline = fixture.write(
        "incremental-pipeline.yaml",
        "id: synthetic\nstreams:\n  - name: items\n    sync_mode: incremental\n",
    );
    let incremental_destination = fixture.write(
            "incremental-destination.yaml",
            &format!("type: gcs\nbucket: example-bucket\nformat: avro\nwrite_mode: append_deduped\n{destination_schema}"),
        );
    let incremental_loaded =
        load_files(&source, &incremental_pipeline, &incremental_destination).unwrap();
    let time: SharedTime = std::sync::Arc::new(std::sync::Mutex::new(
        FixedClock.now() + chrono::Duration::hours(1),
    ));
    control.output_read_clock = Some((time.clone(), read_step));
    control.fence_next_cas_after_output_read = fence_renewal;
    let staged_before = store.objects.lock().unwrap().len();
    let result = run_with_ports(
        &incremental_loaded,
        "incremental-run",
        "incremental-attempt",
        "test-worker",
        &Limits::default(),
        store.clone(),
        &mut control,
        &mut IncrementalDuplicateReplies,
        &mut NoSecrets,
        &mut SharedClock(time),
        &runnel_core::execution::NeverCancelled,
        lease,
    );
    let after = read_pointer(&mut control);
    CommittedReadLeaseRun {
        result,
        prior,
        after,
        read_cas_calls: control.output_read_cas_calls.lock().unwrap().clone(),
        read_timeouts: control.output_read_timeouts.lock().unwrap().clone(),
        staged_before,
        staged_after: store.objects.lock().unwrap().len(),
    }
}

#[cfg(all(feature = "gcs", feature = "http"))]
struct ManyRecords(usize);
#[cfg(all(feature = "gcs", feature = "http"))]
impl HttpPort for ManyRecords {
    fn send(
        &mut self,
        _: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        let items: Vec<_> = (0..self.0)
            .map(|id| serde_json::json!({"id": id, "date": "2026-09-27", "value": "v"}))
            .collect();
        Ok(HttpResponse {
            status: 200,
            headers: Default::default(),
            body: serde_json::to_vec(&serde_json::json!({ "items": items })).unwrap(),
        })
    }
}

#[cfg(all(feature = "gcs", feature = "http"))]
/// Stages 16 objects (15,001 records, 1,000 an object) and commits them through a store that
/// verifies `batch_size` objects together, each taking `verify_step` of a 60 s lease whose run
/// deadline is `run_deadline`. Returns the run's result and the control store with what it saw.
fn verification_lease_run(
    batch_size: Option<usize>,
    verify_step: chrono::Duration,
    run_deadline: Duration,
) -> (
    Result<(runnel_core::commit::RunManifest, bool), RunFailure>,
    Store,
) {
    let fixture = FixtureDir::new();
    let source = fixture.write(
        "manifest.json",
        r#"{
          "type":"DeclarativeSource","version":"7.28.0",
          "check":{"type":"CheckStream","stream_names":["items"]},
          "streams":[{"type":"DeclarativeStream","name":"items",
            "retriever":{"type":"SimpleRetriever",
              "requester":{"type":"HttpRequester","url":"https://example.invalid/items"},
              "record_selector":{"type":"RecordSelector","extractor":{"type":"DpathExtractor","field_path":["items"]}}},
            "schema_loader":{"type":"InlineSchemaLoader","schema":{"type":"object","properties":{"id":{"type":"integer"}}}}}]
        }"#,
    );
    let pipeline = fixture.write(
        "pipeline.yaml",
        "id: synthetic\nstreams:\n  - name: items\n    sync_mode: full_refresh\n",
    );
    let destination = fixture.write(
        "destination.yaml",
        "type: gcs\nbucket: example-bucket\nformat: avro\nwrite_mode: append\nschema:\n  type: object\n  properties:\n    id: {type: integer}\n",
    );
    let loaded = load_files(&source, &pipeline, &destination).unwrap();
    let store = Store::default();
    let mut control = store.clone();
    let time: SharedTime = std::sync::Arc::new(std::sync::Mutex::new(FixedClock.now()));
    control.verify_clock = Some((time.clone(), verify_step));
    control.verify_batch_size = batch_size;
    let lease = runnel_core::commit::LeasePolicy::new(
        Duration::from_secs(60),
        Duration::from_secs(5),
        Duration::from_secs(1),
        run_deadline,
        Duration::from_secs(5),
    )
    .unwrap();
    let result = run_staging_parts(
        &loaded,
        "big-run",
        "big-attempt",
        "test-worker",
        &Limits::default(),
        // The objects the old default staged: 1,000 records each.
        runnel_formats::BatchLimits {
            records: 1000,
            ..runnel_formats::BatchLimits::run_default()
        },
        store.clone(),
        &mut control,
        &mut ManyRecords(15_001),
        &mut NoSecrets,
        &mut SharedClock(time),
        &runnel_core::execution::NeverCancelled,
        lease,
    );
    (result, control)
}

#[cfg(all(feature = "gcs", feature = "http"))]
fn committed_pointer(control: &mut Store) -> runnel_core::commit::CommitPointer {
    serde_json::from_slice(
        &control
            .read(
                "pipelines/synthetic/commit-pointer.json",
                Duration::from_secs(5),
            )
            .unwrap()
            .unwrap()
            .bytes,
    )
    .unwrap()
}

#[test]
fn a_run_limit_is_its_flag_else_the_pipelines_else_the_default() {
    #[derive(clap::Parser)]
    struct Cli {
        #[command(flatten)]
        run: RunArgs,
    }
    let pipeline = PipelineLimits {
        requests: Some(5000),
        deadline_seconds: Some(3300),
        ..PipelineLimits::default()
    };
    let limits = runnel_runtime::limits::run_limits(&pipeline);
    assert_eq!(limits.requests, 5000);
    assert_eq!(limits.elapsed, Duration::from_secs(3300));
    assert_eq!(
        limits.pages, 100,
        "a limit the pipeline leaves out keeps its default"
    );
    assert!(<Cli as clap::Parser>::try_parse_from(["runnel", "--max-requests", "7"]).is_err());
    assert!(
        <Cli as clap::Parser>::try_parse_from(["runnel", "--deadline-seconds", "120"]).is_err()
    );
    let defaults = runnel_runtime::limits::run_limits(&PipelineLimits::default());
    assert_eq!(
        (defaults.requests, defaults.records, defaults.elapsed),
        (100, 100_000, Duration::from_secs(600))
    );
}

#[test]
fn run_limit_pipeline_block_and_run_defaults_fill_all_nine_fields() {
    #[derive(clap::Parser)]
    struct Cli {
        #[command(flatten)]
        run: RunArgs,
    }

    let defaults = runnel_runtime::limits::run_limits(&PipelineLimits::default());
    assert_eq!(defaults.requests, 100);
    assert_eq!(defaults.pages, 100);
    assert_eq!(defaults.records, 100_000);
    assert_eq!(defaults.response_bytes, 8_388_608);
    assert_eq!(defaults.total_bytes, 67_108_864);
    assert_eq!(defaults.partitions, 1000);
    assert_eq!(defaults.retries, 20);
    assert_eq!(defaults.retry_delay, Duration::from_secs(30));
    assert_eq!(defaults.elapsed, Duration::from_secs(600));

    let pipeline = PipelineLimits {
        requests: Some(1),
        pages: Some(2),
        records: Some(3),
        response_bytes: Some(4),
        total_bytes: Some(5),
        partitions: Some(6),
        retries: Some(7),
        retry_delay_seconds: Some(8),
        deadline_seconds: Some(9),
    };
    let from_pipeline = runnel_runtime::limits::run_limits(&pipeline);
    assert_eq!(from_pipeline.requests, 1);
    assert_eq!(from_pipeline.pages, 2);
    assert_eq!(from_pipeline.records, 3);
    assert_eq!(from_pipeline.response_bytes, 4);
    assert_eq!(from_pipeline.total_bytes, 5);
    assert_eq!(from_pipeline.partitions, 6);
    assert_eq!(from_pipeline.retries, 7);
    assert_eq!(from_pipeline.retry_delay, Duration::from_secs(8));
    assert_eq!(from_pipeline.elapsed, Duration::from_secs(9));

    for (flag, _) in runnel_runtime::limits::REMOVED_LIMIT_FLAGS {
        assert!(
            <Cli as clap::Parser>::try_parse_from(["runnel", flag, "10"]).is_err(),
            "{flag} must be refused"
        );
    }
}

/// One record per requested day (`start=` in the URL): the record of `2024-01-0N` has id N.
/// The request for `fail_on` answers 400, as a run that crashes between two windows.
#[cfg(all(feature = "http", any(feature = "gcs", feature = "bigquery")))]
struct DailyRecords {
    days: Vec<String>,
    fail_on: Option<&'static str>,
}

#[cfg(all(feature = "http", any(feature = "gcs", feature = "bigquery")))]
impl HttpPort for DailyRecords {
    fn send(
        &mut self,
        request: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        let day = request
            .url
            .split("start=")
            .nth(1)
            .and_then(|rest| rest.split('&').next())
            .unwrap()
            .to_owned();
        self.days.push(day.clone());
        if self.fail_on == Some(day.as_str()) {
            return Ok(HttpResponse {
                status: 400,
                headers: std::collections::BTreeMap::new(),
                body: b"{}".to_vec(),
            });
        }
        let id: u32 = day[8..].parse().unwrap();
        Ok(HttpResponse {
            status: 200,
            headers: std::collections::BTreeMap::new(),
            body: format!(r#"{{"items":[{{"id":{id},"date":"{day}"}}]}}"#).into_bytes(),
        })
    }
}

/// [`DailyRecords`] for a pool of window workers: every fork records into one list.
#[cfg(all(feature = "gcs", feature = "http"))]
#[derive(Clone, Default)]
struct ForkableDays(std::sync::Arc<std::sync::Mutex<Vec<String>>>);

#[cfg(all(feature = "gcs", feature = "http"))]
impl HttpPort for ForkableDays {
    fn send(
        &mut self,
        request: &HttpRequest,
        attempt: usize,
        timeout: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        let mut daily = DailyRecords {
            days: Vec::new(),
            fail_on: None,
        };
        let response = daily.send(request, attempt, timeout)?;
        self.0.lock().unwrap().extend(daily.days);
        Ok(response)
    }

    fn fork_for_worker(&self) -> Option<Box<dyn HttpPort + Send>> {
        Some(Box::new(self.clone()))
    }
}

#[cfg(all(feature = "http", feature = "duckdb"))]
#[path = "schema_observations.rs"]
mod schema_observations;

#[cfg(all(feature = "http", feature = "duckdb"))]
#[path = "partition_evictions.rs"]
mod partition_evictions;

#[cfg(all(feature = "http", any(feature = "gcs", feature = "bigquery")))]
#[path = "empty_overwrite.rs"]
mod empty_overwrite;

#[cfg(all(feature = "gcs", feature = "http"))]
#[path = "checkpoint_partitions.rs"]
mod checkpoint_partitions;

#[cfg(all(feature = "gcs", feature = "http"))]
#[path = "lease_clock.rs"]
mod lease_clock;

#[test]
fn history_failure_json_preserves_only_safe_progress_metadata() {
    let diagnostic = runnel_core::commit::HistoryReadDiagnostic {
        failure: runnel_core::commit::HistoryReadFailure::DeadlineExceeded,
        segment_sequence: Some(4),
        segments_verified: 3,
        elapsed_ms: 60_001,
    };
    assert_eq!(
        run_error_value(
            Some("run-1"),
            Some("invocation-1"),
            "history_deadline_exceeded",
            None,
            Some(&diagnostic)
        ),
        serde_json::json!({
            "run_id":"run-1", "idempotency_key":"invocation-1", "code":"history_deadline_exceeded",
            "hint":"Narrow the history query or increase its timeout.",
            "history_error":{"failure":"deadline_exceeded", "segment_sequence":4, "segments_verified":3, "elapsed_ms":60001}
        })
    );
    assert_eq!(
        run_error_value(None, None, "storage_failed", None, None),
        serde_json::json!({"code":"storage_failed","hint":"Check storage availability and permissions before retrying."})
    );
}

/// A succeeded manifest of one external table destination, with two committed tables.
#[cfg(any(feature = "duckdb", feature = "bigquery"))]
fn succeeded_external_manifest(destination_type: &str) -> runnel_core::commit::RunManifest {
    let output =
        |stream: &str, table: &str, records: u64| runnel_core::commit::ExternalCommittedOutput {
            stream: stream.into(),
            identity: runnel_core::mapping::OutputIdentity {
                schema: "1".repeat(64),
                format: "2".repeat(64),
            },
            target: runnel_core::commit::ExternalTableRef {
                project: "demo-project".into(),
                dataset: "analytics".into(),
                table: table.into(),
            },
            mode: runnel_core::commit::WriteMode::Append,
            source_mode: runnel_core::commit::SourceSyncMode::Incremental,
            records,
            evolution: None,
        };
    runnel_core::commit::RunManifest {
        idle: None,
        destination_buffer_peak_bytes: None,
        memory_estimate: None,
        continuation: Default::default(),
        source_schema_observations: Default::default(),
        schema_version: runnel_core::commit::POINTER_SCHEMA_VERSION,
        pipeline_id: "pipeline-a".into(),
        run_id: "run-1".into(),
        attempt_id: "attempt-1".into(),
        status: runnel_core::commit::TerminalStatus::Succeeded,
        created_at: DateTime::from_timestamp(1_700_000_000, 0).unwrap(),
        finished_at: DateTime::from_timestamp(1_700_000_001, 0).unwrap(),
        configuration: runnel_core::commit::ManifestInputs {
            destination_type: destination_type.into(),
            ..Default::default()
        },
        counts: Default::default(),
        outputs: Vec::new(),
        external_outputs: vec![output("items", "items", 3), output("orders", "orders", 5)],
        cursor_boundaries: Default::default(),
        safe_error_code: None,
        http_error: None,
        execution_failure: None,
        ended_by_expiry: false,
        windows_remaining: false,
        partition_states_evicted: 0,
        checkpoint_outputs: Vec::new(),
        dedup_deltas: false,
        publication_warnings: Vec::new(),
        partition_retries: Default::default(),
        repair_stop: None,
        step_failure: None,
        transport_kind: None,
    }
}

/// Every key a runtime offers for `--json` is the same key, with the same value, in the CLI result.
#[cfg(any(feature = "duckdb", feature = "bigquery"))]
fn assert_json_matches_run_result(
    manifest: &runnel_core::commit::RunManifest,
    json: &[(&'static str, serde_json::Value)],
) {
    assert!(!json.is_empty(), "a runtime offers at least one JSON key");
    crate::register_destinations().unwrap();
    let result = run_result_value(manifest, false, None);
    for (key, value) in json {
        assert_eq!(
            result.get(*key),
            Some(value),
            "{key} differs from the --json result"
        );
    }
}

#[cfg(feature = "duckdb")]
#[test]
fn runtime_describes_duckdb_outputs_as_the_cli_prints_and_returns_them() {
    use runnel_core::destinations::DestinationRuntime;
    let manifest = succeeded_external_manifest("duckdb");
    let described = runnel_duckdb::DuckDbRuntime.describe_outputs(&manifest);
    assert_eq!(
        described.lines,
        [
            "Committed DuckDB table: analytics.items",
            "Committed DuckDB table: analytics.orders",
        ]
    );
    assert_eq!(
        described
            .json
            .iter()
            .map(|(key, _)| *key)
            .collect::<Vec<_>>(),
        ["duckdb_outputs"]
    );
    assert_json_matches_run_result(&manifest, &described.json);
}

#[cfg(feature = "bigquery")]
#[test]
fn runtime_describes_bigquery_outputs_as_the_cli_prints_and_returns_them() {
    use runnel_core::destinations::DestinationRuntime;
    let manifest = succeeded_external_manifest("bigquery");
    let described = runnel_bigquery::BigQueryRuntime.describe_outputs(&manifest);
    assert_eq!(
        described.lines,
        [
            "Committed BigQuery table: demo-project.analytics.items",
            "Committed BigQuery table: demo-project.analytics.orders",
        ]
    );
    assert_eq!(
        described
            .json
            .iter()
            .map(|(key, _)| *key)
            .collect::<Vec<_>>(),
        ["bigquery_outputs"]
    );
    assert_json_matches_run_result(&manifest, &described.json);
}

/// A succeeded manifest of one object destination, committing the given object URIs.
#[cfg(feature = "gcs")]
fn succeeded_object_manifest(
    destination_type: &str,
    bucket: &str,
    uris: &[&str],
) -> runnel_core::commit::RunManifest {
    runnel_core::commit::RunManifest {
        destination_buffer_peak_bytes: None,
        memory_estimate: None,
        continuation: Default::default(),
        source_schema_observations: Default::default(),
        schema_version: runnel_core::commit::POINTER_SCHEMA_VERSION,
        pipeline_id: "pipeline-a".into(),
        run_id: "run-1".into(),
        attempt_id: "attempt-1".into(),
        status: runnel_core::commit::TerminalStatus::Succeeded,
        created_at: DateTime::from_timestamp(1_700_000_000, 0).unwrap(),
        finished_at: DateTime::from_timestamp(1_700_000_001, 0).unwrap(),
        configuration: runnel_core::commit::ManifestInputs {
            destination_type: destination_type.into(),
            destination_bucket: bucket.into(),
            ..Default::default()
        },
        counts: Default::default(),
        outputs: uris
            .iter()
            .map(|uri| runnel_core::commit::ManifestOutput {
                stream: "items".into(),
                uri: (*uri).into(),
                generation: 1,
                sha256: "3".repeat(64),
                bytes: 10,
                records: 3,
            })
            .collect(),
        external_outputs: Vec::new(),
        cursor_boundaries: Default::default(),
        safe_error_code: None,
        http_error: None,
        execution_failure: None,
        ended_by_expiry: false,
        windows_remaining: false,
        partition_states_evicted: 0,
        checkpoint_outputs: Vec::new(),
        dedup_deltas: false,
        idle: None,
        publication_warnings: Vec::new(),
        partition_retries: Default::default(),
        repair_stop: None,
        step_failure: None,
        transport_kind: None,
    }
}

#[cfg(feature = "gcs")]
#[test]
fn runtime_describes_gcs_outputs_as_the_cli_prints_and_returns_them() {
    use runnel_core::destinations::DestinationRuntime;
    let runtime = runnel_destinations::GcsRuntime;
    let manifest = succeeded_object_manifest(
        "gcs",
        "bucket-a",
        &[
            "gs://bucket-a/items/part-1.parquet",
            "gs://bucket-a/items/part-2.parquet",
        ],
    );
    let described = runtime.describe_outputs(&manifest);
    assert_eq!(
        described.lines,
        [
            "Run record: gs://bucket-a/_runnel/control/runs/pipeline-a/run-1.json",
            "Committed output: gs://bucket-a/items/part-1.parquet",
            "Committed output: gs://bucket-a/items/part-2.parquet",
        ]
    );
    assert!(
        described.json.is_empty(),
        "the manifest key comes from manifest_uri, which run_result_value already sends"
    );
    let mut failed = manifest.clone();
    failed.status = runnel_core::commit::TerminalStatus::Failed;
    assert!(runtime.describe_outputs(&failed).lines.is_empty());
    assert_eq!(
        runtime.manifest_uri("bucket-a", "pipeline-a", "run-1"),
        run_result_value(&manifest, false, None)["run_record"]
            .as_str()
            .map(str::to_owned)
    );
}

#[cfg(feature = "gcs")]
#[test]
fn golden_result_value_of_a_succeeded_gcs_run() {
    use runnel_core::destinations::DestinationRuntime;
    crate::register_destinations().unwrap();
    let manifest = succeeded_object_manifest(
        "gcs",
        "bucket-a",
        &[
            "gs://bucket-a/items/part-1.parquet",
            "gs://bucket-a/items/part-2.parquet",
        ],
    );
    assert_eq!(
        run_result_value(&manifest, false, None),
        serde_json::json!({
            "run_id": "run-1",
            "status": "succeeded",
            "reused": false,
            "run_record": "gs://bucket-a/_runnel/control/runs/pipeline-a/run-1.json",
            "outputs": [
                {"stream": "items", "uri": "gs://bucket-a/items/part-1.parquet", "generation": 1, "sha256": "3".repeat(64), "bytes": 10, "records": 3},
                {"stream": "items", "uri": "gs://bucket-a/items/part-2.parquet", "generation": 1, "sha256": "3".repeat(64), "bytes": 10, "records": 3}
            ],
            "bigquery_outputs": [],
            "duckdb_outputs": [],
            "error_code": null
        })
    );
    assert_eq!(
        runnel_destinations::GcsRuntime
            .describe_outputs(&manifest)
            .lines,
        [
            "Run record: gs://bucket-a/_runnel/control/runs/pipeline-a/run-1.json",
            "Committed output: gs://bucket-a/items/part-1.parquet",
            "Committed output: gs://bucket-a/items/part-2.parquet",
        ]
    );
}

#[cfg(feature = "bigquery")]
#[test]
fn golden_result_value_of_a_succeeded_bigquery_run() {
    crate::register_destinations().unwrap();
    let manifest = succeeded_external_manifest("bigquery");
    assert_eq!(
        run_result_value(&manifest, false, None),
        serde_json::json!({
            "run_id": "run-1",
            "status": "succeeded",
            "reused": false,
            "run_record": null,
            "outputs": [],
            "bigquery_outputs": [
                {"stream": "items", "project": "demo-project", "dataset": "analytics", "table": "items", "records": 3},
                {"stream": "orders", "project": "demo-project", "dataset": "analytics", "table": "orders", "records": 5}
            ],
            "duckdb_outputs": [],
            "error_code": null
        })
    );
}

#[cfg(feature = "duckdb")]
#[test]
fn golden_result_value_of_a_duckdb_run_keeps_its_rows_whatever_the_status() {
    crate::register_destinations().unwrap();
    let manifest = succeeded_external_manifest("duckdb");
    assert_eq!(
        run_result_value(&manifest, false, None),
        serde_json::json!({
            "run_id": "run-1",
            "status": "succeeded",
            "reused": false,
            "run_record": null,
            "outputs": [],
            "bigquery_outputs": [],
            "duckdb_outputs": [
                {"stream": "items", "table": "items", "records": 3},
                {"stream": "orders", "table": "orders", "records": 5}
            ],
            "error_code": null
        })
    );
    let mut failed = manifest.clone();
    failed.status = runnel_core::commit::TerminalStatus::Failed;
    assert_eq!(
        run_result_value(&failed, false, None),
        serde_json::json!({
            "run_id": "run-1",
            "status": "failed",
            "reused": false,
            "run_record": null,
            "outputs": [],
            "bigquery_outputs": [],
            "duckdb_outputs": [
                {"stream": "items", "table": "items", "records": 3},
                {"stream": "orders", "table": "orders", "records": 5}
            ],
            "error_code": null
        })
    );
}
