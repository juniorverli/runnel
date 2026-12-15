//! Run command tests. BigQuery and GCS run tests compile only with their
//! destination feature and `http` (every configuration needs it to validate);
//! the rest run in every build.
#![cfg_attr(not(feature = "airbyte-import"), allow(dead_code, unused_imports))]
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
        // A failure the CDK's default error mapping does not retry.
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

#[cfg(feature = "airbyte-import")]
#[cfg(all(feature = "bigquery", feature = "http"))]
#[test]
fn bigquery_cli_composes_source_cursor_publication_and_terminal_manifest() {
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
                "incremental_sync":{"type":"DatetimeBasedCursor","cursor_field":"date","datetime_format":"%Y-%m-%d","start_datetime":"2020-01-01"},
                "schema_loader":{"type":"InlineSchemaLoader","schema":{"type":"object","required":["id","date"],"properties":{"id":{"type":"integer"},"date":{"type":"string","format":"date"}}}}}]
            }"#,
        );
    let pipeline = fixture.write(
        "pipeline.yaml",
        "id: bq-cli-test\nstreams:\n  - name: items\n    sync_mode: incremental\n",
    );
    let destination = fixture.write(
            "destination.yaml",
            "type: bigquery\nproject_id: test-project\ndataset_id: test_dataset\nlocation: US\ntable_prefix: runnel\nwrite_mode: append\nschema:\n  type: object\n  required: [id, date]\n  properties:\n    id: {type: integer}\n    date: {type: string, format: date}\n",
        );
    let loaded = load_files(&source, &pipeline, &destination).unwrap();
    let mut invalid_control = Store::default();
    let invalid_requests = Arc::new(std::sync::Mutex::new(Vec::new()));
    let mut invalid_bigquery = runnel_bigquery::BigQueryRestClient::new(
        BigQueryReplies {
            requests: Arc::clone(&invalid_requests),
            ..BigQueryReplies::default()
        },
        BigQueryTestAuth,
    );
    assert!(matches!(
        run_bigquery_with_ports(
            &loaded,
            "legacy",
            "invalid-lease-run",
            "invalid-lease-attempt",
            "test-worker",
            &Limits::default(),
            &mut invalid_control,
            &mut CursorReplies { calls: 0 },
            &mut NoSecrets,
            &mut FixedClock,
            &runnel_core::execution::NeverCancelled,
            runnel_core::commit::LeasePolicy::new(
                Duration::from_secs(29),
                Duration::from_secs(5),
                Duration::from_secs(1),
                Duration::from_secs(30),
                Duration::from_secs(5),
            )
            .unwrap(),
            &mut invalid_bigquery,
        ),
        Err(RunFailure::Execution("lease_policy_invalid"))
    ));
    assert!(invalid_control.control.lock().unwrap().objects.is_empty());
    assert!(invalid_requests.lock().unwrap().is_empty());

    let mut control = Store::default();
    let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
    let mut bigquery = runnel_bigquery::BigQueryRestClient::new(
        BigQueryReplies {
            requests: Arc::clone(&requests),
            ..BigQueryReplies::default()
        },
        BigQueryTestAuth,
    );
    let mut cursor_replies = CursorReplies { calls: 0 };
    let (manifest, reused) = run_bigquery_with_ports(
        &loaded,
        "legacy",
        "bq-cli-run",
        "bq-cli-attempt",
        "test-worker",
        &Limits::default(),
        &mut control,
        &mut cursor_replies,
        &mut NoSecrets,
        &mut FixedClock,
        &runnel_core::execution::NeverCancelled,
        runnel_core::commit::LeasePolicy::new(
            Duration::from_secs(60),
            Duration::from_secs(5),
            Duration::from_secs(1),
            Duration::from_secs(30),
            Duration::from_secs(5),
        )
        .unwrap(),
        &mut bigquery,
    )
    .unwrap();

    assert!(!reused);
    assert_eq!(
        manifest.status,
        runnel_core::commit::TerminalStatus::Succeeded
    );
    assert_eq!(manifest.external_outputs.len(), 1);
    assert_eq!(manifest.external_outputs[0].records, 1);
    assert_eq!(manifest.counts.output_tables, 1);
    let stream_key = loaded.plan.selected_stream_descriptors()[0]
        .stream_key
        .clone();
    assert_eq!(
        manifest.source_schema_observations[&stream_key],
        runnel_core::execution::SourceSchemaObservation {
            examined: 1,
            matching: 1,
            mismatching: 0
        }
    );
    let pointer: runnel_core::commit::CommitPointer = serde_json::from_slice(
        &control.control.lock().unwrap().objects["pipelines/bq-cli-test/commit-pointer.json"].bytes,
    )
    .unwrap();
    assert!(pointer.active_run.is_none());
    assert!(pointer.external_streams.contains_key(&stream_key));
    assert_eq!(
        pointer.cursor_states[&stream_key].value,
        serde_json::json!("2026-09-27")
    );
    let requests = requests.lock().unwrap();
    let staged = requests
        .iter()
        .find(|(method, url, _)| {
            *method == runnel_bigquery::BigQueryHttpMethod::Post && url.contains("/insertAll")
        })
        .and_then(|(_, _, body)| body.as_ref())
        .map(|body| serde_json::from_slice::<serde_json::Value>(body).unwrap())
        .unwrap();
    assert_eq!(staged["rows"][0]["json"]["id"], "1");
    assert_eq!(staged["rows"][0]["json"]["date"], "2026-09-27");
    let row = &staged["rows"][0]["json"];
    assert_eq!(row["_runnel_generation_id"], "1");
    assert_eq!(
        row["_runnel_extracted_at"],
        FixedClock.now().format("%Y-%m-%d %H:%M:%S%.f").to_string()
    );
    assert_eq!(
        row["_runnel_metadata_json"],
        serde_json::json!({"field_changes":[],"origin_type":"run","run_id":"bq-cli-run"})
    );
    assert_eq!(pointer.metadata_generations[&stream_key].published_id, 1);
    assert_eq!(
        pointer.metadata_generations[&stream_key]
            .reservation
            .extracted_at,
        FixedClock.now()
    );
    let expected = runnel_bigquery::bigquery_planner::OutputMetadata::from_context(
        &runnel_core::mapping::RecordContext {
            record_offset: 0,
            pipeline_id: "bq-cli-test".into(),
            stream_key: stream_key.clone(),
            generation_id: 1,
            extracted_at: FixedClock.now(),
            loaded_at: FixedClock.now(),
            run_id: "bq-cli-run".into(),
            attempt_id: "bq-cli-attempt".into(),
        },
        &stream_key,
        0,
    )
    .unwrap();
    let expected = runnel_bigquery::bigquery_planner::map_output_record(
        &serde_json::json!({"type":"object","properties":{"id":{"type":"string"}}}),
        &serde_json::json!({"id":"1"}),
        &expected,
        &[],
    )
    .unwrap();
    assert_eq!(row["_runnel_raw_id"], expected["_runnel_raw_id"]);

    assert!(requests.iter().any(|(method, url, _)| {
        *method == runnel_bigquery::BigQueryHttpMethod::Post && url.ends_with("/jobs")
    }));
}

#[cfg(feature = "airbyte-import")]
#[cfg(all(feature = "bigquery", feature = "http"))]
#[test]
fn bigquery_load_jobs_stage_rows_from_the_control_bucket_without_streaming_inserts() {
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
            "incremental_sync":{"type":"DatetimeBasedCursor","cursor_field":"date","datetime_format":"%Y-%m-%d","start_datetime":"2020-01-01"},
            "schema_loader":{"type":"InlineSchemaLoader","schema":{"type":"object","required":["id","date"],"properties":{"id":{"type":"integer"},"date":{"type":"string","format":"date"}}}}}]
        }"#,
    );
    let pipeline = fixture.write(
        "pipeline.yaml",
        "id: bq-load-test\nstreams:\n  - name: items\n    sync_mode: incremental\n",
    );
    let destination = fixture.write(
        "destination.yaml",
        "type: bigquery\nproject_id: test-project\ndataset_id: test_dataset\nlocation: US\ntable_prefix: runnel\nwrite_mode: append\nstaging_method: load_job\nschema:\n  type: object\n  required: [id, date]\n  properties:\n    id: {type: integer}\n    date: {type: string, format: date}\n",
    );
    let loaded = load_files(&source, &pipeline, &destination).unwrap();
    let invalid = fixture.write(
        "invalid.yaml",
        &std::fs::read_to_string(&destination)
            .unwrap()
            .replace("load_job", "bulk"),
    );
    assert!(load_files(&source, &pipeline, &invalid).is_err());
    let mut control = Store::default();
    let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
    // The load job's submission response is lost: the run finds the job by its ID instead
    // of loading the rows twice.
    let replies = BigQueryReplies {
        requests: Arc::clone(&requests),
        control: Some(Arc::clone(&control.control)),
        lose_job_insert_responses: 1,
        ..BigQueryReplies::default()
    };
    let load_jobs = Arc::clone(&replies.load_jobs);
    let mut bigquery = runnel_bigquery::BigQueryRestClient::new(replies, BigQueryTestAuth);
    let (manifest, _) = run_bigquery_with_ports(
        &loaded,
        "legacy",
        "bq-load-run",
        "bq-load-attempt",
        "test-worker",
        &Limits::default(),
        &mut control,
        &mut CursorReplies { calls: 0 },
        &mut NoSecrets,
        &mut FixedClock,
        &runnel_core::execution::NeverCancelled,
        runnel_core::commit::LeasePolicy::new(
            Duration::from_secs(60),
            Duration::from_secs(5),
            Duration::from_secs(1),
            Duration::from_secs(30),
            Duration::from_secs(5),
        )
        .unwrap(),
        &mut bigquery,
    )
    .unwrap();
    assert_eq!(
        manifest.status,
        runnel_core::commit::TerminalStatus::Succeeded
    );
    assert_eq!(manifest.external_outputs[0].records, 1);
    let requests = requests.lock().unwrap();
    assert!(
        !requests
            .iter()
            .any(|(_, url, _)| url.contains("/insertAll")),
        "no streaming insert"
    );
    // One load job, from the NDJSON object the run wrote to its control bucket.
    let loads = load_jobs.lock().unwrap();
    assert_eq!(loads.len(), 1);
    assert_eq!(
        requests
            .iter()
            .filter(
                |(method, url, body)| *method == runnel_bigquery::BigQueryHttpMethod::Post
                    && url.ends_with("/jobs")
                    && body
                        .as_ref()
                        .is_some_and(|body| String::from_utf8_lossy(body).contains("\"load\""))
            )
            .count(),
        1,
        "submitted once"
    );
    let (job, rows) = loads.values().next().unwrap();
    assert_eq!(*rows, 1);
    let load = &job["configuration"]["load"];
    assert_eq!(load["sourceFormat"], "NEWLINE_DELIMITED_JSON");
    assert_eq!(load["writeDisposition"], "WRITE_APPEND");
    let uri = load["sourceUris"][0].as_str().unwrap();
    assert!(uri.starts_with(
        "gs://legacy/_runnel/staging/bq-load-test/bq-load-run/bq-load-attempt/bigquery/"
    ));
    let object = &control.control.lock().unwrap().objects[uri.trim_start_matches("gs://legacy/")];
    let row: serde_json::Value =
        serde_json::from_slice(object.bytes.split(|byte| *byte == b'\n').next().unwrap()).unwrap();
    assert_eq!(row["id"], "1");
    assert_eq!(row["_runnel_stage_ordinal"], 0);
}

#[cfg(feature = "airbyte-import")]
#[cfg(all(feature = "bigquery", feature = "http"))]
#[test]
fn bigquery_cli_recovers_expired_intent_after_query_success_evidence_write_fails() {
    struct PollClock(DateTime<Utc>);
    impl Clock for PollClock {
        fn now(&self) -> DateTime<Utc> {
            self.0
        }
        fn elapsed(&self) -> Duration {
            Duration::ZERO
        }
        fn sleep(&mut self, duration: Duration) {
            std::thread::sleep(duration);
            self.0 += chrono::Duration::from_std(duration).unwrap();
        }
    }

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
                "incremental_sync":{"type":"DatetimeBasedCursor","cursor_field":"date","datetime_format":"%Y-%m-%d","start_datetime":"2020-01-01"},
                "schema_loader":{"type":"InlineSchemaLoader","schema":{"type":"object","required":["id","date"],"properties":{"id":{"type":"integer"},"date":{"type":"string","format":"date"}}}}}]
            }"#,
        );
    let pipeline = fixture.write(
        "pipeline.yaml",
        "id: bq-recovery-test\nstreams:\n  - name: items\n    sync_mode: incremental\n",
    );
    let destination = fixture.write(
            "destination.yaml",
            "type: bigquery\nproject_id: test-project\ndataset_id: test_dataset\nlocation: US\ntable_prefix: runnel\nwrite_mode: append\nschema:\n  type: object\n  required: [id, date]\n  properties:\n    id: {type: integer}\n    date: {type: string, format: date}\n",
        );
    let loaded = load_files(&source, &pipeline, &destination).unwrap();
    let initial_time = DateTime::from_timestamp(1_700_000_000, 0).unwrap();
    let run_id = "bq-recovery-run";
    let attempt_id = "bq-recovery-attempt";
    let policy = runnel_core::commit::LeasePolicy::new(
        Duration::from_secs(3),
        Duration::from_millis(100),
        Duration::from_millis(50),
        Duration::from_secs(3),
        Duration::from_secs(1),
    )
    .unwrap();
    let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
    let mut control = Store {
        fail_bigquery_success_once: true,
        ..Store::default()
    };
    let mut bigquery = runnel_bigquery::BigQueryRestClient::new(
        BigQueryReplies {
            requests: Arc::clone(&requests),
            running_polls: 5,
            ..BigQueryReplies::default()
        },
        BigQueryTestAuth,
    );

    let first = run_bigquery_with_ports(
        &loaded,
        "legacy",
        run_id,
        attempt_id,
        "test-worker",
        &Limits::default(),
        &mut control,
        &mut CursorReplies { calls: 0 },
        &mut NoSecrets,
        &mut PollClock(initial_time),
        &runnel_core::execution::NeverCancelled,
        policy,
        &mut bigquery,
    );
    assert!(matches!(first, Err(RunFailure::Execution(_))));
    let pointer_path = "pipelines/bq-recovery-test/commit-pointer.json";
    let pointer: runnel_core::commit::CommitPointer =
        serde_json::from_slice(&control.control.lock().unwrap().objects[pointer_path].bytes)
            .unwrap();
    assert!(pointer.active_run.is_some());
    assert!(pointer.external_streams.is_empty());
    assert!(pointer.cursor_states.is_empty());
    let cas_calls = control.control.lock().unwrap().cas_calls;
    let job_polls = requests
        .lock()
        .unwrap()
        .iter()
        .filter(|(method, url, _)| {
            *method == runnel_bigquery::BigQueryHttpMethod::Get && url.contains("/jobs/")
        })
        .count();
    assert!(
        cas_calls >= 2,
        "expected a lease-renewal CAS before recovery; CAS calls: {cas_calls}, job polls: {job_polls}"
    );

    let recovered_at = initial_time + chrono::Duration::seconds(61);
    let (manifest, reused) = run_bigquery_with_ports(
        &loaded,
        "legacy",
        run_id,
        attempt_id,
        "recovery-worker",
        &Limits::default(),
        &mut control,
        &mut CursorReplies { calls: 0 },
        &mut NoSecrets,
        &mut AtClock(recovered_at),
        &runnel_core::execution::NeverCancelled,
        policy,
        &mut bigquery,
    )
    .unwrap();

    assert!(reused);
    assert_eq!(
        manifest.status,
        runnel_core::commit::TerminalStatus::Succeeded
    );
    assert_eq!(manifest.external_outputs.len(), 1);
    let pointer: runnel_core::commit::CommitPointer =
        serde_json::from_slice(&control.control.lock().unwrap().objects[pointer_path].bytes)
            .unwrap();
    assert!(pointer.active_run.is_none());
    assert_eq!(pointer.external_streams.len(), 1);
    assert_eq!(pointer.cursor_states.len(), 1);
    assert!(control.control.lock().unwrap().cas_calls >= 3);
    let requests = requests.lock().unwrap();
    assert_eq!(
        requests
            .iter()
            .filter(|(method, url, _)| {
                *method == runnel_bigquery::BigQueryHttpMethod::Post && url.ends_with("/jobs")
            })
            .count(),
        1,
        "recovery must reconcile the original stable query job instead of resubmitting it"
    );
    assert!(requests.iter().any(|(method, url, _)| {
        *method == runnel_bigquery::BigQueryHttpMethod::Get && url.contains("/jobs/")
    }));
}

#[cfg(feature = "airbyte-import")]
#[cfg(all(feature = "bigquery", feature = "http"))]
#[test]
fn bigquery_cli_recovers_cancelled_intent_without_resubmitting_provider_job() {
    let fixture = FixtureDir::new();
    let source = fixture.write(
            "manifest.json",
            r#"{
              "type":"DeclarativeSource","version":"7.28.0",
              "check":{"type":"CheckStream","stream_names":["items","metrics"]},
              "streams":[{"type":"DeclarativeStream","name":"items",
                "retriever":{"type":"SimpleRetriever",
                  "requester":{"type":"HttpRequester","url":"https://example.invalid/items"},
                  "record_selector":{"type":"RecordSelector","extractor":{"type":"DpathExtractor","field_path":["items"]}}},
                "incremental_sync":{"type":"DatetimeBasedCursor","cursor_field":"date","datetime_format":"%Y-%m-%d","start_datetime":"2020-01-01"},
                "schema_loader":{"type":"InlineSchemaLoader","schema":{"type":"object","required":["id","date"],"properties":{"id":{"type":"integer"},"date":{"type":"string","format":"date"}}}}},
               {"type":"DeclarativeStream","name":"metrics",
                "retriever":{"type":"SimpleRetriever",
                  "requester":{"type":"HttpRequester","url":"https://example.invalid/metrics"},
                  "record_selector":{"type":"RecordSelector","extractor":{"type":"DpathExtractor","field_path":["metrics"]}}},
                "incremental_sync":{"type":"DatetimeBasedCursor","cursor_field":"date","datetime_format":"%Y-%m-%d","start_datetime":"2020-01-01"},
                "schema_loader":{"type":"InlineSchemaLoader","schema":{"type":"object","required":["id","date"],"properties":{"id":{"type":"integer"},"date":{"type":"string","format":"date"}}}}}]
            }"#,
        );
    let pipeline = fixture.write(
            "pipeline.yaml",
            "id: bq-cancel-recovery-test\nstreams:\n  - name: items\n    sync_mode: incremental\n  - name: metrics\n    sync_mode: incremental\n",
        );
    let destination = fixture.write(
            "destination.yaml",
            "type: bigquery\nproject_id: test-project\ndataset_id: test_dataset\nlocation: US\ntable_prefix: runnel\nwrite_mode: append\nschema:\n  type: object\n  required: [id, date]\n  properties:\n    id: {type: integer}\n    date: {type: string, format: date}\n",
        );
    let loaded = load_files(&source, &pipeline, &destination).unwrap();
    let initial_time = DateTime::from_timestamp(1_700_000_000, 0).unwrap();
    let run_id = "bq-cancel-recovery-run";
    let attempt_id = "bq-cancel-recovery-attempt";
    let policy = runnel_core::commit::LeasePolicy::new(
        Duration::from_secs(60),
        Duration::from_secs(5),
        Duration::from_secs(1),
        Duration::from_secs(30),
        Duration::from_secs(5),
    )
    .unwrap();
    let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
    let cancellation = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut control = Store::default();
    let mut bigquery = runnel_bigquery::BigQueryRestClient::new(
        BigQueryReplies {
            requests: Arc::clone(&requests),
            running_polls: 1,
            cancel_after_job_poll: Some(Arc::clone(&cancellation)),
            ..BigQueryReplies::default()
        },
        BigQueryTestAuth,
    );

    let mut source_http = CursorReplies { calls: 0 };
    let first = run_bigquery_with_ports(
        &loaded,
        "legacy",
        run_id,
        attempt_id,
        "test-worker",
        &Limits::default(),
        &mut control,
        &mut source_http,
        &mut NoSecrets,
        &mut AtClock(initial_time),
        &SharedCancellation(Arc::clone(&cancellation)),
        policy,
        &mut bigquery,
    );
    assert!(matches!(first, Err(RunFailure::Execution("cancelled"))));
    assert_eq!(source_http.calls, 2);
    let pointer_path = "pipelines/bq-cancel-recovery-test/commit-pointer.json";
    let pointer: runnel_core::commit::CommitPointer =
        serde_json::from_slice(&control.control.lock().unwrap().objects[pointer_path].bytes)
            .unwrap();
    assert!(pointer.active_run.is_some());
    assert!(pointer.external_streams.is_empty());
    assert!(pointer.cursor_states.is_empty());
    let intent = runnel_bigquery::bigquery_control::read_bigquery_query_intent(
        &mut control,
        "bq-cancel-recovery-test",
        run_id,
        attempt_id,
        Duration::from_secs(1),
    )
    .unwrap()
    .unwrap();
    assert_eq!(intent.proposed_streams.len(), 2);

    let recovered_at = initial_time + chrono::Duration::seconds(61);
    let mut recovery_source_http = CursorReplies { calls: 0 };
    let (manifest, reused) = run_bigquery_with_ports(
        &loaded,
        "legacy",
        run_id,
        attempt_id,
        "recovery-worker",
        &Limits::default(),
        &mut control,
        &mut recovery_source_http,
        &mut NoSecrets,
        &mut AtClock(recovered_at),
        &runnel_core::execution::NeverCancelled,
        policy,
        &mut bigquery,
    )
    .unwrap();

    assert!(reused);
    assert_eq!(recovery_source_http.calls, 0);
    assert_eq!(
        manifest.status,
        runnel_core::commit::TerminalStatus::Succeeded
    );
    assert_eq!(manifest.external_outputs.len(), 2);
    let pointer: runnel_core::commit::CommitPointer =
        serde_json::from_slice(&control.control.lock().unwrap().objects[pointer_path].bytes)
            .unwrap();
    assert!(pointer.active_run.is_none());
    assert_eq!(pointer.external_streams.len(), 2);
    assert_eq!(pointer.cursor_states.len(), 2);
    let requests = requests.lock().unwrap();
    assert_eq!(
        requests
            .iter()
            .filter(|(method, url, _)| {
                *method == runnel_bigquery::BigQueryHttpMethod::Post && url.ends_with("/jobs")
            })
            .count(),
        1,
        "cancellation recovery must reconcile rather than resubmit the provider job"
    );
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

#[cfg(feature = "airbyte-import")]
#[cfg(all(feature = "bigquery", feature = "http"))]
#[test]
fn bigquery_cli_claims_not_found_job_id_before_failing_and_rejects_late_submission() {
    let fixture = FixtureDir::new();
    let loaded = bigquery_incremental_fixture(&fixture, "bq-claim-test");
    let initial_time = DateTime::from_timestamp(1_700_000_000, 0).unwrap();
    let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
    let jobs = Arc::new(std::sync::Mutex::new(std::collections::BTreeMap::new()));
    let mut control = Store::default();
    // The first worker records its intent, but its jobs.insert never
    // reaches BigQuery (a stalled or fenced worker).
    let mut bigquery = runnel_bigquery::BigQueryRestClient::new(
        BigQueryReplies {
            requests: Arc::clone(&requests),
            jobs: Arc::clone(&jobs),
            drop_job_inserts: 1,
            ..BigQueryReplies::default()
        },
        BigQueryTestAuth,
    );
    let first = run_bigquery_with_ports(
        &loaded,
        "legacy",
        "bq-claim-run",
        "bq-claim-attempt",
        "test-worker",
        &Limits::default(),
        &mut control,
        &mut CursorReplies { calls: 0 },
        &mut NoSecrets,
        &mut AtClock(initial_time),
        &runnel_core::execution::NeverCancelled,
        bigquery_test_policy(),
        &mut bigquery,
    );
    assert!(matches!(first, Err(RunFailure::Execution(_))));
    let intent = runnel_bigquery::bigquery_control::read_bigquery_query_intent(
        &mut control,
        "bq-claim-test",
        "bq-claim-run",
        "bq-claim-attempt",
        Duration::from_secs(1),
    )
    .unwrap()
    .unwrap();
    let inserts = job_inserts(&requests);
    assert_eq!(inserts.len(), 1);
    let (late_job_id, late_query) = inserts[0].clone();
    assert_eq!(late_job_id, intent.job_id);
    assert!(jobs.lock().unwrap().is_empty());

    // Recovery sees "not found", burns the ID with the placeholder, and
    // only then records failure so a new run may start.
    let (manifest, reused) = run_bigquery_with_ports(
        &loaded,
        "legacy",
        "bq-claim-run",
        "bq-claim-attempt",
        "recovery-worker",
        &Limits::default(),
        &mut control,
        &mut CursorReplies { calls: 0 },
        &mut NoSecrets,
        &mut AtClock(initial_time + chrono::Duration::seconds(61)),
        &runnel_core::execution::NeverCancelled,
        bigquery_test_policy(),
        &mut bigquery,
    )
    .unwrap();
    assert!(reused);
    assert_eq!(manifest.status, runnel_core::commit::TerminalStatus::Failed);
    let failure = read_bq_failure(
        &mut control,
        "bq-claim-test",
        "bq-claim-run",
        "bq-claim-attempt",
    )
    .unwrap()
    .unwrap();
    assert_eq!(
        failure.reason,
        runnel_bigquery::bigquery_control::BigQueryQueryFailureReason::NotFound
    );
    assert_eq!(jobs.lock().unwrap()[&intent.job_id], JOB_ID_CLAIM_SQL);
    let inserts = job_inserts(&requests);
    assert_eq!(inserts.len(), 2);
    assert_eq!(
        inserts[1],
        (intent.job_id.clone(), JOB_ID_CLAIM_SQL.to_owned())
    );
    assert!(
        inserts.iter().all(|(id, query)| id != &intent.job_id
            || query == JOB_ID_CLAIM_SQL
            || query == &late_query),
        "recovery never resubmits the real query"
    );
    assert_eq!(
        inserts
            .iter()
            .filter(|(_, query)| query == &late_query)
            .count(),
        1
    );

    let (manifest, reused) = run_bigquery_with_ports(
        &loaded,
        "legacy",
        "bq-claim-next-run",
        "bq-claim-next-attempt",
        "test-worker",
        &Limits::default(),
        &mut control,
        &mut CursorReplies { calls: 0 },
        &mut NoSecrets,
        &mut AtClock(initial_time + chrono::Duration::seconds(62)),
        &runnel_core::execution::NeverCancelled,
        bigquery_test_policy(),
        &mut bigquery,
    )
    .unwrap();
    assert!(!reused);
    assert_eq!(
        manifest.status,
        runnel_core::commit::TerminalStatus::Succeeded
    );
    let pointer_path = "pipelines/bq-claim-test/commit-pointer.json";
    let committed = control.control.lock().unwrap().objects[pointer_path]
        .bytes
        .clone();
    let jobs_before = jobs.lock().unwrap().clone();

    // The fenced worker's delayed insert finally arrives: it is a
    // duplicate of the placeholder and is never accepted as the real job.
    assert_eq!(
        bigquery.submit_query(
            "test-project",
            &late_job_id,
            "US",
            &late_query,
            Duration::from_secs(2)
        ),
        Err(runnel_bigquery::BigQueryApiError::InvalidResponse)
    );
    assert_eq!(*jobs.lock().unwrap(), jobs_before);
    assert_eq!(jobs.lock().unwrap()[&late_job_id], JOB_ID_CLAIM_SQL);
    assert_eq!(
        control.control.lock().unwrap().objects[pointer_path].bytes,
        committed
    );
}

#[cfg(feature = "airbyte-import")]
#[cfg(all(feature = "bigquery", feature = "http"))]
#[test]
fn bigquery_cli_reconciles_real_job_when_job_id_claim_is_a_duplicate() {
    let fixture = FixtureDir::new();
    let loaded = bigquery_incremental_fixture(&fixture, "bq-claim-duplicate-test");
    let initial_time = DateTime::from_timestamp(1_700_000_000, 0).unwrap();
    let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
    let jobs = Arc::new(std::sync::Mutex::new(std::collections::BTreeMap::new()));
    let mut control = Store::default();
    // BigQuery accepts the real job, but the insert response is lost and
    // the next two jobs.get calls still report it as not found.
    let mut bigquery = runnel_bigquery::BigQueryRestClient::new(
        BigQueryReplies {
            requests: Arc::clone(&requests),
            jobs: Arc::clone(&jobs),
            lose_job_insert_responses: 1,
            hide_job_gets: 2,
            ..BigQueryReplies::default()
        },
        BigQueryTestAuth,
    );
    let first = run_bigquery_with_ports(
        &loaded,
        "legacy",
        "bq-duplicate-run",
        "bq-duplicate-attempt",
        "test-worker",
        &Limits::default(),
        &mut control,
        &mut CursorReplies { calls: 0 },
        &mut NoSecrets,
        &mut AtClock(initial_time),
        &runnel_core::execution::NeverCancelled,
        bigquery_test_policy(),
        &mut bigquery,
    );
    assert!(matches!(first, Err(RunFailure::Execution(_))));
    let pointer_path = "pipelines/bq-claim-duplicate-test/commit-pointer.json";
    let pointer: runnel_core::commit::CommitPointer =
        serde_json::from_slice(&control.control.lock().unwrap().objects[pointer_path].bytes)
            .unwrap();
    assert!(pointer.active_run.is_some());
    assert!(pointer.external_streams.is_empty());

    let (manifest, reused) = run_bigquery_with_ports(
        &loaded,
        "legacy",
        "bq-duplicate-run",
        "bq-duplicate-attempt",
        "recovery-worker",
        &Limits::default(),
        &mut control,
        &mut CursorReplies { calls: 0 },
        &mut NoSecrets,
        &mut AtClock(initial_time + chrono::Duration::seconds(61)),
        &runnel_core::execution::NeverCancelled,
        bigquery_test_policy(),
        &mut bigquery,
    )
    .unwrap();
    assert!(reused);
    assert_eq!(
        manifest.status,
        runnel_core::commit::TerminalStatus::Succeeded
    );
    let pointer: runnel_core::commit::CommitPointer =
        serde_json::from_slice(&control.control.lock().unwrap().objects[pointer_path].bytes)
            .unwrap();
    assert!(pointer.active_run.is_none());
    assert_eq!(pointer.external_streams.len(), 1);
    assert_eq!(pointer.cursor_states.len(), 1);
    let inserts = job_inserts(&requests);
    assert_eq!(inserts.len(), 2);
    assert_ne!(inserts[0].1, JOB_ID_CLAIM_SQL);
    assert_eq!(inserts[1].1, JOB_ID_CLAIM_SQL);
    assert_eq!(inserts[0].0, inserts[1].0);
    assert_eq!(jobs.lock().unwrap()[&inserts[0].0], inserts[0].1);
    assert!(
        read_bq_failure(
            &mut control,
            "bq-claim-duplicate-test",
            "bq-duplicate-run",
            "bq-duplicate-attempt",
        )
        .unwrap()
        .is_none()
    );
}

#[cfg(feature = "airbyte-import")]
#[cfg(all(feature = "bigquery", feature = "http"))]
#[test]
fn bigquery_cli_keeps_run_active_when_duplicate_claim_reveals_a_running_job() {
    let fixture = FixtureDir::new();
    let loaded = bigquery_incremental_fixture(&fixture, "bq-claim-running-test");
    let initial_time = DateTime::from_timestamp(1_700_000_000, 0).unwrap();
    let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
    let mut control = Store::default();
    let mut bigquery = runnel_bigquery::BigQueryRestClient::new(
        BigQueryReplies {
            requests: Arc::clone(&requests),
            lose_job_insert_responses: 1,
            hide_job_gets: 2,
            running_polls: 1,
            ..BigQueryReplies::default()
        },
        BigQueryTestAuth,
    );
    let run =
        |control: &mut Store,
         bigquery: &mut runnel_bigquery::BigQueryRestClient<BigQueryReplies, BigQueryTestAuth>,
         seconds: i64| {
            run_bigquery_with_ports(
                &loaded,
                "legacy",
                "bq-running-run",
                "bq-running-attempt",
                "test-worker",
                &Limits::default(),
                control,
                &mut CursorReplies { calls: 0 },
                &mut NoSecrets,
                &mut AtClock(initial_time + chrono::Duration::seconds(seconds)),
                &runnel_core::execution::NeverCancelled,
                bigquery_test_policy(),
                bigquery,
            )
        };
    assert!(matches!(
        run(&mut control, &mut bigquery, 0),
        Err(RunFailure::Execution(_))
    ));
    // The claim is a duplicate and the real job is still running: no
    // failure is recorded and the pipeline stays active.
    assert!(matches!(
        run(&mut control, &mut bigquery, 61),
        Err(RunFailure::Execution("pipeline_active"))
    ));
    assert!(
        read_bq_failure(
            &mut control,
            "bq-claim-running-test",
            "bq-running-run",
            "bq-running-attempt",
        )
        .unwrap()
        .is_none()
    );
    let (manifest, reused) = run(&mut control, &mut bigquery, 122).unwrap();
    assert!(reused);
    assert_eq!(
        manifest.status,
        runnel_core::commit::TerminalStatus::Succeeded
    );
    let inserts = job_inserts(&requests);
    assert_eq!(inserts.len(), 2, "one real insert and one duplicate claim");
    assert_eq!(inserts[1].1, JOB_ID_CLAIM_SQL);
}

#[cfg(feature = "airbyte-import")]
#[cfg(all(feature = "bigquery", feature = "http"))]
#[test]
fn bigquery_cli_keeps_run_active_when_job_id_claim_fails() {
    let fixture = FixtureDir::new();
    let loaded = bigquery_incremental_fixture(&fixture, "bq-claim-fails-test");
    let initial_time = DateTime::from_timestamp(1_700_000_000, 0).unwrap();
    let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
    let jobs = Arc::new(std::sync::Mutex::new(std::collections::BTreeMap::new()));
    let mut control = Store::default();
    // The real insert never arrives, and neither does the first claim.
    let mut bigquery = runnel_bigquery::BigQueryRestClient::new(
        BigQueryReplies {
            requests: Arc::clone(&requests),
            jobs: Arc::clone(&jobs),
            drop_job_inserts: 2,
            ..BigQueryReplies::default()
        },
        BigQueryTestAuth,
    );
    let run =
        |control: &mut Store,
         bigquery: &mut runnel_bigquery::BigQueryRestClient<BigQueryReplies, BigQueryTestAuth>,
         seconds: i64| {
            run_bigquery_with_ports(
                &loaded,
                "legacy",
                "bq-claim-fails-run",
                "bq-claim-fails-attempt",
                "test-worker",
                &Limits::default(),
                control,
                &mut CursorReplies { calls: 0 },
                &mut NoSecrets,
                &mut AtClock(initial_time + chrono::Duration::seconds(seconds)),
                &runnel_core::execution::NeverCancelled,
                bigquery_test_policy(),
                bigquery,
            )
        };
    let failure_record = |control: &mut Store| {
        read_bq_failure(
            control,
            "bq-claim-fails-test",
            "bq-claim-fails-run",
            "bq-claim-fails-attempt",
        )
        .unwrap()
    };
    let pointer_path = "pipelines/bq-claim-fails-test/commit-pointer.json";
    assert!(matches!(
        run(&mut control, &mut bigquery, 0),
        Err(RunFailure::Execution(_))
    ));

    // The job is not found, but the claim itself fails: nothing proves
    // the ID is burned, so no failure is recorded and the run stays.
    assert!(matches!(
        run(&mut control, &mut bigquery, 61),
        Err(RunFailure::Execution("pipeline_active"))
    ));
    assert!(failure_record(&mut control).is_none());
    let pointer: runnel_core::commit::CommitPointer =
        serde_json::from_slice(&control.control.lock().unwrap().objects[pointer_path].bytes)
            .unwrap();
    assert!(pointer.active_run.is_some());
    assert!(jobs.lock().unwrap().is_empty());
    let inserts = job_inserts(&requests);
    assert_eq!(inserts.len(), 2);
    assert_eq!(inserts[1].1, JOB_ID_CLAIM_SQL);

    // A later recovery with a working claim burns the ID, then records
    // not-found failure evidence.
    let (manifest, reused) = run(&mut control, &mut bigquery, 122).unwrap();
    assert!(reused);
    assert_eq!(manifest.status, runnel_core::commit::TerminalStatus::Failed);
    assert_eq!(
        failure_record(&mut control).unwrap().reason,
        runnel_bigquery::bigquery_control::BigQueryQueryFailureReason::NotFound
    );
    assert_eq!(
        jobs.lock().unwrap()[&inserts[0].0],
        JOB_ID_CLAIM_SQL,
        "the claim burned the real job's ID"
    );
}

#[cfg(feature = "airbyte-import")]
#[cfg(all(feature = "bigquery", feature = "http"))]
#[test]
fn bigquery_cli_recovery_claims_in_the_intent_project_after_config_change() {
    let first_fixture = FixtureDir::new();
    let original = bigquery_incremental_fixture(&first_fixture, "bq-moved-test");
    let second_fixture = FixtureDir::new();
    let moved =
        bigquery_incremental_fixture_in_project(&second_fixture, "bq-moved-test", "moved-project");
    let initial_time = DateTime::from_timestamp(1_700_000_000, 0).unwrap();
    let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
    let mut control = Store::default();
    let mut bigquery = runnel_bigquery::BigQueryRestClient::new(
        BigQueryReplies {
            requests: Arc::clone(&requests),
            drop_job_inserts: 1,
            ..BigQueryReplies::default()
        },
        BigQueryTestAuth,
    );
    assert!(matches!(
        run_bigquery_with_ports(
            &original,
            "legacy",
            "bq-moved-run",
            "bq-moved-attempt",
            "test-worker",
            &Limits::default(),
            &mut control,
            &mut CursorReplies { calls: 0 },
            &mut NoSecrets,
            &mut AtClock(initial_time),
            &runnel_core::execution::NeverCancelled,
            bigquery_test_policy(),
            &mut bigquery,
        ),
        Err(RunFailure::Execution(_))
    ));
    let intent = runnel_bigquery::bigquery_control::read_bigquery_query_intent(
        &mut control,
        "bq-moved-test",
        "bq-moved-run",
        "bq-moved-attempt",
        Duration::from_secs(1),
    )
    .unwrap()
    .unwrap();
    assert_eq!(intent.project_id.as_deref(), Some("test-project"));
    assert_eq!(intent.location.as_deref(), Some("US"));
    let before_recovery = requests.lock().unwrap().len();

    // The destination now names another project; recovery still
    // reconciles and claims the job where it was submitted.
    let (manifest, reused) = run_bigquery_with_ports(
        &moved,
        "legacy",
        "bq-moved-run",
        "bq-moved-attempt",
        "recovery-worker",
        &Limits::default(),
        &mut control,
        &mut CursorReplies { calls: 0 },
        &mut NoSecrets,
        &mut AtClock(initial_time + chrono::Duration::seconds(61)),
        &runnel_core::execution::NeverCancelled,
        bigquery_test_policy(),
        &mut bigquery,
    )
    .unwrap();
    assert!(reused);
    assert_eq!(manifest.status, runnel_core::commit::TerminalStatus::Failed);
    let requests = requests.lock().unwrap();
    let recovery_job_calls = requests[before_recovery..]
        .iter()
        .filter(|(_, url, _)| url.contains("/jobs"))
        .collect::<Vec<_>>();
    assert_eq!(recovery_job_calls.len(), 2, "reconcile, then claim");
    assert!(recovery_job_calls.iter().all(|(_, url, _)| {
        url.contains("/projects/test-project/jobs") && !url.contains("moved-project")
    }));
    let (_, _, claim_body) = recovery_job_calls[1];
    let claim: serde_json::Value = serde_json::from_slice(claim_body.as_ref().unwrap()).unwrap();
    assert_eq!(claim["jobReference"]["projectId"], "test-project");
    assert_eq!(claim["jobReference"]["location"], "US");
    assert_eq!(claim["jobReference"]["jobId"], intent.job_id.as_str());
    assert_eq!(claim["configuration"]["query"]["query"], JOB_ID_CLAIM_SQL);
}

#[cfg(feature = "airbyte-import")]
#[cfg(all(feature = "bigquery", feature = "http"))]
#[test]
fn bigquery_cli_reports_unowned_target_table_before_any_dml() {
    let fixture = FixtureDir::new();
    let loaded = bigquery_incremental_fixture(&fixture, "bq-owner-test");
    let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
    let mut control = Store::default();
    let mut bigquery = runnel_bigquery::BigQueryRestClient::new(
        BigQueryReplies {
            requests: Arc::clone(&requests),
            // Another pipeline's 128-bit hex ownership label.
            existing_table_label: Some("f".repeat(32)),
            ..BigQueryReplies::default()
        },
        BigQueryTestAuth,
    );
    let result = run_bigquery_with_ports(
        &loaded,
        "legacy",
        "bq-owner-run",
        "bq-owner-attempt",
        "test-worker",
        &Limits::default(),
        &mut control,
        &mut CursorReplies { calls: 0 },
        &mut NoSecrets,
        &mut FixedClock,
        &runnel_core::execution::NeverCancelled,
        bigquery_test_policy(),
        &mut bigquery,
    );
    assert!(matches!(
        result,
        Err(RunFailure::Execution("RNL-BIGQUERY-TABLE-NOT-OWNED"))
    ));
    assert!(job_inserts(&requests).is_empty());
    assert!(!requests.lock().unwrap().iter().any(|(method, url, _)| {
        *method == runnel_bigquery::BigQueryHttpMethod::Post
            && (url.ends_with("/tables") || url.contains("/insertAll"))
    }));
    let pointer: runnel_core::commit::CommitPointer = serde_json::from_slice(
        &control.control.lock().unwrap().objects["pipelines/bq-owner-test/commit-pointer.json"]
            .bytes,
    )
    .unwrap();
    assert!(pointer.active_run.is_none());
    assert!(pointer.external_streams.is_empty());
    assert!(pointer.cursor_states.is_empty());
    let manifest = runnel_core::commit::materialize_run_manifest(
        &mut control,
        "bq-owner-test",
        "bq-owner-run",
        Duration::from_secs(1),
    )
    .unwrap();
    assert_eq!(manifest.status, runnel_core::commit::TerminalStatus::Failed);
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

#[cfg(feature = "airbyte-import")]
#[cfg(all(feature = "gcs", feature = "http"))]
#[test]
fn extract_stages_bounded_avro_while_dry_run_and_check_never_write() {
    let fixture = FixtureDir::new();
    let source = fixture.write("manifest.json", r#"{
            "type":"DeclarativeSource","version":"7.28.0",
            "check":{"type":"CheckStream","stream_names":["items"]},
            "streams":[{"type":"DeclarativeStream","name":"items",
              "retriever":{"type":"SimpleRetriever",
                "requester":{"type":"HttpRequester","url":"https://example.invalid/items"},
                "record_selector":{"type":"RecordSelector","extractor":{"type":"DpathExtractor","field_path":["items"]}}},
              "schema_loader":{"type":"InlineSchemaLoader","schema":{"type":"object","required":["id"],"properties":{"id":{"type":"integer"}}}}}]}
"#);
    let pipeline = fixture.write(
        "pipeline.yaml",
        "id: synthetic\nstreams:\n  - name: items\n    sync_mode: full_refresh\n",
    );
    let destination = fixture.write("destination.yaml", "type: gcs\nbucket: example-bucket\nprefix: staged\nformat: avro\nwrite_mode: append\nschema:\n  type: object\n  required: [id]\n  properties:\n    id: {type: integer}\n");
    let mut loaded = load_files(&source, &pipeline, &destination).unwrap();
    let execution_reference = "job:runnel-job/execution:runnel-job-abc";
    attach_cloud_run_execution(&mut loaded, Some(execution_reference.into()));
    let store = Store::default();
    let mut http = Replies { calls: 0 };
    let mut control_store = store.clone();
    let lease = runnel_core::commit::LeasePolicy::new(
        Duration::from_secs(60),
        Duration::from_secs(5),
        Duration::from_secs(1),
        Duration::from_secs(30),
        Duration::from_secs(5),
    )
    .unwrap();
    let (manifest, reused) = run_with_ports(
        &loaded,
        "run-1",
        "attempt-1",
        "test-worker",
        &Limits::default(),
        store.clone(),
        &mut control_store,
        &mut http,
        &mut NoSecrets,
        &mut FixedClock,
        &runnel_core::execution::NeverCancelled,
        lease,
    )
    .unwrap();
    assert!(!reused);
    assert_eq!(
        manifest.status,
        runnel_core::commit::TerminalStatus::Succeeded
    );
    assert_eq!(manifest.counts.records, 1);
    let stream_key = &loaded.plan.selected_stream_descriptors()[0].stream_key;
    assert_eq!(
        manifest.source_schema_observations[stream_key],
        runnel_core::execution::SourceSchemaObservation {
            examined: 1,
            matching: 1,
            mismatching: 0
        }
    );
    assert_eq!(
        manifest.configuration.runtime_execution_id.as_deref(),
        Some(execution_reference)
    );
    let inspected = runnel_core::commit::inspect_run_status(
        &mut control_store,
        "synthetic",
        "run-1",
        Duration::from_secs(1),
    )
    .unwrap()
    .unwrap();
    assert!(matches!(
        inspected,
        runnel_core::commit::RunInspection::Terminal(status)
            if status.runtime_execution_id.as_deref() == Some(execution_reference)
    ));
    let cli_result = run_result_value(&manifest, false, Some("generated-key"));
    assert_eq!(cli_result["run_id"], "run-1");
    assert_eq!(cli_result["status"], "succeeded");
    assert_eq!(cli_result["outputs"].as_array().unwrap().len(), 1);
    assert_eq!(cli_result["idempotency_key"], "generated-key");
    assert_eq!(http.calls, 1);
    assert_eq!(
        store.objects.lock().unwrap()[0].0,
        "staged/_runnel/staging/synthetic/run-1/attempt-1/stream=items/part-00000.avro"
    );
    {
        let objects = store.objects.lock().unwrap();
        let reader = apache_avro::Reader::new(objects[0].1.as_slice()).unwrap();
        let values = reader.collect::<Result<Vec<_>, _>>().unwrap();
        assert_eq!(values.len(), 1);
        assert!(matches!(
            &values[0],
            apache_avro::types::Value::Record(fields)
                if fields.iter().any(|(name, value)| name == "_runnel_data_json" && value == &apache_avro::types::Value::String(r#"{"id":1}"#.into()))
        ));
    }
    let control_objects = store.control.lock().unwrap();
    let pointer_bytes = &control_objects.objects["pipelines/synthetic/commit-pointer.json"].bytes;
    let pointer: runnel_core::commit::CommitPointer =
        serde_json::from_slice(pointer_bytes).unwrap();
    drop(control_objects);
    assert_eq!(pointer.history.len(), 1);
    assert_eq!(pointer.history[0].objects.len(), 1);
    assert!(pointer.history[0].prepared_record.is_some());
    let prepared_reference = pointer.history[0].prepared_record.as_ref().unwrap();
    let prepared_bytes = store.control.lock().unwrap().objects[&prepared_reference.path]
        .bytes
        .clone();
    let prepared: runnel_core::commit::PreparedCommitRecord =
        serde_json::from_slice(&prepared_bytes).unwrap();
    assert_eq!(
        prepared.manifest_inputs.source_sha256,
        loaded.report.source_sha256
    );
    assert_eq!(
        prepared.manifest_inputs.source_semantic_sha256,
        loaded.report.source_semantic_sha256
    );
    assert_eq!(
        prepared.manifest_inputs.pipeline_sha256,
        loaded.report.pipeline_sha256
    );
    assert_eq!(
        prepared.manifest_inputs.destination_sha256,
        loaded.report.destination_sha256
    );
    assert_eq!(
        prepared.manifest_inputs.destination_bucket,
        "example-bucket"
    );
    assert_eq!(prepared.manifest_inputs.selected_streams, 1);
    assert_eq!(
        prepared.manifest_inputs.selected_stream_names,
        vec!["[null,\"items\"]"]
    );

    assert_eq!(manifest.outputs.len(), 1);
    assert!(matches!(
        prior_terminal(
            &mut control_store,
            "synthetic",
            "run-1",
            chrono::Utc::now(),
        )
        .unwrap(),
        Some(PriorRun::Terminal(existing)) if *existing == manifest
    ));
    assert_eq!(http.calls, 1);
    let initial_control_count = store.control.lock().unwrap().objects.len();
    runnel_core::commit::claim_run_with_manifest_inputs(
        &mut control_store,
        "synthetic",
        "active-run",
        "active-attempt",
        "other-worker",
        FixedClock.now(),
        lease,
        Duration::from_secs(5),
        manifest.configuration.clone(),
    )
    .unwrap();
    let mut retry_http = Replies { calls: 0 };
    let (retried_manifest, was_reused) = run_with_ports(
        &loaded,
        "run-1",
        "new-attempt-must-not-run",
        "retry-worker",
        &Limits::default(),
        store.clone(),
        &mut control_store,
        &mut retry_http,
        &mut NoSecrets,
        &mut FixedClock,
        &runnel_core::execution::NeverCancelled,
        lease,
    )
    .unwrap();
    assert!(was_reused);
    assert_eq!(retried_manifest, manifest);
    assert_eq!(retry_http.calls, 0);
    assert_eq!(
        store.control.lock().unwrap().objects.len(),
        initial_control_count
    );
    let active_pointer = control_store
        .read(
            "pipelines/synthetic/commit-pointer.json",
            Duration::from_secs(5),
        )
        .unwrap()
        .unwrap();
    let mut pointer: runnel_core::commit::CommitPointer =
        serde_json::from_slice(&active_pointer.bytes).unwrap();
    let active = pointer.active_run.as_mut().unwrap();
    active.created_at = Some(FixedClock.now() - chrono::Duration::seconds(2));
    active.lease_deadline = FixedClock.now() - chrono::Duration::seconds(1);
    control_store
        .compare_and_swap(
            "pipelines/synthetic/commit-pointer.json",
            Some(active_pointer.generation),
            serde_json::to_vec(&pointer).unwrap(),
            Duration::from_secs(5),
        )
        .unwrap();

    // Recovery of a different expired run must not bypass this run's terminal outcome.
    let (expired_retry, expired_reused) = run_with_ports(
        &loaded,
        "run-1",
        "expired-retry-must-not-run",
        "retry-worker",
        &Limits::default(),
        store.clone(),
        &mut control_store,
        &mut retry_http,
        &mut NoSecrets,
        &mut FixedClock,
        &runnel_core::execution::NeverCancelled,
        lease,
    )
    .unwrap();
    assert!(expired_reused);
    assert_eq!(expired_retry, manifest);
    assert_eq!(retry_http.calls, 0);

    let mut cancel_http = Replies { calls: 0 };
    let control_count_before_cancel = control_store.control.lock().unwrap().objects.len();
    let cancelled = run_with_ports(
        &loaded,
        "run-cancelled",
        "attempt-cancelled",
        "cancel-worker",
        &Limits::default(),
        store.clone(),
        &mut control_store,
        &mut cancel_http,
        &mut NoSecrets,
        &mut FixedClock,
        &CancelOnCheck {
            checks: std::cell::Cell::new(0),
            cancel_at: 1,
        },
        lease,
    )
    .unwrap_err();
    assert_eq!(cancelled.safe_code(), "cancelled");
    assert_eq!(
        cancelled.history_diagnostic().unwrap().failure,
        runnel_core::commit::HistoryReadFailure::Cancelled
    );
    assert_eq!(
        control_store.control.lock().unwrap().objects.len(),
        control_count_before_cancel,
        "cancellation before history lookup must not claim or write a terminal outcome"
    );
    assert_eq!(cancel_http.calls, 0);

    let mut failed_http = FailedReplies;
    let (failed, failed_reused) = run_with_ports(
        &loaded,
        "run-failed",
        "attempt-failed",
        "failed-worker",
        &Limits::default(),
        store.clone(),
        &mut control_store,
        &mut failed_http,
        &mut NoSecrets,
        &mut FixedClock,
        &runnel_core::execution::NeverCancelled,
        lease,
    )
    .unwrap();
    assert!(!failed_reused);
    assert_eq!(failed.status, runnel_core::commit::TerminalStatus::Failed);
    assert_eq!(failed.outputs.len(), 0);
    assert_eq!(store.objects.lock().unwrap().len(), 1);
    {
        let mut control = control_store.control.lock().unwrap();
        // The claim, the record-metadata reservation, then the commit: fence the commit.
        control.fence_on_cas = Some(control.cas_calls + 3);
    }
    let mut fenced_http = Replies { calls: 0 };
    let fenced = run_with_ports(
        &loaded,
        "run-fenced",
        "attempt-fenced",
        "stale-worker",
        &Limits::default(),
        store.clone(),
        &mut control_store,
        &mut fenced_http,
        &mut NoSecrets,
        &mut FixedClock,
        &runnel_core::execution::NeverCancelled,
        lease,
    );
    assert!(matches!(fenced, Err(RunFailure::Execution("lease_lost"))));
    assert_eq!(fenced_http.calls, 1);
    assert_eq!(store.objects.lock().unwrap().len(), 2); // staged but unreachable
    let pointer_bytes =
        store.control.lock().unwrap().objects["pipelines/synthetic/commit-pointer.json"]
            .bytes
            .clone();
    let final_pointer: runnel_core::commit::CommitPointer =
        serde_json::from_slice(&pointer_bytes).unwrap();
    assert_eq!(final_pointer.history.len(), 1);
    assert_eq!(final_pointer.terminal_outcomes.len(), 3);
    assert!(
        final_pointer
            .terminal_outcomes
            .iter()
            .all(|reference| !reference.path.contains("run-cancelled")),
        "a run cancelled before claiming has no terminal record"
    );
    assert!(final_pointer.active_run.is_some());
    let terminal_control_count = store.control.lock().unwrap().objects.len();

    let mut http = Replies { calls: 0 };
    let mut discard = runnel_core::execution::DiscardSink;
    loaded
        .plan
        .execute(
            &mut http,
            &mut NoSecrets,
            &mut FixedClock,
            &mut discard,
            &Limits::default(),
            mode(false, 1),
            &Default::default(),
        )
        .unwrap();
    let mut http = Replies { calls: 0 };
    loaded
        .plan
        .execute(
            &mut http,
            &mut NoSecrets,
            &mut FixedClock,
            &mut discard,
            &Limits::default(),
            mode(true, 1),
            &Default::default(),
        )
        .unwrap();
    assert_eq!(
        store.control.lock().unwrap().objects.len(),
        terminal_control_count
    );
    assert_eq!(store.objects.lock().unwrap().len(), 2);
    assert_eq!(fixture.count(), 3);
}

#[cfg(feature = "airbyte-import")]
#[cfg(all(feature = "gcs", feature = "http"))]
#[test]
fn full_refresh_overwrite_deduped_publishes_only_compacted_rows() {
    for output_format in ["avro", "parquet"] {
        {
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
                "schema_loader":{"type":"InlineSchemaLoader","schema":{"type":"object","required":["id"],"properties":{"id":{"type":"integer"},"value":{"type":"string"}}}}}]
            }"#,
        );
            let pipeline = fixture.write(
                "pipeline.yaml",
                "id: synthetic\nstreams:\n  - name: items\n    sync_mode: full_refresh\n",
            );
            let destination = fixture.write(
            "destination.yaml",
            &format!("type: gcs\nbucket: example-bucket\nformat: {output_format}\nwrite_mode: overwrite_deduped\nschema:\n  type: object\n  required: [id]\n  properties:\n    id: {{type: integer}}\n    value: {{type: string}}\n"),
        );
            let loaded = load_files(&source, &pipeline, &destination).unwrap();
            let store = Store::default();
            let mut control = store.clone();
            let lease = runnel_core::commit::LeasePolicy::new(
                Duration::from_secs(60),
                Duration::from_secs(5),
                Duration::from_secs(1),
                Duration::from_secs(30),
                Duration::from_secs(5),
            )
            .unwrap();
            let (manifest, reused) = run_with_ports(
                &loaded,
                "dedup-run",
                "dedup-attempt",
                "test-worker",
                &Limits::default(),
                store.clone(),
                &mut control,
                &mut DuplicateReplies,
                &mut NoSecrets,
                &mut FixedClock,
                &runnel_core::execution::NeverCancelled,
                lease,
            )
            .unwrap();
            assert!(!reused);
            assert_eq!(
                manifest.status,
                runnel_core::commit::TerminalStatus::Succeeded
            );
            assert_eq!(manifest.counts.records, 2);
            let pointer: runnel_core::commit::CommitPointer = serde_json::from_slice(
                &control
                    .read(
                        "pipelines/synthetic/commit-pointer.json",
                        Duration::from_secs(5),
                    )
                    .unwrap()
                    .unwrap()
                    .bytes,
            )
            .unwrap();
            let output = &pointer.streams["[null,\"items\"]"].objects[0];
            assert_eq!(output.records, 2);
            let bytes = store
                .objects
                .lock()
                .unwrap()
                .iter()
                .find(|(path, _)| path == &output.path)
                .unwrap()
                .1
                .clone();
            let rows = match output_format {
                "avro" => runnel_formats::decode_avro_records(&bytes, bytes.len(), 3).unwrap(),
                "parquet" => {
                    runnel_formats::decode_parquet_records(&bytes, bytes.len(), 3).unwrap()
                }
                _ => unreachable!(),
            };
            assert_eq!(rows.len(), 2);
            assert!(
                rows.iter()
                    .any(|row| row["id"] == 1 && row["value"] == "new")
            );
            assert!(rows.iter().any(|row| row["id"] == 2));
            assert!(!rows.iter().any(|row| row["value"] == "old"));
        }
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

#[cfg(all(feature = "gcs", feature = "http"))]
/// GCS dedup threads the stream's typed cursor through the
/// committed run, so a newest-first API keeps its newest row and an untyped
/// cursor fails validation. An unparseable cursor fails before publication
/// with the prior view and cursor intact: in full refresh the ranking step
/// inside compaction rejects it before anything is staged, and in
/// incremental mode cursor observation rejects it before compaction runs.
#[cfg(feature = "airbyte-import")]
#[test]
fn gcs_dedup_keeps_the_highest_cursor_row_and_fails_closed_on_bad_cursors() {
    let source_text = r#"{
          "type":"DeclarativeSource","version":"7.28.0",
          "check":{"type":"CheckStream","stream_names":["items"]},
          "streams":[{"type":"DeclarativeStream","name":"items",
            "retriever":{"type":"SimpleRetriever",
              "requester":{"type":"HttpRequester","url":"https://example.invalid/items"},
              "record_selector":{"type":"RecordSelector","extractor":{"type":"DpathExtractor","field_path":["items"]}}},
            "primary_key":"id",
            "incremental_sync":{"type":"DatetimeBasedCursor","cursor_field":"date","datetime_format":"%Y-%m-%d","start_datetime":"2020-01-01"},
            "schema_loader":{"type":"InlineSchemaLoader","schema":{"type":"object","required":["id"],"properties":{"id":{"type":"integer"},"date":{"type":"string","format":"date"},"value":{"type":"string"}}}}}]
        }"#;
    let lease = runnel_core::commit::LeasePolicy::new(
        Duration::from_secs(60),
        Duration::from_secs(5),
        Duration::from_secs(1),
        Duration::from_secs(30),
        Duration::from_secs(5),
    )
    .unwrap();
    let newest_first: &'static [u8] = br#"{"items":[{"id":1,"date":"2026-09-28","value":"newest"},{"id":1,"date":"2026-09-26","value":"stale"},{"id":2,"date":"2026-09-27","value":"other"}]}"#;
    for (sync_mode, write_mode) in [
        ("incremental", "append_deduped"),
        ("full_refresh", "overwrite_deduped"),
    ] {
        let fixture = FixtureDir::new();
        let source = fixture.write("manifest.json", source_text);
        let pipeline = fixture.write(
            "pipeline.yaml",
            &format!("id: winner\nstreams:\n  - name: items\n    sync_mode: {sync_mode}\n"),
        );
        let destination = |date: &str| {
            format!(
                "type: gcs\nbucket: example-bucket\nformat: avro\nwrite_mode: {write_mode}\nschema:\n  type: object\n  required: [id]\n  properties:\n    id: {{type: integer}}\n    date: {date}\n    value: {{type: string}}\n"
            )
        };
        let untyped = fixture.write("untyped.yaml", &destination("{type: string}"));
        let failure = match load_files(&source, &pipeline, &untyped) {
            Ok(_) => panic!("{write_mode}: an untyped cursor must fail validation"),
            Err(failure) => failure,
        };
        assert!(
            failure
                .0
                .iter()
                .any(|error| error.code == "RNL-DEDUP-CURSOR-UNTYPED"
                    && error.path == "/streams/0/incremental_sync/cursor_field"),
            "{write_mode}: {:?}",
            failure.0
        );

        let typed = fixture.write(
            "destination.yaml",
            &destination("{type: string, format: date}"),
        );
        let loaded = load_files(&source, &pipeline, &typed).unwrap();
        let store = Store::default();
        let mut control = store.clone();
        let (manifest, _) = run_with_ports(
            &loaded,
            "winner-run",
            "winner-attempt",
            "test-worker",
            &Limits::default(),
            store.clone(),
            &mut control,
            &mut BodyReplies(newest_first),
            &mut NoSecrets,
            &mut FixedClock,
            &runnel_core::execution::NeverCancelled,
            lease,
        )
        .unwrap();
        assert_eq!(
            manifest.status,
            runnel_core::commit::TerminalStatus::Succeeded,
            "{write_mode}"
        );
        let read_pointer = |control: &mut Store| -> runnel_core::commit::CommitPointer {
            serde_json::from_slice(
                &control
                    .read(
                        "pipelines/winner/commit-pointer.json",
                        Duration::from_secs(5),
                    )
                    .unwrap()
                    .unwrap()
                    .bytes,
            )
            .unwrap()
        };
        let pointer = read_pointer(&mut control);
        let output = &pointer.streams["[null,\"items\"]"].objects[0];
        let bytes = store
            .objects
            .lock()
            .unwrap()
            .iter()
            .find(|(path, _)| path == &output.path)
            .unwrap()
            .1
            .clone();
        let rows = runnel_formats::decode_avro_records(&bytes, bytes.len(), 3).unwrap();
        assert_eq!(rows.len(), 2, "{write_mode}");
        assert!(
            rows.iter()
                .any(|row| row["id"] == 1 && row["value"] == "newest"),
            "{write_mode}: the higher cursor must win over the later stale row: {rows:?}"
        );

        let staged_before = store.objects.lock().unwrap().len();
        let compaction = std::rc::Rc::new(std::cell::RefCell::new(None));
        let sink = CompactionProbe {
            inner: runnel_formats::ConfiguredRecordSink::new(
                store.clone(),
                loaded.plan.destination().unwrap(),
                loaded.pipeline_id.clone(),
                "bad-cursor-run".into(),
                "bad-cursor-attempt".into(),
                runnel_formats::BatchLimits::run_default(),
            )
            .unwrap(),
            compaction: compaction.clone(),
        };
        let outcome = loaded.plan.execute_and_commit_selected_streams(
            &mut control,
            &loaded.pipeline_id,
            "bad-cursor-run".into(),
            "bad-cursor-attempt".into(),
            "test-worker",
            lease,
            &runnel_core::execution::NeverCancelled,
            &mut BodyReplies(br#"{"items":[{"id":1,"date":"not-a-date","value":"bad"}]}"#),
            &mut NoSecrets,
            &mut ClockAt(DateTime::from_timestamp(1_790_812_800, 0).unwrap()),
            sink,
            &Limits::default(),
            &Default::default(),
        );
        assert_eq!(
            outcome.err(),
            Some(runnel_core::execution::CommittedExecutionError::Execution(
                ExecutionError::Response
            )),
            "{write_mode}"
        );
        // Mapping accepted the row (an incremental cursor skips a value it cannot read, as
        // the CDK does); compaction ranked it and failed with the ranking error (a writer
        // failure would be `Sink`).
        let compaction = compaction.borrow().clone();
        assert_eq!(
            compaction,
            Some(Err(ExecutionError::Response)),
            "{write_mode} {sync_mode}: the ranking step rejects the cursor"
        );
        assert_eq!(
            store.objects.lock().unwrap().len(),
            staged_before,
            "{write_mode}: nothing staged"
        );
        let after = read_pointer(&mut control);
        assert_eq!(
            after.streams, pointer.streams,
            "{write_mode}: prior view kept"
        );
        assert_eq!(
            after.cursor_states, pointer.cursor_states,
            "{write_mode}: prior cursor kept"
        );
    }
}

#[cfg(feature = "airbyte-import")]
#[cfg(all(feature = "gcs", feature = "http"))]
#[test]
fn gcs_mode_matrix_publishes_the_control_columns_for_non_dedup_modes() {
    let modes = [
        ("full_refresh", "append"),
        ("full_refresh", "overwrite"),
        ("incremental", "append"),
    ];
    for (source_mode, write_mode) in modes {
        for output_format in ["avro", "parquet"] {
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
                        "incremental_sync":{"type":"DatetimeBasedCursor","cursor_field":"date","datetime_format":"%Y-%m-%d","start_datetime":"2020-01-01"},
                        "schema_loader":{"type":"InlineSchemaLoader","schema":{"type":"object","required":["id","date"],"properties":{"id":{"type":"integer"},"date":{"type":"string","format":"date"}}}}}]
                    }"#,
                );
            let pipeline = fixture.write(
                "pipeline.yaml",
                &format!("id: matrix\nstreams:\n  - name: items\n    sync_mode: {source_mode}\n"),
            );
            let destination = fixture.write(
                    "destination.yaml",
                    &format!(
                        "type: gcs\nbucket: example-bucket\nformat: {output_format}\nwrite_mode: {write_mode}\nschema:\n  type: object\n  required: [id, date]\n  properties:\n    id: {{type: integer}}\n    date: {{type: string, format: date}}\n"
                    ),
                );
            let loaded = load_files(&source, &pipeline, &destination).unwrap();
            let store = Store::default();
            let mut control = store.clone();
            let lease = runnel_core::commit::LeasePolicy::new(
                Duration::from_secs(60),
                Duration::from_secs(5),
                Duration::from_secs(1),
                Duration::from_secs(30),
                Duration::from_secs(5),
            )
            .unwrap();
            let (manifest, reused) = run_with_ports(
                &loaded,
                "matrix-run",
                "matrix-attempt",
                "test-worker",
                &Limits::default(),
                store.clone(),
                &mut control,
                &mut CursorReplies { calls: 0 },
                &mut NoSecrets,
                &mut FixedClock,
                &runnel_core::execution::NeverCancelled,
                lease,
            )
            .unwrap();
            assert!(!reused);
            assert_eq!(
                manifest.status,
                runnel_core::commit::TerminalStatus::Succeeded,
                "{source_mode}/{write_mode}/{output_format}"
            );
            let pointer: runnel_core::commit::CommitPointer = serde_json::from_slice(
                &control
                    .read(
                        "pipelines/matrix/commit-pointer.json",
                        Duration::from_secs(5),
                    )
                    .unwrap()
                    .unwrap()
                    .bytes,
            )
            .unwrap();
            let reference = &pointer.streams["[null,\"items\"]"].objects[0];
            assert_eq!(reference.records, 1);
            let bytes = store
                .objects
                .lock()
                .unwrap()
                .iter()
                .find(|(path, _)| path == &reference.path)
                .unwrap()
                .1
                .clone();
            let rows = match output_format {
                "avro" => runnel_formats::decode_avro_records(&bytes, bytes.len(), 2).unwrap(),
                "parquet" => {
                    runnel_formats::decode_parquet_records(&bytes, bytes.len(), 2).unwrap()
                }
                _ => unreachable!(),
            };
            assert_eq!(rows.len(), 1);
            assert!(rows[0].get("_runnel_raw_id").is_some());
            assert_eq!(
                rows[0]["_runnel_data_json"],
                r#"{"date":"2026-09-27","id":1}"#
            );
            let metadata: serde_json::Value =
                serde_json::from_str(rows[0]["_runnel_metadata_json"].as_str().unwrap()).unwrap();
            assert_eq!(metadata["field_changes"], serde_json::json!([]));
            assert_eq!(metadata["run_id"], "matrix-run");
            assert_eq!(metadata["origin_type"], "run");
            assert!(rows[0].get("_runnel_loaded_at").is_some());
        }
    }
}

#[cfg(feature = "airbyte-import")]
#[cfg(all(feature = "gcs", feature = "http"))]
#[test]
fn deduplicated_gcs_failures_never_publish_staged_replacement() {
    struct CancelAfterStaging<'a> {
        store: &'a Store,
        enabled: bool,
    }
    impl CancellationPort for CancelAfterStaging<'_> {
        fn is_cancelled(&self) -> bool {
            self.enabled && !self.store.objects.lock().unwrap().is_empty()
        }
    }

    let source_text = r#"{
          "type":"DeclarativeSource","version":"7.28.0",
          "check":{"type":"CheckStream","stream_names":["items"]},
          "streams":[{"type":"DeclarativeStream","name":"items",
            "retriever":{"type":"SimpleRetriever",
              "requester":{"type":"HttpRequester","url":"https://example.invalid/items"},
              "record_selector":{"type":"RecordSelector","extractor":{"type":"DpathExtractor","field_path":["items"]}}},
            "primary_key":"id",
            "schema_loader":{"type":"InlineSchemaLoader","schema":{"type":"object","required":["id"],"properties":{"id":{"type":"integer"},"value":{"type":"string"}}}}}]
        }"#;
    let pipeline_text =
        "id: failure-matrix\nstreams:\n  - name: items\n    sync_mode: full_refresh\n";
    let destination_text = "type: gcs\nbucket: example-bucket\nformat: avro\nwrite_mode: overwrite_deduped\nschema:\n  type: object\n  required: [id]\n  properties:\n    id: {type: integer}\n    value: {type: string}\n";
    let lease = runnel_core::commit::LeasePolicy::new(
        Duration::from_secs(60),
        Duration::from_secs(5),
        Duration::from_secs(1),
        Duration::from_secs(30),
        Duration::from_secs(5),
    )
    .unwrap();

    for failure in ["output_verification", "cancellation_after_compaction"] {
        let fixture = FixtureDir::new();
        let source = fixture.write("manifest.json", source_text);
        let pipeline = fixture.write("pipeline.yaml", pipeline_text);
        let destination = fixture.write("destination.yaml", destination_text);
        let loaded = load_files(&source, &pipeline, &destination).unwrap();
        let store = Store {
            fail_verify_output: failure == "output_verification",
            ..Store::default()
        };
        let mut control = store.clone();
        // Cancel at the observable stage boundary, independent of how many
        // control checks request admission performs before compaction.
        let cancellation = CancelAfterStaging {
            store: &store,
            enabled: failure == "cancellation_after_compaction",
        };
        let result = run_with_ports(
            &loaded,
            "failure-run",
            "failure-attempt",
            "test-worker",
            &Limits::default(),
            store.clone(),
            &mut control,
            &mut DuplicateReplies,
            &mut NoSecrets,
            &mut FixedClock,
            &cancellation,
            lease,
        );
        if failure == "output_verification" {
            let (manifest, reused) = result.unwrap();
            assert!(!reused);
            assert_eq!(
                manifest.status,
                runnel_core::commit::TerminalStatus::Failed,
                "{manifest:?}"
            );
        } else {
            let (manifest, reused) = result.unwrap();
            assert!(!reused);
            assert_eq!(
                manifest.status,
                runnel_core::commit::TerminalStatus::Cancelled
            );
        }
        assert!(
            !store.objects.lock().unwrap().is_empty(),
            "{failure} did not stage an output"
        );
        let pointer: runnel_core::commit::CommitPointer = serde_json::from_slice(
            &control
                .read(
                    "pipelines/failure-matrix/commit-pointer.json",
                    Duration::from_secs(5),
                )
                .unwrap()
                .unwrap()
                .bytes,
        )
        .unwrap();
        assert!(
            !pointer.streams.contains_key("[null,\"items\"]"),
            "{failure} published a stream"
        );
        assert!(
            !pointer.cursor_states.contains_key("[null,\"items\"]"),
            "{failure} published a cursor"
        );
    }
}

#[cfg(feature = "airbyte-import")]
#[cfg(all(feature = "gcs", feature = "http"))]
#[test]
fn incremental_append_deduped_reads_exact_prior_view_and_advances_cursor_with_replacement() {
    for output_format in ["avro", "parquet"] {
        {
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
            let full_destination_yaml = format!(
                "type: gcs\nbucket: example-bucket\nformat: {output_format}\nwrite_mode: append\n{destination_schema}"
            );
            let full_destination = fixture.write("full-destination.yaml", &full_destination_yaml);
            let full_loaded = load_files(&source, &full_pipeline, &full_destination).unwrap();
            let store = Store::default();
            let mut control = store.clone();
            let lease = runnel_core::commit::LeasePolicy::new(
                Duration::from_secs(60),
                Duration::from_secs(5),
                Duration::from_secs(1),
                Duration::from_secs(30),
                Duration::from_secs(5),
            )
            .unwrap();
            run_with_ports(
                &full_loaded,
                "old-run",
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

            let incremental_pipeline = fixture.write(
                "incremental-pipeline.yaml",
                "id: synthetic\nstreams:\n  - name: items\n    sync_mode: incremental\n",
            );
            let incremental_destination_yaml = format!(
                "type: gcs\nbucket: example-bucket\nformat: {output_format}\nwrite_mode: append_deduped\n{destination_schema}"
            );
            let incremental_destination = fixture.write(
                "incremental-destination.yaml",
                &incremental_destination_yaml,
            );
            let incremental_loaded =
                load_files(&source, &incremental_pipeline, &incremental_destination).unwrap();
            let original_pointer: runnel_core::commit::CommitPointer = serde_json::from_slice(
                &control
                    .read(
                        "pipelines/synthetic/commit-pointer.json",
                        Duration::from_secs(5),
                    )
                    .unwrap()
                    .unwrap()
                    .bytes,
            )
            .unwrap();
            let original_view = original_pointer.streams["[null,\"items\"]"].clone();
            assert!(!original_view.objects.is_empty());
            control.fail_output_read = true;
            let (failed_read_manifest, reused) = run_with_ports(
                &incremental_loaded,
                "read-failure-run",
                "read-failure-attempt",
                "test-worker",
                &Limits::default(),
                store.clone(),
                &mut control,
                &mut IncrementalDuplicateReplies,
                &mut NoSecrets,
                &mut FixedClock,
                &runnel_core::execution::NeverCancelled,
                lease,
            )
            .unwrap();
            assert!(!reused);
            assert_eq!(
                failed_read_manifest.status,
                runnel_core::commit::TerminalStatus::Failed
            );
            control.fail_output_read = false;
            let pointer_after_read_failure: runnel_core::commit::CommitPointer =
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
                .unwrap();
            assert_eq!(
                pointer_after_read_failure.streams["[null,\"items\"]"],
                original_view
            );
            assert!(
                !pointer_after_read_failure
                    .cursor_states
                    .contains_key("[null,\"items\"]")
            );
            let (manifest, reused) = run_with_ports(
                &incremental_loaded,
                "incremental-run",
                "incremental-attempt",
                "test-worker",
                &Limits::default(),
                store.clone(),
                &mut control,
                &mut IncrementalDuplicateReplies,
                &mut NoSecrets,
                &mut FixedClock,
                &runnel_core::execution::NeverCancelled,
                lease,
            )
            .unwrap();
            assert!(!reused);
            assert_eq!(
                manifest.status,
                runnel_core::commit::TerminalStatus::Succeeded
            );
            assert_eq!(manifest.counts.records, 2);
            let pointer: runnel_core::commit::CommitPointer = serde_json::from_slice(
                &control
                    .read(
                        "pipelines/synthetic/commit-pointer.json",
                        Duration::from_secs(5),
                    )
                    .unwrap()
                    .unwrap()
                    .bytes,
            )
            .unwrap();
            let stream = &pointer.streams["[null,\"items\"]"];
            assert_eq!(
                stream.objects.len(),
                1,
                "dedup must replace the old file view"
            );
            assert_eq!(stream.objects[0].records, 2);
            assert_eq!(
                pointer.cursor_states["[null,\"items\"]"].value,
                serde_json::json!("2026-09-28")
            );
            let bytes = store
                .objects
                .lock()
                .unwrap()
                .iter()
                .find(|(path, _)| path == &stream.objects[0].path)
                .unwrap()
                .1
                .clone();
            let rows = match output_format {
                "avro" => runnel_formats::decode_avro_records(&bytes, bytes.len(), 3).unwrap(),
                "parquet" => {
                    runnel_formats::decode_parquet_records(&bytes, bytes.len(), 3).unwrap()
                }
                _ => unreachable!(),
            };
            assert!(
                rows.iter()
                    .any(|row| row["id"] == 1 && row["value"] == "new")
            );
            assert!(rows.iter().any(|row| row["id"] == 2));
        }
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

/// A real deduplicating sink reduces by the destination's primary key, which the request
/// interval does not decide. The refusal still applies: the run ends before the halves are read,
/// publishes nothing, and a retry under the same key returns that failure.
#[cfg(feature = "airbyte-import")]
#[cfg(all(feature = "gcs", feature = "http"))]
#[test]
fn a_split_after_a_delivered_page_is_refused_by_a_real_deduplicating_sink_and_publishes_nothing() {
    let fixture = FixtureDir::new();
    let source = fixture.write(
        "manifest.json",
        r#"{
          "type":"DeclarativeSource","version":"7.28.0",
          "check":{"type":"CheckStream","stream_names":["items"]},
          "streams":[{"type":"DeclarativeStream","name":"items",
            "retriever":{"type":"SimpleRetriever",
              "requester":{"type":"HttpRequester","url":"https://example.invalid/items",
                "error_handler":{"type":"DefaultErrorHandler","max_retries":0,
                  "response_filters":[{"type":"HttpResponseFilter","http_codes":[400],"action":"SPLIT_REQUEST_WINDOW"}]}},
              "request_window_splitting":{"type":"RequestWindowSplitting"},
              "paginator":{"type":"DefaultPaginator",
                "pagination_strategy":{"type":"PageIncrement","page_size":2,"start_from_page":1,"inject_on_first_request":true},
                "page_token_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"page"},
                "page_size_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"limit"}},
              "record_selector":{"type":"RecordSelector","extractor":{"type":"DpathExtractor","field_path":["items"]}}},
            "primary_key":"id",
            "incremental_sync":{"type":"DatetimeBasedCursor","cursor_field":"date","datetime_format":"%Y-%m-%d","start_datetime":"2020-01-01","end_datetime":"2020-01-04","step":"P4D","cursor_granularity":"P1D",
              "start_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"start"},
              "end_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"end"}},
            "schema_loader":{"type":"InlineSchemaLoader","schema":{"type":"object","required":["id"],"properties":{"id":{"type":"integer"},"date":{"type":"string","format":"date"},"value":{"type":"string"}}}}}]
        }"#,
    );
    let pipeline = fixture.write(
        "pipeline.yaml",
        "id: synthetic\nstreams:\n  - name: items\n    sync_mode: incremental\n",
    );
    let destination = fixture.write(
        "destination.yaml",
        "type: gcs\nbucket: example-bucket\nformat: avro\nwrite_mode: append_deduped\nschema:\n  type: object\n  required: [id]\n  properties:\n    id: {type: integer}\n    date: {type: string, format: date}\n    value: {type: string}\n",
    );
    let loaded = load_files(&source, &pipeline, &destination).unwrap();
    let store = Store::default();
    let mut control = store.clone();
    let lease = runnel_core::commit::LeasePolicy::new(
        Duration::from_secs(60),
        Duration::from_secs(5),
        Duration::from_secs(1),
        Duration::from_secs(30),
        Duration::from_secs(5),
    )
    .unwrap();
    let mut http = SplitAfterFirstPage { calls: 0 };
    let (manifest, reused) = run_with_ports(
        &loaded,
        "split-run",
        "split-attempt",
        "test-worker",
        &Limits::default(),
        store.clone(),
        &mut control,
        &mut http,
        &mut NoSecrets,
        &mut FixedClock,
        &runnel_core::execution::NeverCancelled,
        lease,
    )
    .unwrap();
    assert!(!reused);
    assert_eq!(manifest.status, runnel_core::commit::TerminalStatus::Failed);
    assert_eq!(
        http.calls, 2,
        "the halves of the window were read after the refusal"
    );
    // The terminal record keeps only the safe code; the diagnostic is printed at run time.
    assert_eq!(
        manifest.safe_error_code.as_deref(),
        Some("execution_failed")
    );
    assert!(manifest.outputs.is_empty());
    let pointer = control
        .read(
            "pipelines/synthetic/commit-pointer.json",
            Duration::from_secs(5),
        )
        .unwrap();
    if let Some(pointer) = pointer {
        let pointer: runnel_core::commit::CommitPointer =
            serde_json::from_slice(&pointer.bytes).unwrap();
        assert!(
            pointer.streams.is_empty(),
            "a refused run published a view: {:?}",
            pointer.streams
        );
        assert!(pointer.cursor_states.is_empty());
    }
}

/// Run in a child test process so the instance override cannot race other tests.
#[cfg(feature = "airbyte-import")]
#[cfg(all(feature = "gcs", feature = "http"))]
#[test]
fn append_deduped_completes_at_a_two_gib_instance() {
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "commands::run::tests::incremental_append_deduped_reads_exact_prior_view_and_advances_cursor_with_replacement"])
        .env("RUNNEL_INSTANCE_MEMORY_BYTES", "2147483648")
        .env_remove("RUNNEL_DEDUP_SPILL_DIR")
        .output().unwrap();
    assert!(
        output.status.success(),
        "{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(String::from_utf8_lossy(&output.stdout).contains("1 passed"));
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

#[cfg(feature = "airbyte-import")]
#[cfg(all(feature = "gcs", feature = "http"))]
#[test]
fn an_append_deduped_view_merges_every_n_runs_and_appends_deltas_between() {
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
    let pipeline = fixture.write(
        "pipeline.yaml",
        "id: synthetic\nstreams:\n  - name: items\n    sync_mode: incremental\n",
    );
    let destination = |name: &str, extra: &str| {
        fixture.write(
            name,
            &format!("type: gcs\nbucket: example-bucket\nformat: avro\nwrite_mode: append_deduped\n{extra}schema:\n  type: object\n  required: [id]\n  properties:\n    id: {{type: integer}}\n    date: {{type: string, format: date}}\n    value: {{type: string}}\n"),
        )
    };
    let loaded = load_files(
        &source,
        &pipeline,
        &destination("every-three.yaml", "compact_every_runs: 3\n"),
    )
    .unwrap();
    for (name, extra) in [
        ("zero.yaml", "compact_every_runs: 0\n"),
        ("text.yaml", "compact_every_runs: often\n"),
    ] {
        assert!(
            load_files(&source, &pipeline, &destination(name, extra)).is_err(),
            "{name}"
        );
    }
    let appending = fixture.write(
        "append.yaml",
        "type: gcs\nbucket: example-bucket\nformat: avro\nwrite_mode: append\ncompact_every_runs: 3\nschema:\n  type: object\n",
    );
    assert!(load_files(&source, &pipeline, &appending).is_err());
    // Without an incremental stream nothing appends between merges.
    let full_refresh = fixture.write(
        "full-refresh.yaml",
        "id: synthetic\nstreams:\n  - name: items\n    sync_mode: full_refresh\n",
    );
    assert!(
        load_files(
            &source,
            &full_refresh,
            &destination("every-three-full.yaml", "compact_every_runs: 3\n")
        )
        .is_err()
    );
    let store = Store::default();
    let mut control = store.clone();
    let view = |control: &mut Store| {
        let pointer: runnel_core::commit::CommitPointer = serde_json::from_slice(
            &control
                .read(
                    "pipelines/synthetic/commit-pointer.json",
                    Duration::from_secs(5),
                )
                .unwrap()
                .unwrap()
                .bytes,
        )
        .unwrap();
        let mut rows = pointer.streams["[null,\"items\"]"]
            .objects
            .iter()
            .flat_map(|object| {
                let bytes = store
                    .objects
                    .lock()
                    .unwrap()
                    .iter()
                    .find(|(path, _)| *path == object.path)
                    .map(|(_, bytes)| bytes.clone())
                    .unwrap();
                runnel_formats::decode_avro_records(&bytes, usize::MAX, usize::MAX).unwrap()
            })
            .map(|row| {
                (
                    row["id"].as_i64().unwrap(),
                    row["value"].as_str().unwrap().to_owned(),
                )
            })
            .collect::<Vec<_>>();
        rows.sort();
        rows
    };
    let mut views = Vec::new();
    for run in 1..=4 {
        let (manifest, _) = run_with_ports(
            &loaded,
            &format!("run-{run}"),
            "attempt",
            "test-worker",
            &Limits::default(),
            store.clone(),
            &mut control,
            &mut VersionReplies { run },
            &mut NoSecrets,
            &mut FixedClock,
            &runnel_core::execution::NeverCancelled,
            runnel_core::commit::gcs_run_lease_policy(60).unwrap(),
        )
        .unwrap();
        assert_eq!(
            manifest.status,
            runnel_core::commit::TerminalStatus::Succeeded,
            "run {run}: {:?}",
            manifest.safe_error_code
        );
        // Runs 2 and 3 only appended: their manifests say the view holds repeats.
        assert_eq!(manifest.dedup_deltas, matches!(run, 2 | 3), "run {run}");
        views.push(view(&mut control));
    }
    let row = |id: i64, value: &str| (id, value.to_owned());
    // Runs 2 and 3 append their own rows: record 1 is there once per run since the merge.
    assert_eq!(views[0], [row(1, "v1"), row(2, "new")]);
    assert_eq!(
        views[2],
        [
            row(1, "v1"),
            row(1, "v2"),
            row(1, "v3"),
            row(2, "new"),
            row(3, "new"),
            row(4, "new")
        ]
    );
    // Run 4 merges the view: one row per key, the latest version of record 1.
    assert_eq!(
        views[3],
        [
            row(1, "v4"),
            row(2, "new"),
            row(3, "new"),
            row(4, "new"),
            row(5, "new")
        ]
    );
    // A view holding half the run's record budget merges before its N runs, so a merge
    // never outgrows the budget: with 8 records, the third run (4 rows in view) merges.
    let store = Store::default();
    let mut control = store.clone();
    let mut merged = Vec::new();
    for run in 1..=3 {
        let (manifest, _) = run_with_ports(
            &loaded,
            &format!("small-{run}"),
            "attempt",
            "test-worker",
            &Limits {
                records: 8,
                ..Limits::default()
            },
            store.clone(),
            &mut control,
            &mut VersionReplies { run },
            &mut NoSecrets,
            &mut FixedClock,
            &runnel_core::execution::NeverCancelled,
            runnel_core::commit::gcs_run_lease_policy(60).unwrap(),
        )
        .unwrap();
        assert_eq!(
            manifest.status,
            runnel_core::commit::TerminalStatus::Succeeded
        );
        let pointer: runnel_core::commit::CommitPointer = serde_json::from_slice(
            &control
                .read(
                    "pipelines/synthetic/commit-pointer.json",
                    Duration::from_secs(5),
                )
                .unwrap()
                .unwrap()
                .bytes,
        )
        .unwrap();
        merged.push(pointer.history.last().unwrap().mode);
    }
    use runnel_core::commit::WriteMode::{Append, AppendDeduped};
    assert_eq!(merged, [AppendDeduped, Append, AppendDeduped]);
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

#[cfg(feature = "airbyte-import")]
#[cfg(all(feature = "gcs", feature = "http"))]
#[test]
fn verifying_staged_output_renews_the_lease_before_each_verification_batch() {
    // Verifying each of the 16 objects takes 5 s (the renewal timeout) of a 60 s lease: 80 s in
    // all, so the run must renew while it verifies, and no verification may be handed a sliver
    // of time near a renewal point. This store verifies one object in a batch, the port default,
    // so the lease is supervised before every object. The run deadline covers the work.
    let (result, mut control) =
        verification_lease_run(None, chrono::Duration::seconds(5), Duration::from_secs(600));
    let (manifest, _) = result.unwrap();
    assert_eq!(
        manifest.status,
        runnel_core::commit::TerminalStatus::Succeeded
    );
    // The commit verifies the 16 objects first (the manifest verifies them again after).
    let verifies = control.verify_cas_calls.lock().unwrap().clone();
    assert!(verifies.len() >= 16, "{verifies:?}");
    let renewals = verifies[..16]
        .windows(2)
        .filter(|pair| pair[1] > pair[0])
        .count();
    assert!(
        renewals >= 2,
        "the lease must renew while verifying: {verifies:?}"
    );
    let timeouts = control.verify_timeouts.lock().unwrap().clone();
    assert!(
        timeouts[..16]
            .iter()
            .all(|timeout| *timeout >= Duration::from_millis(2_500)
                && *timeout <= Duration::from_secs(5)),
        "{timeouts:?}"
    );
    let pointer = committed_pointer(&mut control);
    assert!(pointer.active_run.is_none());
    assert!(pointer.history.last().unwrap().prepared_record.is_some());
}

#[cfg(feature = "airbyte-import")]
#[cfg(all(feature = "gcs", feature = "http"))]
#[test]
fn a_store_that_verifies_in_batches_has_its_lease_renewed_between_batches_only() {
    // The commit supervises the lease once before each batch of at most 8 objects
    // (`commit_prepared`), not before each object: the 8 objects of a batch share one bounded
    // timeout and no renewal happens inside it. Each object takes 5 s, so the first batch ends
    // 40 s into the 60 s lease, past its 20 s renewal point, and the renewal waits for the next
    // batch. A batch that outlasts the lease is the risk this test covers.
    let (result, mut control) = verification_lease_run(
        Some(8),
        chrono::Duration::seconds(5),
        Duration::from_secs(600),
    );
    let (manifest, _) = result.unwrap();
    assert_eq!(
        manifest.status,
        runnel_core::commit::TerminalStatus::Succeeded
    );
    let verifies = control.verify_cas_calls.lock().unwrap().clone();
    assert!(verifies.len() >= 16, "{verifies:?}");
    for batch in verifies[..16].chunks(8) {
        assert!(
            batch.iter().all(|calls| *calls == batch[0]),
            "no renewal inside a batch: {verifies:?}"
        );
    }
    assert!(
        verifies[8] > verifies[0],
        "the lease renews before the second batch: {verifies:?}"
    );
    let pointer = committed_pointer(&mut control);
    assert!(pointer.active_run.is_none());
}

#[cfg(feature = "airbyte-import")]
#[cfg(all(feature = "gcs", feature = "http"))]
#[test]
fn verification_that_outlasts_the_run_deadline_loses_the_lease_and_publishes_nothing() {
    // Renewal cannot carry an attempt past `run_deadline + tolerated_clock_skew` from its claim
    // (30 s + 1 s here). Verifying 16 objects at 5 s each needs 80 s, so the lease is lost while
    // the commit verifies, before the pointer makes anything visible.
    let (result, mut control) =
        verification_lease_run(None, chrono::Duration::seconds(5), Duration::from_secs(30));
    assert!(
        matches!(&result, Err(RunFailure::Execution("lease_lost"))),
        "{:?}",
        result.err()
    );
    let pointer = committed_pointer(&mut control);
    assert!(pointer.streams.is_empty(), "nothing is published");
    assert!(pointer.history.is_empty());
}

#[cfg(feature = "airbyte-import")]
#[cfg(all(feature = "gcs", feature = "http"))]
#[test]
fn append_deduped_renews_lease_during_committed_reads_and_publishes_on_renewed_generation() {
    // Each committed read takes 40s of a 60s lease: the second read falls
    // past the renewal point, and the commit would land after the original
    // lease deadline unless the run renewed during the read loop.
    let run = committed_read_lease_run(chrono::Duration::seconds(40), false);
    let (manifest, reused) = run.result.unwrap();
    assert!(!reused);
    assert_eq!(
        manifest.status,
        runnel_core::commit::TerminalStatus::Succeeded
    );
    let reads = run.read_cas_calls;
    assert_eq!(reads.len(), 2, "both committed objects are read");
    assert!(
        reads[1] > reads[0],
        "the lease must renew between committed-object reads: {reads:?}"
    );
    // Freshly started or renewed leases leave the full renewal timeout.
    assert_eq!(
        run.read_timeouts,
        vec![Duration::from_secs(5), Duration::from_secs(5)]
    );
    assert_eq!(run.after.streams["[null,\"items\"]"].objects.len(), 1);
    assert_eq!(
        run.after.cursor_states["[null,\"items\"]"].value,
        serde_json::json!("2026-09-28")
    );
}

#[cfg(feature = "airbyte-import")]
#[cfg(all(feature = "gcs", feature = "http"))]
#[test]
fn committed_reads_near_the_renewal_point_are_bounded_by_it() {
    // The second read starts 17s into the lease, 3s before the 20s renewal
    // point and inside the 5s renewal timeout, so its timeout shrinks to 3s.
    let run = committed_read_lease_run(chrono::Duration::seconds(17), false);
    let (manifest, _) = run.result.unwrap();
    assert_eq!(
        manifest.status,
        runnel_core::commit::TerminalStatus::Succeeded
    );
    assert_eq!(
        run.read_cas_calls[0], run.read_cas_calls[1],
        "no renewal is due"
    );
    assert_eq!(
        run.read_timeouts,
        vec![Duration::from_secs(5), Duration::from_secs(3)]
    );
    assert!(run.read_timeouts[1] < Duration::from_secs(5));
}

#[cfg(feature = "airbyte-import")]
#[cfg(all(feature = "gcs", feature = "http"))]
#[test]
fn rejected_lease_renewal_during_committed_reads_keeps_prior_view_and_cursor() {
    // The renewal CAS due before the second read is fenced by a new owner,
    // so the run cannot record a Failed manifest and reports the lost lease.
    let run = committed_read_lease_run(chrono::Duration::seconds(40), true);
    assert!(
        matches!(run.result, Err(RunFailure::Execution("lease_lost"))),
        "unexpected outcome: {:?}",
        run.result.as_ref().map(|(manifest, _)| manifest.status)
    );
    assert_eq!(
        run.read_cas_calls.len(),
        1,
        "no read after a failed renewal"
    );
    assert_eq!(
        run.after.streams["[null,\"items\"]"],
        run.prior.streams["[null,\"items\"]"]
    );
    assert_eq!(run.after.cursor_states, run.prior.cursor_states);
    assert!(!run.after.cursor_states.contains_key("[null,\"items\"]"));
    assert_eq!(
        run.staged_after, run.staged_before,
        "no replacement is staged or published"
    );
}

#[cfg(feature = "airbyte-import")]
#[cfg(all(feature = "gcs", feature = "http"))]
#[test]
fn fresh_run_recovers_expired_owner_then_resumes_committed_incremental_cursor() {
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
                "incremental_sync":{"type":"DatetimeBasedCursor","cursor_field":"date","datetime_format":"%Y-%m-%d","start_datetime":"2026-09-01"},
                "schema_loader":{"type":"InlineSchemaLoader","schema":{"type":"object","properties":{"id":{"type":"integer"},"date":{"type":"string"}}}}}]
            }"#,
        );
    let pipeline = fixture.write(
        "pipeline.yaml",
        "id: synthetic\nstreams:\n  - name: items\n    sync_mode: incremental\n",
    );
    let destination = fixture.write("destination.yaml", "type: gcs\nbucket: example-bucket\nformat: avro\nwrite_mode: append\nschema:\n  type: object\n  properties:\n    id: {type: integer}\n");
    let loaded = load_files(&source, &pipeline, &destination).unwrap();
    let destination_config = loaded.plan.destination().unwrap().clone();
    let mut store = Store::default();
    let stream_key = "[null,\"items\"]".to_owned();
    let cursor_identity = loaded.plan.cursor_identity_of(0).unwrap().clone();
    let checkpoint = runnel_core::commit::CursorCheckpoint {
        boundary_records: Default::default(),
        http_validators: None,
        schema_version: runnel_core::commit::CURSOR_STATE_SCHEMA_VERSION,
        identity: cursor_identity,
        sync_mode: runnel_core::commit::SourceSyncMode::Incremental,
        kind: runnel_core::commit::CursorStateKind::Datetime,
        value: serde_json::json!("2026-09-24"),
    };
    let mut pointer = runnel_core::commit::CommitPointer {
        schema_version: runnel_core::commit::POINTER_SCHEMA_VERSION,
        ..Default::default()
    };
    pointer
        .cursor_states
        .insert(stream_key.clone(), checkpoint.clone());
    let pointer_path = "pipelines/synthetic/commit-pointer.json";
    store
        .compare_and_swap(
            pointer_path,
            None,
            serde_json::to_vec(&pointer).unwrap(),
            Duration::from_secs(5),
        )
        .unwrap();

    let expired_run = Uuid::new_v4().to_string();
    let expired_attempt = Uuid::new_v4().to_string();
    let now = DateTime::from_timestamp(1_790_000_000, 0).unwrap();
    let inputs = runnel_core::commit::ManifestInputs {
        schema_version: runnel_core::commit::MANIFEST_INPUTS_SCHEMA_VERSION,
        source_sha256: loaded.report.source_sha256.clone(),
        source_semantic_sha256: loaded.report.source_semantic_sha256.clone(),
        pipeline_sha256: loaded.report.pipeline_sha256.clone(),
        pipeline_semantic_sha256: loaded.report.pipeline_semantic_sha256.clone(),
        destination_sha256: loaded.report.destination_sha256.clone(),
        destination_semantic_sha256: loaded.report.destination_semantic_sha256.clone(),
        source_type: Some(loaded.source_type.clone()),
        destination_type: "gcs".into(),
        destination_bucket: destination_config.bucket.clone(),
        selected_streams: 1,
        selected_stream_names: vec![stream_key.clone()],
        runtime_execution_id: None,
    };
    runnel_core::commit::claim_run_with_manifest_inputs(
        &mut store.clone(),
        "synthetic",
        &expired_run,
        &expired_attempt,
        "old-local-worker",
        now,
        runnel_core::commit::LeasePolicy::new(
            Duration::from_secs(60),
            Duration::from_secs(5),
            Duration::from_secs(1),
            Duration::from_secs(120),
            Duration::from_secs(10),
        )
        .unwrap(),
        Duration::from_secs(5),
        inputs,
    )
    .unwrap();
    let mut control = store.clone();
    let active_pointer = control
        .read(pointer_path, Duration::from_secs(5))
        .unwrap()
        .unwrap();
    let mut pointer: runnel_core::commit::CommitPointer =
        serde_json::from_slice(&active_pointer.bytes).unwrap();
    let active = pointer.active_run.as_mut().unwrap();
    active.created_at = Some(now - chrono::Duration::days(2));
    active.lease_deadline = now - chrono::Duration::days(1);
    control
        .compare_and_swap(
            pointer_path,
            Some(active_pointer.generation),
            serde_json::to_vec(&pointer).unwrap(),
            Duration::from_secs(5),
        )
        .unwrap();

    let fresh_run = Uuid::new_v4().to_string();
    assert!(
        prior_terminal(&mut control, "synthetic", &fresh_run, now)
            .unwrap()
            .is_none()
    );
    let recovered_pointer: runnel_core::commit::CommitPointer = serde_json::from_slice(
        &control
            .read(pointer_path, Duration::from_secs(5))
            .unwrap()
            .unwrap()
            .bytes,
    )
    .unwrap();
    assert!(recovered_pointer.active_run.is_none());
    assert_eq!(recovered_pointer.cursor_states[&stream_key], checkpoint);
    assert_eq!(recovered_pointer.terminal_outcomes.len(), 1);

    let attempt = Uuid::new_v4().to_string();
    let sink = runnel_formats::ConfiguredRecordSink::new(
        store.clone(),
        &destination_config,
        loaded.pipeline_id.clone(),
        fresh_run.clone(),
        attempt.clone(),
        runnel_formats::BatchLimits {
            records: 10,
            bytes: 4096,
            upload_timeout: Duration::from_secs(5),
        },
    )
    .unwrap();
    let mut http = CursorReplies { calls: 0 };
    let committed = loaded
        .plan
        .execute_and_commit_selected_streams(
            &mut control,
            "synthetic",
            fresh_run.clone(),
            attempt,
            "fresh-local-worker",
            runnel_core::commit::LeasePolicy::new(
                Duration::from_secs(60),
                Duration::from_secs(5),
                Duration::from_secs(1),
                Duration::from_secs(120),
                Duration::from_secs(10),
            )
            .unwrap(),
            &runnel_core::execution::NeverCancelled,
            &mut http,
            &mut NoSecrets,
            &mut ClockAt(DateTime::from_timestamp(1_790_812_800, 0).unwrap()),
            sink,
            &Limits::default(),
            &Default::default(),
        )
        .unwrap();
    assert_eq!(http.calls, 1);
    assert_eq!(committed.outcome.report.records, 1);
    let final_pointer: runnel_core::commit::CommitPointer = serde_json::from_slice(
        &control
            .read(pointer_path, Duration::from_secs(5))
            .unwrap()
            .unwrap()
            .bytes,
    )
    .unwrap();
    assert_eq!(
        final_pointer.cursor_states[&stream_key].value,
        serde_json::json!("2026-09-27")
    );
    assert_eq!(final_pointer.terminal_outcomes.len(), 2);
}

#[cfg(feature = "airbyte-import")]
#[cfg(all(feature = "gcs", feature = "http"))]
#[test]
fn extract_selects_configured_parquet_while_dry_run_and_check_never_write() {
    let fixture = FixtureDir::new();
    let source = fixture.write("manifest.json", r#"{
            "type":"DeclarativeSource","version":"7.28.0",
            "check":{"type":"CheckStream","stream_names":["items"]},
            "streams":[{"type":"DeclarativeStream","name":"items",
              "retriever":{"type":"SimpleRetriever",
                "requester":{"type":"HttpRequester","url":"https://example.invalid/items"},
                "record_selector":{"type":"RecordSelector","extractor":{"type":"DpathExtractor","field_path":["items"]}}},
              "schema_loader":{"type":"InlineSchemaLoader","schema":{"type":"object","required":["id"],"properties":{"id":{"type":"integer"}}}}}]}
"#);
    let pipeline = fixture.write(
        "pipeline.yaml",
        "id: synthetic\nstreams:\n  - name: items\n    sync_mode: full_refresh\n",
    );
    let destination_file = fixture.write("destination.yaml", "type: gcs\nbucket: example-bucket\nprefix: staged\nformat: parquet\nwrite_mode: append\nschema:\n  type: object\n  required: [id]\n  properties:\n    id: {type: integer}\n");
    let loaded = load_files(&source, &pipeline, &destination_file).unwrap();
    let destination = loaded
        .plan
        .destination()
        .cloned()
        .expect("destination configuration is typed");
    let store = Store::default();
    let objects = store.objects.clone();
    let mut sink = runnel_formats::ConfiguredRecordSink::new(
        store,
        &destination,
        "synthetic".into(),
        "run-1".into(),
        "attempt-1".into(),
        runnel_formats::BatchLimits {
            records: 2,
            bytes: 4096,
            upload_timeout: Duration::from_secs(5),
        },
    )
    .unwrap();
    let mut http = Replies { calls: 0 };
    loaded
        .plan
        .execute(
            &mut http,
            &mut NoSecrets,
            &mut FixedClock,
            &mut sink,
            &Limits::default(),
            runnel_core::execution::Mode::Extract,
            &Default::default(),
        )
        .unwrap();
    let output = sink.finish().unwrap();
    assert_eq!(output.objects.len(), 1);
    assert_eq!(
        output.objects[0].path,
        "staged/_runnel/staging/synthetic/run-1/attempt-1/stream=items/part-00000.parquet"
    );
    {
        let stored = objects.lock().unwrap();
        assert_eq!(stored.len(), 1);
        assert!(stored[0].1.starts_with(b"PAR1"));
        assert!(stored[0].1.ends_with(b"PAR1"));
    }

    let mut discard = runnel_core::execution::DiscardSink;
    let mut http = Replies { calls: 0 };
    loaded
        .plan
        .execute(
            &mut http,
            &mut NoSecrets,
            &mut FixedClock,
            &mut discard,
            &Limits::default(),
            mode(false, 1),
            &Default::default(),
        )
        .unwrap();
    let mut http = Replies { calls: 0 };
    loaded
        .plan
        .execute(
            &mut http,
            &mut NoSecrets,
            &mut FixedClock,
            &mut discard,
            &Limits::default(),
            mode(true, 1),
            &Default::default(),
        )
        .unwrap();
    assert_eq!(objects.lock().unwrap().len(), 1);
    assert_eq!(fixture.count(), 3);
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

#[cfg(feature = "airbyte-import")]
#[cfg(all(feature = "bigquery", feature = "http"))]
#[test]
fn a_bigquery_backfill_longer_than_one_run_finishes_over_runs_that_each_succeed() {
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
            "incremental_sync":{"type":"DatetimeBasedCursor","cursor_field":"date","datetime_format":"%Y-%m-%d",
              "cursor_granularity":"P1D","step":"P1D",
              "start_datetime":"2024-01-01","end_datetime":"2024-01-04",
              "start_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"start"},
              "end_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"end"}},
            "schema_loader":{"type":"InlineSchemaLoader","schema":{"type":"object","required":["id"],"properties":{"id":{"type":"integer"},"date":{"type":"string","format":"date"}}}}}]
        }"#,
    );
    let pipeline = |name: &str, granularity: &str| {
        fixture.write(
            name,
            &format!("id: bq-backfill\n{granularity}streams:\n  - name: items\n    sync_mode: incremental\n"),
        )
    };
    let destination = fixture.write(
        "destination.yaml",
        "type: bigquery\nproject_id: test-project\ndataset_id: test_dataset\nlocation: US\ntable_prefix: runnel\nwrite_mode: append\nschema:\n  type: object\n  required: [id]\n  properties:\n    id: {type: integer}\n    date: {type: string, format: date}\n",
    );
    let checkpointed = pipeline("checkpoint.yaml", "commit_granularity: window\n");
    let per_run = pipeline("run.yaml", "");
    let mut control = Store::default();
    let mut bigquery =
        runnel_bigquery::BigQueryRestClient::new(BigQueryReplies::default(), BigQueryTestAuth);
    let two_windows = Limits {
        partitions: 2,
        ..Limits::default()
    };
    let lease = || {
        runnel_core::commit::LeasePolicy::new(
            Duration::from_secs(60),
            Duration::from_secs(5),
            Duration::from_secs(1),
            Duration::from_secs(30),
            Duration::from_secs(5),
        )
        .unwrap()
    };
    let clock = || {
        AtClock(
            DateTime::parse_from_rfc3339("2026-01-01T00:00:00Z")
                .unwrap()
                .to_utc(),
        )
    };
    let cursor = |control: &Store| {
        let pointer: runnel_core::commit::CommitPointer = serde_json::from_slice(
            &control.control.lock().unwrap().objects["pipelines/bq-backfill/commit-pointer.json"]
                .bytes,
        )
        .unwrap();
        pointer
            .cursor_states
            .values()
            .next()
            .and_then(|state| state.value.as_str().map(str::to_owned))
    };
    // Without checkpoints a run that cannot hold every window fails before its first request.
    let loaded = load_files(&source, &per_run, &destination).unwrap();
    assert_eq!(
        loaded.commit_granularity,
        runnel_core::CommitGranularity::Run
    );
    let mut http = DailyRecords {
        days: Vec::new(),
        fail_on: None,
    };
    let refused = run_bigquery_with_ports(
        &loaded,
        "legacy",
        "run-0",
        "attempt-0",
        "test-worker",
        &two_windows,
        &mut control,
        &mut http,
        &mut NoSecrets,
        &mut clock(),
        &runnel_core::execution::NeverCancelled,
        lease(),
        &mut bigquery,
    );
    assert!(!refused.is_ok_and(
        |(manifest, _)| manifest.status == runnel_core::commit::TerminalStatus::Succeeded
    ));
    assert!(http.days.is_empty());
    // A checkpointed run that fails in its second window keeps none of its windows: BigQuery
    // commits them only with the run.
    let loaded = load_files(&source, &checkpointed, &destination).unwrap();
    let failed = run_bigquery_with_ports(
        &loaded,
        "legacy",
        "run-failed",
        "attempt-failed",
        "test-worker",
        &two_windows,
        &mut control,
        &mut DailyRecords {
            days: Vec::new(),
            fail_on: Some("2024-01-02"),
        },
        &mut NoSecrets,
        &mut clock(),
        &runnel_core::execution::NeverCancelled,
        lease(),
        &mut bigquery,
    );
    assert!(!failed.is_ok_and(
        |(manifest, _)| manifest.status == runnel_core::commit::TerminalStatus::Succeeded
    ));
    assert_eq!(cursor(&control), None);
    // With them, each run publishes the windows it held and the next continues.
    let mut cursors = Vec::new();
    for run in 1..=3 {
        let (manifest, _) = run_bigquery_with_ports(
            &loaded,
            "legacy",
            &format!("run-{run}"),
            &format!("attempt-{run}"),
            "test-worker",
            &two_windows,
            &mut control,
            &mut http,
            &mut NoSecrets,
            &mut clock(),
            &runnel_core::execution::NeverCancelled,
            lease(),
            &mut bigquery,
        )
        .unwrap();
        assert_eq!(
            manifest.status,
            runnel_core::commit::TerminalStatus::Succeeded,
            "run {run}: {:?}",
            manifest.safe_error_code
        );
        // The manifest says whether the backfill continues with the next run.
        assert_eq!(manifest.windows_remaining, run < 3, "run {run}");
        cursors.push(cursor(&control));
    }
    assert_eq!(
        cursors,
        [
            Some("2024-01-02".to_owned()),
            Some("2024-01-03".to_owned()),
            Some("2024-01-04".to_owned())
        ]
    );
    assert_eq!(
        http.days,
        [
            "2024-01-01",
            "2024-01-02",
            "2024-01-02",
            "2024-01-03",
            "2024-01-03",
            "2024-01-04"
        ]
    );
}

#[cfg(feature = "airbyte-import")]
#[cfg(all(feature = "gcs", feature = "http"))]
#[test]
fn a_gcs_backfill_longer_than_one_run_succeeds_run_by_run_and_says_windows_remain() {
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
            "incremental_sync":{"type":"DatetimeBasedCursor","cursor_field":"date","datetime_format":"%Y-%m-%d",
              "cursor_granularity":"P1D","step":"P1D",
              "start_datetime":"2024-01-01","end_datetime":"2024-01-04",
              "start_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"start"},
              "end_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"end"}},
            "schema_loader":{"type":"InlineSchemaLoader","schema":{"type":"object","required":["id"],"properties":{"id":{"type":"integer"},"date":{"type":"string","format":"date"}}}}}]
        }"#,
    );
    let pipeline = fixture.write(
        "pipeline.yaml",
        "id: synthetic\ncommit_granularity: window\nstreams:\n  - name: items\n    sync_mode: incremental\n",
    );
    let destination = fixture.write(
        "destination.yaml",
        "type: gcs\nbucket: example-bucket\nformat: avro\nwrite_mode: append\nschema:\n  type: object\n  required: [id]\n  properties:\n    id: {type: integer}\n    date: {type: string, format: date}\n",
    );
    let loaded = load_files(&source, &pipeline, &destination).unwrap();
    let store = Store::default();
    let mut control = store.clone();
    let mut http = DailyRecords {
        days: Vec::new(),
        fail_on: None,
    };
    let mut flags = Vec::new();
    for run in 1..=3 {
        let (manifest, _) = run_with_ports(
            &loaded,
            &format!("run-{run}"),
            "attempt",
            "test-worker",
            &Limits {
                partitions: 2,
                ..Limits::default()
            },
            store.clone(),
            &mut control,
            &mut http,
            &mut NoSecrets,
            &mut SharedClock(std::sync::Arc::new(std::sync::Mutex::new(
                DateTime::parse_from_rfc3339("2026-01-01T00:00:00Z")
                    .unwrap()
                    .to_utc(),
            ))),
            &runnel_core::execution::NeverCancelled,
            runnel_core::commit::gcs_run_lease_policy(60).unwrap(),
        )
        .unwrap();
        assert_eq!(
            manifest.status,
            runnel_core::commit::TerminalStatus::Succeeded,
            "run {run}: {:?}",
            manifest.safe_error_code
        );
        flags.push(manifest.windows_remaining);
        assert_eq!(
            run_result_value(&manifest, false, None).get("windows_remaining"),
            manifest
                .windows_remaining
                .then_some(&serde_json::json!(true))
        );
    }
    assert_eq!(flags, [true, true, false]);
    let pointer: runnel_core::commit::CommitPointer = serde_json::from_slice(
        &control
            .read(
                "pipelines/synthetic/commit-pointer.json",
                Duration::from_secs(5),
            )
            .unwrap()
            .unwrap()
            .bytes,
    )
    .unwrap();
    assert!(pointer.active_run.is_none());
    assert_eq!(
        pointer
            .cursor_states
            .values()
            .next()
            .and_then(|state| state.value.as_str()),
        Some("2024-01-04")
    );
    // Each run re-reads the window its cursor ended in, and `append` keeps both copies.
    let ids = pointer
        .streams
        .values()
        .flat_map(|view| view.objects.clone())
        .flat_map(|object| {
            let bytes = store
                .objects
                .lock()
                .unwrap()
                .iter()
                .find(|(path, _)| *path == object.path)
                .map(|(_, bytes)| bytes.clone())
                .unwrap();
            runnel_formats::decode_avro_records(&bytes, usize::MAX, usize::MAX).unwrap()
        })
        .map(|record| record["id"].as_i64().unwrap())
        .collect::<std::collections::BTreeSet<_>>();
    assert_eq!(ids, std::collections::BTreeSet::from([1, 2, 3, 4]));
}

#[cfg(feature = "airbyte-import")]
#[cfg(all(feature = "gcs", feature = "http"))]
#[test]
fn a_checkpoint_the_commit_protocol_refuses_ends_the_run_as_a_commit_failure() {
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
            "incremental_sync":{"type":"DatetimeBasedCursor","cursor_field":"date","datetime_format":"%Y-%m-%d",
              "cursor_granularity":"P1D","step":"P1D",
              "start_datetime":"2024-01-01","end_datetime":"2024-01-04",
              "start_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"start"},
              "end_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"end"}},
            "schema_loader":{"type":"InlineSchemaLoader","schema":{"type":"object","required":["id"],"properties":{"id":{"type":"integer"},"date":{"type":"string","format":"date"}}}}}]
        }"#,
    );
    let pipeline = fixture.write(
        "pipeline.yaml",
        "id: synthetic\ncommit_granularity: window\nstreams:\n  - name: items\n    sync_mode: incremental\n",
    );
    let destination = fixture.write(
        "destination.yaml",
        "type: gcs\nbucket: example-bucket\nformat: avro\nwrite_mode: append\nschema:\n  type: object\n  required: [id]\n  properties:\n    id: {type: integer}\n    date: {type: string, format: date}\n",
    );
    let loaded = load_files(&source, &pipeline, &destination).unwrap();
    // A stream that can never checkpoint (no step: one window) is refused, not run per run.
    let unstepped = fixture.write(
        "unstepped.json",
        &std::fs::read_to_string(&source)
            .unwrap()
            .replace(r#""cursor_granularity":"P1D","step":"P1D","#, ""),
    );
    let Err(refused) = load_files(&unstepped, &pipeline, &destination) else {
        panic!("a checkpointed stream without a step loaded");
    };
    assert!(
        refused
            .0
            .iter()
            .any(|diagnostic| diagnostic.code == "RNL-COMMIT-GRANULARITY-INVALID"),
        "{:?}",
        refused.0
    );
    let store = Store::default();
    // The staged objects cannot be verified: the first checkpoint's publication fails.
    let mut control = Store {
        fail_verify_output: true,
        ..store.clone()
    };
    let (manifest, _) = run_with_ports(
        &loaded,
        "run-1",
        "attempt",
        "test-worker",
        &Limits::default(),
        store.clone(),
        &mut control,
        &mut DailyRecords {
            days: Vec::new(),
            fail_on: None,
        },
        &mut NoSecrets,
        &mut SharedClock(std::sync::Arc::new(std::sync::Mutex::new(
            DateTime::parse_from_rfc3339("2026-01-01T00:00:00Z")
                .unwrap()
                .to_utc(),
        ))),
        &runnel_core::execution::NeverCancelled,
        runnel_core::commit::gcs_run_lease_policy(60).unwrap(),
    )
    .unwrap();
    assert_eq!(manifest.status, runnel_core::commit::TerminalStatus::Failed);
    assert_eq!(manifest.safe_error_code.as_deref(), Some("commit_failed"));
}

#[cfg(feature = "airbyte-import")]
#[cfg(all(feature = "gcs", feature = "http"))]
#[test]
fn a_gcs_append_backfill_keeps_its_checkpointed_windows_when_a_later_window_fails() {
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
            "incremental_sync":{"type":"DatetimeBasedCursor","cursor_field":"date","datetime_format":"%Y-%m-%d",
              "cursor_granularity":"P1D","step":"P1D",
              "start_datetime":"2024-01-01","end_datetime":"2024-01-04",
              "start_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"start"},
              "end_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"end"}},
            "schema_loader":{"type":"InlineSchemaLoader","schema":{"type":"object","required":["id"],"properties":{"id":{"type":"integer"},"date":{"type":"string","format":"date"}}}}}]
        }"#,
    );
    let pipeline = fixture.write(
        "pipeline.yaml",
        "id: synthetic\ncommit_granularity: window\nstreams:\n  - name: items\n    sync_mode: incremental\n",
    );
    let destination = fixture.write(
        "destination.yaml",
        "type: gcs\nbucket: example-bucket\nformat: avro\nwrite_mode: append\nschema:\n  type: object\n  required: [id]\n  properties:\n    id: {type: integer}\n    date: {type: string, format: date}\n",
    );
    let loaded = load_files(&source, &pipeline, &destination).unwrap();
    // A deduplicated GCS view is merged once per run, so it cannot checkpoint.
    let deduped = fixture.write(
        "deduped.yaml",
        &std::fs::read_to_string(&destination)
            .unwrap()
            .replace("write_mode: append", "write_mode: append_deduped"),
    );
    assert!(load_files(&source, &pipeline, &deduped).is_err());
    let store = Store::default();
    let mut control = store.clone();
    let run = |control: &mut Store, run_id: &str, http: &mut DailyRecords| {
        run_with_ports(
            &loaded,
            run_id,
            "attempt",
            "test-worker",
            &Limits::default(),
            store.clone(),
            control,
            http,
            &mut NoSecrets,
            &mut SharedClock(std::sync::Arc::new(std::sync::Mutex::new(
                DateTime::parse_from_rfc3339("2026-01-01T00:00:00Z")
                    .unwrap()
                    .to_utc(),
            ))),
            &runnel_core::execution::NeverCancelled,
            runnel_core::commit::gcs_run_lease_policy(60).unwrap(),
        )
    };
    let committed = |control: &mut Store| {
        let pointer: runnel_core::commit::CommitPointer = serde_json::from_slice(
            &control
                .read(
                    "pipelines/synthetic/commit-pointer.json",
                    Duration::from_secs(5),
                )
                .unwrap()
                .unwrap()
                .bytes,
        )
        .unwrap();
        let ids = pointer
            .streams
            .values()
            .flat_map(|view| view.objects.clone())
            .flat_map(|object| {
                let bytes = store
                    .objects
                    .lock()
                    .unwrap()
                    .iter()
                    .find(|(path, _)| *path == object.path)
                    .map(|(_, bytes)| bytes.clone())
                    .unwrap();
                runnel_formats::decode_avro_records(&bytes, usize::MAX, usize::MAX).unwrap()
            })
            .map(|record| record["id"].as_i64().unwrap())
            .collect::<Vec<_>>();
        let cursor = pointer
            .cursor_states
            .values()
            .next()
            .and_then(|state| state.value.as_str().map(str::to_owned));
        (ids, cursor, pointer.active_run.is_none())
    };

    // The third window fails: the first two were published at their checkpoints.
    let mut failing = DailyRecords {
        days: Vec::new(),
        fail_on: Some("2024-01-03"),
    };
    let failed = run(&mut control, "run-1", &mut failing);
    assert!(
        matches!(&failed, Ok((manifest, false)) if manifest.status == runnel_core::commit::TerminalStatus::Failed),
        "{:?}",
        failed.map(|(manifest, _)| manifest.status)
    );
    // The failed run's manifest lists what its checkpoints published, oldest first.
    let (failed_manifest, _) = failed.as_ref().unwrap();
    assert!(failed_manifest.outputs.is_empty());
    assert_eq!(
        failed_manifest
            .checkpoint_outputs
            .iter()
            .map(|output| output.records)
            .collect::<Vec<_>>(),
        [1, 1]
    );
    assert!(failed_manifest.checkpoint_outputs.iter().all(|output| {
        output
            .uri
            .starts_with("gs://example-bucket/_runnel/staging/synthetic/run-1/")
    }));
    assert_eq!(
        committed(&mut control),
        (vec![1, 2], Some("2024-01-02".to_owned()), true)
    );

    // The next run resumes at the committed cursor; append re-reads its boundary day, as the
    // CDK does, and loses nothing.
    let mut healthy = DailyRecords {
        days: Vec::new(),
        fail_on: None,
    };
    let (manifest, _) = run(&mut control, "run-2", &mut healthy).unwrap();
    assert_eq!(
        manifest.status,
        runnel_core::commit::TerminalStatus::Succeeded
    );
    assert_eq!(healthy.days, ["2024-01-02", "2024-01-03", "2024-01-04"]);
    assert_eq!(
        committed(&mut control),
        (vec![1, 2, 3, 4], Some("2024-01-04".to_owned()), true)
    );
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

#[cfg(feature = "airbyte-import")]
#[cfg(all(feature = "gcs", feature = "http"))]
#[test]
fn parallel_windows_stage_the_same_gcs_output_as_one_window_at_a_time() {
    let output = |workers: u32| {
        let fixture = FixtureDir::new();
        let source = fixture.write(
            "manifest.json",
            &r#"{
              "type":"DeclarativeSource","version":"7.28.0",
              "check":{"type":"CheckStream","stream_names":["items"]},
              "concurrency_level":{"type":"ConcurrencyLevel","default_concurrency":WORKERS},
              "streams":[{"type":"DeclarativeStream","name":"items",
                "retriever":{"type":"SimpleRetriever",
                  "requester":{"type":"HttpRequester","url":"https://example.invalid/items"},
                  "record_selector":{"type":"RecordSelector","extractor":{"type":"DpathExtractor","field_path":["items"]}}},
                "primary_key":"id",
                "incremental_sync":{"type":"DatetimeBasedCursor","cursor_field":"date","datetime_format":"%Y-%m-%d",
                  "cursor_granularity":"P1D","step":"P1D",
                  "start_datetime":"2024-01-01","end_datetime":"2024-01-06",
                  "start_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"start"},
                  "end_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"end"}},
                "schema_loader":{"type":"InlineSchemaLoader","schema":{"type":"object","required":["id"],"properties":{"id":{"type":"integer"},"date":{"type":"string","format":"date"}}}}}]
            }"#
            .replace("WORKERS", &workers.to_string()),
        );
        let pipeline = fixture.write(
            "pipeline.yaml",
            "id: synthetic\ncommit_granularity: window\nstreams:\n  - name: items\n    sync_mode: incremental\n",
        );
        let destination = fixture.write(
            "destination.yaml",
            "type: gcs\nbucket: example-bucket\nformat: avro\nwrite_mode: append\nschema:\n  type: object\n  required: [id]\n  properties:\n    id: {type: integer}\n    date: {type: string, format: date}\n",
        );
        let loaded = load_files(&source, &pipeline, &destination).unwrap();
        let store = Store::default();
        let mut control = store.clone();
        let (manifest, _) = run_with_ports(
            &loaded,
            "run",
            "attempt",
            "test-worker",
            &Limits::default(),
            store.clone(),
            &mut control,
            &mut ForkableDays::default(),
            &mut NoSecrets,
            &mut SharedClock(std::sync::Arc::new(std::sync::Mutex::new(
                DateTime::parse_from_rfc3339("2026-01-01T00:00:00Z")
                    .unwrap()
                    .to_utc(),
            ))),
            &runnel_core::execution::NeverCancelled,
            runnel_core::commit::gcs_run_lease_policy(60).unwrap(),
        )
        .unwrap();
        assert_eq!(
            manifest.status,
            runnel_core::commit::TerminalStatus::Succeeded
        );
        assert_eq!(manifest.checkpoint_outputs.len(), 6);
        let pointer: runnel_core::commit::CommitPointer = serde_json::from_slice(
            &control
                .read(
                    "pipelines/synthetic/commit-pointer.json",
                    Duration::from_secs(5),
                )
                .unwrap()
                .unwrap()
                .bytes,
        )
        .unwrap();
        let staged = store.objects.lock().unwrap().clone();
        pointer
            .streams
            .values()
            .flat_map(|view| view.objects.clone())
            .flat_map(|object| {
                let (_, bytes) = staged
                    .iter()
                    .find(|(path, _)| *path == object.path)
                    .unwrap();
                runnel_formats::decode_avro_records(bytes, usize::MAX, usize::MAX).unwrap()
            })
            .collect::<Vec<_>>()
    };
    let sequential = output(1);
    let parallel = output(3);
    assert_eq!(
        parallel
            .iter()
            .map(|record| record["id"].as_i64().unwrap())
            .collect::<Vec<_>>(),
        [1, 2, 3, 4, 5, 6]
    );
    // Same records, same positions, so the same raw ids: mapping follows window order.
    assert_eq!(parallel, sequential);
    let raw_ids = parallel
        .iter()
        .map(|record| record["_runnel_raw_id"].to_string())
        .collect::<std::collections::BTreeSet<_>>();
    assert_eq!(raw_ids.len(), 6);
}

#[cfg(feature = "airbyte-import")]
#[cfg(all(feature = "gcs", feature = "http"))]
#[test]
fn a_gcs_append_view_takes_a_new_optional_column_and_refuses_a_retyped_one() {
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
            "schema_loader":{"type":"InlineSchemaLoader","schema":{"type":"object","required":["id"],"properties":{"id":{"type":"integer"}}}}}]
        }"#,
    );
    // The manifest declares no `note`: its type is the pipeline's to choose, so a retyped one
    // loads and is refused where it meets the committed objects.
    let pipeline = fixture.write(
        "pipeline.yaml",
        "id: synthetic\nstreams:\n  - name: items\n    sync_mode: full_refresh\n",
    );
    let destination = |name: &str, properties: &str| {
        fixture.write(
            name,
            &format!("type: gcs\nbucket: example-bucket\nformat: avro\nwrite_mode: append\nschema:\n  type: object\n  required: [id]\n  properties:\n{properties}"),
        )
    };
    let store = Store::default();
    let mut control = store.clone();
    let run = |control: &mut Store, destination: &std::path::Path, run_id: &str| {
        let loaded = load_files(&source, &pipeline, destination).unwrap();
        run_with_ports(
            &loaded,
            run_id,
            "attempt",
            "test-worker",
            &Limits::default(),
            store.clone(),
            control,
            &mut Replies { calls: 0 },
            &mut NoSecrets,
            &mut FixedClock,
            &runnel_core::execution::NeverCancelled,
            runnel_core::commit::gcs_run_lease_policy(60).unwrap(),
        )
    };
    let base = destination("base.yaml", "    id: {type: integer}\n");
    let added = destination(
        "added.yaml",
        "    id: {type: integer}\n    note: {type: string}\n",
    );
    let retyped = destination(
        "retyped.yaml",
        "    id: {type: integer}\n    note: {type: integer}\n",
    );
    let (first, _) = run(&mut control, &base, "run-1").unwrap();
    assert_eq!(first.status, runnel_core::commit::TerminalStatus::Succeeded);
    // An optional column more: the same view continues.
    let (second, _) = run(&mut control, &added, "run-2").unwrap();
    assert_eq!(
        second.status,
        runnel_core::commit::TerminalStatus::Succeeded
    );
    let pointer: runnel_core::commit::CommitPointer = serde_json::from_slice(
        &control
            .read(
                "pipelines/synthetic/commit-pointer.json",
                Duration::from_secs(5),
            )
            .unwrap()
            .unwrap()
            .bytes,
    )
    .unwrap();
    assert_eq!(pointer.streams.values().next().unwrap().objects.len(), 2);
    // A column whose type changed (`string` to `integer`) is a breaking schema change, refused
    // before anything is written with the drift code (docs/reference/schema-drift.md).
    let refused = run(&mut control, &retyped, "run-3");
    let (manifest, _) = refused.unwrap();
    assert_eq!(manifest.status, runnel_core::commit::TerminalStatus::Failed);
    assert_eq!(
        manifest.safe_error_code.as_deref(),
        Some("RNL-SCHEMA-DRIFT-BREAKING")
    );
    let after: runnel_core::commit::CommitPointer = serde_json::from_slice(
        &control
            .read(
                "pipelines/synthetic/commit-pointer.json",
                Duration::from_secs(5),
            )
            .unwrap()
            .unwrap()
            .bytes,
    )
    .unwrap();
    assert_eq!(after.streams, pointer.streams, "the view is unchanged");
    // The evolved schema keeps working.
    let (fourth, _) = run(&mut control, &added, "run-4").unwrap();
    assert_eq!(
        fourth.status,
        runnel_core::commit::TerminalStatus::Succeeded
    );
}

#[cfg(feature = "airbyte-import")]
#[cfg(all(feature = "gcs", feature = "http"))]
#[test]
fn a_gcs_stream_given_its_own_schema_is_written_and_committed_under_it() {
    let fixture = FixtureDir::new();
    let stream = |name: &str| {
        format!(
            r#"{{"type":"DeclarativeStream","name":"{name}",
            "retriever":{{"type":"SimpleRetriever",
              "requester":{{"type":"HttpRequester","url":"https://example.invalid/items/{name}"}},
              "record_selector":{{"type":"RecordSelector","extractor":{{"type":"DpathExtractor","field_path":["items"]}}}}}},
            "schema_loader":{{"type":"InlineSchemaLoader","schema":{{"type":"object","properties":{{"id":{{"type":"integer"}}}}}}}}}}"#
        )
    };
    let source = fixture.write(
        "manifest.json",
        &format!(
            r#"{{"type":"DeclarativeSource","version":"7.28.0",
            "check":{{"type":"CheckStream","stream_names":["items"]}},
            "streams":[{},{}]}}"#,
            stream("items"),
            stream("notes")
        ),
    );
    let pipeline = fixture.write(
        "pipeline.yaml",
        "id: synthetic\nstreams:\n  - name: items\n    sync_mode: full_refresh\n  - name: notes\n    sync_mode: full_refresh\n",
    );
    // `notes` writes a column of its own; `items` keeps the pipeline's schema.
    let own_pipeline = fixture.write(
        "own-pipeline.yaml",
        "id: synthetic\nstreams:\n  - name: items\n    sync_mode: full_refresh\n  - name: notes\n    sync_mode: full_refresh\n    schema:\n      type: object\n      properties:\n        id: {type: integer}\n        text: {type: string}\n",
    );
    let destination = fixture.write(
        "destination.yaml",
        "type: gcs\nbucket: example-bucket\nformat: avro\nwrite_mode: append\nschema:\n  type: object\n  required: [id]\n  properties:\n    id: {type: integer}\n",
    );
    let shared = load_files(&source, &pipeline, &destination).unwrap();
    let loaded = load_files(&source, &own_pipeline, &destination).unwrap();
    // `items` keeps the destination's identity; `notes` has its own.
    assert_eq!(loaded.output_identity, shared.output_identity);
    assert_eq!(
        loaded.plan.output_identity_of(0),
        shared.plan.output_identity_of(0)
    );
    assert_ne!(
        loaded.plan.output_identity_of(1),
        shared.plan.output_identity_of(1)
    );
    assert_ne!(
        loaded.report.destination_semantic_sha256,
        shared.report.destination_semantic_sha256
    );
    let store = Store::default();
    let mut control = store.clone();
    let (manifest, _) = run_with_ports(
        &loaded,
        "run-1",
        "attempt",
        "test-worker",
        &Limits::default(),
        store.clone(),
        &mut control,
        &mut Replies { calls: 0 },
        &mut NoSecrets,
        &mut FixedClock,
        &runnel_core::execution::NeverCancelled,
        runnel_core::commit::gcs_run_lease_policy(60).unwrap(),
    )
    .unwrap();
    assert_eq!(
        manifest.status,
        runnel_core::commit::TerminalStatus::Succeeded
    );
    // Each stream's objects carry its own writer schema (Avro embeds it in the header).
    let objects = store.objects.lock().unwrap().clone();
    let header_names = |stream: &str| {
        let (_, bytes) = objects
            .iter()
            .find(|(path, _)| path.contains(stream))
            .expect("a staged object of the stream");
        bytes.windows(6).any(|window| window == b"\"text\"")
    };
    assert!(!header_names("/stream=items/"));
    assert!(header_names("/stream=notes/"));
    let pointer: runnel_core::commit::CommitPointer = serde_json::from_slice(
        &control
            .read(
                "pipelines/synthetic/commit-pointer.json",
                Duration::from_secs(5),
            )
            .unwrap()
            .unwrap()
            .bytes,
    )
    .unwrap();
    let identities = pointer
        .streams
        .values()
        .map(|view| view.identity.clone())
        .collect::<Vec<_>>();
    assert_eq!(identities.len(), 2);
    assert!(identities.contains(loaded.plan.output_identity_of(0).unwrap()));
    assert!(identities.contains(loaded.plan.output_identity_of(1).unwrap()));
    // The next run continues both views; dropping the stream's own schema does not.
    let (again, _) = run_with_ports(
        &loaded,
        "run-2",
        "attempt",
        "test-worker",
        &Limits::default(),
        store.clone(),
        &mut control,
        &mut Replies { calls: 0 },
        &mut NoSecrets,
        &mut FixedClock,
        &runnel_core::execution::NeverCancelled,
        runnel_core::commit::gcs_run_lease_policy(60).unwrap(),
    )
    .unwrap();
    assert_eq!(again.status, runnel_core::commit::TerminalStatus::Succeeded);
    let (dropped, _) = run_with_ports(
        &shared,
        "run-3",
        "attempt",
        "test-worker",
        &Limits::default(),
        store.clone(),
        &mut control,
        &mut Replies { calls: 0 },
        &mut NoSecrets,
        &mut FixedClock,
        &runnel_core::execution::NeverCancelled,
        runnel_core::commit::gcs_run_lease_policy(60).unwrap(),
    )
    .unwrap();
    assert_eq!(dropped.status, runnel_core::commit::TerminalStatus::Failed);
    // A stream's schema that is not a schema is refused.
    let invalid = fixture.write(
        "invalid-pipeline.yaml",
        "id: synthetic\nstreams:\n  - name: items\n    sync_mode: full_refresh\n  - name: notes\n    sync_mode: full_refresh\n    schema: 42\n",
    );
    let Err(failure) = load_files(&source, &invalid, &destination) else {
        panic!("a stream schema that is not a schema loaded");
    };
    assert!(
        failure
            .0
            .iter()
            .any(|diagnostic| diagnostic.code == "RNL-PIPELINE-STREAM-SCHEMA-INVALID"),
        "{:?}",
        failure.0
    );
}

#[cfg(feature = "airbyte-import")]
#[cfg(all(feature = "gcs", feature = "http"))]
#[test]
fn a_run_whose_instance_stopped_runs_again_under_the_same_run_id() {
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
            "schema_loader":{"type":"InlineSchemaLoader","schema":{"type":"object","required":["id"],"properties":{"id":{"type":"integer"}}}}}]
        }"#,
    );
    let pipeline = fixture.write(
        "pipeline.yaml",
        "id: synthetic\nstreams:\n  - name: items\n    sync_mode: full_refresh\n",
    );
    let destination = fixture.write(
        "destination.yaml",
        "type: gcs\nbucket: example-bucket\nformat: avro\nwrite_mode: append\nschema:\n  type: object\n  required: [id]\n  properties:\n    id: {type: integer}\n",
    );
    let loaded = load_files(&source, &pipeline, &destination).unwrap();
    let store = Store::default();
    let mut control = store.clone();
    let policy = runnel_core::commit::gcs_run_lease_policy(60).unwrap();
    // An earlier run gives the configuration a claim records.
    let (earlier, _) = run_with_ports(
        &loaded,
        "run-0",
        "attempt-0",
        "test-worker",
        &Limits::default(),
        store.clone(),
        &mut control,
        &mut Replies { calls: 0 },
        &mut NoSecrets,
        &mut FixedClock,
        &runnel_core::execution::NeverCancelled,
        policy,
    )
    .unwrap();
    // The first attempt claims the run, then its instance stops: no renewal, no outcome.
    let started = FixedClock.now();
    runnel_core::commit::claim_run_with_manifest_inputs(
        &mut control,
        "synthetic",
        "run-1",
        "attempt-1",
        "test-worker",
        started,
        policy,
        Duration::from_secs(5),
        earlier.configuration.clone(),
    )
    .unwrap();
    // The scheduler delivers the same run again, after the lease has expired.
    let later = std::sync::Arc::new(std::sync::Mutex::new(
        started + chrono::Duration::from_std(policy.ttl).unwrap() + chrono::Duration::minutes(1),
    ));
    let (manifest, reused) = run_with_ports(
        &loaded,
        "run-1",
        "attempt-2",
        "test-worker",
        &Limits::default(),
        store.clone(),
        &mut control,
        &mut Replies { calls: 0 },
        &mut NoSecrets,
        &mut SharedClock(later),
        &runnel_core::execution::NeverCancelled,
        policy,
    )
    .unwrap();
    assert!(!reused);
    assert_eq!(
        manifest.status,
        runnel_core::commit::TerminalStatus::Succeeded
    );
    assert_eq!(manifest.attempt_id, "attempt-2");
}

#[cfg(feature = "airbyte-import")]
#[cfg(all(feature = "gcs", feature = "http"))]
#[test]
fn a_retry_that_loses_the_run_to_another_attempt_does_not_report_the_expired_one() {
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
            "schema_loader":{"type":"InlineSchemaLoader","schema":{"type":"object","required":["id"],"properties":{"id":{"type":"integer"}}}}}]
        }"#,
    );
    let pipeline = fixture.write(
        "pipeline.yaml",
        "id: synthetic\nstreams:\n  - name: items\n    sync_mode: full_refresh\n",
    );
    let destination = fixture.write(
        "destination.yaml",
        "type: gcs\nbucket: example-bucket\nformat: avro\nwrite_mode: append\nschema:\n  type: object\n  required: [id]\n  properties:\n    id: {type: integer}\n",
    );
    let loaded = load_files(&source, &pipeline, &destination).unwrap();
    let store = Store::default();
    let mut control = store.clone();
    let policy = runnel_core::commit::gcs_run_lease_policy(60).unwrap();
    let (earlier, _) = run_with_ports(
        &loaded,
        "run-0",
        "attempt-0",
        "test-worker",
        &Limits::default(),
        store.clone(),
        &mut control,
        &mut Replies { calls: 0 },
        &mut NoSecrets,
        &mut FixedClock,
        &runnel_core::execution::NeverCancelled,
        policy,
    )
    .unwrap();
    let started = FixedClock.now();
    let claim = |control: &mut Store, attempt: &str, at| {
        runnel_core::commit::claim_run_with_manifest_inputs(
            control,
            "synthetic",
            "run-1",
            attempt,
            "test-worker",
            at,
            policy,
            Duration::from_secs(5),
            earlier.configuration.clone(),
        )
        .unwrap();
    };
    // The first attempt stops; recovery ends it; another retry claims the run and is running.
    claim(&mut control, "attempt-1", started);
    let later =
        started + chrono::Duration::from_std(policy.ttl).unwrap() + chrono::Duration::minutes(1);
    runnel_core::commit::recover_expired_run(
        &mut control,
        "synthetic",
        later,
        Duration::from_secs(5),
    )
    .unwrap();
    claim(&mut control, "attempt-2", later);
    // A concurrent duplicate of the retry must not return attempt 1's expired outcome.
    let duplicate = run_with_ports(
        &loaded,
        "run-1",
        "attempt-3",
        "test-worker",
        &Limits::default(),
        store.clone(),
        &mut control,
        &mut Replies { calls: 0 },
        &mut NoSecrets,
        &mut SharedClock(std::sync::Arc::new(std::sync::Mutex::new(later))),
        &runnel_core::execution::NeverCancelled,
        policy,
    );
    match duplicate {
        Err(failure) => assert_eq!(failure.safe_code(), "pipeline_active"),
        Ok((manifest, _)) => panic!("returned {} {:?}", manifest.attempt_id, manifest.status),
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

/// Two selected streams whose names map to one table stop the run before it asks anything of the
/// source, the catalog or the buckets.
#[cfg(feature = "airbyte-import")]
#[cfg(all(feature = "gcs", feature = "http", feature = "iceberg"))]
#[test]
fn iceberg_table_collision_refuses_before_effects() {
    let fixture = FixtureDir::new();
    let stream = |name: &str| {
        format!(
            r#"{{"type":"DeclarativeStream","name":"{name}",
              "retriever":{{"type":"SimpleRetriever",
                "requester":{{"type":"HttpRequester","url":"https://example.invalid/items"}},
                "record_selector":{{"type":"RecordSelector","extractor":{{"type":"DpathExtractor","field_path":["items"]}}}}}},
              "schema_loader":{{"type":"InlineSchemaLoader","schema":{{"type":"object","properties":{{"id":{{"type":"integer"}}}}}}}}}}"#
        )
    };
    let source = fixture.write(
        "manifest.json",
        &format!(
            r#"{{"type":"DeclarativeSource","version":"7.28.0",
              "check":{{"type":"CheckStream","stream_names":["a-b"]}},
              "streams":[{},{}]}}"#,
            stream("a-b"),
            stream("a_b")
        ),
    );
    let pipeline = fixture.write(
        "pipeline.yaml",
        "id: collide\nstreams:\n  - name: a-b\n    sync_mode: full_refresh\n  - name: a_b\n    sync_mode: full_refresh\n",
    );
    let destination = fixture.write(
        "destination.yaml",
        "type: gcs\nbucket: example-bucket\nformat: parquet\nwrite_mode: append\ntable: iceberg\niceberg:\n  catalog: {type: rest, uri: 'https://catalog.example.com/api/catalog'}\n  namespace: raw\n  table: 'ice_{stream}'\nschema:\n  type: object\n  properties:\n    id: {type: integer}\n",
    );
    let loaded = load_files(&source, &pipeline, &destination).expect("the document validates");
    let store = Store::default();
    let mut http = Replies { calls: 0 };
    let mut control_store = store.clone();
    let lease = runnel_core::commit::LeasePolicy::new(
        Duration::from_secs(60),
        Duration::from_secs(5),
        Duration::from_secs(1),
        Duration::from_secs(30),
        Duration::from_secs(5),
    )
    .unwrap();
    let failure = run_with_ports(
        &loaded,
        "collide-run",
        "collide-attempt",
        "test-worker",
        &Limits::default(),
        store.clone(),
        &mut control_store,
        &mut http,
        &mut NoSecrets,
        &mut FixedClock,
        &runnel_core::execution::NeverCancelled,
        lease,
    )
    .expect_err("a table-name collision refuses the run");
    assert!(matches!(
        failure,
        runnel_core::commit::RunFailure::Execution("iceberg_catalog")
    ));
    assert_eq!(http.calls, 0, "the source is not asked");
    assert!(
        store.objects.lock().unwrap().is_empty(),
        "no object is written"
    );
    assert!(
        store.control.lock().unwrap().objects.is_empty(),
        "no control record is written"
    );
}

/// A Pub/Sub redelivery of a run that failed: the real run path returns the stored failure, and
/// serve answers it as acknowledged rather than with the same error status again.
#[cfg(feature = "airbyte-import")]
#[cfg(all(feature = "gcs", feature = "http"))]
#[test]
fn a_redelivered_pubsub_message_gets_the_stored_failure_and_is_acknowledged() {
    use crate::commands::serve::{project_service_output, pubsub_answer};
    let fixture = FixtureDir::new();
    let source = fixture.write("manifest.json", r#"{
            "type":"DeclarativeSource","version":"7.28.0",
            "check":{"type":"CheckStream","stream_names":["items"]},
            "streams":[{"type":"DeclarativeStream","name":"items",
              "retriever":{"type":"SimpleRetriever",
                "requester":{"type":"HttpRequester","url":"https://example.invalid/items"},
                "record_selector":{"type":"RecordSelector","extractor":{"type":"DpathExtractor","field_path":["items"]}}},
              "schema_loader":{"type":"InlineSchemaLoader","schema":{"type":"object","required":["id"],"properties":{"id":{"type":"integer"}}}}}]}
"#);
    let pipeline = fixture.write(
        "pipeline.yaml",
        "id: synthetic\nstreams:\n  - name: items\n    sync_mode: full_refresh\n",
    );
    let destination = fixture.write("destination.yaml", "type: gcs\nbucket: example-bucket\nprefix: staged\nformat: avro\nwrite_mode: append\nschema:\n  type: object\n  required: [id]\n  properties:\n    id: {type: integer}\n");
    let loaded = load_files(&source, &pipeline, &destination).unwrap();
    let store = Store::default();
    let mut control_store = store.clone();
    let lease = runnel_core::commit::LeasePolicy::new(
        Duration::from_secs(60),
        Duration::from_secs(5),
        Duration::from_secs(1),
        Duration::from_secs(30),
        Duration::from_secs(5),
    )
    .unwrap();
    // The first delivery: the source refuses the request, so the run fails and records it.
    let (first, first_reused) = run_with_ports(
        &loaded,
        "run-redelivered",
        "attempt-1",
        "pubsub-worker-1",
        &Limits::default(),
        store.clone(),
        &mut control_store,
        &mut FailedReplies,
        &mut NoSecrets,
        &mut FixedClock,
        &runnel_core::execution::NeverCancelled,
        lease,
    )
    .unwrap();
    assert!(!first_reused);
    assert_eq!(first.status, runnel_core::commit::TerminalStatus::Failed);
    let first_json = run_result_value(&first, first_reused, Some("pubsub-1234567890"));
    let (status, body) = project_service_output(false, first_json.to_string().as_bytes(), b"");
    assert_eq!(
        pubsub_answer(status, body).0,
        502,
        "the first failure is retried"
    );

    // The redelivery of the same message: the healthy source must not be asked again.
    let mut healthy = Replies { calls: 0 };
    let (second, second_reused) = run_with_ports(
        &loaded,
        "run-redelivered",
        "attempt-2",
        "pubsub-worker-2",
        &Limits::default(),
        store.clone(),
        &mut control_store,
        &mut healthy,
        &mut NoSecrets,
        &mut FixedClock,
        &runnel_core::execution::NeverCancelled,
        lease,
    )
    .unwrap();
    assert!(second_reused);
    assert_eq!(second.status, runnel_core::commit::TerminalStatus::Failed);
    assert_eq!(
        healthy.calls, 0,
        "the stored failure answers without a new attempt"
    );
    let second_json = run_result_value(&second, second_reused, Some("pubsub-1234567890"));
    let (status, body) = project_service_output(false, second_json.to_string().as_bytes(), b"");
    let (answer, answer_body) = pubsub_answer(status, body);
    assert_eq!(answer, 200);
    assert!(
        String::from_utf8_lossy(&answer_body).contains("run_already_failed"),
        "{}",
        String::from_utf8_lossy(&answer_body)
    );
}
