use super::*;
#[cfg(feature = "airbyte-import")]
use crate::fixture_connection;
use chrono::Duration as ChronoDuration;
use runnel_core::commit::{
    CasResult, CursorIdentity, LeasePolicy, MANIFEST_INPUTS_SCHEMA_VERSION, RunInspection,
    TerminalStatus, VersionedObject, claim_run_with_manifest_inputs, inspect_run_status,
    preflight_full_refresh, read_run_manifest, recover_expired_run,
};
use sha2::Digest;
use std::collections::HashMap;

fn read_success(
    store: &mut impl runnel_core::commit::CommitControlPort,
    connection: &str,
    run: &str,
    attempt: &str,
    timeout: std::time::Duration,
) -> Result<Option<crate::bigquery_control::BigQueryQuerySuccess>, runnel_core::commit::CommitError>
{
    let mut history = runnel_core::commit::HistoryReadContext::new(timeout, None);
    crate::bigquery_control::read_bigquery_query_success_with_history(
        store,
        connection,
        run,
        attempt,
        timeout,
        &mut history,
    )
}

#[test]
fn destination_preflight_uses_an_injected_client_and_only_dry_runs_metadata() {
    use crate::tests::{FakeBigQueryAuth, FakeBigQueryHttp};

    let config = crate::bigquery_planner::DestinationConfig::parse(&contract_destination("append"))
        .expect("valid BigQuery destination");
    let http = FakeBigQueryHttp::default();
    let mut client = crate::BigQueryRestClient::new(http, FakeBigQueryAuth);
    preflight_bigquery_destination(&config, std::time::Duration::from_secs(2), &mut client)
        .expect("metadata preflight succeeds");
    let request = &client.http.metadata_preflight_requests[0];
    assert_eq!(request.0, crate::BigQueryHttpMethod::Post);
    let body: serde_json::Value = serde_json::from_slice(request.3.as_ref().unwrap()).unwrap();
    assert_eq!(body["dryRun"], true);
    assert_eq!(body["location"], config.location);
    assert!(
        body["query"]
            .as_str()
            .unwrap()
            .contains("INFORMATION_SCHEMA")
    );
}

fn test_manifest_inputs(streams: Vec<String>) -> ManifestInputs {
    runnel_gcs::register_gcs().unwrap();
    ManifestInputs {
        schema_version: MANIFEST_INPUTS_SCHEMA_VERSION,
        source_sha256: "a".repeat(64),
        source_semantic_sha256: "b".repeat(64),
        connection_sha256: "c".repeat(64),
        connection_semantic_sha256: "d".repeat(64),
        destination_sha256: "e".repeat(64),
        destination_semantic_sha256: "f".repeat(64),
        source_type: Some("api".into()),
        destination_type: "gcs".into(),
        destination_bucket: "test-bucket".into(),
        selected_streams: streams.len(),
        selected_stream_names: streams,
        runtime_execution_id: None,
    }
}

fn test_bigquery_manifest_inputs(streams: Vec<String>) -> ManifestInputs {
    let mut inputs = test_manifest_inputs(streams);
    inputs.destination_type = "bigquery".into();
    inputs.destination_bucket.clear();
    inputs
}

#[allow(clippy::too_many_arguments)]
fn claim_run(
    store: &mut impl CommitControlPort,
    connection_id: &str,
    run_id: &str,
    attempt_id: &str,
    owner: &str,
    now: DateTime<Utc>,
    policy: LeasePolicy,
    timeout: std::time::Duration,
) -> Result<(u64, u64), CommitError> {
    claim_run_with_manifest_inputs(
        store,
        connection_id,
        run_id,
        attempt_id,
        owner,
        now,
        policy,
        timeout,
        test_manifest_inputs(vec!["items".into()]),
    )
}

/// In-memory control store with GCS create-only and generation-match semantics.
struct MemoryStore {
    objects: HashMap<String, VersionedObject>,
    next_generation: u64,
}

impl Default for MemoryStore {
    /// Every test here needs the BigQuery destination registered with the core,
    /// exactly as the composition root registers it.
    fn default() -> Self {
        register().unwrap();
        Self {
            objects: HashMap::new(),
            next_generation: 0,
        }
    }
}

impl CommitControlPort for MemoryStore {
    fn read(
        &mut self,
        path: &str,
        _: std::time::Duration,
    ) -> Result<Option<VersionedObject>, CommitError> {
        Ok(self.objects.get(path).cloned())
    }

    fn create_immutable(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        _: std::time::Duration,
    ) -> Result<u64, CommitError> {
        if self.objects.contains_key(path) {
            return Err(CommitError::StoreFailure);
        }
        self.next_generation += 1;
        let generation = self.next_generation;
        self.objects
            .insert(path.into(), VersionedObject { bytes, generation });
        Ok(generation)
    }

    fn compare_and_swap(
        &mut self,
        path: &str,
        expected_generation: Option<u64>,
        bytes: Vec<u8>,
        _: std::time::Duration,
    ) -> Result<CasResult, CommitError> {
        if self.objects.get(path).map(|object| object.generation) != expected_generation {
            return Ok(CasResult::Conflict);
        }
        self.next_generation += 1;
        let generation = self.next_generation;
        self.objects
            .insert(path.into(), VersionedObject { bytes, generation });
        Ok(CasResult::Written { generation })
    }

    fn verify_output(
        &mut self,
        _: &runnel_core::commit::ObjectRef,
        _: std::time::Duration,
    ) -> Result<(), CommitError> {
        Ok(())
    }
}

fn identity(schema: &str, format: &str) -> OutputIdentity {
    OutputIdentity {
        schema: hex::encode(sha2::Sha256::digest(schema.as_bytes())),
        format: hex::encode(sha2::Sha256::digest(format.as_bytes())),
    }
}

fn lease_policy() -> LeasePolicy {
    LeasePolicy::new(
        std::time::Duration::from_secs(30),
        std::time::Duration::from_secs(5),
        std::time::Duration::from_secs(1),
        std::time::Duration::from_secs(300),
        std::time::Duration::from_secs(10),
    )
    .unwrap()
}

fn now() -> DateTime<Utc> {
    DateTime::parse_from_rfc3339("2026-09-28T12:00:00Z")
        .unwrap()
        .to_utc()
}

#[test]
fn staging_precheck_rejects_unknown_pointer_version_and_zero_generation() {
    let mut store = MemoryStore::default();
    let timeout = std::time::Duration::from_secs(1);
    claim_run(
        &mut store,
        "conn",
        "run-1",
        "attempt-1",
        "worker-1",
        now(),
        lease_policy(),
        timeout,
    )
    .unwrap();
    let run = ("run-1", "attempt-1", "worker-1");
    assert!(crate::bigquery_stage::read_active_pointer(&mut store, "conn", run, timeout).is_ok());
    let path = "connections/conn/commit-pointer.json";
    let original = store.objects[path].clone();
    let mut pointer: serde_json::Value = serde_json::from_slice(&original.bytes).unwrap();
    pointer["schema_version"] = serde_json::json!(u32::MAX);
    store.objects.get_mut(path).unwrap().bytes = serde_json::to_vec(&pointer).unwrap();
    assert!(crate::bigquery_stage::read_active_pointer(&mut store, "conn", run, timeout).is_err());
    store.objects.insert(path.into(), original);
    store.objects.get_mut(path).unwrap().generation = 0;
    assert!(crate::bigquery_stage::read_active_pointer(&mut store, "conn", run, timeout).is_err());
}

fn checkpoint(version: &str) -> CursorCheckpoint {
    CursorCheckpoint {
        boundary_records: Default::default(),
        schema_version: CURSOR_STATE_SCHEMA_VERSION,
        identity: CursorIdentity {
            manifest_version: "v1".into(),
            manifest_sha256: "b".repeat(64),
            cursor_definition_sha256: version.into(),
        },
        sync_mode: SourceSyncMode::Incremental,
        kind: runnel_core::commit::CursorStateKind::Datetime,
        value: serde_json::json!("2026-09-27"),
    }
}

#[test]
fn bigquery_query_intent_is_attempt_scoped_immutable_and_retryable() {
    let mut store = MemoryStore::default();
    let timeout = std::time::Duration::from_secs(1);
    let (generation, fence) = claim_run(
        &mut store,
        "conn",
        "run-1",
        "attempt-1",
        "worker-1",
        now(),
        lease_policy(),
        timeout,
    )
    .unwrap();
    let proposed = BTreeMap::from([("items".into(), checkpoint(&"c".repeat(64)))]);
    let intent = record_bigquery_query_intent_with_cursor_states(
        &mut store,
        "conn",
        "run-1",
        "attempt-1",
        "worker-1",
        fence,
        generation,
        now(),
        "runnel_job_123",
        &"a".repeat(64),
        proposed.clone(),
        timeout,
    )
    .unwrap();
    assert_eq!(
        intent.path,
        "connections/conn/bigquery/run-1/attempt-1/query-intent.json"
    );
    let retry = record_bigquery_query_intent_with_cursor_states(
        &mut store,
        "conn",
        "run-1",
        "attempt-1",
        "worker-1",
        fence,
        generation,
        now() + ChronoDuration::seconds(1),
        "runnel_job_123",
        &"a".repeat(64),
        proposed.clone(),
        timeout,
    )
    .unwrap();
    assert_eq!(retry, intent);
    assert_eq!(retry.intent.proposed_cursor_states, proposed);
    assert_eq!(
        read_bigquery_query_intent(&mut store, "conn", "run-1", "attempt-1", timeout).unwrap(),
        Some(intent.intent)
    );
    let success = record_bigquery_query_success(
        &mut store,
        "conn",
        "run-1",
        "attempt-1",
        "runnel_job_123",
        &"a".repeat(64),
        timeout,
    )
    .unwrap();
    assert_eq!(
        read_success(&mut store, "conn", "run-1", "attempt-1", timeout).unwrap(),
        Some(success.success.clone())
    );
    assert_eq!(
        record_bigquery_query_success(
            &mut store,
            "conn",
            "run-1",
            "attempt-1",
            "runnel_job_123",
            &"b".repeat(64),
            timeout,
        ),
        Err(CommitError::ConcurrentModification)
    );
    assert_eq!(
        record_bigquery_query_intent(
            &mut store,
            "conn",
            "run-1",
            "attempt-1",
            "worker-1",
            fence,
            generation,
            now(),
            "runnel_job_123",
            &"b".repeat(64),
            timeout,
        ),
        Err(CommitError::ConcurrentModification)
    );
    assert_eq!(
        record_bigquery_query_intent_with_cursor_states(
            &mut store,
            "conn",
            "run-1",
            "attempt-1",
            "worker-1",
            fence,
            generation,
            now(),
            "runnel_job_123",
            &"a".repeat(64),
            BTreeMap::from([("not-selected".into(), checkpoint(&"c".repeat(64)))]),
            timeout,
        ),
        Err(CommitError::InvalidPreparedOutput)
    );
}

#[test]
fn bigquery_success_publishes_tables_and_cursors_as_one_terminal_pointer_cas() {
    let mut store = MemoryStore::default();
    let timeout = std::time::Duration::from_secs(1);
    let inputs = test_bigquery_manifest_inputs(vec!["items".into()]);
    let (generation, fence) = claim_run_with_manifest_inputs(
        &mut store,
        "conn",
        "run-bq",
        "attempt-bq",
        "worker-bq",
        now(),
        lease_policy(),
        timeout,
        inputs,
    )
    .unwrap();
    let checkpoint = checkpoint(&"c".repeat(64));
    let stream = BigQueryStreamCommit {
        source_schema_observation: Some(runnel_core::execution::SourceSchemaObservation {
            examined: 5,
            matching: 3,
            mismatching: 2,
        }),
        identity: identity("schema", "bigquery-json"),
        target: BigQueryTableRef {
            project: "runnel-project".into(),
            dataset: "analytics".into(),
            table: "items".into(),
        },
        mode: WriteMode::Append,
        source_mode: SourceSyncMode::Incremental,
        records: 3,
        windows_remaining: false,
        partition_states_evicted: 9,
    };
    record_bigquery_query_intent_with_publication(
        &mut store,
        "conn",
        "run-bq",
        "attempt-bq",
        "worker-bq",
        fence,
        generation,
        now(),
        "runnel_job_123",
        &"a".repeat(64),
        BTreeMap::from([("items".into(), checkpoint.clone())]),
        BTreeMap::from([("items".into(), stream.clone())]),
        timeout,
    )
    .unwrap();
    record_bigquery_query_success(
        &mut store,
        "conn",
        "run-bq",
        "attempt-bq",
        "runnel_job_123",
        &"a".repeat(64),
        timeout,
    )
    .unwrap();

    let receipt = commit_bigquery_query_success(
        &mut store,
        "conn",
        "run-bq",
        "attempt-bq",
        "worker-bq",
        fence,
        generation,
        now() + ChronoDuration::seconds(1),
        timeout,
    )
    .unwrap();
    assert_eq!(
        receipt.record_path,
        "bigquery-commits/conn/run-bq/attempt-bq.json"
    );
    let pointer: CommitPointer =
        serde_json::from_slice(&store.objects["connections/conn/commit-pointer.json"].bytes)
            .unwrap();
    assert!(pointer.active_run.is_none());
    assert!(pointer.streams.is_empty());
    assert_eq!(pointer.external_streams["items"].target, stream.target);
    assert_eq!(pointer.cursor_states["items"], checkpoint);
    assert_eq!(
        pointer.terminal_outcomes.last().unwrap().path,
        receipt.record_path
    );

    let manifest = read_run_manifest(&mut store, "conn", "run-bq", timeout).unwrap();
    assert_eq!(manifest.status, TerminalStatus::Succeeded);
    assert_eq!(manifest.partition_states_evicted, 9);
    assert_eq!(
        manifest.source_schema_observations["items"],
        runnel_core::execution::SourceSchemaObservation {
            examined: 5,
            matching: 3,
            mismatching: 2
        }
    );
    assert_eq!(manifest.configuration.destination_type, "bigquery");
    assert_eq!(manifest.configuration.destination_bucket, "");
    assert!(manifest.outputs.is_empty());
    assert_eq!(manifest.counts.output_tables, 1);
    assert_eq!(manifest.external_outputs[0].target, stream.target);
    assert_eq!(manifest.external_outputs[0].records, 3);
    assert!(matches!(
        inspect_run_status(&mut store, "conn", "run-bq", timeout).unwrap(),
        Some(RunInspection::Terminal(status))
            if status.status == TerminalStatus::Succeeded
                && status.destination_type == "bigquery"
    ));

    let retry = commit_bigquery_query_success(
        &mut store,
        "conn",
        "run-bq",
        "attempt-bq",
        "worker-bq",
        fence,
        generation,
        now() + ChronoDuration::seconds(2),
        timeout,
    )
    .unwrap();
    assert_eq!(retry.pointer_generation, receipt.pointer_generation);
}

#[test]
fn a_bigquery_commit_whose_clock_stepped_back_stays_readable() {
    let mut store = MemoryStore::default();
    let timeout = std::time::Duration::from_secs(1);
    let inputs = test_bigquery_manifest_inputs(vec!["items".into()]);
    let (generation, fence) = claim_run_with_manifest_inputs(
        &mut store,
        "conn",
        "run-bq",
        "attempt-bq",
        "worker-bq",
        now(),
        lease_policy(),
        timeout,
        inputs,
    )
    .unwrap();
    let stream = BigQueryStreamCommit {
        source_schema_observation: None,
        identity: identity("schema", "bigquery-json"),
        target: BigQueryTableRef {
            project: "runnel-project".into(),
            dataset: "analytics".into(),
            table: "items".into(),
        },
        mode: WriteMode::Append,
        source_mode: SourceSyncMode::Incremental,
        records: 3,
        windows_remaining: false,
        partition_states_evicted: 0,
    };
    record_bigquery_query_intent_with_publication(
        &mut store,
        "conn",
        "run-bq",
        "attempt-bq",
        "worker-bq",
        fence,
        generation,
        now(),
        "runnel_job_123",
        &"a".repeat(64),
        BTreeMap::from([("items".into(), checkpoint(&"c".repeat(64)))]),
        BTreeMap::from([("items".into(), stream)]),
        timeout,
    )
    .unwrap();
    record_bigquery_query_success(
        &mut store,
        "conn",
        "run-bq",
        "attempt-bq",
        "runnel_job_123",
        &"a".repeat(64),
        timeout,
    )
    .unwrap();
    // The wall clock stepped back an hour while the query ran.
    commit_bigquery_query_success(
        &mut store,
        "conn",
        "run-bq",
        "attempt-bq",
        "worker-bq",
        fence,
        generation,
        now() - ChronoDuration::hours(1),
        timeout,
    )
    .unwrap();
    let manifest = read_run_manifest(&mut store, "conn", "run-bq", timeout).unwrap();
    assert_eq!(manifest.status, TerminalStatus::Succeeded);
    assert_eq!(manifest.created_at, now());
    assert_eq!(manifest.finished_at, manifest.created_at);
}

#[test]
fn expired_bigquery_attempt_recovers_success_before_marking_the_run_failed() {
    let mut store = MemoryStore::default();
    let timeout = std::time::Duration::from_secs(1);
    let started = now();
    let (generation, fence) = claim_run_with_manifest_inputs(
        &mut store,
        "conn",
        "run-bq-recovery",
        "attempt-bq-recovery",
        "worker-bq",
        started,
        lease_policy(),
        timeout,
        test_bigquery_manifest_inputs(vec!["items".into()]),
    )
    .unwrap();
    let cursor = checkpoint(&"c".repeat(64));
    let stream = BigQueryStreamCommit {
        source_schema_observation: Some(runnel_core::execution::SourceSchemaObservation {
            examined: 2,
            matching: 1,
            mismatching: 1,
        }),
        identity: identity("schema", "bigquery-json"),
        target: BigQueryTableRef {
            project: "runnel-project".into(),
            dataset: "analytics".into(),
            table: "items".into(),
        },
        mode: WriteMode::Append,
        source_mode: SourceSyncMode::Incremental,
        records: 1,
        windows_remaining: false,
        partition_states_evicted: 0,
    };
    record_bigquery_query_intent_with_publication(
        &mut store,
        "conn",
        "run-bq-recovery",
        "attempt-bq-recovery",
        "worker-bq",
        fence,
        generation,
        started,
        "runnel_job_recovery",
        &"d".repeat(64),
        BTreeMap::from([("items".into(), cursor.clone())]),
        BTreeMap::from([("items".into(), stream.clone())]),
        timeout,
    )
    .unwrap();
    let pointer_path = "connections/conn/commit-pointer.json";
    let mut pointer: CommitPointer =
        serde_json::from_slice(&store.objects[pointer_path].bytes).unwrap();
    pointer.active_run.as_mut().unwrap().lease_deadline = started + ChronoDuration::seconds(30);
    store.objects.get_mut(pointer_path).unwrap().bytes = serde_json::to_vec(&pointer).unwrap();

    let pending = pending_bigquery_recovery(
        &mut store,
        "conn",
        started + ChronoDuration::seconds(31),
        timeout,
    )
    .unwrap()
    .unwrap();
    assert_eq!(pending.active_run.run_id, "run-bq-recovery");
    assert_eq!(pending.intent.job_id, "runnel_job_recovery");
    assert_eq!(
        pending.pointer_generation,
        store.objects[pointer_path].generation
    );
    assert_eq!(
        recover_expired_run(
            &mut store,
            "conn",
            started + ChronoDuration::seconds(31),
            timeout,
        ),
        Err(CommitError::ProviderReconciliationRequired)
    );
    record_bigquery_query_success(
        &mut store,
        "conn",
        "run-bq-recovery",
        "attempt-bq-recovery",
        "runnel_job_recovery",
        &"d".repeat(64),
        timeout,
    )
    .unwrap();

    let recovered = recover_expired_run(
        &mut store,
        "conn",
        started + ChronoDuration::seconds(31),
        timeout,
    )
    .unwrap()
    .unwrap();
    assert_eq!(recovered.status, TerminalStatus::Succeeded);
    assert_eq!(recovered.run_id, "run-bq-recovery");
    assert_eq!(
        recovered.source_schema_observations["items"],
        stream.source_schema_observation.unwrap()
    );
    assert_eq!(recovered.external_outputs[0].target, stream.target);
    let pointer: CommitPointer =
        serde_json::from_slice(&store.objects[pointer_path].bytes).unwrap();
    assert!(pointer.active_run.is_none());
    assert_eq!(pointer.cursor_states["items"], cursor);
    assert!(pointer.external_streams.contains_key("items"));
    let terminal: BigQueryCommitRecord = serde_json::from_slice(
        &store.objects["bigquery-commits/conn/run-bq-recovery/attempt-bq-recovery.json"].bytes,
    )
    .unwrap();
    assert_eq!(terminal.job_id, "runnel_job_recovery");
}

#[test]
fn expired_bigquery_intent_requires_terminal_provider_failure_evidence() {
    let mut store = MemoryStore::default();
    let timeout = std::time::Duration::from_secs(1);
    let started = now();
    let (generation, fence) = claim_run_with_manifest_inputs(
        &mut store,
        "conn",
        "run-bq-failed-recovery",
        "attempt-bq-failed-recovery",
        "worker-bq",
        started,
        lease_policy(),
        timeout,
        test_bigquery_manifest_inputs(vec!["items".into()]),
    )
    .unwrap();
    let stream = BigQueryStreamCommit {
        source_schema_observation: None,
        identity: identity("schema", "bigquery-json"),
        target: BigQueryTableRef {
            project: "runnel-project".into(),
            dataset: "analytics".into(),
            table: "items".into(),
        },
        mode: WriteMode::Append,
        source_mode: SourceSyncMode::Incremental,
        records: 1,
        windows_remaining: false,
        partition_states_evicted: 0,
    };
    record_bigquery_query_intent_with_publication(
        &mut store,
        "conn",
        "run-bq-failed-recovery",
        "attempt-bq-failed-recovery",
        "worker-bq",
        fence,
        generation,
        started,
        "runnel_job_failed_recovery",
        &"e".repeat(64),
        BTreeMap::from([("items".into(), checkpoint(&"c".repeat(64)))]),
        BTreeMap::from([("items".into(), stream)]),
        timeout,
    )
    .unwrap();
    let pointer_path = "connections/conn/commit-pointer.json";
    let mut pointer: CommitPointer =
        serde_json::from_slice(&store.objects[pointer_path].bytes).unwrap();
    pointer.active_run.as_mut().unwrap().lease_deadline = started + ChronoDuration::seconds(30);
    store.objects.get_mut(pointer_path).unwrap().bytes = serde_json::to_vec(&pointer).unwrap();

    assert_eq!(
        recover_expired_run(
            &mut store,
            "conn",
            started + ChronoDuration::seconds(31),
            timeout,
        ),
        Err(CommitError::ProviderReconciliationRequired)
    );
    let mut history = runnel_core::commit::HistoryReadContext::new(timeout, None);
    record_bigquery_query_failure_with_history(
        &mut store,
        "conn",
        "run-bq-failed-recovery",
        "attempt-bq-failed-recovery",
        "runnel_job_failed_recovery",
        &"e".repeat(64),
        BigQueryQueryFailureReason::JobFailed,
        timeout,
        &mut history,
    )
    .unwrap();
    let failed = recover_expired_run(
        &mut store,
        "conn",
        started + ChronoDuration::seconds(31),
        timeout,
    )
    .unwrap()
    .unwrap();
    assert_eq!(failed.status, TerminalStatus::Failed);
    assert!(failed.external_outputs.is_empty());
    let pointer: CommitPointer =
        serde_json::from_slice(&store.objects[pointer_path].bytes).unwrap();
    assert!(pointer.active_run.is_none());
    assert!(pointer.external_streams.is_empty());
    assert!(pointer.cursor_states.is_empty());
}

#[test]
fn bigquery_table_references_are_first_class_and_never_decoded_as_gcs_objects() {
    let mut store = MemoryStore::default();
    let view = BigQueryStreamView {
        identity: identity("schema", "bigquery-json"),
        target: BigQueryTableRef {
            project: "runnel-project".into(),
            dataset: "analytics".into(),
            table: "pokemon".into(),
        },
    };
    let mut pointer = CommitPointer::empty();
    pointer
        .external_streams
        .insert("items".into(), view.clone());
    store.next_generation = 1;
    store.objects.insert(
        "connections/conn/commit-pointer.json".into(),
        VersionedObject {
            bytes: serde_json::to_vec(&pointer).unwrap(),
            generation: 1,
        },
    );

    assert_eq!(
        resolve_bigquery_stream_view(
            &mut store,
            "conn",
            "items",
            std::time::Duration::from_secs(1)
        ),
        Ok(Some(view))
    );
    let persisted: CommitPointer =
        serde_json::from_slice(&store.objects["connections/conn/commit-pointer.json"].bytes)
            .unwrap();
    assert!(persisted.streams.is_empty());
    assert!(persisted.external_streams.contains_key("items"));
    assert_eq!(
        preflight_full_refresh(
            &mut store,
            "conn",
            "items",
            &identity("new-schema", "bigquery-json"),
            WriteMode::Append,
            std::time::Duration::from_secs(1)
        ),
        Err(CommitError::AppendIdentityMismatch)
    );

    pointer
        .external_streams
        .get_mut("items")
        .unwrap()
        .target
        .table = "items` DROP TABLE users --".into();
    store
        .objects
        .get_mut("connections/conn/commit-pointer.json")
        .unwrap()
        .bytes = serde_json::to_vec(&pointer).unwrap();
    assert_eq!(
        resolve_bigquery_stream_view(
            &mut store,
            "conn",
            "items",
            std::time::Duration::from_secs(1)
        ),
        Err(CommitError::InvalidPointer)
    );
}

#[cfg_attr(not(feature = "airbyte-import"), allow(dead_code, unused_imports))]
mod execution_boundary {
    use super::*;
    use runnel_core::execution::{
        Clock, CommittedExecutionError, DestinationRecordSink, ExecutionError, HttpPort,
        HttpRequest, HttpResponse, Limits, NeverCancelled, RecordSink, SecretPort, SecretValue,
    };
    use serde_json::{Value, json};

    type Result<T> = std::result::Result<T, ExecutionError>;

    struct Http {
        replies: Vec<HttpResponse>,
        requests: usize,
    }
    impl HttpPort for Http {
        fn send(
            &mut self,
            _: &HttpRequest,
            _: usize,
            _: std::time::Duration,
        ) -> Result<HttpResponse> {
            self.requests += 1;
            if self.replies.is_empty() {
                return Err(ExecutionError::Http);
            }
            Ok(self.replies.remove(0))
        }
    }

    struct Secrets;
    impl SecretPort for Secrets {
        fn access(&mut self, _: &str, _: std::time::Duration) -> Result<SecretValue> {
            Err(ExecutionError::Secret)
        }
    }

    #[derive(Default)]
    struct Time(std::time::Duration);
    impl Clock for Time {
        fn now(&self) -> DateTime<Utc> {
            DateTime::parse_from_rfc3339("2026-09-27T00:00:00Z")
                .unwrap()
                .to_utc()
        }
        fn elapsed(&self) -> std::time::Duration {
            self.0
        }
        fn sleep(&mut self, duration: std::time::Duration) {
            self.0 += duration;
        }
    }

    #[derive(Default)]
    struct Sink {
        pages: Vec<(usize, Vec<Value>)>,
    }
    impl RecordSink for Sink {
        fn page(&mut self, index: usize, records: &[Value]) -> Result<()> {
            self.pages.push((index, records.to_vec()));
            Ok(())
        }
    }
    impl DestinationRecordSink for Sink {
        type Input = Vec<(usize, Vec<Value>)>;

        fn finish_selected(self, _: &BTreeMap<usize, CursorCheckpoint>) -> Result<Self::Input> {
            Ok(self.pages)
        }
    }

    /// The generic destination boundary executes an incremental source under a
    /// fenced run for a BigQuery-configured plan, without any BigQuery branch in
    /// the core.
    #[cfg(feature = "airbyte-import")]
    #[test]
    fn generic_destination_boundary_executes_incremental_source_under_fenced_control() {
        register().unwrap();
        let root = std::env::temp_dir().join(format!(
            "runnel-bigquery-boundary-{}-{}",
            std::process::id(),
            chrono::Utc::now().timestamp_nanos_opt().unwrap()
        ));
        std::fs::create_dir_all(&root).unwrap();
        std::fs::write(
            root.join("manifest.json"),
            r#"{
              "type":"DeclarativeSource","version":"7.28.0",
              "check":{"type":"CheckStream","stream_names":["items"]},
              "streams":[{"type":"DeclarativeStream","name":"items",
                "retriever":{"type":"SimpleRetriever",
                  "requester":{"type":"HttpRequester","url":"https://example.invalid/items"},
                  "record_selector":{"type":"RecordSelector","extractor":{"type":"DpathExtractor","field_path":["items"]}}},
                "incremental_sync":{"type":"DatetimeBasedCursor","cursor_field":"date","datetime_format":"%Y-%m-%d","start_datetime":"2026-09-01"},
                "schema_loader":{"type":"InlineSchemaLoader","schema":{"type":"object","required":["id","date"],"properties":{"id":{"type":"integer"},"date":{"type":"string"}}}}}]
            }"#,
        )
        .unwrap();
        std::fs::write(
            root.join("connection.yaml"),
            "id: test\nstreams:\n  - name: items\n    sync_mode: incremental\n",
        )
        .unwrap();
        std::fs::write(
            root.join("destination.yaml"),
            "type: bigquery\nproject_id: demo-project\ndataset_id: analytics\nlocation: US\ntable_prefix: runnel\nwrite_mode: append\nschema:\n  type: object\n  required: [id, date]\n  properties:\n    id: {type: integer}\n    date: {type: string}\n",
        )
        .unwrap();
        let loaded = fixture_connection::load(
            &root.join("manifest.json"),
            &root.join("connection.yaml"),
            &root.join("destination.yaml"),
        )
        .unwrap();
        std::fs::remove_dir_all(&root).unwrap();
        assert_eq!(loaded.destination_type, "bigquery");
        assert!(loaded.plan.destination().is_none());
        assert_eq!(
            loaded.plan.selected_destination_write_modes(),
            &[WriteMode::Append]
        );

        let mut store = MemoryStore::default();
        let mut http = Http {
            replies: vec![HttpResponse {
                status: 200,
                headers: Default::default(),
                body: serde_json::to_vec(&json!({"items":[{"id":1,"date":"2026-09-29"}]})).unwrap(),
            }],
            requests: 0,
        };
        let policy = LeasePolicy::new(
            std::time::Duration::from_secs(60),
            std::time::Duration::from_secs(5),
            std::time::Duration::from_secs(1),
            std::time::Duration::from_secs(30),
            std::time::Duration::from_secs(5),
        )
        .unwrap();
        let receipt = loaded
            .plan
            .execute_and_publish_selected_streams(
                &mut store,
                "test",
                "generic-run".into(),
                "generic-attempt".into(),
                "worker",
                policy,
                &NeverCancelled,
                &mut http,
                &mut Secrets,
                &mut Time::default(),
                Sink::default(),
                &Limits::default(),
                &BTreeMap::new(),
                |control, context, _| {
                    use runnel_core::execution::LeaseSupervisor;
                    assert_eq!(context.selected_streams.len(), 1);
                    assert_eq!(
                        context.selected_streams[0].source_mode,
                        SourceSyncMode::Incremental
                    );
                    assert_eq!(context.cursor_checkpoints.len(), 1);
                    assert_eq!(context.cursor_checkpoints[&0].value, json!("2026-09-29"));
                    assert_eq!(context.destination_input.len(), 1);
                    assert_eq!(
                        context.destination_input[0].1,
                        vec![json!({"id":1,"date":"2026-09-29"})]
                    );
                    assert!(control.generation() > 0);
                    control
                        .before_effect(Time::default().now())
                        .map_err(CommittedExecutionError::Execution)?;
                    control
                        .finish_failed(
                            Time::default().now(),
                            TerminalStatus::Failed,
                            "execution_failed",
                        )
                        .map_err(CommittedExecutionError::Commit)?;
                    Ok(context.outcome.report.records)
                },
            )
            .unwrap();
        assert_eq!(receipt, 1);
        assert_eq!(http.requests, 1);
    }

    #[cfg(feature = "airbyte-import")]
    #[test]
    fn generic_destination_http_failures_preserve_diagnostics_without_publication() {
        use runnel_core::execution::{
            SourceHttpAction, SourceHttpDiagnostic, SourceHttpFailureCategory, SourceHttpStopReason,
        };

        register().unwrap();
        let root = std::env::temp_dir().join(format!(
            "runnel-bigquery-http-failure-{}-{}",
            std::process::id(),
            chrono::Utc::now().timestamp_nanos_opt().unwrap()
        ));
        std::fs::create_dir_all(&root).unwrap();
        std::fs::write(
            root.join("manifest.json"),
            serde_json::to_vec(&json!({
                "type":"DeclarativeSource","version":"7.32.0",
                "check":{"type":"CheckStream","stream_names":["items"]},
                "streams":[{
                    "type":"DeclarativeStream","name":"items",
                    "retriever":{
                        "type":"SimpleRetriever",
                        "requester":{"type":"HttpRequester","url":"https://example.invalid/items"},
                        "record_selector":{"type":"RecordSelector","extractor":{"type":"DpathExtractor","field_path":["items"]}}
                    },
                    "incremental_sync":{"type":"DatetimeBasedCursor","cursor_field":"date","datetime_format":"%Y-%m-%d","start_datetime":"2026-09-01"},
                    "schema_loader":{"type":"InlineSchemaLoader","schema":{"type":"object","required":["id","date"],"properties":{"id":{"type":"integer"},"date":{"type":"string"}}}}
                }]
            }))
            .unwrap(),
        )
        .unwrap();
        std::fs::write(
            root.join("connection.yaml"),
            "id: test\nstreams:\n  - name: items\n    sync_mode: incremental\n",
        )
        .unwrap();
        std::fs::write(
            root.join("destination.yaml"),
            "type: bigquery\nproject_id: demo-project\ndataset_id: analytics\nlocation: US\ntable_prefix: runnel\nwrite_mode: append\nschema:\n  type: object\n  required: [id, date]\n  properties:\n    id: {type: integer}\n    date: {type: string}\n",
        )
        .unwrap();
        let loaded = fixture_connection::load(
            &root.join("manifest.json"),
            &root.join("connection.yaml"),
            &root.join("destination.yaml"),
        )
        .unwrap();
        std::fs::remove_dir_all(root).unwrap();

        for expected in [
            SourceHttpDiagnostic {
                status: Some(403),
                category: SourceHttpFailureCategory::ConfigError,
                action: SourceHttpAction::Fail,
                attempts: 1,
                retry_exhausted: false,
                stop_reason: None,
                request_id: None,
            },
            SourceHttpDiagnostic {
                status: Some(429),
                category: SourceHttpFailureCategory::TransientError,
                action: SourceHttpAction::RateLimited,
                attempts: 2,
                retry_exhausted: true,
                stop_reason: None,
                request_id: None,
            },
            SourceHttpDiagnostic {
                status: Some(429),
                category: SourceHttpFailureCategory::TransientError,
                action: SourceHttpAction::RateLimited,
                attempts: 1,
                retry_exhausted: false,
                stop_reason: Some(SourceHttpStopReason::WaitExceedsBudget),
                request_id: None,
            },
        ] {
            let mut store = MemoryStore::default();
            let mut prior = CommitPointer::empty();
            prior.external_streams.insert(
                "items".into(),
                BigQueryStreamView {
                    identity: loaded.output_identity.clone(),
                    target: BigQueryTableRef {
                        project: "demo-project".into(),
                        dataset: "analytics".into(),
                        table: "committed_items".into(),
                    },
                },
            );
            prior.cursor_states.insert(
                "items".into(),
                CursorCheckpoint {
                    boundary_records: Default::default(),
                    schema_version: CURSOR_STATE_SCHEMA_VERSION,
                    identity: loaded.plan.cursor_identity().unwrap().clone(),
                    sync_mode: SourceSyncMode::Incremental,
                    kind: runnel_core::commit::CursorStateKind::Datetime,
                    value: json!("2026-09-20"),
                },
            );
            let timeout = std::time::Duration::from_secs(1);
            store
                .create_immutable(
                    "connections/test/commit-pointer.json",
                    serde_json::to_vec(&prior).unwrap(),
                    timeout,
                )
                .unwrap();
            let mut http = Http {
                replies: (0..expected.attempts)
                    .map(|_| HttpResponse {
                        status: expected.status.unwrap(),
                        headers: BTreeMap::from([(
                            "x-provider-secret".into(),
                            "header-secret-canary".into(),
                        )]),
                        body: b"provider-body-secret-canary".to_vec(),
                    })
                    .collect(),
                requests: 0,
            };
            let publisher_invoked = std::cell::Cell::new(false);
            let result = loaded.plan.execute_and_publish_selected_streams(
                &mut store,
                "test",
                "http-failure".into(),
                "http-attempt".into(),
                "worker",
                lease_policy(),
                &NeverCancelled,
                &mut http,
                &mut Secrets,
                &mut Time::default(),
                Sink::default(),
                &Limits {
                    retries: 1,
                    retry_delay: if expected.stop_reason.is_some() {
                        std::time::Duration::ZERO
                    } else {
                        Limits::default().retry_delay
                    },
                    ..Limits::default()
                },
                &BTreeMap::new(),
                |_, _, _| {
                    publisher_invoked.set(true);
                    Ok(())
                },
            );
            let Some(CommittedExecutionError::Execution(error)) = result.err() else {
                panic!("source failure must stop before publication");
            };
            assert_eq!(error.source_http_diagnostic(), Some(&expected));
            if expected.stop_reason.is_some() {
                assert_eq!(error.primary_error(), &ExecutionError::WaitExceedsBudget);
            } else {
                assert_eq!(error, ExecutionError::SourceHttp(expected.clone()));
            }
            assert_eq!(http.requests, expected.attempts as usize);
            assert!(!publisher_invoked.get());

            let pointer: CommitPointer = serde_json::from_slice(
                &store.objects["connections/test/commit-pointer.json"].bytes,
            )
            .unwrap();
            assert!(pointer.active_run.is_none());
            assert_eq!(pointer.streams, prior.streams);
            assert_eq!(pointer.external_streams, prior.external_streams);
            assert_eq!(pointer.cursor_states, prior.cursor_states);
            assert_eq!(pointer.history, prior.history);
            assert_eq!(pointer.terminal_outcomes.len(), 1);
            let reference = &pointer.terminal_outcomes[0];
            assert_eq!(
                reference.path,
                "outcomes/test/http-failure/http-attempt.json"
            );
            let object = &store.objects[&reference.path];
            assert_eq!(reference.generation, object.generation);
            assert_eq!(
                reference.sha256,
                hex::encode(sha2::Sha256::digest(&object.bytes))
            );
            let outcome: runnel_core::commit::TerminalOutcome =
                serde_json::from_slice(&object.bytes).unwrap();
            assert_eq!(outcome.status, TerminalStatus::Failed);
            assert_eq!(outcome.safe_error_code.as_deref(), Some("execution_failed"));
            assert_eq!(outcome.http_error.as_ref(), Some(&expected));

            let manifest = read_run_manifest(&mut store, "test", "http-failure", timeout).unwrap();
            assert_eq!(manifest.status, TerminalStatus::Failed);
            assert_eq!(
                manifest.safe_error_code.as_deref(),
                Some("execution_failed")
            );
            assert_eq!(manifest.http_error.as_ref(), Some(&expected));
            assert!(manifest.outputs.is_empty());
            assert!(manifest.external_outputs.is_empty());
            match inspect_run_status(&mut store, "test", "http-failure", timeout).unwrap() {
                Some(RunInspection::Terminal(status)) => {
                    assert_eq!(status.status, TerminalStatus::Failed);
                    assert_eq!(status.destination_type, "bigquery");
                    assert_eq!(status.safe_error_code.as_deref(), Some("execution_failed"));
                    assert_eq!(status.http_error.as_ref(), Some(&expected));
                }
                other => panic!("expected failed terminal status, got {other:?}"),
            }
            for object in store.objects.values() {
                let text = String::from_utf8_lossy(&object.bytes);
                assert!(!text.contains("header-secret-canary"));
                assert!(!text.contains("provider-body-secret-canary"));
                assert!(!text.contains("https://example.invalid"));
            }
            assert!(
                !store
                    .objects
                    .keys()
                    .any(|path| path.contains("query-intent"))
            );
        }
    }

    /// An unparseable cursor stops a BigQuery dedup run in the record
    /// collector, during extraction: the publication step, which creates
    /// staging tables and submits query jobs, never runs, and the pointer
    /// keeps no stream or cursor.
    #[cfg(feature = "airbyte-import")]
    #[test]
    fn bigquery_unparseable_cursor_fails_in_the_collector_before_staging_or_jobs() {
        register().unwrap();
        let root = std::env::temp_dir().join(format!(
            "runnel-bigquery-bad-cursor-{}-{}",
            std::process::id(),
            chrono::Utc::now().timestamp_nanos_opt().unwrap()
        ));
        std::fs::create_dir_all(&root).unwrap();
        std::fs::write(
            root.join("manifest.json"),
            r#"{
              "type":"DeclarativeSource","version":"7.28.0",
              "check":{"type":"CheckStream","stream_names":["items"]},
              "streams":[{"type":"DeclarativeStream","name":"items","primary_key":"id",
                "retriever":{"type":"SimpleRetriever",
                  "requester":{"type":"HttpRequester","url":"https://example.invalid/items"},
                  "record_selector":{"type":"RecordSelector","extractor":{"type":"DpathExtractor","field_path":["items"]}}},
                "incremental_sync":{"type":"DatetimeBasedCursor","cursor_field":"date","datetime_format":"%Y-%m-%d","start_datetime":"2026-09-01"},
                "schema_loader":{"type":"InlineSchemaLoader","schema":{"type":"object","required":["id"],"properties":{"id":{"type":"integer"},"date":{"type":"string"}}}}}]
            }"#,
        )
        .unwrap();
        std::fs::write(
            root.join("connection.yaml"),
            "id: test\nstreams:\n  - name: items\n    sync_mode: full_refresh\n",
        )
        .unwrap();
        std::fs::write(
            root.join("destination.yaml"),
            "type: bigquery\nproject_id: demo-project\ndataset_id: analytics\nlocation: US\ntable_prefix: runnel\nwrite_mode: overwrite_deduped\nschema:\n  type: object\n  required: [id]\n  properties:\n    id: {type: integer}\n    date: {type: string, format: date}\n",
        )
        .unwrap();
        let loaded = fixture_connection::load(
            &root.join("manifest.json"),
            &root.join("connection.yaml"),
            &root.join("destination.yaml"),
        )
        .unwrap();
        std::fs::remove_dir_all(&root).unwrap();
        let selected = loaded.plan.selected_stream_descriptors();
        assert_eq!(selected[0].cursor_field.as_deref(), Some("date"));
        let collector = crate::tests::collector(
            destination_config(&loaded).unwrap().clone(),
            "bad-run",
            Time::default().now(),
            selected,
            crate::BigQueryStageLimits {
                records: 10,
                bytes: 1 << 20,
            },
            Box::new(crate::tests::RecordingStager::default()),
        )
        .unwrap();
        let mut store = MemoryStore::default();
        let mut http = Http {
            replies: vec![HttpResponse {
                status: 200,
                headers: Default::default(),
                body: serde_json::to_vec(&json!({"items":[
                    {"id":1,"date":"2026-09-29"},
                    {"id":2,"date":"not-a-date"}
                ]}))
                .unwrap(),
            }],
            requests: 0,
        };
        let policy = LeasePolicy::new(
            std::time::Duration::from_secs(60),
            std::time::Duration::from_secs(5),
            std::time::Duration::from_secs(1),
            std::time::Duration::from_secs(30),
            std::time::Duration::from_secs(5),
        )
        .unwrap();
        let published = std::cell::Cell::new(false);
        let result = loaded.plan.execute_and_publish_selected_streams(
            &mut store,
            "test",
            "bad-run".into(),
            "bad-attempt".into(),
            "worker",
            policy,
            &NeverCancelled,
            &mut http,
            &mut Secrets,
            &mut Time::default(),
            collector,
            &Limits::default(),
            &BTreeMap::new(),
            |_, _, _| {
                published.set(true);
                Ok(())
            },
        );
        assert_eq!(
            result.err(),
            Some(CommittedExecutionError::Execution(ExecutionError::Sink)),
            "the collector's row mapping rejects the cursor"
        );
        assert_eq!(http.requests, 1, "the page was extracted");
        assert!(!published.get(), "no staging table or query job may follow");
        let pointer: CommitPointer =
            serde_json::from_slice(&store.objects["connections/test/commit-pointer.json"].bytes)
                .unwrap();
        assert!(pointer.streams.is_empty() && pointer.cursor_states.is_empty());
        assert!(
            !store
                .objects
                .keys()
                .any(|path| path.contains("query-intent")),
            "no query intent was recorded"
        );
    }
}

#[test]
fn recovery_hook_refuses_without_effect_when_the_pointer_moved_on() {
    use runnel_core::commit::{ExpiredRun, ExternalRecovery, TerminalRecordReader};
    let mut store = MemoryStore::default();
    let timeout = std::time::Duration::from_secs(1);
    let started = now();
    let (generation, fence) = claim_run_with_manifest_inputs(
        &mut store,
        "conn",
        "run-hook",
        "attempt-hook",
        "worker-bq",
        started,
        lease_policy(),
        timeout,
        test_bigquery_manifest_inputs(vec!["items".into()]),
    )
    .unwrap();
    let stream = BigQueryStreamCommit {
        source_schema_observation: None,
        identity: identity("schema", "bigquery-json"),
        target: BigQueryTableRef {
            project: "runnel-project".into(),
            dataset: "analytics".into(),
            table: "items".into(),
        },
        mode: WriteMode::Append,
        source_mode: SourceSyncMode::Incremental,
        records: 1,
        windows_remaining: false,
        partition_states_evicted: 0,
    };
    record_bigquery_query_intent_with_publication(
        &mut store,
        "conn",
        "run-hook",
        "attempt-hook",
        "worker-bq",
        fence,
        generation,
        started,
        "runnel_job_hook",
        &"d".repeat(64),
        BTreeMap::from([("items".into(), checkpoint(&"c".repeat(64)))]),
        BTreeMap::from([("items".into(), stream)]),
        timeout,
    )
    .unwrap();
    record_bigquery_query_success(
        &mut store,
        "conn",
        "run-hook",
        "attempt-hook",
        "runnel_job_hook",
        &"d".repeat(64),
        timeout,
    )
    .unwrap();
    let pointer_path = "connections/conn/commit-pointer.json";
    let pointer: CommitPointer =
        serde_json::from_slice(&store.objects[pointer_path].bytes).unwrap();
    let observed = pointer.active_run.clone().unwrap();
    let generation = store.objects[pointer_path].generation;
    let expired_at = started + ChronoDuration::seconds(31);
    let before = store.objects.clone();

    let mut fenced = observed.clone();
    fenced.fence += 1;
    let mut other_owner = observed.clone();
    other_owner.owner = "worker-other".into();
    for (pointer_generation, active) in [
        (generation + 1, &observed),
        (generation, &fenced),
        (generation, &other_owner),
    ] {
        assert_eq!(
            BigQueryTerminalRecords.recover_expired(
                &mut store,
                "conn",
                &ExpiredRun {
                    pointer_generation,
                    active,
                },
                expired_at,
                timeout,
            ),
            Err(CommitError::ConcurrentModification)
        );
        assert_eq!(store.objects, before, "a refused hook has no effect");
    }

    assert_eq!(
        BigQueryTerminalRecords.recover_expired(
            &mut store,
            "conn",
            &ExpiredRun {
                pointer_generation: generation,
                active: &observed,
            },
            expired_at,
            timeout,
        ),
        Ok(ExternalRecovery::Committed)
    );
    assert!(
        store
            .objects
            .contains_key("bigquery-commits/conn/run-hook/attempt-hook.json")
    );
}

fn contract_destination(write_mode: &str) -> serde_json::Value {
    serde_json::json!({
        "type": "bigquery",
        "project_id": "demo-project",
        "dataset_id": "analytics",
        "location": "US",
        "table_prefix": "runnel",
        "write_mode": write_mode,
        "schema": {
            "type": "object",
            "required": ["id"],
            "properties": {"id": {"type": "integer"}}
        }
    })
}

#[test]
fn malformed_primary_keys_matter_only_to_deduplicated_bigquery_modes() {
    use runnel_core::destinations::{DestinationContract, StreamSelection};
    let malformed = || StreamSelection {
        index: 0,
        name: None,
        sync_mode: Some("incremental".into()),
        primary_key: runnel_core::mapping::parse_primary_key(&serde_json::json!([
            "id",
            ["tenant"]
        ]))
        .map(Some),
        cursor: None,
    };
    assert!(malformed().primary_key.is_err());

    let contract = BigQueryDestinationContract;
    assert!(
        contract
            .validate(&contract_destination("append"), &[malformed()])
            .is_empty(),
        "a non-dedup mode compiles the stream with no key"
    );
    let errors = contract.validate(&contract_destination("append_deduped"), &[malformed()]);
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert_eq!(errors[0].code, "RNL-PRIMARY-KEY-INVALID");
    assert_eq!(errors[0].document, "source");
    assert_eq!(errors[0].path, "/streams/0/primary_key");
}

#[test]
fn archived_bigquery_outcome_still_resolves_and_replays_idempotently() {
    let mut store = MemoryStore::default();
    let timeout = std::time::Duration::from_secs(1);
    let (generation, fence) = claim_run_with_manifest_inputs(
        &mut store,
        "conn",
        "run-bq",
        "attempt-bq",
        "worker-bq",
        now(),
        lease_policy(),
        timeout,
        test_bigquery_manifest_inputs(vec!["items".into()]),
    )
    .unwrap();
    let stream = BigQueryStreamCommit {
        source_schema_observation: None,
        identity: identity("schema", "bigquery-json"),
        target: BigQueryTableRef {
            project: "runnel-project".into(),
            dataset: "analytics".into(),
            table: "items".into(),
        },
        mode: WriteMode::Append,
        source_mode: SourceSyncMode::Incremental,
        records: 3,
        windows_remaining: false,
        partition_states_evicted: 0,
    };
    record_bigquery_query_intent_with_publication(
        &mut store,
        "conn",
        "run-bq",
        "attempt-bq",
        "worker-bq",
        fence,
        generation,
        now(),
        "runnel_job_123",
        &"a".repeat(64),
        BTreeMap::from([("items".into(), checkpoint(&"c".repeat(64)))]),
        BTreeMap::from([("items".into(), stream.clone())]),
        timeout,
    )
    .unwrap();
    record_bigquery_query_success(
        &mut store,
        "conn",
        "run-bq",
        "attempt-bq",
        "runnel_job_123",
        &"a".repeat(64),
        timeout,
    )
    .unwrap();
    let publish = |store: &mut MemoryStore| {
        commit_bigquery_query_success(
            store,
            "conn",
            "run-bq",
            "attempt-bq",
            "worker-bq",
            fence,
            generation,
            now(),
            timeout,
        )
    };
    let receipt = publish(&mut store).unwrap();

    // Enough later runs to push the BigQuery outcome out of the window.
    for index in 0..runnel_core::commit::INLINE_TERMINAL_OUTCOMES_MAX {
        let run = format!("later-{index}");
        let (_, fence) = claim_run(
            &mut store,
            "conn",
            &run,
            "attempt",
            "worker",
            now(),
            lease_policy(),
            timeout,
        )
        .unwrap();
        runnel_core::commit::finish_failed_run(
            &mut store,
            "conn",
            &run,
            "attempt",
            "worker",
            fence,
            now(),
            TerminalStatus::Failed,
            Some("execution_failed"),
            timeout,
        )
        .unwrap();
    }
    let pointer: CommitPointer =
        serde_json::from_slice(&store.objects["connections/conn/commit-pointer.json"].bytes)
            .unwrap();
    assert!(pointer.archive_head.is_some());
    assert!(
        !pointer
            .terminal_outcomes
            .iter()
            .any(|reference| reference.path == receipt.record_path)
    );
    // History stays inline: it is still within its own, separate window.
    assert!(pointer.history.iter().any(|entry| entry.run_id == "run-bq"));

    let manifest = read_run_manifest(&mut store, "conn", "run-bq", timeout).unwrap();
    assert_eq!(manifest.configuration.destination_type, "bigquery");
    assert_eq!(manifest.external_outputs[0].target, stream.target);
    assert!(matches!(
        inspect_run_status(&mut store, "conn", "run-bq", timeout).unwrap(),
        Some(RunInspection::Terminal(status))
            if status.status == TerminalStatus::Succeeded
                && status.destination_type == "bigquery"
    ));
    let current = store.objects["connections/conn/commit-pointer.json"].generation;
    let replay = publish(&mut store).unwrap();
    assert_eq!(replay.record_path, receipt.record_path);
    assert_eq!(replay.pointer_generation, current);
    assert_eq!(
        claim_run(
            &mut store,
            "conn",
            "run-bq",
            "attempt-again",
            "worker",
            now(),
            lease_policy(),
            timeout,
        ),
        Err(CommitError::RunAlreadyTerminal)
    );
}

#[test]
fn bigquery_publication_archives_inside_its_cas_and_mismatches_fail_closed() {
    use runnel_core::commit::{ExpiredRun, TerminalRecordReader};
    let mut store = MemoryStore::default();
    let timeout = std::time::Duration::from_secs(1);
    for index in 0..runnel_core::commit::INLINE_TERMINAL_OUTCOMES_MAX {
        let run = format!("earlier-{index}");
        let (_, fence) = claim_run(
            &mut store,
            "conn",
            &run,
            "attempt",
            "worker",
            now(),
            lease_policy(),
            timeout,
        )
        .unwrap();
        runnel_core::commit::finish_failed_run(
            &mut store,
            "conn",
            &run,
            "attempt",
            "worker",
            fence,
            now(),
            TerminalStatus::Failed,
            Some("execution_failed"),
            timeout,
        )
        .unwrap();
    }
    let pointer_path = "connections/conn/commit-pointer.json";
    let (generation, fence) = claim_run_with_manifest_inputs(
        &mut store,
        "conn",
        "run-bq",
        "attempt-bq",
        "worker-bq",
        now(),
        lease_policy(),
        timeout,
        test_bigquery_manifest_inputs(vec!["items".into()]),
    )
    .unwrap();
    let stream = BigQueryStreamCommit {
        source_schema_observation: None,
        identity: identity("schema", "bigquery-json"),
        target: BigQueryTableRef {
            project: "runnel-project".into(),
            dataset: "analytics".into(),
            table: "items".into(),
        },
        mode: WriteMode::Append,
        source_mode: SourceSyncMode::Incremental,
        records: 3,
        windows_remaining: false,
        partition_states_evicted: 0,
    };
    record_bigquery_query_intent_with_publication(
        &mut store,
        "conn",
        "run-bq",
        "attempt-bq",
        "worker-bq",
        fence,
        generation,
        now(),
        "runnel_job_123",
        &"a".repeat(64),
        BTreeMap::from([("items".into(), checkpoint(&"c".repeat(64)))]),
        BTreeMap::from([("items".into(), stream)]),
        timeout,
    )
    .unwrap();
    record_bigquery_query_success(
        &mut store,
        "conn",
        "run-bq",
        "attempt-bq",
        "runnel_job_123",
        &"a".repeat(64),
        timeout,
    )
    .unwrap();
    let before: CommitPointer = serde_json::from_slice(&store.objects[pointer_path].bytes).unwrap();
    assert!(before.archive_head.is_none());
    let expired_active = before.active_run.clone().unwrap();
    commit_bigquery_query_success(
        &mut store,
        "conn",
        "run-bq",
        "attempt-bq",
        "worker-bq",
        fence,
        generation,
        now(),
        timeout,
    )
    .unwrap();
    let pointer: CommitPointer =
        serde_json::from_slice(&store.objects[pointer_path].bytes).unwrap();
    assert!(pointer.archive_head.is_some());
    // The first archive segment starts the run index in the same CAS.
    assert_eq!(
        pointer.schema_version,
        runnel_core::commit::POINTER_SCHEMA_VERSION_RUN_INDEX
    );
    assert_eq!(
        pointer
            .run_index
            .as_ref()
            .map(|index| index.covers_through_sequence),
        pointer.archive_head.as_ref().map(|head| head.sequence)
    );
    assert!(
        !pointer
            .terminal_outcomes
            .iter()
            .any(|reference| reference.path.contains("/earlier-0/"))
    );
    assert_eq!(
        read_run_manifest(&mut store, "conn", "run-bq", timeout)
            .unwrap()
            .configuration
            .destination_type,
        "bigquery"
    );
    assert!(matches!(
        inspect_run_status(&mut store, "conn", "earlier-0", timeout).unwrap(),
        Some(RunInspection::Terminal(status)) if status.status == TerminalStatus::Failed
    ));

    // Version 1 with an archive head, as an older writer would leave it.
    let mut mismatched = pointer.clone();
    mismatched.schema_version = runnel_core::commit::POINTER_SCHEMA_VERSION;
    mismatched.active_run = Some(expired_active.clone());
    store.next_generation += 1;
    let mismatched_generation = store.next_generation;
    store.objects.insert(
        pointer_path.into(),
        VersionedObject {
            bytes: serde_json::to_vec(&mismatched).unwrap(),
            generation: mismatched_generation,
        },
    );
    let stored = store.objects[pointer_path].clone();
    assert_eq!(
        record_bigquery_query_intent(
            &mut store,
            "conn",
            "run-bq",
            "attempt-bq",
            "worker-bq",
            fence,
            mismatched_generation,
            now(),
            "runnel_job_456",
            &"b".repeat(64),
            timeout,
        ),
        Err(CommitError::InvalidPointer)
    );
    let expired = ExpiredRun {
        pointer_generation: mismatched_generation,
        active: &expired_active,
    };
    assert_eq!(
        BigQueryTerminalRecords.recover_expired(
            &mut store,
            "conn",
            &expired,
            now() + ChronoDuration::hours(1),
            timeout,
        ),
        Err(CommitError::InvalidPointer)
    );
    assert_eq!(store.objects[pointer_path], stored);
}

const WINNER_PARITY_FIXTURE: &str =
    include_str!("../../../../../../runnel/core/tests/fixtures/dedup/winner-parity.json");

fn cursor_destination(write_mode: &str, updated_at: serde_json::Value) -> serde_json::Value {
    let mut destination = contract_destination(write_mode);
    destination["schema"]["properties"]["updated_at"] = updated_at;
    destination["schema"]["properties"]["name"] = serde_json::json!({"type": "string"});
    destination
}

fn cursor_selection(
    sync_mode: &str,
    format: Option<&str>,
) -> runnel_core::destinations::StreamSelection {
    runnel_core::destinations::StreamSelection {
        index: 0,
        name: None,
        sync_mode: Some(sync_mode.into()),
        primary_key: Ok(Some(vec![vec!["id".into()]])),
        cursor: format.map(|format| runnel_core::dedup::SourceCursor {
            field: "updated_at".into(),
            input_formats: vec![format.into()],
            path: "/streams/0/incremental_sync/cursor_field".into(),
        }),
    }
}

const DATE_TIME_FORMAT: &str = "%Y-%m-%dT%H:%M:%SZ";

#[test]
fn bigquery_dedup_requires_the_cursor_as_a_typed_destination_column() {
    use runnel_core::destinations::DestinationContract;
    let has = |errors: &[runnel_core::Diagnostic], code: &str| {
        errors.iter().any(|error| {
            error.code == code
                && error.document == "source"
                && error.path == "/streams/0/incremental_sync/cursor_field"
        })
    };
    let contract = BigQueryDestinationContract;
    for (sync_mode, write_mode) in [
        ("incremental", "append_deduped"),
        ("full_refresh", "overwrite_deduped"),
    ] {
        // BigQuery types nullable unions natively, so they are accepted.
        for (format, typed) in [
            (
                DATE_TIME_FORMAT,
                serde_json::json!({"type": "string", "format": "date-time"}),
            ),
            (
                DATE_TIME_FORMAT,
                serde_json::json!({"type": ["null", "string"], "format": "date-time"}),
            ),
            (
                "%Y-%m-%d",
                serde_json::json!({"type": "string", "format": "date"}),
            ),
            ("%s", serde_json::json!({"type": "integer"})),
        ] {
            let errors = contract.validate(
                &cursor_destination(write_mode, typed.clone()),
                &[cursor_selection(sync_mode, Some(format))],
            );
            assert!(errors.is_empty(), "{write_mode} {typed}: {errors:?}");
        }
        let plain = cursor_destination(write_mode, serde_json::json!({"type": "string"}));
        let errors = contract.validate(
            &plain,
            &[cursor_selection(sync_mode, Some(DATE_TIME_FORMAT))],
        );
        assert!(
            has(&errors, runnel_core::dedup::CURSOR_UNTYPED_CODE),
            "{errors:?}"
        );
        let undeclared = contract_destination(write_mode);
        let errors = contract.validate(
            &undeclared,
            &[cursor_selection(sync_mode, Some(DATE_TIME_FORMAT))],
        );
        assert!(
            has(&errors, runnel_core::dedup::CURSOR_UNTYPED_CODE),
            "{errors:?}"
        );
        // A day-formatted cursor cannot fill a TIMESTAMP or INT64 column.
        for column in [
            serde_json::json!({"type": "string", "format": "date-time"}),
            serde_json::json!({"type": "integer"}),
        ] {
            let errors = contract.validate(
                &cursor_destination(write_mode, column.clone()),
                &[cursor_selection(sync_mode, Some("%Y-%m-%d"))],
            );
            assert!(
                has(&errors, runnel_core::dedup::CURSOR_FORMAT_CODE),
                "{column}: {errors:?}"
            );
        }
        // Streams without a cursor fall back to current run, then position.
        assert!(
            contract
                .validate(&undeclared, &[cursor_selection(sync_mode, None)])
                .is_empty()
        );
    }
    // Non-dedup modes keep their behavior for untyped cursors.
    let plain = cursor_destination("append", serde_json::json!({"type": "string"}));
    assert!(
        contract
            .validate(
                &plain,
                &[cursor_selection("incremental", Some(DATE_TIME_FORMAT))]
            )
            .is_empty()
    );
}

/// Validation and planning decide BigQuery cursor typing from the same
/// projected column, so a schema the contract accepts never fails planning
/// after extraction, and one it rejects never plans.
#[test]
fn bigquery_cursor_validation_and_planning_agree_on_every_schema_shape() {
    use runnel_core::destinations::DestinationContract;
    let matrix = [
        serde_json::json!({"type": "string", "format": "date-time"}),
        serde_json::json!({"type": ["null", "string"], "format": "date-time"}),
        serde_json::json!({"type": ["string", "null"], "format": "date-time"}),
        serde_json::json!({"type": ["string"], "format": "date-time"}),
        serde_json::json!({"type": ["null"], "format": "date-time"}),
        serde_json::json!({"anyOf": [{"type": "string", "format": "date-time"}, {"type": "null"}]}),
        serde_json::json!({"oneOf": [{"type": "null"}, {"type": "string", "format": "date-time"}]}),
        serde_json::json!({"allOf": [{"type": "string", "format": "date-time"}]}),
        serde_json::json!({"$ref": "#/$defs/stamp"}),
        serde_json::json!({"$ref": "#/$defs/text", "format": "date-time"}),
        serde_json::json!({"$ref": "#/$defs/missing"}),
        serde_json::json!({"type": "string", "format": "date-time-local"}),
        serde_json::json!({"type": "string", "format": "time"}),
        serde_json::json!({"type": "string"}),
        serde_json::json!({"type": "object"}),
        serde_json::json!({"type": "number"}),
        serde_json::json!({"type": "integer"}),
        serde_json::json!({"type": ["null", "integer"]}),
        serde_json::json!({"type": "string", "format": "date"}),
    ];
    let contract = BigQueryDestinationContract;
    let mut accepted = 0;
    for column in matrix {
        let mut destination = cursor_destination("append_deduped", column.clone());
        destination["schema"]["$defs"] = serde_json::json!({
            "stamp": {"type": "string", "format": "date-time"},
            "text": {"type": "string"}
        });
        let Ok(config) = crate::bigquery_planner::DestinationConfig::parse(&destination) else {
            // An unsupported schema fails validation before any cursor check.
            assert!(!contract.validate(&destination, &[]).is_empty(), "{column}");
            continue;
        };
        // Feed each column the source format its projected type stores, so
        // only typing (not format compatibility) is under test here.
        let format = match config.cursor_column_type("updated_at") {
            Ok("INT64") => "%s",
            Ok("DATE") => "%Y-%m-%d",
            _ => DATE_TIME_FORMAT,
        };
        let validated = contract
            .validate(
                &destination,
                &[cursor_selection("incremental", Some(format))],
            )
            .is_empty();
        let planned = config
            .plan_stream(
                "conn",
                "incremental",
                "items",
                "stage",
                &["id".into()],
                Some("updated_at"),
            )
            .is_ok();
        assert_eq!(validated, planned, "{column}");
        accepted += usize::from(validated);
    }
    assert!(accepted >= 5, "the matrix must exercise accepted shapes");
}

/// Evaluate the planned dedup `ORDER BY` the way BigQuery's
/// `QUALIFY ROW_NUMBER() OVER (PARTITION BY id ORDER BY ...) = 1` does: every
/// term is DESC, NULLs last, and the first row of each key is kept.
fn bigquery_planned_winners(
    config: &crate::bigquery_planner::DestinationConfig,
    committed: &[serde_json::Value],
    current: &[serde_json::Value],
    cursor: Option<&str>,
) -> Vec<serde_json::Value> {
    use serde_json::Value;
    let incremental = !committed.is_empty();
    let source_mode = if incremental {
        "incremental"
    } else {
        "full_refresh"
    };
    let plan = config
        .plan_stream(
            "conn",
            source_mode,
            "items",
            "stage",
            &["id".into()],
            cursor,
        )
        .unwrap();
    let marker = "PARTITION BY `id` ORDER BY ";
    let start = plan.sql.find(marker).expect("dedup ranking") + marker.len();
    let end = start + plan.sql[start..].find(") = 1").unwrap();
    let mut terms = Vec::new();
    let (mut depth, mut from) = (0_i32, start);
    for (offset, character) in plan.sql[start..end].char_indices() {
        match character {
            '(' => depth += 1,
            ')' => depth -= 1,
            ',' if depth == 0 => {
                terms.push(plan.sql[from..start + offset].trim().to_owned());
                from = start + offset + 1;
            }
            _ => {}
        }
    }
    terms.push(plan.sql[from..end].trim().to_owned());
    let types = config.table_definition(&["id".into()]).unwrap()["schema"]["fields"]
        .as_array()
        .unwrap()
        .iter()
        .map(|field| {
            (
                field["name"].as_str().unwrap().to_owned(),
                field["type"].as_str().unwrap().to_owned(),
            )
        })
        .collect::<std::collections::BTreeMap<_, _>>();
    let extracted_at = chrono::DateTime::parse_from_rfc3339("2026-10-01T00:00:00Z")
        .unwrap()
        .with_timezone(&chrono::Utc);
    // (REST-mapped row, _runnel_source_priority, _runnel_stage_ordinal)
    let mut rows = Vec::new();
    let map = |record: &Value, ordinal: usize| {
        let metadata =
            crate::tests::output_metadata("run", "items", ordinal, extracted_at).unwrap();
        config
            .map_configured_record(record, &metadata, &[])
            .unwrap()
    };
    for record in committed {
        rows.push((map(record, 0), 0_i64, 0_i64));
    }
    for (ordinal, record) in current.iter().enumerate() {
        rows.push((map(record, ordinal), 1, i64::try_from(ordinal).unwrap()));
    }
    #[derive(PartialEq, Eq, PartialOrd, Ord)]
    enum Key {
        Typed(Option<i64>),
        Text(String),
    }
    let sort_key = |(row, priority, ordinal): &(Value, i64, i64)| {
        terms
            .iter()
            .map(|term| match term.as_str() {
                "`_runnel_source_priority` DESC" => Key::Typed(Some(*priority)),
                "`_runnel_stage_ordinal` DESC" => Key::Typed(Some(*ordinal)),
                term if term.starts_with("TO_JSON_STRING(STRUCT(") && term.ends_with(") DESC") => {
                    Key::Text(serde_json::to_string(row).unwrap())
                }
                term => {
                    let column = term
                        .strip_suffix(" DESC NULLS LAST")
                        .and_then(|column| column.strip_prefix('`'))
                        .and_then(|column| column.strip_suffix('`'))
                        .unwrap_or_else(|| panic!("unexpected ranking term {term}"));
                    let value = row.get(column).filter(|value| !value.is_null());
                    Key::Typed(value.map(|value| {
                        let text = value.as_str().unwrap();
                        match types[column].as_str() {
                            "INT64" => text.parse().unwrap(),
                            "DATE" => chrono::NaiveDate::parse_from_str(text, "%Y-%m-%d")
                                .unwrap()
                                .and_hms_opt(0, 0, 0)
                                .unwrap()
                                .and_utc()
                                .timestamp(),
                            "TIMESTAMP" => {
                                chrono::NaiveDateTime::parse_from_str(text, "%Y-%m-%d %H:%M:%S%.f")
                                    .unwrap()
                                    .and_utc()
                                    .timestamp_micros()
                            }
                            other => panic!("{column} is not a typed cursor column: {other}"),
                        }
                    }))
                }
            })
            .collect::<Vec<_>>()
    };
    let mut winners = std::collections::BTreeMap::<i64, (Vec<Key>, Value)>::new();
    for candidate in &rows {
        let id = candidate.0["id"].as_str().unwrap().parse::<i64>().unwrap();
        let key = sort_key(candidate);
        if winners.get(&id).is_none_or(|(winner, _)| key > *winner) {
            winners.insert(id, (key, candidate.0["name"].clone()));
        }
    }
    winners.into_values().map(|(_, name)| name).collect()
}

/// Every fixture case (date-time, integer, and date cursors) through the
/// BigQuery-planned ordering, evaluated offline (not by real BigQuery), and
/// through the core rule GCS compaction calls directly.
#[test]
fn bigquery_planned_winners_match_the_shared_parity_fixture() {
    use runnel_core::dedup::{CursorColumn, CursorType, WinnerRank};
    let fixture: serde_json::Value = serde_json::from_str(WINNER_PARITY_FIXTURE).unwrap();
    for case in fixture["cases"].as_array().unwrap() {
        let rows = |key: &str| case[key].as_array().unwrap().clone();
        let (committed, current) = (rows("committed"), rows("current_run"));
        let field = case["cursor"]["field"].as_str().unwrap();
        let config = |write_mode| {
            let mut destination = contract_destination(write_mode);
            destination["schema"]["properties"][field] = case["cursor"]["bigquery_schema"].clone();
            destination["schema"]["properties"]["name"] = serde_json::json!({"type": "string"});
            crate::bigquery_planner::DestinationConfig::parse(&destination).unwrap()
        };
        for (mode, committed) in [
            ("append_deduped", &committed[..]),
            ("overwrite_deduped", &[][..]),
        ] {
            for (variant, cursor) in [("with_cursor", Some(field)), ("without_cursor", None)] {
                assert_eq!(
                    serde_json::Value::Array(bigquery_planned_winners(
                        &config(mode),
                        committed,
                        &current,
                        cursor
                    )),
                    case["winners"][mode][variant],
                    "{} {mode} {variant}",
                    case["name"]
                );
            }
        }

        let cursor = CursorColumn {
            field: field.into(),
            kind: match case["cursor"]["kind"].as_str().unwrap() {
                "integer" => CursorType::Integer,
                "date" => CursorType::Date,
                _ => CursorType::DateTime,
            },
        };
        let candidates = committed
            .iter()
            .map(|row| (row, false))
            .chain(current.iter().map(|row| (row, true)));
        let mut core = std::collections::BTreeMap::<i64, (WinnerRank, serde_json::Value)>::new();
        for (position, (row, current_run)) in candidates.enumerate() {
            let rank = WinnerRank::of(row, Some(&cursor), current_run, position).unwrap();
            let id = row["id"].as_i64().unwrap();
            if core.get(&id).is_none_or(|(winner, _)| rank > *winner) {
                core.insert(id, (rank, row["name"].clone()));
            }
        }
        assert_eq!(
            serde_json::Value::Array(bigquery_planned_winners(
                &config("append_deduped"),
                &committed,
                &current,
                Some(field)
            )),
            serde_json::Value::Array(core.into_values().map(|(_, name)| name).collect()),
            "{}",
            case["name"]
        );
    }
}

#[test]
fn out_of_order_stream_completion_preserves_bigquery_sequential_dedup_winners() {
    use runnel_core::{
        commit::SourceSyncMode,
        dedup::{CursorColumn, CursorType, WinnerRank},
        execution::{RecordSink, SelectedStreamDescriptor},
    };

    let mut destination = contract_destination("overwrite_deduped");
    destination["schema"]["properties"]["updated_at"] =
        serde_json::json!({"type":"string","format":"date-time"});
    destination["schema"]["properties"]["name"] = serde_json::json!({"type":"string"});
    let config = crate::bigquery_planner::DestinationConfig::parse(&destination).unwrap();
    let selected = vec![
        SelectedStreamDescriptor {
            source_index: 2,
            stream_key: "[null,\"first\"]".into(),
            source_mode: SourceSyncMode::FullRefresh,
            primary_key_paths: vec![vec!["id".into()]],
            cursor_field: Some("updated_at".into()),
        },
        SelectedStreamDescriptor {
            source_index: 4,
            stream_key: "[null,\"second\"]".into(),
            source_mode: SourceSyncMode::FullRefresh,
            primary_key_paths: vec![vec!["id".into()]],
            cursor_field: Some("updated_at".into()),
        },
    ];
    let extracted_at = chrono::DateTime::parse_from_rfc3339("2026-10-04T12:00:00Z")
        .unwrap()
        .to_utc();
    let stager = crate::tests::RecordingStager::default();
    let mut collector = crate::tests::collector(
        config.clone(),
        "run-out-of-order",
        extracted_at,
        selected,
        crate::BigQueryStageLimits {
            records: 4,
            bytes: 8192,
        },
        Box::new(stager.clone()),
    )
    .unwrap();
    let row = |id, name| {
        serde_json::json!({
            "id":id,
            "name":name,
            "updated_at":"2026-10-01T00:00:00Z"
        })
    };

    // The later stream completes first. Equal-cursor duplicates within each
    // stream must still receive the same increasing ordinals as sequential
    // extraction, making the later source record win in the BigQuery plan.
    collector.page(4, &[row(8, "second-first")]).unwrap();
    collector
        .page(2, &[row(7, "first-first"), row(7, "first-last")])
        .unwrap();
    collector.page(4, &[row(8, "second-last")]).unwrap();
    collector
        .into_staged_run(&std::collections::BTreeMap::new())
        .unwrap();
    // Each stream's staged rows carry the ordinals sequential extraction would give them, in
    // the order they arrived whatever the interleaving of the streams' pages.
    let source_streams = [
        vec![row(7, "first-first"), row(7, "first-last")],
        vec![row(8, "second-first"), row(8, "second-last")],
    ];
    let staged = stager.batches.borrow().clone();
    for ((index, stream_key), sources) in [(2, "[null,\"first\"]"), (4, "[null,\"second\"]")]
        .into_iter()
        .zip(&source_streams)
    {
        let batches = staged
            .iter()
            .filter(|(stream, _, _)| *stream == index)
            .collect::<Vec<_>>();
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].1.first_ordinal, 0);
        for (ordinal, (mapped, source)) in batches[0].2.iter().zip(sources).enumerate() {
            let metadata = crate::tests::output_metadata(
                "run-out-of-order",
                stream_key,
                ordinal,
                extracted_at,
            )
            .unwrap();
            assert_eq!(
                mapped,
                &config
                    .map_configured_record(source, &metadata, &["id", "updated_at"])
                    .unwrap()
            );
        }
    }

    let cursor = CursorColumn {
        field: "updated_at".into(),
        kind: CursorType::DateTime,
    };
    for (source_rows, expected_name) in source_streams.iter().zip(["first-last", "second-last"]) {
        assert_eq!(source_rows.len(), 2);
        let bigquery_winners =
            bigquery_planned_winners(&config, &[], source_rows, Some("updated_at"));
        let sequential_winner = source_rows
            .iter()
            .enumerate()
            .map(|(position, record)| {
                (
                    WinnerRank::of(record, Some(&cursor), false, position).unwrap(),
                    record["name"].clone(),
                )
            })
            .max_by(|(left, _), (right, _)| left.cmp(right))
            .map(|(_, name)| name)
            .unwrap();

        assert_eq!(bigquery_winners, vec![sequential_winner]);
        assert_eq!(bigquery_winners[0], expected_name);
    }
}

#[test]
fn history_bigquery_recovery_callback_shares_budget_across_nested_control_reads() {
    use runnel_core::commit::{
        ExpiredRun, HistoryReadContext, HistoryReadFailure, TerminalRecordReader,
    };
    use runnel_core::execution::CancellationPort;
    use std::{
        sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        },
        time::Duration,
    };
    struct Signal(Arc<AtomicBool>);
    impl CancellationPort for Signal {
        fn is_cancelled(&self) -> bool {
            self.0.load(Ordering::SeqCst)
        }
    }
    struct Observed {
        inner: MemoryStore,
        timeouts: Vec<Duration>,
        delayed: bool,
        signal: Arc<AtomicBool>,
        writes: usize,
    }
    impl CommitControlPort for Observed {
        fn read(
            &mut self,
            path: &str,
            timeout: Duration,
        ) -> Result<Option<VersionedObject>, CommitError> {
            self.timeouts.push(timeout);
            if self.timeouts.len() == 3 {
                if self.delayed {
                    std::thread::sleep(Duration::from_millis(150));
                } else {
                    self.signal.store(true, Ordering::SeqCst);
                }
            } else {
                std::thread::sleep(Duration::from_millis(2));
            }
            self.inner.read(path, timeout)
        }
        fn create_immutable(
            &mut self,
            path: &str,
            bytes: Vec<u8>,
            timeout: Duration,
        ) -> Result<u64, CommitError> {
            self.writes += 1;
            self.inner.create_immutable(path, bytes, timeout)
        }
        fn compare_and_swap(
            &mut self,
            path: &str,
            generation: Option<u64>,
            bytes: Vec<u8>,
            timeout: Duration,
        ) -> Result<CasResult, CommitError> {
            self.writes += 1;
            self.inner
                .compare_and_swap(path, generation, bytes, timeout)
        }
    }
    for delayed in [false, true] {
        let mut inner = MemoryStore::default();
        let now = Utc::now();
        let policy = LeasePolicy::new(
            Duration::from_secs(30),
            Duration::from_secs(5),
            Duration::from_secs(1),
            Duration::from_secs(60),
            Duration::from_secs(10),
        )
        .unwrap();
        claim_run_with_manifest_inputs(
            &mut inner,
            "conn",
            "history-bq",
            "attempt",
            "worker",
            now,
            policy,
            Duration::from_secs(1),
            test_bigquery_manifest_inputs(vec!["items".into()]),
        )
        .unwrap();
        let observed = inner.objects["connections/conn/commit-pointer.json"].clone();
        let pointer: CommitPointer = serde_json::from_slice(&observed.bytes).unwrap();
        let active = pointer.active_run.unwrap();
        let mut store = Observed {
            inner,
            timeouts: Vec::new(),
            delayed,
            signal: Arc::new(AtomicBool::new(false)),
            writes: 0,
        };
        let signal = Signal(Arc::clone(&store.signal));
        let mut history = HistoryReadContext::new(Duration::from_millis(100), Some(&signal));
        // Pointer+missing intent in promotion, then pointer in pending recovery;
        // the next pending-intent read must never happen after this stop.
        let error = BigQueryTerminalRecords
            .recover_expired_with_history(
                &mut store,
                "conn",
                &ExpiredRun {
                    pointer_generation: observed.generation,
                    active: &active,
                },
                now + ChronoDuration::seconds(31),
                Duration::from_secs(1),
                &mut history,
            )
            .unwrap_err();
        assert!(
            matches!(error, CommitError::HistoryRead(d) if d.failure == if delayed { HistoryReadFailure::DeadlineExceeded } else { HistoryReadFailure::Cancelled })
        );
        assert_eq!(store.timeouts.len(), 3);
        assert!(
            store
                .timeouts
                .windows(2)
                .all(|values| values[1] < values[0])
        );
        assert_eq!(store.writes, 0);
    }
}

#[test]
fn history_evidence_record_reads_stop_before_the_next_write() {
    use runnel_core::{
        commit::{HistoryReadContext, HistoryReadFailure},
        execution::CancellationPort,
    };
    use std::{
        sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        },
        time::Duration,
    };
    struct Signal(Arc<AtomicBool>);
    impl CancellationPort for Signal {
        fn is_cancelled(&self) -> bool {
            self.0.load(Ordering::SeqCst)
        }
    }
    struct Observed {
        inner: MemoryStore,
        reads: Vec<Duration>,
        writes: usize,
        delayed: bool,
        signal: Arc<AtomicBool>,
    }
    impl CommitControlPort for Observed {
        fn read(
            &mut self,
            path: &str,
            timeout: Duration,
        ) -> Result<Option<VersionedObject>, CommitError> {
            self.reads.push(timeout);
            if self.reads.len() == 3 {
                if self.delayed {
                    std::thread::sleep(Duration::from_millis(150));
                } else {
                    self.signal.store(true, Ordering::SeqCst);
                }
            } else {
                std::thread::sleep(Duration::from_millis(2));
            }
            self.inner.read(path, timeout)
        }
        fn create_immutable(
            &mut self,
            path: &str,
            bytes: Vec<u8>,
            timeout: Duration,
        ) -> Result<u64, CommitError> {
            self.writes += 1;
            self.inner.create_immutable(path, bytes, timeout)
        }
        fn compare_and_swap(
            &mut self,
            path: &str,
            generation: Option<u64>,
            bytes: Vec<u8>,
            timeout: Duration,
        ) -> Result<CasResult, CommitError> {
            self.writes += 1;
            self.inner
                .compare_and_swap(path, generation, bytes, timeout)
        }
    }
    for delayed in [false, true] {
        for success in [false, true] {
            let mut inner = MemoryStore::default();
            let intent = BigQueryQueryIntent {
                schema_version: BIGQUERY_QUERY_INTENT_SCHEMA_VERSION,
                connection_id: "conn".into(),
                run_id: "run".into(),
                attempt_id: "attempt".into(),
                job_id: "job".into(),
                query_sha256: "a".repeat(64),
                proposed_cursor_states: BTreeMap::new(),
                proposed_streams: BTreeMap::new(),
                project_id: None,
                location: None,
                created_at: Utc::now(),
            };
            inner
                .create_immutable(
                    "connections/conn/bigquery/run/attempt/query-intent.json",
                    serde_json::to_vec(&intent).unwrap(),
                    Duration::from_secs(1),
                )
                .unwrap();
            let mut store = Observed {
                inner,
                reads: Vec::new(),
                writes: 0,
                delayed,
                signal: Arc::new(AtomicBool::new(false)),
            };
            let signal = Signal(Arc::clone(&store.signal));
            let mut history = HistoryReadContext::new(Duration::from_millis(100), Some(&signal));
            let result = if success {
                record_bigquery_query_success_with_history(
                    &mut store,
                    "conn",
                    "run",
                    "attempt",
                    "job",
                    &intent.query_sha256,
                    Duration::from_secs(1),
                    &mut history,
                )
                .map(|_| ())
            } else {
                record_bigquery_query_failure_with_history(
                    &mut store,
                    "conn",
                    "run",
                    "attempt",
                    "job",
                    &intent.query_sha256,
                    BigQueryQueryFailureReason::JobFailed,
                    Duration::from_secs(1),
                    &mut history,
                )
                .map(|_| ())
            };
            assert!(
                matches!(result, Err(CommitError::HistoryRead(d)) if d.failure == if delayed { HistoryReadFailure::DeadlineExceeded } else { HistoryReadFailure::Cancelled })
            );
            assert_eq!(store.reads.len(), 3);
            assert!(store.reads.windows(2).all(|values| values[1] < values[0]));
            assert_eq!(store.writes, 0);
        }
    }
}

// Model a concurrent pointer incarnation change after the recovery hook has
// observed its expired attempt, before it re-reads the pointer for publication.
struct RecoveryGenerationRace {
    store: MemoryStore,
    replacement: Option<(u64, bool)>,
    writes: usize,
}

impl CommitControlPort for RecoveryGenerationRace {
    fn read(
        &mut self,
        path: &str,
        timeout: std::time::Duration,
    ) -> Result<Option<VersionedObject>, CommitError> {
        if path.ends_with("/query-intent.json")
            && let Some((generation, takeover)) = self.replacement.take()
        {
            let pointer = self
                .store
                .objects
                .get_mut("connections/conn/commit-pointer.json")
                .unwrap();
            pointer.generation = generation;
            if takeover {
                let mut value: CommitPointer = serde_json::from_slice(&pointer.bytes).unwrap();
                let active = value.active_run.as_mut().unwrap();
                active.owner = "new-owner".into();
                active.fence += 1;
                pointer.bytes = serde_json::to_vec(&value).unwrap();
            }
        }
        self.store.read(path, timeout)
    }

    fn create_immutable(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        timeout: std::time::Duration,
    ) -> Result<u64, CommitError> {
        self.writes += 1;
        self.store.create_immutable(path, bytes, timeout)
    }

    fn compare_and_swap(
        &mut self,
        path: &str,
        generation: Option<u64>,
        bytes: Vec<u8>,
        timeout: std::time::Duration,
    ) -> Result<CasResult, CommitError> {
        self.writes += 1;
        self.store
            .compare_and_swap(path, generation, bytes, timeout)
    }
}

#[test]
fn bigquery_expired_recovery_matches_opaque_generation_after_observation() {
    use runnel_core::commit::{ExpiredRun, ExternalRecovery, TerminalRecordReader};
    let timeout = std::time::Duration::from_secs(1);
    let started = now();
    for (observed_generation, replacement, expected) in [
        // The provider may replace incarnation 10 with 3; the observed 3 is valid.
        (3, None, Ok(ExternalRecovery::Committed)),
        // Either direction of change invalidates the recovery worker's observation.
        (
            10,
            Some((3, false)),
            Err(CommitError::InvalidPreparedOutput),
        ),
        (
            3,
            Some((10, false)),
            Err(CommitError::InvalidPreparedOutput),
        ),
        (3, Some((10, true)), Err(CommitError::FencedOwner)),
    ] {
        let mut store = MemoryStore::default();
        let (generation, fence) = claim_run_with_manifest_inputs(
            &mut store,
            "conn",
            "run-opaque",
            "attempt-opaque",
            "worker-bq",
            started,
            lease_policy(),
            timeout,
            test_bigquery_manifest_inputs(vec!["items".into()]),
        )
        .unwrap();
        let stream = BigQueryStreamCommit {
            source_schema_observation: None,
            identity: identity("schema", "bigquery-json"),
            target: BigQueryTableRef {
                project: "runnel-project".into(),
                dataset: "analytics".into(),
                table: "items".into(),
            },
            mode: WriteMode::Append,
            source_mode: SourceSyncMode::Incremental,
            records: 1,
            windows_remaining: false,
            partition_states_evicted: 0,
        };
        record_bigquery_query_intent_with_publication(
            &mut store,
            "conn",
            "run-opaque",
            "attempt-opaque",
            "worker-bq",
            fence,
            generation,
            started,
            "runnel_job_opaque",
            &"d".repeat(64),
            BTreeMap::from([("items".into(), checkpoint(&"c".repeat(64)))]),
            BTreeMap::from([("items".into(), stream)]),
            timeout,
        )
        .unwrap();
        record_bigquery_query_success(
            &mut store,
            "conn",
            "run-opaque",
            "attempt-opaque",
            "runnel_job_opaque",
            &"d".repeat(64),
            timeout,
        )
        .unwrap();
        let pointer = store
            .objects
            .get_mut("connections/conn/commit-pointer.json")
            .unwrap();
        // For the success case the current incarnation is 3 after an earlier 10.
        if replacement.is_none() {
            pointer.generation = 10;
        }
        pointer.generation = observed_generation;
        let observed = serde_json::from_slice::<CommitPointer>(&pointer.bytes)
            .unwrap()
            .active_run
            .unwrap();
        // Subsequent successful writes have a fresh incarnation distinct from both.
        store.next_generation = 100;
        let mut racing = RecoveryGenerationRace {
            store,
            replacement,
            writes: 0,
        };
        let result = BigQueryTerminalRecords.recover_expired(
            &mut racing,
            "conn",
            &ExpiredRun {
                pointer_generation: observed_generation,
                active: &observed,
            },
            started + ChronoDuration::seconds(31),
            timeout,
        );
        assert_eq!(
            result, expected,
            "observed {observed_generation}, replacement {replacement:?}"
        );
        if replacement.is_some() {
            assert_eq!(
                racing.writes, 0,
                "stale recovery must not publish any record or pointer"
            );
            assert!(
                !racing
                    .store
                    .objects
                    .contains_key("bigquery-commits/conn/run-opaque/attempt-opaque.json")
            );
        } else {
            assert!(
                racing
                    .store
                    .objects
                    .contains_key("bigquery-commits/conn/run-opaque/attempt-opaque.json")
            );
        }
    }
}
