use super::*;
use crate::tests::*;
use crate::*;
use std::collections::VecDeque;

fn read_success(
    store: &mut impl runnel_core::commit::CommitControlPort,
    pipeline: &str,
    run: &str,
    attempt: &str,
    timeout: std::time::Duration,
) -> Result<Option<crate::bigquery_control::BigQueryQuerySuccess>, runnel_core::commit::CommitError>
{
    let mut history = runnel_core::commit::HistoryReadContext::new(timeout, None);
    crate::bigquery_control::read_bigquery_query_success_with_history(
        store,
        pipeline,
        run,
        attempt,
        timeout,
        &mut history,
    )
}

#[test]
fn execute_staged_query_retries_cas_conflict_then_recovers_lost_response_and_cleanup_failure() {
    use crate::bigquery_control::BigQueryTableRef;
    use runnel_core::commit::{
        CursorCheckpoint, CursorIdentity, LeasePolicy, SourceSyncMode, WriteMode,
        claim_run_with_manifest_inputs,
    };
    use runnel_core::mapping::OutputIdentity;

    let now = DateTime::parse_from_rfc3339("2026-09-28T12:00:00Z")
        .unwrap()
        .to_utc();
    let policy = LeasePolicy::new(
        Duration::from_secs(60),
        Duration::from_secs(5),
        Duration::from_secs(1),
        Duration::from_secs(30),
        Duration::from_secs(5),
    )
    .unwrap();
    let mut store = GcsObjectStore::new(
        "example-bucket".into(),
        FakeStorage {
            conflict_cas_on: Some(2),
            lose_cas_response_on: Some(3),
            ..FakeStorage::default()
        },
    );
    let mut inputs = test_manifest_inputs();
    inputs.destination_type = "bigquery".into();
    inputs.destination_bucket.clear();
    let (generation, fence) = claim_run_with_manifest_inputs(
        &mut store,
        "conn",
        "run-1",
        "attempt-1",
        "worker-1",
        now,
        policy,
        Duration::from_secs(2),
        inputs,
    )
    .unwrap();
    let http = FakeBigQueryHttp {
        responses: VecDeque::from([
            BigQueryHttpResponse {
                status: 200,
                body: br#"{"jobReference":{"jobId":"runnel_job_123"}}"#.to_vec(),
            },
            BigQueryHttpResponse {
                status: 200,
                body: br#"{"status":{"state":"DONE"}}"#.to_vec(),
            },
            BigQueryHttpResponse {
                status: 500,
                body: Vec::new(),
            },
        ]),
        ..FakeBigQueryHttp::default()
    };
    let mut client = BigQueryRestClient::new(http, FakeBigQueryAuth);
    let stream_key = "[null,\"items\"]".to_owned();
    let proposed_streams = std::collections::BTreeMap::from([(
        stream_key.clone(),
        BigQueryStreamCommit {
            source_schema_observation: None,
            identity: OutputIdentity {
                schema: "a".repeat(64),
                format: "b".repeat(64),
            },
            target: BigQueryTableRef {
                project: "project".into(),
                dataset: "dataset".into(),
                table: "target".into(),
            },
            mode: WriteMode::Append,
            source_mode: SourceSyncMode::Incremental,
            records: 1,
            windows_remaining: false,
            partition_states_evicted: 0,
        },
    )]);
    let proposed_cursor_states = std::collections::BTreeMap::from([(
        stream_key,
        CursorCheckpoint {
            boundary_records: Default::default(),
            http_validators: None,
            schema_version: 2,
            identity: CursorIdentity {
                manifest_version: "0.1.0".into(),
                manifest_sha256: "c".repeat(64),
                cursor_definition_sha256: "d".repeat(64),
                cursor_meaning: None,
                accepts: None,
            },
            sync_mode: SourceSyncMode::Incremental,
            kind: runnel_core::commit::CursorStateKind::Datetime,
            value: serde_json::json!({"updated_at":"2026-09-28T12:00:00Z"}),
            previous: None,
        },
    )]);
    let staging_tables = vec!["stage_attempt_1".to_owned()];
    let receipt = client
        .execute_staged_query_and_commit(
            &mut store,
            BigQueryQueryExecution {
                pipeline_id: "conn",
                run_id: "run-1",
                attempt_id: "attempt-1",
                owner: "worker-1",
                fence,
                pointer_generation: generation,
                now,
                project: "project",
                dataset: "dataset",
                job_id: "runnel_job_123",
                location: "US",
                staging_tables: &staging_tables,
                query: "INSERT INTO `project.dataset.target` (`id`) SELECT `id` FROM `project.dataset.stage_attempt_1`",
            },
            proposed_cursor_states,
            proposed_streams,
            now,
            Duration::from_secs(3),
            Duration::from_secs(1),
            |_| {},
        )
        .unwrap();
    assert!(receipt.publication.cleanup_pending);
    assert_eq!(receipt.publication.job_id, "runnel_job_123");
    assert_eq!(receipt.publication.success.success.job_id, "runnel_job_123");
    assert_eq!(
        receipt.commit.record_path,
        "bigquery-commits/conn/run-1/attempt-1.json"
    );
    let pointer_path = "example-bucket/_runnel/control/pipelines/conn/commit-pointer.json";
    let pointer = &store.client().control[pointer_path];
    let pointer: runnel_core::commit::CommitPointer =
        serde_json::from_slice(&pointer.bytes).unwrap();
    assert!(pointer.active_run.is_none());
    assert!(pointer.external_streams.contains_key("[null,\"items\"]"));
    assert_eq!(
        pointer.cursor_states["[null,\"items\"]"].value["updated_at"],
        "2026-09-28T12:00:00Z"
    );
    assert_eq!(
        read_success(
            &mut store,
            "conn",
            "run-1",
            "attempt-1",
            Duration::from_secs(1)
        )
        .unwrap()
        .unwrap()
        .job_id,
        "runnel_job_123"
    );
    // The staging cleanup's transport failure is retried, then tolerated.
    assert_eq!(client.http.requests.len(), 5);
    assert_eq!(client.http.requests[0].0, BigQueryHttpMethod::Post);
    assert_eq!(client.http.requests[1].0, BigQueryHttpMethod::Get);
    assert!(
        client.http.requests[2..]
            .iter()
            .all(|request| request.0 == BigQueryHttpMethod::Delete)
    );
}

#[test]
fn configured_bigquery_publication_stages_and_commits_multiple_streams_together() {
    use crate::bigquery_control::resolve_bigquery_stream_view;
    use runnel_core::commit::{LeasePolicy, SourceSyncMode, claim_run_with_manifest_inputs};

    let now = DateTime::parse_from_rfc3339("2026-09-29T12:00:00Z")
        .unwrap()
        .to_utc();
    let config = crate::bigquery_planner::DestinationConfig::parse(&serde_json::json!({
        "type":"bigquery",
        "project_id":"demo-project",
        "dataset_id":"analytics",
        "location":"US",
        "table_prefix":"runnel",
        "write_mode":"append",
        "schema":{
            "type":"object",
            "required":["id"],
            "properties":{"id":{"type":"integer"}}
        }
    }))
    .unwrap();
    let stream_key = "[null,\"items\"]".to_owned();
    let second_stream_key = "[null,\"other\"]".to_owned();
    let target = config
        .table_for_scoped_stream("legacy", "conn", &stream_key)
        .unwrap();
    let second_target = config
        .table_for_scoped_stream("legacy", "conn", &second_stream_key)
        .unwrap();
    let target_definition = owned_by_scoped(
        config.table_definition(&["id".into()]).unwrap(),
        "legacy",
        "conn",
    );
    let stage_definition = owned_by_scoped(
        config.staging_definition(&["id".into()]).unwrap(),
        "legacy",
        "conn",
    );
    let stage = config
        .staging_table_for_attempt("run-1", "attempt-1", &stream_key)
        .unwrap();
    let second_stage = config
        .staging_table_for_attempt("run-1", "attempt-1", &second_stream_key)
        .unwrap();
    let job_id = crate::bigquery_planner::query_job_id("run-1", "attempt-1", "publish").unwrap();

    let mut inputs = test_manifest_inputs();
    inputs.destination_type = "bigquery".into();
    inputs.destination_bucket.clear();
    inputs.selected_streams = 2;
    inputs.selected_stream_names = vec![stream_key.clone(), second_stream_key.clone()];
    let policy = LeasePolicy::new(
        Duration::from_secs(60),
        Duration::from_secs(5),
        Duration::from_secs(1),
        Duration::from_secs(30),
        Duration::from_secs(5),
    )
    .unwrap();
    let mut store = GcsObjectStore::new("example-bucket".into(), FakeStorage::default());
    let (pointer_generation, fence) = claim_run_with_manifest_inputs(
        &mut store,
        "conn",
        "run-1",
        "attempt-1",
        "worker-1",
        now,
        policy,
        Duration::from_secs(2),
        inputs,
    )
    .unwrap();
    let http = FakeBigQueryHttp {
        responses: VecDeque::from([
            BigQueryHttpResponse {
                status: 404,
                body: Vec::new(),
            },
            BigQueryHttpResponse {
                status: 200,
                body: target_definition.to_string().into_bytes(),
            },
            BigQueryHttpResponse {
                status: 404,
                body: Vec::new(),
            },
            BigQueryHttpResponse {
                status: 200,
                body: stage_definition.to_string().into_bytes(),
            },
            BigQueryHttpResponse {
                status: 200,
                body: br#"{"insertErrors":[]}"#.to_vec(),
            },
            BigQueryHttpResponse {
                status: 404,
                body: Vec::new(),
            },
            BigQueryHttpResponse {
                status: 200,
                body: target_definition.to_string().into_bytes(),
            },
            BigQueryHttpResponse {
                status: 404,
                body: Vec::new(),
            },
            BigQueryHttpResponse {
                status: 200,
                body: stage_definition.to_string().into_bytes(),
            },
            BigQueryHttpResponse {
                status: 200,
                body: br#"{"insertErrors":[]}"#.to_vec(),
            },
            BigQueryHttpResponse {
                status: 200,
                body: serde_json::json!({"jobReference":{"jobId":job_id}})
                    .to_string()
                    .into_bytes(),
            },
            BigQueryHttpResponse {
                status: 200,
                body: br#"{"status":{"state":"DONE"}}"#.to_vec(),
            },
            BigQueryHttpResponse {
                status: 204,
                body: Vec::new(),
            },
            BigQueryHttpResponse {
                status: 204,
                body: Vec::new(),
            },
        ]),
        ..FakeBigQueryHttp::default()
    };
    let mut client = BigQueryRestClient::new(http, FakeBigQueryAuth);
    let receipt = client
        .publish_configured_streams(
            &mut store,
            &config,
            BigQueryRunIdentity {
                control_scope: "legacy",
                pipeline_id: "conn",
                run_id: "run-1",
                attempt_id: "attempt-1",
                owner: "worker-1",
                fence,
                pointer_generation,
                now,
            },
            vec![
                BigQueryStreamInput {
                    source_schema_observation: None,
                    stream_key: stream_key.clone(),
                    source_mode: SourceSyncMode::FullRefresh,
                    primary_keys: vec!["id".into()],
                    cursor_field: None,
                    records: vec![(
                        serde_json::json!({"id":42}),
                        crate::tests::literal_metadata(),
                    )],
                    cursor_checkpoint: None,
                    windows_remaining: false,
                    partition_states_evicted: 0,
                },
                BigQueryStreamInput {
                    source_schema_observation: None,
                    stream_key: second_stream_key.clone(),
                    source_mode: SourceSyncMode::FullRefresh,
                    primary_keys: vec!["id".into()],
                    cursor_field: None,
                    records: vec![(
                        serde_json::json!({"id":43}),
                        crate::tests::literal_metadata(),
                    )],
                    cursor_checkpoint: None,
                    windows_remaining: false,
                    partition_states_evicted: 0,
                },
            ],
            BigQueryStageLimits {
                records: 100,
                bytes: 1024 * 1024,
            },
            Duration::from_secs(20),
            Duration::from_millis(1),
            |_| {},
        )
        .unwrap();

    assert_eq!(receipt.publication.job_id, job_id);
    for index in [1, 6] {
        let target_create: Value =
            serde_json::from_slice(client.http.requests[index].3.as_ref().unwrap()).unwrap();
        assert!(target_create.get("expirationTime").is_none());
        assert_eq!(
            target_create["labels"],
            owned_by_scoped(Value::Null, "legacy", "conn")["labels"]
        );
    }
    for index in [3, 8] {
        let stage_create: Value =
            serde_json::from_slice(client.http.requests[index].3.as_ref().unwrap()).unwrap();
        assert_eq!(
            stage_create["labels"],
            owned_by_scoped(Value::Null, "legacy", "conn")["labels"]
        );
        assert_eq!(
            stage_create["expirationTime"],
            (now + chrono::Duration::days(7))
                .timestamp_millis()
                .to_string()
        );
    }
    let staged: Value =
        serde_json::from_slice(client.http.requests[4].3.as_ref().expect("staging payload"))
            .unwrap();
    assert_eq!(staged["rows"][0]["json"]["id"], "42");
    assert_eq!(staged["rows"][0]["json"]["_runnel_stage_ordinal"], 0);
    let second_staged: Value =
        serde_json::from_slice(client.http.requests[9].3.as_ref().unwrap()).unwrap();
    assert_eq!(second_staged["rows"][0]["json"]["id"], "43");
    let job: Value = serde_json::from_slice(client.http.requests[10].3.as_ref().unwrap()).unwrap();
    let query = job
        .pointer("/configuration/query/query")
        .unwrap()
        .as_str()
        .unwrap();
    assert!(query.contains(&format!(
        "`{}`.`analytics`.`{}`",
        target.project, target.table
    )));
    assert!(query.contains(&format!(
        "`{}`.`analytics`.`{}`",
        second_target.project, second_target.table
    )));
    assert!(query.contains(&format!("`{}`.`analytics`.`{stage}`", target.project)));
    assert!(query.contains(&format!(
        "`{}`.`analytics`.`{second_stage}`",
        target.project
    )));
    assert_eq!(client.http.requests[12].0, BigQueryHttpMethod::Delete);
    assert_eq!(client.http.requests[13].0, BigQueryHttpMethod::Delete);
    let view =
        resolve_bigquery_stream_view(&mut store, "conn", &stream_key, Duration::from_secs(2))
            .unwrap()
            .unwrap();
    assert_eq!(view.target.project, target.project);
    assert_eq!(view.target.table, target.table);
    let second_view = resolve_bigquery_stream_view(
        &mut store,
        "conn",
        &second_stream_key,
        Duration::from_secs(2),
    )
    .unwrap()
    .unwrap();
    assert_eq!(second_view.target.project, second_target.project);
    assert_eq!(second_view.target.table, second_target.table);
}

#[test]
fn configured_bigquery_adapter_publishes_all_five_mode_pairs_offline() {
    use runnel_core::commit::{
        CursorCheckpoint, CursorIdentity, LeasePolicy, SourceSyncMode,
        claim_run_with_manifest_inputs,
    };

    let now = DateTime::parse_from_rfc3339("2026-09-29T12:00:00Z")
        .unwrap()
        .to_utc();
    let cases = [
        ("full_refresh", "overwrite", false, true, false),
        ("full_refresh", "append", false, false, false),
        ("full_refresh", "overwrite_deduped", false, true, true),
        ("incremental", "append", true, false, false),
        ("incremental", "append_deduped", true, true, true),
    ];
    let policy = LeasePolicy::new(
        Duration::from_secs(60),
        Duration::from_secs(5),
        Duration::from_secs(1),
        Duration::from_secs(30),
        Duration::from_secs(5),
    )
    .unwrap();

    for (index, (_source_name, write_mode, incremental, expects_delete, deduped)) in
        cases.into_iter().enumerate()
    {
        let run_id = format!("run-{index}");
        let attempt_id = format!("attempt-{index}");
        let source_mode = if incremental {
            SourceSyncMode::Incremental
        } else {
            SourceSyncMode::FullRefresh
        };
        let config = crate::bigquery_planner::DestinationConfig::parse(&serde_json::json!({
            "type":"bigquery",
            "project_id":"demo-project",
            "dataset_id":"analytics",
            "location":"US",
            "table_prefix":"runnel",
            "write_mode":write_mode,
            "schema":{
                "type":"object",
                "required":["id"],
                "properties":{"id":{"type":"integer"}}
            }
        }))
        .unwrap();
        let stream_key = "[null,\"items\"]";
        let target = config
            .table_for_scoped_stream("legacy", "conn", stream_key)
            .unwrap();
        let target_definition = owned_by_scoped(
            config.table_definition(&["id".into()]).unwrap(),
            "legacy",
            "conn",
        );
        let stage_definition = owned_by_scoped(
            config.staging_definition(&["id".into()]).unwrap(),
            "legacy",
            "conn",
        );
        let stage = config
            .staging_table_for_attempt(&run_id, &attempt_id, stream_key)
            .unwrap();
        let job_id =
            crate::bigquery_planner::query_job_id(&run_id, &attempt_id, "publish").unwrap();
        let mut inputs = test_manifest_inputs();
        inputs.destination_type = "bigquery".into();
        inputs.destination_bucket.clear();
        let mut store = GcsObjectStore::new("example-bucket".into(), FakeStorage::default());
        let (pointer_generation, fence) = claim_run_with_manifest_inputs(
            &mut store,
            "conn",
            &run_id,
            &attempt_id,
            "worker-1",
            now,
            policy,
            Duration::from_secs(2),
            inputs,
        )
        .unwrap();
        let http = FakeBigQueryHttp {
            responses: VecDeque::from([
                BigQueryHttpResponse {
                    status: 200,
                    body: target_definition.to_string().into_bytes(),
                },
                BigQueryHttpResponse {
                    status: 200,
                    body: stage_definition.to_string().into_bytes(),
                },
                BigQueryHttpResponse {
                    status: 200,
                    body: br#"{"insertErrors":[]}"#.to_vec(),
                },
                BigQueryHttpResponse {
                    status: 200,
                    body: serde_json::json!({"jobReference":{"jobId":job_id}})
                        .to_string()
                        .into_bytes(),
                },
                BigQueryHttpResponse {
                    status: 200,
                    body: br#"{"status":{"state":"DONE"}}"#.to_vec(),
                },
                BigQueryHttpResponse {
                    status: 204,
                    body: Vec::new(),
                },
            ]),
            ..FakeBigQueryHttp::default()
        };
        let mut client = BigQueryRestClient::new(http, FakeBigQueryAuth);
        let receipt = client
            .publish_configured_streams(
                &mut store,
                &config,
                BigQueryRunIdentity {
                    control_scope: "legacy",
                    pipeline_id: "conn",
                    run_id: &run_id,
                    attempt_id: &attempt_id,
                    owner: "worker-1",
                    fence,
                    pointer_generation,
                    now,
                },
                vec![BigQueryStreamInput {
                    source_schema_observation: None,
                    stream_key: stream_key.into(),
                    source_mode,
                    primary_keys: vec!["id".into()],
                    cursor_field: None,
                    records: vec![(
                        serde_json::json!({"id":42}),
                        crate::tests::literal_metadata(),
                    )],
                    cursor_checkpoint: incremental.then(|| CursorCheckpoint {
                        boundary_records: Default::default(),
                        http_validators: None,
                        schema_version: 2,
                        identity: CursorIdentity {
                            manifest_version: "0.1.0".into(),
                            manifest_sha256: "c".repeat(64),
                            cursor_definition_sha256: "d".repeat(64),
                            cursor_meaning: None,
                            accepts: None,
                        },
                        sync_mode: SourceSyncMode::Incremental,
                        kind: runnel_core::commit::CursorStateKind::Datetime,
                        value: serde_json::json!({"updated_at":"2026-09-29T12:00:00Z"}),
                        previous: None,
                    }),
                    windows_remaining: false,
                    partition_states_evicted: 0,
                }],
                BigQueryStageLimits {
                    records: 100,
                    bytes: 1024 * 1024,
                },
                Duration::from_secs(20),
                Duration::from_millis(1),
                |_| {},
            )
            .unwrap();

        assert_eq!(receipt.publication.job_id, job_id);
        let job: Value =
            serde_json::from_slice(client.http.requests[3].3.as_ref().unwrap()).unwrap();
        let query = job
            .pointer("/configuration/query/query")
            .unwrap()
            .as_str()
            .unwrap();
        assert_eq!(
            query.contains("DELETE FROM"),
            expects_delete,
            "{write_mode}"
        );
        assert!(query.contains("ROW_NUMBER()"), "{write_mode}");
        assert_eq!(query.contains("CREATE TEMP TABLE"), deduped, "{write_mode}");
        assert_eq!(
            query.contains("_runnel_source_priority"),
            incremental && deduped,
            "{write_mode}"
        );
        assert!(query.contains(&format!(
            "`{}`.`analytics`.`{}`",
            target.project, target.table
        )));
        assert!(query.contains(&format!("`{}`.`analytics`.`{stage}`", target.project)));
        let pointer: runnel_core::commit::CommitPointer = serde_json::from_slice(
            &store.client().control["example-bucket/_runnel/control/pipelines/conn/commit-pointer.json"]
                .bytes,
        )
        .unwrap();
        assert!(pointer.external_streams.contains_key(stream_key));
        assert_eq!(
            pointer.cursor_states.contains_key(stream_key),
            incremental,
            "{write_mode}"
        );
        assert_eq!(client.http.requests[5].0, BigQueryHttpMethod::Delete);
    }
}

#[test]
fn configured_bigquery_preflight_rejects_invalid_pair_and_byte_budget_before_effects() {
    use runnel_core::commit::SourceSyncMode;

    let now = DateTime::parse_from_rfc3339("2026-09-29T12:00:00Z")
        .unwrap()
        .to_utc();
    let destination = |write_mode| {
        crate::bigquery_planner::DestinationConfig::parse(&serde_json::json!({
            "type":"bigquery",
            "project_id":"demo-project",
            "dataset_id":"analytics",
            "location":"US",
            "table_prefix":"runnel",
            "write_mode":write_mode,
            "schema":{
                "type":"object",
                "required":["id"],
                "properties":{"id":{"type":"integer"}}
            }
        }))
        .unwrap()
    };
    let input = |source_mode| BigQueryStreamInput {
        source_schema_observation: None,
        stream_key: "[null,\"items\"]".into(),
        source_mode,
        primary_keys: vec!["id".into()],
        cursor_field: None,
        records: vec![(
            serde_json::json!({"id":42}),
            crate::tests::literal_metadata(),
        )],
        cursor_checkpoint: None,
        windows_remaining: false,
        partition_states_evicted: 0,
    };
    let identity = BigQueryRunIdentity {
        control_scope: "legacy",
        pipeline_id: "conn",
        run_id: "run-1",
        attempt_id: "attempt-1",
        owner: "worker-1",
        fence: 1,
        pointer_generation: 1,
        now,
    };
    let limits = BigQueryStageLimits {
        records: 100,
        bytes: 1024 * 1024,
    };

    let mut store = GcsObjectStore::new("example-bucket".into(), FakeStorage::default());
    let mut client = BigQueryRestClient::new(FakeBigQueryHttp::default(), FakeBigQueryAuth);
    assert_eq!(
        client.publish_configured_streams(
            &mut store,
            &destination("overwrite"),
            BigQueryRunIdentity { ..identity },
            vec![input(SourceSyncMode::Incremental)],
            limits,
            Duration::from_secs(2),
            Duration::from_millis(1),
            |_| {},
        ),
        Err(BigQueryApiError::InvalidRequest)
    );
    assert!(client.http.requests.is_empty());
    assert!(store.client().control.is_empty());

    assert_eq!(
        client.publish_configured_streams(
            &mut store,
            &destination("append"),
            BigQueryRunIdentity { ..identity },
            vec![input(SourceSyncMode::FullRefresh)],
            BigQueryStageLimits {
                records: 100,
                bytes: 1,
            },
            Duration::from_secs(2),
            Duration::from_millis(1),
            |_| {},
        ),
        Err(BigQueryApiError::InvalidRequest)
    );
    assert!(client.http.requests.is_empty());
    assert!(store.client().control.is_empty());

    assert_eq!(
        client.publish_configured_streams_with_cancellation(
            &mut store,
            &destination("append"),
            identity,
            vec![input(SourceSyncMode::FullRefresh)],
            limits,
            Duration::from_secs(2),
            Duration::from_millis(1),
            &|| true,
            |_| {},
        ),
        Err(BigQueryApiError::Cancelled)
    );
    assert!(client.http.requests.is_empty());
    assert!(store.client().control.is_empty());
}

#[test]
fn configured_bigquery_target_creation_failure_keeps_cursor_and_table_pointer_unpublished() {
    use runnel_core::commit::{
        CursorCheckpoint, CursorIdentity, LeasePolicy, SourceSyncMode,
        claim_run_with_manifest_inputs,
    };

    let now = DateTime::parse_from_rfc3339("2026-09-29T12:00:00Z")
        .unwrap()
        .to_utc();
    let config = crate::bigquery_planner::DestinationConfig::parse(&serde_json::json!({
        "type":"bigquery",
        "project_id":"demo-project",
        "dataset_id":"analytics",
        "location":"US",
        "table_prefix":"runnel",
        "write_mode":"append",
        "schema":{
            "type":"object",
            "required":["id"],
            "properties":{"id":{"type":"integer"}}
        }
    }))
    .unwrap();
    let stream_key = "[null,\"items\"]";
    let mut inputs = test_manifest_inputs();
    inputs.destination_type = "bigquery".into();
    inputs.destination_bucket.clear();
    let policy = LeasePolicy::new(
        Duration::from_secs(60),
        Duration::from_secs(5),
        Duration::from_secs(1),
        Duration::from_secs(30),
        Duration::from_secs(5),
    )
    .unwrap();
    let mut store = GcsObjectStore::new("example-bucket".into(), FakeStorage::default());
    let (pointer_generation, fence) = claim_run_with_manifest_inputs(
        &mut store,
        "conn",
        "run-create-failure",
        "attempt-create-failure",
        "worker-1",
        now,
        policy,
        Duration::from_secs(2),
        inputs,
    )
    .unwrap();
    // The target table is missing and permanent-table creation is rejected.
    // No staging, query intent, table pointer, or cursor may be published.
    let http = FakeBigQueryHttp {
        responses: VecDeque::from([
            BigQueryHttpResponse {
                status: 404,
                body: Vec::new(),
            },
            BigQueryHttpResponse {
                status: 403,
                body: Vec::new(),
            },
            BigQueryHttpResponse {
                status: 404,
                body: Vec::new(),
            },
            BigQueryHttpResponse {
                status: 404,
                body: Vec::new(),
            },
        ]),
        ..FakeBigQueryHttp::default()
    };
    let mut client = BigQueryRestClient::new(http, FakeBigQueryAuth);
    let error = client
        .publish_configured_streams(
            &mut store,
            &config,
            BigQueryRunIdentity {
                control_scope: "legacy",
                pipeline_id: "conn",
                run_id: "run-create-failure",
                attempt_id: "attempt-create-failure",
                owner: "worker-1",
                fence,
                pointer_generation,
                now,
            },
            vec![BigQueryStreamInput {
                source_schema_observation: None,
                stream_key: stream_key.into(),
                source_mode: SourceSyncMode::Incremental,
                primary_keys: vec!["id".into()],
                cursor_field: None,
                records: vec![(
                    serde_json::json!({"id":42}),
                    crate::tests::literal_metadata(),
                )],
                cursor_checkpoint: Some(CursorCheckpoint {
                    boundary_records: Default::default(),
                    http_validators: None,
                    schema_version: 2,
                    identity: CursorIdentity {
                        manifest_version: "0.1.0".into(),
                        manifest_sha256: "c".repeat(64),
                        cursor_definition_sha256: "d".repeat(64),
                        cursor_meaning: None,
                        accepts: None,
                    },
                    sync_mode: SourceSyncMode::Incremental,
                    kind: runnel_core::commit::CursorStateKind::Datetime,
                    value: serde_json::json!({"updated_at":"2026-09-29T12:00:00Z"}),
                    previous: None,
                }),
                windows_remaining: false,
                partition_states_evicted: 0,
            }],
            BigQueryStageLimits {
                records: 100,
                bytes: 1024 * 1024,
            },
            Duration::from_secs(20),
            Duration::from_millis(1),
            |_| {},
        )
        .unwrap_err();

    assert_eq!(error, BigQueryApiError::HttpStatus);
    assert_eq!(client.http.requests.len(), 4);
    assert_eq!(client.http.requests[0].0, BigQueryHttpMethod::Get);
    assert_eq!(client.http.requests[1].0, BigQueryHttpMethod::Post);
    assert_eq!(client.http.requests[2].0, BigQueryHttpMethod::Get);
    assert_eq!(client.http.requests[3].0, BigQueryHttpMethod::Delete);
    let pointer: runnel_core::commit::CommitPointer = serde_json::from_slice(
        &store.client().control["example-bucket/_runnel/control/pipelines/conn/commit-pointer.json"]
            .bytes,
    )
    .unwrap();
    assert!(!pointer.cursor_states.contains_key(stream_key));
    assert!(!pointer.external_streams.contains_key(stream_key));
    assert_eq!(pointer.active_run.as_ref().unwrap().fence, fence);
    assert!(!store.client().control.keys().any(|key| {
        key.contains("bigquery-query-intents/") || key.contains("bigquery-query-success/")
    }));
}

#[test]
fn configured_bigquery_query_submission_and_completion_failures_keep_authority_unchanged() {
    use runnel_core::commit::{
        CursorCheckpoint, CursorIdentity, LeasePolicy, SourceSyncMode,
        claim_run_with_manifest_inputs,
    };

    let now = DateTime::parse_from_rfc3339("2026-09-29T12:00:00Z")
        .unwrap()
        .to_utc();
    let config = crate::bigquery_planner::DestinationConfig::parse(&serde_json::json!({
        "type":"bigquery",
        "project_id":"demo-project",
        "dataset_id":"analytics",
        "location":"US",
        "table_prefix":"runnel",
        "write_mode":"append",
        "schema":{
            "type":"object",
            "required":["id"],
            "properties":{"id":{"type":"integer"}}
        }
    }))
    .unwrap();
    let stream_key = "[null,\"items\"]";
    let target_definition = owned_by_scoped(
        config.table_definition(&["id".into()]).unwrap(),
        "legacy",
        "conn",
    );
    let stage_definition = owned_by_scoped(
        config.staging_definition(&["id".into()]).unwrap(),
        "legacy",
        "conn",
    );
    let policy = LeasePolicy::new(
        Duration::from_secs(60),
        Duration::from_secs(5),
        Duration::from_secs(1),
        Duration::from_secs(30),
        Duration::from_secs(5),
    )
    .unwrap();

    for failure_phase in ["submit", "complete"] {
        let run_id = format!("run-{failure_phase}-failure");
        let attempt_id = format!("attempt-{failure_phase}-failure");
        let stage = config
            .staging_table_for_attempt(&run_id, &attempt_id, stream_key)
            .unwrap();
        let job_id =
            crate::bigquery_planner::query_job_id(&run_id, &attempt_id, "publish").unwrap();
        let mut inputs = test_manifest_inputs();
        inputs.destination_type = "bigquery".into();
        inputs.destination_bucket.clear();
        let mut store = GcsObjectStore::new("example-bucket".into(), FakeStorage::default());
        let (pointer_generation, fence) = claim_run_with_manifest_inputs(
            &mut store,
            "conn",
            &run_id,
            &attempt_id,
            "worker-1",
            now,
            policy,
            Duration::from_secs(2),
            inputs,
        )
        .unwrap();
        let mut responses = VecDeque::from([
            BigQueryHttpResponse {
                status: 404,
                body: Vec::new(),
            },
            BigQueryHttpResponse {
                status: 200,
                body: target_definition.to_string().into_bytes(),
            },
            BigQueryHttpResponse {
                status: 404,
                body: Vec::new(),
            },
            BigQueryHttpResponse {
                status: 200,
                body: stage_definition.to_string().into_bytes(),
            },
            BigQueryHttpResponse {
                status: 200,
                body: br#"{"insertErrors":[]}"#.to_vec(),
            },
        ]);
        if failure_phase == "submit" {
            responses.extend([
                BigQueryHttpResponse {
                    status: 500,
                    body: Vec::new(),
                },
                BigQueryHttpResponse {
                    status: 404,
                    body: Vec::new(),
                },
            ]);
        } else {
            responses.extend([
                BigQueryHttpResponse {
                    status: 200,
                    body: serde_json::json!({"jobReference":{"jobId":job_id}})
                        .to_string()
                        .into_bytes(),
                },
                BigQueryHttpResponse {
                    status: 200,
                    body: br#"{"status":{"state":"DONE","errorResult":{"reason":"invalidQuery"}}}"#
                        .to_vec(),
                },
                BigQueryHttpResponse {
                    status: 204,
                    body: Vec::new(),
                },
            ]);
        }
        let http = FakeBigQueryHttp {
            responses,
            ..FakeBigQueryHttp::default()
        };
        let mut client = BigQueryRestClient::new(http, FakeBigQueryAuth);
        let result = client.publish_configured_streams(
            &mut store,
            &config,
            BigQueryRunIdentity {
                control_scope: "legacy",
                pipeline_id: "conn",
                run_id: &run_id,
                attempt_id: &attempt_id,
                owner: "worker-1",
                fence,
                pointer_generation,
                now,
            },
            vec![BigQueryStreamInput {
                source_schema_observation: None,
                stream_key: stream_key.into(),
                source_mode: SourceSyncMode::Incremental,
                primary_keys: vec!["id".into()],
                cursor_field: None,
                records: vec![(
                    serde_json::json!({"id":42}),
                    crate::tests::literal_metadata(),
                )],
                cursor_checkpoint: Some(CursorCheckpoint {
                    boundary_records: Default::default(),
                    http_validators: None,
                    schema_version: 2,
                    identity: CursorIdentity {
                        manifest_version: "0.1.0".into(),
                        manifest_sha256: "c".repeat(64),
                        cursor_definition_sha256: "d".repeat(64),
                        cursor_meaning: None,
                        accepts: None,
                    },
                    sync_mode: SourceSyncMode::Incremental,
                    kind: runnel_core::commit::CursorStateKind::Datetime,
                    value: serde_json::json!({"updated_at":"2026-09-29T12:00:00Z"}),
                    previous: None,
                }),
                windows_remaining: false,
                partition_states_evicted: 0,
            }],
            BigQueryStageLimits {
                records: 100,
                bytes: 1024 * 1024,
            },
            Duration::from_secs(20),
            Duration::from_millis(1),
            |_| {},
        );

        let expected_error = if failure_phase == "submit" {
            BigQueryApiError::HttpStatus
        } else {
            BigQueryApiError::JobFailed
        };
        assert_eq!(result, Err(expected_error), "{failure_phase}");
        let pointer: runnel_core::commit::CommitPointer = serde_json::from_slice(
            &store.client().control["example-bucket/_runnel/control/pipelines/conn/commit-pointer.json"]
                .bytes,
        )
        .unwrap();
        assert!(pointer.active_run.is_some(), "{failure_phase}");
        assert!(
            !pointer.cursor_states.contains_key(stream_key),
            "{failure_phase}"
        );
        assert!(
            !pointer.external_streams.contains_key(stream_key),
            "{failure_phase}"
        );
        let intent = crate::bigquery_control::read_bigquery_query_intent(
            &mut store,
            "conn",
            &run_id,
            &attempt_id,
            Duration::from_secs(1),
        )
        .unwrap();
        assert!(intent.is_some(), "{failure_phase}");
        assert!(
            read_success(
                &mut store,
                "conn",
                &run_id,
                &attempt_id,
                Duration::from_secs(1),
            )
            .unwrap()
            .is_none(),
            "{failure_phase}"
        );
        let cleanup_observed = client.http.requests.iter().any(|(method, url, _, _)| {
            *method == BigQueryHttpMethod::Delete && url.ends_with(&format!("/tables/{stage}"))
        });
        assert_eq!(
            cleanup_observed,
            failure_phase == "complete",
            "{failure_phase}"
        );
        if failure_phase == "submit" {
            let insert_requests_before = client
                .http
                .requests
                .iter()
                .filter(|(_, url, _, _)| url.contains("/insertAll"))
                .count();
            let table_creates_before = client
                .http
                .requests
                .iter()
                .filter(|(method, url, _, _)| {
                    *method == BigQueryHttpMethod::Post
                        && url.ends_with("/datasets/analytics/tables")
                })
                .count();
            let table_gets_before = client
                .http
                .requests
                .iter()
                .filter(|(method, url, _, _)| {
                    *method == BigQueryHttpMethod::Get
                        && url.contains("/datasets/analytics/tables/")
                })
                .count();
            client.http.responses.extend([
                BigQueryHttpResponse {
                    status: 200,
                    body: serde_json::json!({"jobReference":{"jobId":job_id}})
                        .to_string()
                        .into_bytes(),
                },
                BigQueryHttpResponse {
                    status: 200,
                    body: br#"{"status":{"state":"DONE"}}"#.to_vec(),
                },
                BigQueryHttpResponse {
                    status: 204,
                    body: Vec::new(),
                },
            ]);
            client
                .publish_configured_streams(
                    &mut store,
                    &config,
                    BigQueryRunIdentity {
                        control_scope: "legacy",
                        pipeline_id: "conn",
                        run_id: &run_id,
                        attempt_id: &attempt_id,
                        owner: "worker-1",
                        fence,
                        pointer_generation,
                        now,
                    },
                    vec![BigQueryStreamInput {
                        source_schema_observation: None,
                        stream_key: stream_key.into(),
                        source_mode: SourceSyncMode::Incremental,
                        primary_keys: vec!["id".into()],
                        cursor_field: None,
                        records: vec![(
                            serde_json::json!({"id":99}),
                            crate::tests::literal_metadata(),
                        )],
                        cursor_checkpoint: Some(CursorCheckpoint {
                            boundary_records: Default::default(),
                            http_validators: None,
                            schema_version: 2,
                            identity: CursorIdentity {
                                manifest_version: "0.1.0".into(),
                                manifest_sha256: "c".repeat(64),
                                cursor_definition_sha256: "d".repeat(64),
                                cursor_meaning: None,
                                accepts: None,
                            },
                            sync_mode: SourceSyncMode::Incremental,
                            kind: runnel_core::commit::CursorStateKind::Datetime,
                            value: serde_json::json!({"updated_at":"2026-09-29T12:00:00Z"}),
                            previous: None,
                        }),
                        windows_remaining: false,
                        partition_states_evicted: 0,
                    }],
                    BigQueryStageLimits {
                        records: 100,
                        bytes: 1024 * 1024,
                    },
                    Duration::from_secs(20),
                    Duration::from_millis(1),
                    |_| {},
                )
                .unwrap();
            assert_eq!(
                client
                    .http
                    .requests
                    .iter()
                    .filter(|(_, url, _, _)| url.contains("/insertAll"))
                    .count(),
                insert_requests_before,
                "retry must not stage changed caller rows"
            );
            assert_eq!(
                client
                    .http
                    .requests
                    .iter()
                    .filter(|(method, url, _, _)| {
                        *method == BigQueryHttpMethod::Post
                            && url.ends_with("/datasets/analytics/tables")
                    })
                    .count(),
                table_creates_before,
                "retry must not re-create target or staging tables"
            );
            assert_eq!(
                client
                    .http
                    .requests
                    .iter()
                    .filter(|(method, url, _, _)| {
                        *method == BigQueryHttpMethod::Get
                            && url.contains("/datasets/analytics/tables/")
                    })
                    .count(),
                table_gets_before,
                "retry must not re-ensure target or staging tables"
            );
        }
    }
}

#[test]
fn configured_bigquery_stage_failure_never_publishes_cursor_or_table_reference() {
    use runnel_core::commit::{
        CursorCheckpoint, CursorIdentity, LeasePolicy, SourceSyncMode,
        claim_run_with_manifest_inputs,
    };

    let now = DateTime::parse_from_rfc3339("2026-09-29T12:00:00Z")
        .unwrap()
        .to_utc();
    let config = crate::bigquery_planner::DestinationConfig::parse(&serde_json::json!({
        "type":"bigquery",
        "project_id":"demo-project",
        "dataset_id":"analytics",
        "location":"US",
        "table_prefix":"runnel",
        "write_mode":"append",
        "schema":{
            "type":"object",
            "required":["id"],
            "properties":{"id":{"type":"integer"}}
        }
    }))
    .unwrap();
    let stream_key = "[null,\"items\"]";
    let target_definition = owned_by_scoped(
        config.table_definition(&["id".into()]).unwrap(),
        "legacy",
        "conn",
    );
    let stage_definition = owned_by_scoped(
        config.staging_definition(&["id".into()]).unwrap(),
        "legacy",
        "conn",
    );
    let stage = config
        .staging_table_for_attempt("run-1", "attempt-1", stream_key)
        .unwrap();
    let mut inputs = test_manifest_inputs();
    inputs.destination_type = "bigquery".into();
    inputs.destination_bucket.clear();
    let policy = LeasePolicy::new(
        Duration::from_secs(60),
        Duration::from_secs(5),
        Duration::from_secs(1),
        Duration::from_secs(30),
        Duration::from_secs(5),
    )
    .unwrap();
    let mut store = GcsObjectStore::new("example-bucket".into(), FakeStorage::default());
    let (pointer_generation, fence) = claim_run_with_manifest_inputs(
        &mut store,
        "conn",
        "run-1",
        "attempt-1",
        "worker-1",
        now,
        policy,
        Duration::from_secs(2),
        inputs,
    )
    .unwrap();
    // Existing target and stage schemas are accepted, then BigQuery rejects
    // the staged insert. Cleanup is successful; publication must not begin.
    let http = FakeBigQueryHttp {
        responses: VecDeque::from([
            BigQueryHttpResponse {
                status: 200,
                body: target_definition.to_string().into_bytes(),
            },
            BigQueryHttpResponse {
                status: 200,
                body: stage_definition.to_string().into_bytes(),
            },
            BigQueryHttpResponse {
                status: 200,
                body: br#"{"insertErrors":[{"index":0,"errors":[{"reason":"invalid"}]}]}"#.to_vec(),
            },
            BigQueryHttpResponse {
                status: 204,
                body: Vec::new(),
            },
        ]),
        ..FakeBigQueryHttp::default()
    };
    let mut client = BigQueryRestClient::new(http, FakeBigQueryAuth);
    let error = client
        .publish_configured_streams(
            &mut store,
            &config,
            BigQueryRunIdentity {
                control_scope: "legacy",
                pipeline_id: "conn",
                run_id: "run-1",
                attempt_id: "attempt-1",
                owner: "worker-1",
                fence,
                pointer_generation,
                now,
            },
            vec![BigQueryStreamInput {
                source_schema_observation: None,
                stream_key: stream_key.into(),
                source_mode: SourceSyncMode::Incremental,
                primary_keys: vec!["id".into()],
                cursor_field: None,
                records: vec![(
                    serde_json::json!({"id":42}),
                    crate::tests::literal_metadata(),
                )],
                cursor_checkpoint: Some(CursorCheckpoint {
                    boundary_records: Default::default(),
                    http_validators: None,
                    schema_version: 2,
                    identity: CursorIdentity {
                        manifest_version: "0.1.0".into(),
                        manifest_sha256: "c".repeat(64),
                        cursor_definition_sha256: "d".repeat(64),
                        cursor_meaning: None,
                        accepts: None,
                    },
                    sync_mode: SourceSyncMode::Incremental,
                    kind: runnel_core::commit::CursorStateKind::Datetime,
                    value: serde_json::json!({"updated_at":"2026-09-29T11:00:00Z"}),
                    previous: None,
                }),
                windows_remaining: false,
                partition_states_evicted: 0,
            }],
            BigQueryStageLimits {
                records: 100,
                bytes: 1024 * 1024,
            },
            Duration::from_secs(20),
            Duration::from_millis(1),
            |_| {},
        )
        .unwrap_err();

    assert_eq!(error, BigQueryApiError::RowRejected);
    assert_eq!(client.http.requests.len(), 4);
    assert_eq!(client.http.requests[2].0, BigQueryHttpMethod::Post);
    assert_eq!(client.http.requests[3].0, BigQueryHttpMethod::Delete);
    let pointer: runnel_core::commit::CommitPointer = serde_json::from_slice(
        &store.client().control["example-bucket/_runnel/control/pipelines/conn/commit-pointer.json"]
            .bytes,
    )
    .unwrap();
    assert!(!pointer.cursor_states.contains_key(stream_key));
    assert!(!pointer.external_streams.contains_key(stream_key));
    assert_eq!(pointer.active_run.as_ref().unwrap().fence, fence);
    assert!(!store.client().control.keys().any(|key| {
        key.contains("bigquery-query-intents/") || key.contains("bigquery-query-success/")
    }));
    assert!(
        client.http.requests[3]
            .1
            .ends_with(&format!("/tables/{stage}"))
    );
}

fn ownership_test_config() -> crate::bigquery_planner::DestinationConfig {
    crate::bigquery_planner::DestinationConfig::parse(&serde_json::json!({
        "type":"bigquery",
        "project_id":"demo-project",
        "dataset_id":"analytics",
        "location":"US",
        "table_prefix":"runnel",
        "write_mode":"append",
        "schema":{
            "type":"object",
            "required":["id"],
            "properties":{"id":{"type":"integer"}}
        }
    }))
    .unwrap()
}

fn ownership_test_stream(stream_key: &str) -> BigQueryStreamInput {
    use runnel_core::commit::{CursorCheckpoint, CursorIdentity, SourceSyncMode};
    BigQueryStreamInput {
        source_schema_observation: None,
        stream_key: stream_key.into(),
        source_mode: SourceSyncMode::Incremental,
        primary_keys: vec!["id".into()],
        cursor_field: None,
        records: vec![(
            serde_json::json!({"id":42}),
            crate::tests::literal_metadata(),
        )],
        cursor_checkpoint: Some(CursorCheckpoint {
            boundary_records: Default::default(),
            http_validators: None,
            schema_version: 2,
            identity: CursorIdentity {
                manifest_version: "0.1.0".into(),
                manifest_sha256: "c".repeat(64),
                cursor_definition_sha256: "d".repeat(64),
                cursor_meaning: None,
                accepts: None,
            },
            sync_mode: SourceSyncMode::Incremental,
            kind: runnel_core::commit::CursorStateKind::Datetime,
            value: serde_json::json!({"updated_at":"2026-09-29T12:00:00Z"}),
            previous: None,
        }),
        windows_remaining: false,
        partition_states_evicted: 0,
    }
}

fn claim_bigquery_test_run(
    store: &mut GcsObjectStore<FakeStorage>,
    run_id: &str,
    now: DateTime<Utc>,
) -> (u64, u64) {
    let mut inputs = test_manifest_inputs();
    inputs.destination_type = "bigquery".into();
    inputs.destination_bucket.clear();
    runnel_core::commit::claim_run_with_manifest_inputs(
        store,
        "conn",
        run_id,
        &format!("{run_id}-attempt"),
        "worker-1",
        now,
        runnel_core::commit::LeasePolicy::new(
            Duration::from_secs(60),
            Duration::from_secs(5),
            Duration::from_secs(1),
            Duration::from_secs(30),
            Duration::from_secs(5),
        )
        .unwrap(),
        Duration::from_secs(2),
        inputs,
    )
    .unwrap()
}

#[test]
fn configured_bigquery_refuses_unowned_target_before_any_dml() {
    let now = DateTime::parse_from_rfc3339("2026-09-29T12:00:00Z")
        .unwrap()
        .to_utc();
    let config = ownership_test_config();
    let stream_key = "[null,\"items\"]";
    let unlabeled = config.table_definition(&["id".into()]).unwrap();
    let foreign = owned_by_scoped(unlabeled.clone(), "legacy", "other-pipeline");
    for existing in [unlabeled, foreign] {
        let mut store = GcsObjectStore::new("example-bucket".into(), FakeStorage::default());
        let (pointer_generation, fence) = claim_bigquery_test_run(&mut store, "run-unowned", now);
        let mut client = BigQueryRestClient::new(
            FakeBigQueryHttp {
                responses: VecDeque::from([ok(existing.to_string().into_bytes()), status(404)]),
                ..FakeBigQueryHttp::default()
            },
            FakeBigQueryAuth,
        );
        let error = client
            .publish_configured_streams(
                &mut store,
                &config,
                BigQueryRunIdentity {
                    control_scope: "legacy",
                    pipeline_id: "conn",
                    run_id: "run-unowned",
                    attempt_id: "run-unowned-attempt",
                    owner: "worker-1",
                    fence,
                    pointer_generation,
                    now,
                },
                vec![ownership_test_stream(stream_key)],
                BigQueryStageLimits {
                    records: 100,
                    bytes: 1024 * 1024,
                },
                Duration::from_secs(20),
                Duration::from_millis(1),
                |_| {},
            )
            .unwrap_err();
        assert_eq!(error, BigQueryApiError::TableNotOwned);
        assert_eq!(
            error.diagnostic_code(),
            Some(crate::bigquery_planner::TABLE_NOT_OWNED_CODE)
        );
        let requests = &client.http.requests;
        assert_eq!(requests[0].0, BigQueryHttpMethod::Get);
        assert!(
            requests.iter().all(|request| {
                !request.1.contains("/jobs") && !request.1.contains("/insertAll")
            })
        );
        assert!(
            !requests[1..]
                .iter()
                .any(|request| request.0 == BigQueryHttpMethod::Post)
        );
        let pointer: runnel_core::commit::CommitPointer = serde_json::from_slice(
            &store.client().control["example-bucket/_runnel/control/pipelines/conn/commit-pointer.json"]
                .bytes,
        )
        .unwrap();
        assert!(pointer.external_streams.is_empty());
        assert!(pointer.cursor_states.is_empty());
        assert!(
            !store
                .client()
                .control
                .keys()
                .any(|key| key.contains("query-intent"))
        );
    }
}

#[test]
fn configured_bigquery_ownership_assert_failure_publishes_nothing() {
    let now = DateTime::parse_from_rfc3339("2026-09-29T12:00:00Z")
        .unwrap()
        .to_utc();
    let config = ownership_test_config();
    let stream_key = "[null,\"items\"]";
    let target = config
        .table_for_scoped_stream("legacy", "conn", stream_key)
        .unwrap();
    let mut store = GcsObjectStore::new("example-bucket".into(), FakeStorage::default());
    let (pointer_generation, fence) = claim_bigquery_test_run(&mut store, "run-assert", now);
    let job_id =
        crate::bigquery_planner::query_job_id("run-assert", "run-assert-attempt", "publish")
            .unwrap();
    // The label is removed after ensure: the script's ASSERT fails the job.
    let mut client = BigQueryRestClient::new(
        FakeBigQueryHttp {
            responses: VecDeque::from([
                ok(owned_by_scoped(
                    config.table_definition(&["id".into()]).unwrap(),
                    "legacy",
                    "conn",
                )
                .to_string()
                .into_bytes()),
                ok(owned_by_scoped(
                    config.staging_definition(&["id".into()]).unwrap(),
                    "legacy",
                    "conn",
                )
                .to_string()
                .into_bytes()),
                ok(br#"{"insertErrors":[]}"#.to_vec()),
                ok(serde_json::json!({"jobReference":{"jobId":job_id}})
                    .to_string()
                    .into_bytes()),
                ok(serde_json::json!({"status":{"state":"DONE","errorResult":{
                    "reason":"invalidQuery","message":crate::bigquery_planner::TABLE_NOT_OWNED_CODE
                }}})
                .to_string()
                .into_bytes()),
                status(204),
            ]),
            ..FakeBigQueryHttp::default()
        },
        FakeBigQueryAuth,
    );
    let error = client
        .publish_configured_streams(
            &mut store,
            &config,
            BigQueryRunIdentity {
                control_scope: "legacy",
                pipeline_id: "conn",
                run_id: "run-assert",
                attempt_id: "run-assert-attempt",
                owner: "worker-1",
                fence,
                pointer_generation,
                now,
            },
            vec![ownership_test_stream(stream_key)],
            BigQueryStageLimits {
                records: 100,
                bytes: 1024 * 1024,
            },
            Duration::from_secs(20),
            Duration::from_millis(1),
            |_| {},
        )
        .unwrap_err();
    // The ASSERT's stable message keeps the ownership diagnostic.
    assert_eq!(error, BigQueryApiError::TableNotOwned);
    assert_eq!(
        error.diagnostic_code(),
        Some(crate::bigquery_planner::TABLE_NOT_OWNED_CODE)
    );
    let job: Value = serde_json::from_slice(client.http.requests[3].3.as_ref().unwrap()).unwrap();
    let query = job["configuration"]["query"]["query"].as_str().unwrap();
    let assert_at = query
        .find(&format!(
            "WHERE table_name = '{}' AND option_name = 'labels'",
            target.table
        ))
        .unwrap();
    assert!(assert_at < query.find("INSERT INTO").unwrap());
    assert_eq!(client.http.requests[5].0, BigQueryHttpMethod::Delete);
    let pointer: runnel_core::commit::CommitPointer = serde_json::from_slice(
        &store.client().control["example-bucket/_runnel/control/pipelines/conn/commit-pointer.json"]
            .bytes,
    )
    .unwrap();
    assert!(pointer.external_streams.is_empty());
    assert!(pointer.cursor_states.is_empty());
    assert!(pointer.active_run.is_some());
    assert!(
        read_success(
            &mut store,
            "conn",
            "run-assert",
            "run-assert-attempt",
            Duration::from_secs(1),
        )
        .unwrap()
        .is_none()
    );
}

#[test]
fn configured_bigquery_requires_explicit_adoption_when_committed_target_differs() {
    use crate::bigquery_control::BigQueryTableRef;
    use runnel_core::commit::{SourceSyncMode, WriteMode};
    use runnel_core::mapping::OutputIdentity;

    let now = DateTime::parse_from_rfc3339("2026-09-29T12:00:00Z")
        .unwrap()
        .to_utc();
    let config = ownership_test_config();
    let stream_key = "[null,\"items\"]";
    let mut store = GcsObjectStore::new("example-bucket".into(), FakeStorage::default());
    // Commit a view that points at a table using the old naming scheme.
    let (generation, fence) = claim_bigquery_test_run(&mut store, "run-legacy", now);
    let legacy = BigQueryTableRef {
        project: "demo-project".into(),
        dataset: "analytics".into(),
        table: "runnel_legacyname".into(),
    };
    let (schema, format) = config.output_identity().unwrap();
    let mut legacy_client = BigQueryRestClient::new(
        FakeBigQueryHttp {
            responses: VecDeque::from([
                ok(br#"{"jobReference":{"jobId":"runnel_job_legacy"}}"#.to_vec()),
                ok(br#"{"status":{"state":"DONE"}}"#.to_vec()),
                status(204),
            ]),
            ..FakeBigQueryHttp::default()
        },
        FakeBigQueryAuth,
    );
    legacy_client
        .execute_staged_query_and_commit(
            &mut store,
            BigQueryQueryExecution {
                pipeline_id: "conn",
                run_id: "run-legacy",
                attempt_id: "run-legacy-attempt",
                owner: "worker-1",
                fence,
                pointer_generation: generation,
                now,
                project: "demo-project",
                dataset: "analytics",
                job_id: "runnel_job_legacy",
                location: "US",
                staging_tables: &["stage_legacy".to_owned()],
                query: "INSERT INTO `demo-project`.`analytics`.`runnel_legacyname` (`id`) SELECT `id` FROM `demo-project`.`analytics`.`stage_legacy`",
            },
            Default::default(),
            std::collections::BTreeMap::from([(
                stream_key.to_owned(),
                BigQueryStreamCommit {
                    source_schema_observation: None,
                    identity: OutputIdentity { schema, format },
                    target: legacy.clone(),
                    mode: WriteMode::Append,
                    source_mode: SourceSyncMode::FullRefresh,
                    records: 1,
                    windows_remaining: false,
                    partition_states_evicted: 0,
                },
            )]),
            now,
            Duration::from_secs(3),
            Duration::from_millis(1),
            |_| {},
        )
        .unwrap();

    let later = now + chrono::Duration::seconds(1);
    let (pointer_generation, fence) = claim_bigquery_test_run(&mut store, "run-next", later);
    let mut client = BigQueryRestClient::new(FakeBigQueryHttp::default(), FakeBigQueryAuth);
    let error = client
        .publish_configured_streams(
            &mut store,
            &config,
            BigQueryRunIdentity {
                control_scope: "legacy",
                pipeline_id: "conn",
                run_id: "run-next",
                attempt_id: "run-next-attempt",
                owner: "worker-1",
                fence,
                pointer_generation,
                now: later,
            },
            vec![ownership_test_stream(stream_key)],
            BigQueryStageLimits {
                records: 100,
                bytes: 1024 * 1024,
            },
            Duration::from_secs(20),
            Duration::from_millis(1),
            |_| {},
        )
        .unwrap_err();
    assert_eq!(error, BigQueryApiError::TableAdoptionRequired);
    assert_eq!(
        error.diagnostic_code(),
        Some("RNL-BIGQUERY-TABLE-ADOPTION-REQUIRED")
    );
    assert!(client.http.requests.is_empty(), "no provider effect");
    let pointer: runnel_core::commit::CommitPointer = serde_json::from_slice(
        &store.client().control["example-bucket/_runnel/control/pipelines/conn/commit-pointer.json"]
            .bytes,
    )
    .unwrap();
    assert_eq!(pointer.external_streams[stream_key].target, legacy);
    assert!(
        !store
            .client()
            .control
            .keys()
            .any(|key| key.contains("run-next") && key.contains("query-intent"))
    );
}

#[test]
fn committed_target_check_allows_only_state_reset_as_adoption() {
    use crate::bigquery_control::{BigQueryStreamView, BigQueryTableRef};
    use runnel_core::commit::{CommitPointer, SourceSyncMode, WriteMode};
    use runnel_core::mapping::OutputIdentity;

    let identity = OutputIdentity {
        schema: "a".repeat(64),
        format: "b".repeat(64),
    };
    let derived = BigQueryTableRef {
        project: "demo-project".into(),
        dataset: "analytics".into(),
        table: "runnel_0123456789abcdef0123456789abcdef".into(),
    };
    let proposed = std::collections::BTreeMap::from([(
        "s".to_owned(),
        BigQueryStreamCommit {
            source_schema_observation: None,
            identity: identity.clone(),
            target: derived.clone(),
            mode: WriteMode::Append,
            source_mode: SourceSyncMode::FullRefresh,
            records: 1,
            windows_remaining: false,
            partition_states_evicted: 0,
        },
    )]);
    let pointer_with = |table: BigQueryTableRef| CommitPointer {
        external_streams: std::collections::BTreeMap::from([(
            "s".to_owned(),
            BigQueryStreamView {
                identity: identity.clone(),
                target: table,
            },
        )]),
        ..CommitPointer::default()
    };
    // Any committed target that differs from the derived one, whether
    // by table (old naming or prefix), dataset, or project, is refused:
    // keeping the cursor would switch the stream to an empty table.
    for committed in [
        BigQueryTableRef {
            table: "runnel_legacyname".into(),
            ..derived.clone()
        },
        BigQueryTableRef {
            table: "runnel_v2_0123456789abcdef0123456789abcdef".into(),
            ..derived.clone()
        },
        BigQueryTableRef {
            dataset: "old_dataset".into(),
            ..derived.clone()
        },
        BigQueryTableRef {
            project: "old-project".into(),
            ..derived.clone()
        },
    ] {
        assert_eq!(
            ensure_committed_targets_match(&pointer_with(committed.clone()), &proposed),
            Err(BigQueryApiError::TableAdoptionRequired),
            "{committed:?}"
        );
    }
    // The same target proceeds.
    assert!(ensure_committed_targets_match(&pointer_with(derived.clone()), &proposed).is_ok());
    // After `state reset` the committed view is gone, so the run proceeds.
    assert!(ensure_committed_targets_match(&CommitPointer::default(), &proposed).is_ok());
}

#[test]
fn bigquery_submission_persists_intent_first_and_retries_same_intent() {
    use crate::bigquery_control::read_bigquery_query_intent;
    use runnel_core::commit::{
        CursorCheckpoint, CursorIdentity, LeasePolicy, SourceSyncMode,
        claim_run_with_manifest_inputs,
    };

    let now = DateTime::parse_from_rfc3339("2026-09-28T12:00:00Z")
        .unwrap()
        .to_utc();
    let policy = LeasePolicy::new(
        Duration::from_secs(60),
        Duration::from_secs(5),
        Duration::from_secs(1),
        Duration::from_secs(30),
        Duration::from_secs(5),
    )
    .unwrap();
    let mut store = GcsObjectStore::new("example-bucket".into(), FakeStorage::default());
    let (generation, fence) = claim_run_with_manifest_inputs(
        &mut store,
        "conn",
        "run-1",
        "attempt-1",
        "worker-1",
        now,
        policy,
        Duration::from_secs(2),
        test_manifest_inputs(),
    )
    .unwrap();
    let query = "INSERT INTO `p.d.target` (`id`) SELECT `id` FROM `p.d.stage`";
    let existing_job = format!(
        r#"{{"jobReference":{{"jobId":"runnel_job_123"}},"configuration":{{"query":{{"query":"{query}"}}}},"status":{{"state":"DONE"}}}}"#
    );
    let http = FakeBigQueryHttp {
        responses: VecDeque::from([
            BigQueryHttpResponse {
                status: 200,
                body: br#"{"jobReference":{"jobId":"runnel_job_123"}}"#.to_vec(),
            },
            BigQueryHttpResponse {
                status: 409,
                body: Vec::new(),
            },
            BigQueryHttpResponse {
                status: 200,
                body: existing_job.into_bytes(),
            },
        ]),
        ..FakeBigQueryHttp::default()
    };
    let mut client = BigQueryRestClient::new(http, FakeBigQueryAuth);
    let proposed_cursor_states = std::collections::BTreeMap::from([(
        "[null,\"items\"]".into(),
        CursorCheckpoint {
            boundary_records: Default::default(),
            http_validators: None,
            schema_version: 2,
            identity: CursorIdentity {
                manifest_version: "0.1.0".into(),
                manifest_sha256: "a".repeat(64),
                cursor_definition_sha256: "b".repeat(64),
                cursor_meaning: None,
                accepts: None,
            },
            sync_mode: SourceSyncMode::Incremental,
            kind: runnel_core::commit::CursorStateKind::Datetime,
            value: serde_json::json!({"updated_at":"2026-09-28T12:00:00Z"}),
            previous: None,
        },
    )]);
    let first = client
        .submit_query_with_cursor_states(
            &mut store,
            "conn",
            "run-1",
            "attempt-1",
            "worker-1",
            fence,
            generation,
            now,
            "project",
            "runnel_job_123",
            "US",
            query,
            proposed_cursor_states.clone(),
            Duration::from_secs(2),
        )
        .unwrap();
    let retry = client
        .submit_query_with_cursor_states(
            &mut store,
            "conn",
            "run-1",
            "attempt-1",
            "worker-1",
            fence,
            generation,
            now + chrono::Duration::seconds(1),
            "project",
            "runnel_job_123",
            "US",
            query,
            proposed_cursor_states.clone(),
            Duration::from_secs(2),
        )
        .unwrap();
    assert_eq!(first, retry);
    assert_eq!(first.intent.proposed_cursor_states, proposed_cursor_states);
    assert_eq!(
        read_bigquery_query_intent(
            &mut store,
            "conn",
            "run-1",
            "attempt-1",
            Duration::from_secs(1)
        )
        .unwrap(),
        Some(first.intent)
    );
    assert_eq!(client.http.requests.len(), 3);
    assert_eq!(client.http.requests[0].0, BigQueryHttpMethod::Post);
    assert_eq!(client.http.requests[1].0, BigQueryHttpMethod::Post);
    assert_eq!(client.http.requests[2].0, BigQueryHttpMethod::Get);
}

/// The stream of the additive tests: one incremental-free append stream of `items`.
const ADDITIVE_STREAM: &str = "[null,\"items\"]";

/// An append destination whose optional column sorts after every column the table has
/// (including `_runnel_data_json`), so BigQuery can append it.
fn additive_test_config(properties: Value) -> crate::bigquery_planner::DestinationConfig {
    crate::bigquery_planner::DestinationConfig::parse(&serde_json::json!({
        "type":"bigquery",
        "project_id":"demo-project",
        "dataset_id":"analytics",
        "location":"US",
        "table_prefix":"runnel",
        "write_mode":"append",
        "schema":{"type":"object","required":["id"],"properties":properties}
    }))
    .unwrap()
}

type ProviderRequest = (BigQueryHttpMethod, String, String, Option<Vec<u8>>);

/// One publication of `config` under `run_id`, answered by `responses` in order. Returns the
/// publication's result and every provider request it made.
fn additive_run(
    store: &mut GcsObjectStore<FakeStorage>,
    config: &crate::bigquery_planner::DestinationConfig,
    run_id: &str,
    now: DateTime<Utc>,
    responses: Vec<BigQueryHttpResponse>,
) -> (Result<(), BigQueryApiError>, Vec<ProviderRequest>) {
    let attempt_id = format!("{run_id}-attempt");
    let (pointer_generation, fence) = claim_bigquery_test_run(store, run_id, now);
    let metadata = crate::tests::output_metadata(run_id, ADDITIVE_STREAM, 0, now).unwrap();
    let mut client = BigQueryRestClient::new(
        FakeBigQueryHttp {
            responses: VecDeque::from(responses),
            ..FakeBigQueryHttp::default()
        },
        FakeBigQueryAuth,
    );
    let result = client
        .publish_configured_streams(
            store,
            config,
            BigQueryRunIdentity {
                control_scope: "legacy",
                pipeline_id: "conn",
                run_id,
                attempt_id: &attempt_id,
                owner: "worker-1",
                fence,
                pointer_generation,
                now,
            },
            vec![BigQueryStreamInput {
                source_schema_observation: None,
                stream_key: ADDITIVE_STREAM.into(),
                source_mode: runnel_core::commit::SourceSyncMode::FullRefresh,
                primary_keys: vec!["id".into()],
                cursor_field: None,
                records: vec![(serde_json::json!({"id":42}), metadata)],
                cursor_checkpoint: None,
                windows_remaining: false,
                partition_states_evicted: 0,
            }],
            BigQueryStageLimits {
                records: 100,
                bytes: 1024 * 1024,
            },
            Duration::from_secs(20),
            Duration::from_millis(1),
            |_| {},
        )
        .map(|_| ());
    (result, client.http.requests)
}

/// Responses of a publication whose target table already exists as `target` and whose staging
/// table is created as `staging`; the job completes and the staging table is deleted.
fn additive_responses(
    run_id: &str,
    target: Value,
    staging: Value,
    target_exists: bool,
    patched: Option<Value>,
) -> Vec<BigQueryHttpResponse> {
    let job_id =
        crate::bigquery_planner::query_job_id(run_id, &format!("{run_id}-attempt"), "publish")
            .unwrap();
    let mut responses = vec![if target_exists {
        ok(target.to_string().into_bytes())
    } else {
        status(404)
    }];
    if target_exists {
        responses.extend(
            patched
                .map(|table| [ok(b"{}".to_vec()), ok(table.to_string().into_bytes())])
                .into_iter()
                .flatten(),
        );
    } else {
        responses.push(ok(target.to_string().into_bytes()));
    }
    responses.extend([
        status(404),
        ok(staging.to_string().into_bytes()),
        ok(br#"{"insertErrors":[]}"#.to_vec()),
        ok(serde_json::json!({"jobReference":{"jobId":job_id}})
            .to_string()
            .into_bytes()),
        ok(br#"{"status":{"state":"DONE"}}"#.to_vec()),
        status(204),
    ]);
    responses
}

fn additive_pointer(store: &GcsObjectStore<FakeStorage>) -> runnel_core::commit::CommitPointer {
    serde_json::from_slice(
        &store.client().control["example-bucket/_runnel/control/pipelines/conn/commit-pointer.json"]
            .bytes,
    )
    .unwrap()
}

#[test]
fn bigquery_append_adds_optional_columns_end_to_end() {
    let now = DateTime::parse_from_rfc3339("2026-09-29T12:00:00Z")
        .unwrap()
        .to_utc();
    let id = serde_json::json!({"type":"integer"});
    let first = additive_test_config(serde_json::json!({"id": id}));
    let second = additive_test_config(serde_json::json!({"id": id, "z_note": {"type":"string"}}));
    let mut store = GcsObjectStore::new("example-bucket".into(), FakeStorage::default());

    // Run 1 creates the table with `id` alone.
    let first_table = owned_by_scoped(
        first.table_definition(&["id".into()]).unwrap(),
        "legacy",
        "conn",
    );
    let first_staging = owned_by_scoped(
        first.staging_definition(&["id".into()]).unwrap(),
        "legacy",
        "conn",
    );
    let (result, _) = additive_run(
        &mut store,
        &first,
        "run-1",
        now,
        additive_responses(
            "run-1",
            first_table.clone(),
            first_staging.clone(),
            false,
            None,
        ),
    );
    result.unwrap();

    // Run 2 adds `note`: one PATCH carries the desired schema, then the run publishes.
    let second_table = owned_by_scoped(
        second.table_definition(&["id".into()]).unwrap(),
        "legacy",
        "conn",
    );
    let second_staging = owned_by_scoped(
        second.staging_definition(&["id".into()]).unwrap(),
        "legacy",
        "conn",
    );
    let (result, requests) = additive_run(
        &mut store,
        &second,
        "run-2",
        now + chrono::Duration::seconds(1),
        additive_responses(
            "run-2",
            first_table,
            second_staging,
            true,
            Some(second_table.clone()),
        ),
    );
    result.unwrap();
    let patches = requests
        .iter()
        .filter(|request| request.0 == BigQueryHttpMethod::Patch)
        .collect::<Vec<_>>();
    assert_eq!(patches.len(), 1, "one PATCH for the added column");
    let target_table = second
        .table_for_scoped_stream("legacy", "conn", ADDITIVE_STREAM)
        .unwrap()
        .table;
    assert!(patches[0].1.ends_with(&format!("/tables/{target_table}")));
    assert_eq!(
        serde_json::from_slice::<Value>(patches[0].3.as_ref().unwrap()).unwrap(),
        serde_json::json!({"schema": second.table_definition(&["id".into()]).unwrap()["schema"]})
    );
    // The publication's SQL lists the added column in its INSERT.
    let job = requests
        .iter()
        .find(|request| request.0 == BigQueryHttpMethod::Post && request.1.ends_with("/jobs"))
        .unwrap();
    assert!(String::from_utf8_lossy(job.3.as_ref().unwrap()).contains("`z_note`"));
    // The committed view now holds run 2's identity, and both schema documents are recorded.
    let (schema, _) = second.output_identity().unwrap();
    assert_eq!(
        additive_pointer(&store).external_streams[ADDITIVE_STREAM]
            .identity
            .schema,
        schema
    );
    assert_eq!(
        store
            .client()
            .control
            .keys()
            .filter(|key| key.contains("/schemas/"))
            .count(),
        2
    );
}

#[test]
fn bigquery_append_refuses_type_change_before_any_patch() {
    let now = DateTime::parse_from_rfc3339("2026-09-29T12:00:00Z")
        .unwrap()
        .to_utc();
    let id = serde_json::json!({"type":"integer"});
    let first = additive_test_config(serde_json::json!({"id": id}));
    let second = additive_test_config(serde_json::json!({"id": id, "z_note": {"type":"string"}}));
    let retyped = additive_test_config(serde_json::json!({"id": id, "z_note": {"type":"integer"}}));
    let mut store = GcsObjectStore::new("example-bucket".into(), FakeStorage::default());
    let table = |config: &crate::bigquery_planner::DestinationConfig| {
        owned_by_scoped(
            config.table_definition(&["id".into()]).unwrap(),
            "legacy",
            "conn",
        )
    };
    let staging = |config: &crate::bigquery_planner::DestinationConfig| {
        owned_by_scoped(
            config.staging_definition(&["id".into()]).unwrap(),
            "legacy",
            "conn",
        )
    };
    additive_run(
        &mut store,
        &first,
        "run-1",
        now,
        additive_responses("run-1", table(&first), staging(&first), false, None),
    )
    .0
    .unwrap();
    additive_run(
        &mut store,
        &second,
        "run-2",
        now + chrono::Duration::seconds(1),
        additive_responses(
            "run-2",
            table(&first),
            staging(&second),
            true,
            Some(table(&second)),
        ),
    )
    .0
    .unwrap();

    // Run 3 retypes `note`: the existing table is refused on its read, before any PATCH, load
    // or job.
    let (result, requests) = additive_run(
        &mut store,
        &retyped,
        "run-3",
        now + chrono::Duration::seconds(2),
        vec![ok(table(&second).to_string().into_bytes())],
    );
    assert_eq!(result, Err(BigQueryApiError::TableSchemaMismatch));
    // Only reads, and the delete of the attempt's staging tables, reach the provider.
    assert!(
        requests.iter().all(|request| matches!(
            request.0,
            BigQueryHttpMethod::Get | BigQueryHttpMethod::Delete
        )),
        "no PATCH, load or job: {requests:?}"
    );
}

#[test]
fn bigquery_append_without_a_recorded_schema_document_stays_refused() {
    let now = DateTime::parse_from_rfc3339("2026-09-29T12:00:00Z")
        .unwrap()
        .to_utc();
    let id = serde_json::json!({"type":"integer"});
    let first = additive_test_config(serde_json::json!({"id": id}));
    let second = additive_test_config(serde_json::json!({"id": id, "z_note": {"type":"string"}}));
    let mut store = GcsObjectStore::new("example-bucket".into(), FakeStorage::default());
    let table = |config: &crate::bigquery_planner::DestinationConfig| {
        owned_by_scoped(
            config.table_definition(&["id".into()]).unwrap(),
            "legacy",
            "conn",
        )
    };
    let staging = |config: &crate::bigquery_planner::DestinationConfig| {
        owned_by_scoped(
            config.staging_definition(&["id".into()]).unwrap(),
            "legacy",
            "conn",
        )
    };
    additive_run(
        &mut store,
        &first,
        "run-1",
        now,
        additive_responses("run-1", table(&first), staging(&first), false, None),
    )
    .0
    .unwrap();
    // A pointer written by an older Runnel has no schema document: the change is not proved.
    store
        .client_mut()
        .control
        .retain(|key, _| !key.contains("/schemas/"));

    let (result, requests) = additive_run(
        &mut store,
        &second,
        "run-2",
        now + chrono::Duration::seconds(1),
        vec![ok(table(&first).to_string().into_bytes())],
    );
    assert_eq!(result, Err(BigQueryApiError::TableSchemaMismatch));
    assert!(requests.iter().all(|request| matches!(
        request.0,
        BigQueryHttpMethod::Get | BigQueryHttpMethod::Delete
    )));
}
