//! Exercise the empty-overwrite policy through actual publication orchestration.
use super::*;
use crate::tests::*;
use crate::*;
use runnel_core::commit::{
    CommitPointer, LeasePolicy, SourceSyncMode, claim_run_with_manifest_inputs, read_run_manifest,
};
use serde_json::json;
use std::collections::VecDeque;

const RUN: &str = "guard-run";
const ATTEMPT: &str = "guard-attempt";
const FIRST: &str = "[null,\"populated\"]";
const SECOND: &str = "[null,\"empty\"]";
const POINTER: &str = "example-bucket/_runnel/control/connections/conn/commit-pointer.json";
type Client = BigQueryRestClient<FakeBigQueryHttp, FakeBigQueryAuth>;

fn now() -> DateTime<Utc> {
    DateTime::parse_from_rfc3339("2026-10-27T12:00:00Z")
        .unwrap()
        .to_utc()
}

fn config(mode: &str, guard: Option<bool>) -> crate::bigquery_planner::DestinationConfig {
    let mut document = json!({
        "type":"bigquery", "project_id":"demo-project", "dataset_id":"analytics",
        "location":"US", "table_prefix":"runnel", "write_mode":mode,
        "schema":{"type":"object","required":["id"],"properties":{"id":{"type":"integer"}}}
    });
    if let Some(guard) = guard {
        document["reject_empty_overwrite"] = json!(guard);
    }
    crate::bigquery_planner::DestinationConfig::parse(&document).unwrap()
}

fn claim(keys: &[&str]) -> (GcsObjectStore<FakeStorage>, u64, u64) {
    let mut store = GcsObjectStore::new("example-bucket".into(), FakeStorage::default());
    let mut inputs = test_manifest_inputs();
    inputs.destination_type = "bigquery".into();
    inputs.destination_bucket.clear();
    inputs.selected_streams = keys.len();
    inputs.selected_stream_names = keys.iter().map(|key| (*key).to_owned()).collect();
    let policy = LeasePolicy::new(
        Duration::from_secs(60),
        Duration::from_secs(5),
        Duration::from_secs(1),
        Duration::from_secs(30),
        Duration::from_secs(5),
    )
    .unwrap();
    let (generation, fence) = claim_run_with_manifest_inputs(
        &mut store,
        "conn",
        RUN,
        ATTEMPT,
        "worker",
        now(),
        policy,
        Duration::from_secs(2),
        inputs,
    )
    .unwrap();
    (store, generation, fence)
}

fn input(
    _config: &crate::bigquery_planner::DestinationConfig,
    key: &str,
    ids: &[i64],
) -> BigQueryStreamInput {
    BigQueryStreamInput {
        stream_key: key.into(),
        source_mode: SourceSyncMode::FullRefresh,
        primary_keys: vec!["id".into()],
        cursor_field: None,
        records: ids
            .iter()
            .enumerate()
            .map(|(ordinal, id)| {
                (
                    json!({"id":id}),
                    crate::tests::output_metadata(RUN, key, ordinal, now()).unwrap(),
                )
            })
            .collect(),
        cursor_checkpoint: None,
        windows_remaining: false,
        partition_states_evicted: 0,
        source_schema_observation: None,
    }
}

fn setup_responses(
    config: &crate::bigquery_planner::DestinationConfig,
    counts: &[usize],
) -> VecDeque<BigQueryHttpResponse> {
    let target = owned_by_scoped(
        config.table_definition(&["id".into()]).unwrap(),
        "legacy",
        "conn",
    );
    let stage = owned_by_scoped(
        config.staging_definition(&["id".into()]).unwrap(),
        "legacy",
        "conn",
    );
    let mut responses = VecDeque::new();
    for count in counts {
        responses.push_back(ok(target.to_string().into_bytes()));
        responses.push_back(ok(stage.to_string().into_bytes()));
        if *count > 0 {
            responses.push_back(ok(br#"{"insertErrors":[]}"#.to_vec()));
        }
    }
    responses
}

fn job_id() -> String {
    crate::bigquery_planner::query_job_id(RUN, ATTEMPT, "publish").unwrap()
}

fn submitted() -> BigQueryHttpResponse {
    ok(json!({"jobReference":{"jobId":job_id()}})
        .to_string()
        .into_bytes())
}

fn done() -> BigQueryHttpResponse {
    ok(br#"{"status":{"state":"DONE"}}"#.to_vec())
}

fn publish(
    client: &mut Client,
    store: &mut GcsObjectStore<FakeStorage>,
    config: &crate::bigquery_planner::DestinationConfig,
    generation: u64,
    fence: u64,
    streams: Vec<BigQueryStreamInput>,
) -> Result<BigQueryCommittedPublicationReceipt, BigQueryApiError> {
    client.publish_configured_streams(
        store,
        config,
        BigQueryRunIdentity {
            control_scope: "legacy",
            connection_id: "conn",
            run_id: RUN,
            attempt_id: ATTEMPT,
            owner: "worker",
            fence,
            pointer_generation: generation,
            now: now(),
        },
        streams,
        BigQueryStageLimits {
            records: 100,
            bytes: 1024 * 1024,
        },
        Duration::from_secs(20),
        Duration::from_millis(1),
        |_| {},
    )
}

fn pointer(store: &GcsObjectStore<FakeStorage>) -> CommitPointer {
    serde_json::from_slice(&store.client().control[POINTER].bytes).unwrap()
}

#[test]
fn bigquery_overwrite_refuses_one_empty_stream_by_default_before_any_effect() {
    for mode in ["overwrite", "overwrite_deduped"] {
        let config = config(mode, None);
        let (mut store, generation, fence) = claim(&[FIRST, SECOND]);
        let before_control = store.client().control.clone();
        let before_writes = store.client().requests.clone();
        let before_cas = store.client().cas_calls;
        let mut client = BigQueryRestClient::new(FakeBigQueryHttp::default(), FakeBigQueryAuth);
        let result = publish(
            &mut client,
            &mut store,
            &config,
            generation,
            fence,
            vec![input(&config, FIRST, &[42]), input(&config, SECOND, &[])],
        );
        assert_eq!(
            result,
            Err(BigQueryApiError::EmptyOverwriteRejected),
            "{mode}"
        );
        assert_eq!(
            BigQueryApiError::EmptyOverwriteRejected.diagnostic_code(),
            Some("empty_overwrite_rejected")
        );
        assert!(
            client.http.requests.is_empty(),
            "{mode}: no provider request"
        );
        assert!(
            client.http.metadata_preflight_requests.is_empty(),
            "{mode}: no dry run"
        );
        assert_eq!(
            store.client().control,
            before_control,
            "{mode}: no intent or pointer mutation"
        );
        assert_eq!(
            store.client().requests,
            before_writes,
            "{mode}: no control write"
        );
        assert_eq!(
            store.client().cas_calls,
            before_cas,
            "{mode}: no pointer CAS"
        );
        assert!(pointer(&store).active_run.is_some());
    }
}

#[test]
fn bigquery_opt_out_accepts_empty_overwrite_and_deduped_overwrite() {
    for mode in ["overwrite", "overwrite_deduped"] {
        let config = config(mode, Some(false));
        assert!(!config.reject_empty_overwrite);
        let (mut store, generation, fence) = claim(&[FIRST]);
        let mut responses = setup_responses(&config, &[0]);
        responses.extend([submitted(), done(), status(204)]);
        let mut client = BigQueryRestClient::new(
            FakeBigQueryHttp {
                responses,
                ..Default::default()
            },
            FakeBigQueryAuth,
        );
        publish(
            &mut client,
            &mut store,
            &config,
            generation,
            fence,
            vec![input(&config, FIRST, &[])],
        )
        .unwrap();
        assert!(client.http.responses.is_empty(), "{mode}");
        assert!(pointer(&store).active_run.is_none());
        let manifest = read_run_manifest(&mut store, "conn", RUN, Duration::from_secs(2)).unwrap();
        assert_eq!(manifest.counts.records, 0);
        assert_eq!(manifest.external_outputs.len(), 1);
        assert_eq!(manifest.external_outputs[0].records, 0);
        assert_eq!(
            matches!(
                manifest.external_outputs[0].mode,
                runnel_core::commit::WriteMode::OverwriteDeduped
            ),
            mode == "overwrite_deduped"
        );
        assert!(
            !client
                .http
                .requests
                .iter()
                .any(|(_, url, _, _)| url.ends_with("/insertAll"))
        );
    }
}

#[test]
fn guarded_bigquery_append_accepts_populated_and_empty_streams() {
    let config = config("append", Some(true));
    let (mut store, generation, fence) = claim(&[FIRST, SECOND]);
    let mut responses = setup_responses(&config, &[1, 0]);
    responses.extend([submitted(), done(), status(204), status(204)]);
    let mut client = BigQueryRestClient::new(
        FakeBigQueryHttp {
            responses,
            ..Default::default()
        },
        FakeBigQueryAuth,
    );
    publish(
        &mut client,
        &mut store,
        &config,
        generation,
        fence,
        vec![input(&config, FIRST, &[42]), input(&config, SECOND, &[])],
    )
    .unwrap();
    let manifest = read_run_manifest(&mut store, "conn", RUN, Duration::from_secs(2)).unwrap();
    assert_eq!(manifest.counts.records, 1);
    assert_eq!(manifest.external_outputs.len(), 2);
    assert!(
        manifest
            .external_outputs
            .iter()
            .all(|output| output.mode == runnel_core::commit::WriteMode::Append)
    );
    assert_eq!(
        manifest
            .external_outputs
            .iter()
            .map(|output| output.records)
            .collect::<Vec<_>>(),
        [0, 1]
    );
    assert!(client.http.responses.is_empty());
    assert!(pointer(&store).active_run.is_none());
}

#[test]
fn guarded_bigquery_resume_uses_durable_accepted_counts_when_caller_rows_are_empty() {
    for mode in ["overwrite", "overwrite_deduped"] {
        let config = config(mode, Some(true));
        let (mut store, generation, fence) = claim(&[FIRST, SECOND]);
        let before_pointer = store.client().control[POINTER].clone();
        let mut responses = setup_responses(&config, &[1, 1]);
        responses.push_back(submitted());
        // The provider accepts submission, then its status response is lost. The intent
        // must survive while no terminal pointer or cursor has been published.
        let mut first = BigQueryRestClient::new(
            FakeBigQueryHttp {
                responses,
                ..Default::default()
            },
            FakeBigQueryAuth,
        );
        assert_eq!(
            publish(
                &mut first,
                &mut store,
                &config,
                generation,
                fence,
                vec![input(&config, FIRST, &[42]), input(&config, SECOND, &[43])]
            ),
            Err(BigQueryApiError::Transport)
        );
        assert_eq!(store.client().control[POINTER], before_pointer);
        let intent = crate::bigquery_control::read_bigquery_query_intent(
            &mut store,
            "conn",
            RUN,
            ATTEMPT,
            Duration::from_secs(2),
        )
        .unwrap()
        .unwrap();
        assert!(
            intent
                .proposed_streams
                .values()
                .all(|stream| stream.records == 1)
        );
        let intent_path = store
            .client()
            .control
            .keys()
            .find(|path| path.ends_with("/query-intent.json"))
            .unwrap()
            .clone();
        let before_intent = store.client().control[&intent_path].clone();
        let submitted_body = first
            .http
            .requests
            .iter()
            .find(|(method, url, _, _)| {
                *method == BigQueryHttpMethod::Post && url.ends_with("/jobs")
            })
            .unwrap()
            .3
            .as_ref()
            .unwrap();
        let submitted_body: Value = serde_json::from_slice(submitted_body).unwrap();
        let query = submitted_body
            .pointer("/configuration/query/query")
            .unwrap()
            .as_str()
            .unwrap();
        let existing = json!({"jobReference":{"jobId":job_id()},"configuration":{"query":{"query":query}},"status":{"state":"DONE"}});
        // A fresh client simulates restart: jobs.insert conflicts and reconciliation
        // verifies the original SQL before accepting the provider's successful status.
        let mut retry = BigQueryRestClient::new(
            FakeBigQueryHttp {
                responses: VecDeque::from([
                    status(409),
                    ok(existing.to_string().into_bytes()),
                    done(),
                    status(204),
                    status(204),
                ]),
                ..Default::default()
            },
            FakeBigQueryAuth,
        );
        publish(
            &mut retry,
            &mut store,
            &config,
            generation,
            fence,
            vec![input(&config, FIRST, &[]), input(&config, SECOND, &[])],
        )
        .unwrap();
        assert_eq!(
            store.client().control[&intent_path],
            before_intent,
            "intent stays immutable"
        );
        assert!(retry.http.metadata_preflight_requests.is_empty());
        for (method, url, _, _) in &retry.http.requests {
            assert!(
                !url.ends_with("/insertAll"),
                "retry must not stage caller rows"
            );
            if url.contains("/tables/") {
                assert_eq!(
                    *method,
                    BigQueryHttpMethod::Delete,
                    "only terminal cleanup touches tables"
                );
            }
        }
        assert_eq!(
            retry
                .http
                .requests
                .iter()
                .filter(|(method, _, _, _)| *method == BigQueryHttpMethod::Post)
                .count(),
            1
        );
        assert!(retry.http.responses.is_empty());
        let manifest = read_run_manifest(&mut store, "conn", RUN, Duration::from_secs(2)).unwrap();
        assert_eq!(manifest.counts.records, 2, "{mode}: caller rows were empty");
        assert!(
            manifest
                .external_outputs
                .iter()
                .all(|output| output.records == 1)
        );
        assert_eq!(manifest.external_outputs.len(), 2);
        assert!(pointer(&store).active_run.is_none());
    }
}
