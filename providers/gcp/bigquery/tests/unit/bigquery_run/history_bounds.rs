use super::*;
use crate::{
    tests::{FakeBigQueryAuth, FakeStorage, test_manifest_inputs},
    *,
};
use runnel_core::{
    commit::{
        CommitControlPort, HistoryReadContext, HistoryReadFailure, SourceSyncMode, WriteMode,
        claim_run_with_manifest_inputs,
    },
    execution::CancellationPort,
};
use runnel_gcp_auth::BigQueryAccessToken;
use runnel_gcs::GcsObjectStore;
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, VecDeque},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

struct Signal(Arc<AtomicBool>);
impl CancellationPort for Signal {
    fn is_cancelled(&self) -> bool {
        self.0.load(Ordering::SeqCst)
    }
}
struct TestClock(chrono::DateTime<chrono::Utc>);
impl Clock for TestClock {
    fn now(&self) -> chrono::DateTime<chrono::Utc> {
        self.0
    }
    fn elapsed(&self) -> Duration {
        Duration::ZERO
    }
    fn sleep(&mut self, _: Duration) {}
}
struct StopHttp {
    replies: VecDeque<BigQueryHttpResponse>,
    stop_at: usize,
    calls: usize,
    delayed: bool,
    signal: Arc<AtomicBool>,
}
impl BigQueryHttpPort for StopHttp {
    fn send(
        &mut self,
        _: BigQueryHttpMethod,
        _: &str,
        _: &BigQueryAccessToken,
        _: Option<Vec<u8>>,
        _: Duration,
    ) -> Result<BigQueryHttpResponse, BigQueryApiError> {
        self.calls += 1;
        if self.calls == self.stop_at {
            if self.delayed {
                std::thread::sleep(Duration::from_millis(150));
            } else {
                self.signal.store(true, Ordering::SeqCst);
            }
        }
        Ok(self
            .replies
            .pop_front()
            .expect("no provider request after the stop"))
    }
}
fn response(status: u16, body: serde_json::Value) -> BigQueryHttpResponse {
    BigQueryHttpResponse {
        status,
        body: serde_json::to_vec(&body).unwrap(),
    }
}

#[test]
fn history_provider_recovery_checks_running_errors_claims_and_contradictory_results_after_effects()
{
    for delayed in [false, true] {
        for case in 0..6 {
            let config = crate::bigquery_planner::DestinationConfig::parse(&serde_json::json!({"type":"bigquery","project_id":"demo-project","dataset_id":"analytics","location":"US","table_prefix":"runnel","write_mode":"overwrite","schema":{"type":"object","properties":{"id":{"type":"integer"}}}})).unwrap();
            let mut store = GcsObjectStore::new("example-bucket".into(), FakeStorage::default());
            let created = chrono::Utc::now();
            let policy = bigquery_run_lease_policy(60).unwrap();
            let mut inputs = test_manifest_inputs();
            inputs.destination_type = "bigquery".into();
            inputs.destination_bucket.clear();
            let destination_sha256 = inputs.destination_sha256.clone();
            claim_run_with_manifest_inputs(
                &mut store,
                "conn",
                "run",
                "attempt",
                "worker",
                created,
                policy,
                Duration::from_secs(1),
                inputs,
            )
            .unwrap();
            let sql = "SELECT 1";
            let intent = crate::bigquery_control::BigQueryQueryIntent {
                schema_version: crate::bigquery_control::BIGQUERY_QUERY_INTENT_SCHEMA_VERSION,
                connection_id: "conn".into(),
                run_id: "run".into(),
                attempt_id: "attempt".into(),
                job_id: "job".into(),
                query_sha256: hex::encode(Sha256::digest(sql.as_bytes())),
                proposed_cursor_states: BTreeMap::new(),
                proposed_streams: BTreeMap::from([(
                    "[null,\"items\"]".into(),
                    crate::bigquery_control::BigQueryStreamCommit {
                        source_schema_observation: None,
                        identity: runnel_core::mapping::OutputIdentity {
                            schema: "a".repeat(64),
                            format: "b".repeat(64),
                        },
                        target: crate::bigquery_control::BigQueryTableRef {
                            project: "demo-project".into(),
                            dataset: "analytics".into(),
                            table: "items".into(),
                        },
                        mode: WriteMode::Overwrite,
                        source_mode: SourceSyncMode::FullRefresh,
                        records: 1,
                        windows_remaining: false,
                        partition_states_evicted: 0,
                    },
                )]),
                project_id: Some("demo-project".into()),
                location: Some("US".into()),
                created_at: created,
            };
            store
                .create_immutable(
                    "connections/conn/bigquery/run/attempt/query-intent.json",
                    serde_json::to_vec(&intent).unwrap(),
                    Duration::from_secs(1),
                )
                .unwrap();
            let running = serde_json::json!({"jobReference":{"projectId":"demo-project","jobId":"job","location":"US"},"configuration":{"query":{"query":sql}},"status":{"state":"RUNNING"}});
            let (replies, stop_at) = match case {
                0 => (vec![response(200, running)], 1),
                1 => (vec![response(400, serde_json::json!({}))], 1),
                2 => (vec![response(404, serde_json::json!({}))], 1),
                3 => (
                    vec![
                        response(404, serde_json::json!({})),
                        response(200, serde_json::json!({"jobReference":{"jobId":"job"}})),
                    ],
                    2,
                ),
                4 => (
                    vec![
                        response(404, serde_json::json!({})),
                        response(409, serde_json::json!({})),
                    ],
                    2,
                ),
                _ => (
                    vec![
                        response(404, serde_json::json!({})),
                        response(409, serde_json::json!({})),
                        response(404, serde_json::json!({})),
                    ],
                    3,
                ),
            };
            let signal = Arc::new(AtomicBool::new(false));
            let cancellation = Signal(Arc::clone(&signal));
            let mut client = BigQueryRestClient::new(
                StopHttp {
                    replies: replies.into(),
                    stop_at,
                    calls: 0,
                    delayed,
                    signal,
                },
                FakeBigQueryAuth,
            );
            let mut history =
                HistoryReadContext::new(Duration::from_millis(100), Some(&cancellation));
            let mut clock = TestClock(created + chrono::Duration::seconds(121));
            let error = recover_bigquery_connection_with_history(
                "conn",
                "run",
                &destination_sha256,
                &config,
                &mut store,
                &mut clock,
                &mut client,
                policy,
                &mut history,
            )
            .unwrap_err();
            assert!(
                matches!(error.history_diagnostic(), Some(d) if d.failure == if delayed { HistoryReadFailure::DeadlineExceeded } else { HistoryReadFailure::Cancelled }),
                "case {case}: {error:?}"
            );
            assert_eq!(client.http.calls, stop_at);
            assert!(
                store
                    .read(
                        "connections/conn/bigquery/run/attempt/query-succeeded.json",
                        Duration::from_secs(1)
                    )
                    .unwrap()
                    .is_none()
            );
            assert!(
                store
                    .read(
                        "connections/conn/bigquery/run/attempt/query-failed.json",
                        Duration::from_secs(1)
                    )
                    .unwrap()
                    .is_none()
            );
        }
    }
}
