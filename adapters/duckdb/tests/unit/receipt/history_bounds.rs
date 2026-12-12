use super::*;
use runnel_core::{
    commit::{
        ActiveRun, CasResult, ExpiredRun, HistoryReadContext, HistoryReadFailure, VersionedObject,
    },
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
    pointer: VersionedObject,
    timeouts: Vec<Duration>,
    delayed: bool,
    signal: Arc<AtomicBool>,
}
impl CommitControlPort for Observed {
    fn read(
        &mut self,
        path: &str,
        timeout: Duration,
    ) -> Result<Option<VersionedObject>, CommitError> {
        self.timeouts.push(timeout);
        if self.timeouts.len() == 2 {
            if self.delayed {
                std::thread::sleep(Duration::from_millis(150));
            } else {
                self.signal.store(true, Ordering::SeqCst);
            }
        } else {
            std::thread::sleep(Duration::from_millis(2));
        }
        Ok((path == "connections/conn/commit-pointer.json").then(|| self.pointer.clone()))
    }
    fn create_immutable(&mut self, _: &str, _: Vec<u8>, _: Duration) -> Result<u64, CommitError> {
        panic!("stopped recovery must not write")
    }
    fn compare_and_swap(
        &mut self,
        _: &str,
        _: Option<u64>,
        _: Vec<u8>,
        _: Duration,
    ) -> Result<CasResult, CommitError> {
        panic!("stopped recovery must not publish")
    }
}
#[test]
fn history_duckdb_recovery_callback_checks_late_absence_and_shrinking_budget() {
    for delayed in [false, true] {
        let now = Utc::now();
        let active = ActiveRun {
            repair_id: None,
            source_schema_observations: Default::default(),
            run_id: "run".into(),
            attempt_id: "attempt".into(),
            owner: "worker".into(),
            fence: 1,
            lease_deadline: now - chrono::Duration::seconds(1),
            created_at: Some(now - chrono::Duration::seconds(31)),
            cursor_boundaries: BTreeMap::new(),
            resolved_secret_versions: BTreeMap::new(),
            manifest_inputs: ManifestInputs {
                schema_version: runnel_core::commit::MANIFEST_INPUTS_SCHEMA_VERSION,
                source_sha256: "a".repeat(64),
                source_semantic_sha256: "b".repeat(64),
                connection_sha256: "c".repeat(64),
                connection_semantic_sha256: "d".repeat(64),
                destination_sha256: "e".repeat(64),
                destination_semantic_sha256: "f".repeat(64),
                source_type: Some("api".into()),
                destination_type: DESTINATION_TYPE.into(),
                destination_bucket: String::new(),
                selected_streams: 1,
                selected_stream_names: vec!["items".into()],
                runtime_execution_id: None,
            },
        };
        let mut pointer = CommitPointer::empty();
        pointer.active_run = Some(active.clone());
        let mut store = Observed {
            pointer: VersionedObject {
                bytes: serde_json::to_vec(&pointer).unwrap(),
                generation: 4,
            },
            timeouts: Vec::new(),
            delayed,
            signal: Arc::new(AtomicBool::new(false)),
        };
        let signal = Signal(Arc::clone(&store.signal));
        let mut history = HistoryReadContext::new(Duration::from_millis(100), Some(&signal));
        let error = DuckDbTerminalRecords
            .recover_expired_with_history(
                &mut store,
                "conn",
                &ExpiredRun {
                    pointer_generation: 4,
                    active: &active,
                },
                now,
                Duration::from_secs(1),
                &mut history,
            )
            .unwrap_err();
        assert!(
            matches!(error, CommitError::HistoryRead(d) if d.failure == if delayed { HistoryReadFailure::DeadlineExceeded } else { HistoryReadFailure::Cancelled })
        );
        assert_eq!(store.timeouts.len(), 2);
        assert!(store.timeouts[1] < store.timeouts[0]);
    }
}
