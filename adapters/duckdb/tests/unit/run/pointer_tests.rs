use super::*;
use crate::DuckDbCommitRecord;
use chrono::{DateTime, Utc};
use runnel_core::commit::{MAX_POINTER_BYTES, ManifestInputs, ObjectRef, POINTER_SCHEMA_VERSION};

struct FixedClock;

impl Clock for FixedClock {
    fn now(&self) -> DateTime<Utc> {
        Utc::now()
    }
    fn elapsed(&self) -> Duration {
        Duration::ZERO
    }
    fn sleep(&mut self, _duration: Duration) {}
}

fn receipt() -> DuckDbPublishReceipt {
    let now = Utc::now();
    DuckDbPublishReceipt {
        outputs: Vec::new(),
        terminal_record: ObjectRef {
            path: "terminal.json".to_owned(),
            generation: 1,
            sha256: "0".repeat(64),
            bytes: 2,
            records: 0,
        },
        record: DuckDbCommitRecord {
            memory_estimate: None,
            source_schema_observations: Default::default(),
            schema_version: POINTER_SCHEMA_VERSION,
            connection_id: "conn".to_owned(),
            run_id: "run".to_owned(),
            attempt_id: "attempt".to_owned(),
            destination_identity: "dest".to_owned(),
            created_at: now,
            finished_at: now,
            manifest_inputs: ManifestInputs::default(),
            cursor_boundaries: Default::default(),
            resolved_secret_versions: Default::default(),
            outputs: Vec::new(),
            cursor_states: Default::default(),
            total_records: 0,
            windows_remaining: false,
            partition_states_evicted: 0,
        },
    }
}

#[test]
fn publish_receipt_refuses_a_pointer_object_over_the_size_limit() {
    // A valid pointer padded past the limit: only the size can make it invalid.
    let mut bytes = serde_json::to_vec(&CommitPointer::empty()).unwrap();
    bytes.resize(MAX_POINTER_BYTES + 1, b' ');
    let mut control = DuckDbControlStore::in_memory().unwrap();
    let path = runnel_core::commit::pointer_path("conn");
    control
        .compare_and_swap(&path, None, bytes, Duration::from_secs(10))
        .unwrap();
    let result = publish_receipt(
        &mut control,
        "conn",
        "run",
        "attempt",
        "owner",
        1,
        &FixedClock,
        &receipt(),
    );
    assert!(matches!(
        result,
        Err(CommittedExecutionError::Commit(CommitError::InvalidPointer))
    ));
}
