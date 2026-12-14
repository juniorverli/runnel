use super::*;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, Once};

use chrono::Duration as ChronoDuration;
use runnel_core::commit::{
    CasResult, CommitError, MANIFEST_INPUTS_SCHEMA_VERSION, ManifestInputs, ObjectRef,
    VersionedObject, claim_run_with_manifest_inputs, object_run_lease_policy, parse_pointer_object,
    pointer_path,
};

static REGISTER: Once = Once::new();

/// The control store of the probe tests: the commit protocol's objects by path.
#[derive(Clone, Default)]
struct Store(Arc<Mutex<(BTreeMap<String, VersionedObject>, u64)>>);

impl CommitControlPort for Store {
    fn read(
        &mut self,
        path: &str,
        _: std::time::Duration,
    ) -> Result<Option<VersionedObject>, CommitError> {
        Ok(self.0.lock().unwrap().0.get(path).cloned())
    }

    fn create_immutable(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        timeout: std::time::Duration,
    ) -> Result<u64, CommitError> {
        match self.compare_and_swap(path, None, bytes, timeout)? {
            CasResult::Written { generation } => Ok(generation),
            CasResult::Conflict => Err(CommitError::ConcurrentModification),
        }
    }

    fn compare_and_swap(
        &mut self,
        path: &str,
        expected: Option<u64>,
        bytes: Vec<u8>,
        _: std::time::Duration,
    ) -> Result<CasResult, CommitError> {
        let mut state = self.0.lock().unwrap();
        if state.0.get(path).map(|object| object.generation) != expected {
            return Ok(CasResult::Conflict);
        }
        state.1 += 1;
        let generation = state.1;
        state
            .0
            .insert(path.into(), VersionedObject { bytes, generation });
        Ok(CasResult::Written { generation })
    }

    fn verify_output(&mut self, _: &ObjectRef, _: std::time::Duration) -> Result<(), CommitError> {
        Ok(())
    }
}

const WINDOW: &str = "window-1";
const DEFINITION: &str = "definition-1";

/// A nested output run holds its pipeline's lease, claimed at `claimed_at`: the run the probe
/// of the first key of `WINDOW` finds live. Returns the store, the run, the policy and the lease's
/// deadline.
fn claimed_nested_run(pipeline: &str) -> (Store, String, LeasePolicy, DateTime<Utc>) {
    REGISTER.call_once(|| runnel_gcs::register_gcs().expect("the GCS destination registers"));
    let mut store = Store::default();
    let lease = object_run_lease_policy(300).expect("a valid lease policy");
    let claimed_at = DateTime::parse_from_rfc3339("2026-11-18T10:00:00Z")
        .expect("a timestamp")
        .with_timezone(&Utc);
    let run_id = output_run_id(pipeline, WINDOW, DEFINITION, 0);
    let digest = "0".repeat(64);
    let inputs = ManifestInputs {
        schema_version: MANIFEST_INPUTS_SCHEMA_VERSION,
        source_sha256: digest.clone(),
        source_semantic_sha256: digest.clone(),
        pipeline_sha256: digest.clone(),
        pipeline_semantic_sha256: digest.clone(),
        destination_sha256: digest.clone(),
        destination_semantic_sha256: digest,
        source_type: None,
        destination_type: "gcs".to_owned(),
        destination_bucket: "runner-test".to_owned(),
        selected_streams: 1,
        selected_stream_names: vec!["surveys".to_owned()],
        runtime_execution_id: None,
    };
    claim_run_with_manifest_inputs(
        &mut store,
        pipeline,
        &run_id,
        "attempt-a",
        "owner-a",
        claimed_at,
        lease,
        std::time::Duration::from_secs(5),
        inputs,
    )
    .expect("the nested run claims its pipeline");
    let deadline = lease.lease_deadline(claimed_at).expect("a deadline");
    (store, run_id, lease, deadline)
}

/// The run the pointer of `pipeline` holds active, if any.
fn active_run_of(store: &Store, pipeline: &str) -> Option<String> {
    let stored = store
        .0
        .lock()
        .unwrap()
        .0
        .get(&pointer_path(pipeline))
        .cloned()?;
    parse_pointer_object(&stored)
        .expect("the pointer parses")
        .active_run
        .map(|active| active.run_id)
}

/// The first key probe of a window, as an input run whose clock reads `now` makes it.
fn probe_at(
    store: &Store,
    lease: LeasePolicy,
    pipeline: &str,
    now: DateTime<Utc>,
) -> Result<Key, ExecutionError> {
    let mut control = store.clone();
    let clock = move || now;
    probe_key(&mut control, &clock, lease, pipeline, WINDOW, DEFINITION)
}

#[test]
fn a_window_without_prior_runs_uses_its_first_key() {
    let (store, _, lease, deadline) = claimed_nested_run("conn--other");
    let pipeline = "conn--calls";
    let expected = output_run_id(pipeline, WINDOW, DEFINITION, 0);
    assert!(matches!(
        probe_at(&store, lease, pipeline, deadline),
        Ok(Key::Free(key)) if key == expected
    ));
}

#[test]
fn a_probe_whose_clock_is_within_the_skew_allowance_leaves_a_live_nested_lease_alone() {
    let pipeline = "conn--calls";
    let (store, run_id, lease, deadline) = claimed_nested_run(pipeline);
    // The probing instance reads a clock one second short of the skew allowance past the
    // deadline: the holder may still see its lease as live, so the probe must not take it over.
    let skew = ChronoDuration::from_std(lease.tolerated_clock_skew).expect("a skew");
    let now = deadline + skew - ChronoDuration::seconds(1);

    let outcome = probe_at(&store, lease, pipeline, now);

    assert!(
        matches!(outcome, Err(ExecutionError::Lease)),
        "a live nested lease is a lease error, not a key to run"
    );
    assert_eq!(
        active_run_of(&store, pipeline),
        Some(run_id),
        "the holder's lease is still active"
    );
}

#[test]
fn a_probe_past_the_skew_allowance_recovers_the_expired_nested_lease() {
    let pipeline = "conn--calls";
    let (store, run_id, lease, deadline) = claimed_nested_run(pipeline);
    let skew = ChronoDuration::from_std(lease.tolerated_clock_skew).expect("a skew");
    let now = deadline + skew + ChronoDuration::seconds(1);

    match probe_at(&store, lease, pipeline, now) {
        Ok(Key::Free(free)) => assert_eq!(free, run_id, "the expired run's key is free again"),
        Ok(Key::Done(_)) | Err(_) => panic!("an expired nested lease must be recovered"),
    }
    assert_eq!(active_run_of(&store, pipeline), None);
}
