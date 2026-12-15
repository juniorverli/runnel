use super::*;
use crate::commit::tests::*;
use crate::commit::*;
use chrono::Duration as ChronoDuration;
use std::collections::BTreeMap;

#[test]
fn claims_and_renewals_advance_fence_under_generation_preconditions() {
    let mut store = MemoryStore::default();
    let timeout = std::time::Duration::from_secs(1);
    let (generation, fence) = claim_run(
        &mut store,
        "conn",
        "r1",
        "a1",
        "worker-a",
        now(),
        lease_policy(),
        timeout,
    )
    .unwrap();
    assert_eq!(fence, 1);
    assert_eq!(
        claim_run(
            &mut store,
            "conn",
            "r2",
            "a2",
            "worker-b",
            now(),
            lease_policy(),
            timeout
        ),
        Err(CommitError::LeaseAlreadyHeld)
    );
    let renewal_time = now() + ChronoDuration::seconds(10);
    let renewed = renew_run(
        &mut store,
        "conn",
        generation,
        "worker-a",
        fence,
        renewal_time,
        lease_policy(),
        timeout,
    )
    .unwrap();
    assert!(renewed > generation);
    assert_eq!(
        renew_run(
            &mut store,
            "conn",
            generation,
            "worker-a",
            fence,
            now(),
            lease_policy(),
            timeout
        ),
        Err(CommitError::ConcurrentModification)
    );
    let pointer: CommitPointer =
        serde_json::from_slice(&store.objects["pipelines/conn/commit-pointer.json"].bytes).unwrap();
    assert_eq!(pointer.active_run.unwrap().fence, fence);
    assert_eq!(
        claim_run(
            &mut store,
            "conn",
            "r2",
            "a2",
            "worker-b",
            now(),
            lease_policy(),
            timeout
        ),
        Err(CommitError::LeaseAlreadyHeld)
    );
}

#[test]
fn claim_rejects_invalid_manifest_inputs_before_writing_pointer_state() {
    let mut cases = Vec::new();
    let mut invalid_bucket = test_manifest_inputs(vec!["items".into()]);
    invalid_bucket.destination_bucket = "invalid\nnamespace".into();
    cases.push(invalid_bucket);
    for canary in [
        "https://private.invalid/?token=SECRET-canary",
        "request body PII-canary@example.invalid",
        "redirect target https://private.invalid/SECRET-canary",
        "nested error: SECRET-canary",
        "U0VDUkVULWNhbmFyeQ==",
        "SECRET-cana",
    ] {
        let mut raw_identity = test_manifest_inputs(vec!["items".into()]);
        raw_identity.source_sha256 = canary.into();
        cases.push(raw_identity);
    }
    for inputs in cases {
        let mut store = MemoryStore::default();
        assert_eq!(
            claim_run_with_manifest_inputs(
                &mut store,
                "conn",
                "r1",
                "attempt",
                "worker",
                now(),
                lease_policy(),
                std::time::Duration::from_secs(1),
                inputs,
            ),
            Err(CommitError::InvalidManifest)
        );
        assert!(store.objects.is_empty());
    }
}

#[test]
fn success_record_contains_only_resolved_secret_version_identifiers() {
    let mut store = MemoryStore::default();
    let timeout = std::time::Duration::from_secs(1);
    let (generation, fence) = claim_run(
        &mut store,
        "conn",
        "r1",
        "a1",
        "worker-a",
        now(),
        lease_policy(),
        timeout,
    )
    .unwrap();
    let versions = BTreeMap::from([(
        "api_key".into(),
        "projects/test/secrets/key/versions/7".into(),
    )]);
    let generation = record_secret_versions(
        &mut store,
        "conn",
        generation,
        "worker-a",
        fence,
        now(),
        &versions,
        timeout,
    )
    .unwrap();
    let mut output = prepared(
        "r1",
        "items",
        WriteMode::Append,
        "staging/conn/r1/a1/data.avro",
    );
    output.attempt_id = "a1".into();
    output.expected_pointer_generation = Some(generation);
    commit_selected_streams(&mut store, vec![output], "worker-a", fence, now(), timeout).unwrap();
    let record: PreparedCommitRecord =
        serde_json::from_slice(&store.objects["commits/conn/r1/a1.json"].bytes).unwrap();
    assert_eq!(record.resolved_secret_versions, versions);
    assert!(
        !String::from_utf8_lossy(&store.objects["commits/conn/r1/a1.json"].bytes)
            .contains("SECRET-canary")
    );
}

fn store_with_an_idle_pointer() -> MemoryStore {
    let mut store = MemoryStore::default();
    store.objects.insert(
        "pipelines/conn/commit-pointer.json".into(),
        VersionedObject {
            bytes: serde_json::to_vec(&CommitPointer {
                schema_version: POINTER_SCHEMA_VERSION,
                ..CommitPointer::default()
            })
            .unwrap(),
            generation: 1,
        },
    );
    store.next_generation = 1;
    store
}

#[test]
fn a_claim_that_loses_the_pointer_race_to_another_run_is_refused_as_a_second_run() {
    // Two runs read the idle pointer. The other run's claim lands first, so this claim's
    // compare-and-swap conflicts. The pipeline is held now: the documented second-run refusal,
    // pipeline_active, not a commit failure.
    let mut store = store_with_an_idle_pointer();
    store.activate_on_conflict_call = Some(1);
    assert_eq!(
        claim_run(
            &mut store,
            "conn",
            "r1",
            "a1",
            "worker-a",
            now(),
            lease_policy(),
            std::time::Duration::from_secs(1)
        ),
        Err(CommitError::LeaseAlreadyHeld)
    );
}

#[test]
fn a_claim_that_conflicts_without_another_run_stays_a_concurrent_modification() {
    // A plain write conflict with no active run is a retry for the caller, not a held pipeline.
    let mut store = store_with_an_idle_pointer();
    store.conflict_on_cas = Some(1);
    assert_eq!(
        claim_run(
            &mut store,
            "conn",
            "r1",
            "a1",
            "worker-a",
            now(),
            lease_policy(),
            std::time::Duration::from_secs(1)
        ),
        Err(CommitError::ConcurrentModification)
    );
}

const POINTER_PATH: &str = "pipelines/conn/commit-pointer.json";
const T: std::time::Duration = std::time::Duration::from_secs(1);

/// A pointer with one finished run, and that pointer as an earlier phase read it.
fn finished_store() -> (MemoryStore, VersionedObject) {
    let mut store = MemoryStore::default();
    finish(&mut store, "done");
    let observed = store.read(POINTER_PATH, T).unwrap().unwrap();
    (store, observed)
}

fn finish(store: &mut MemoryStore, run: &str) {
    let (_, fence) = claim_run(store, "conn", run, "a", "owner", now(), lease_policy(), T).unwrap();
    finish_failed_run(
        store,
        "conn",
        run,
        "a",
        "owner",
        fence,
        now(),
        TerminalStatus::Failed,
        Some("execution_failed"),
        T,
    )
    .unwrap();
}

fn claim_from(
    store: &mut MemoryStore,
    run: &str,
    observed: VersionedObject,
) -> Result<(u64, u64), CommitError> {
    let mut history = HistoryReadContext::new(T, None);
    claim_run_from_observed_with_history(
        store,
        "conn",
        run,
        "attempt",
        "owner",
        now(),
        lease_policy(),
        T,
        test_manifest_inputs(vec!["items".into()]),
        &BTreeMap::new(),
        Some(observed),
        &mut history,
    )
}

#[test]
fn a_claim_from_the_current_observed_pointer_reads_no_pointer_and_lands_on_its_generation() {
    let (mut store, observed) = finished_store();
    let (reads, swaps) = (store.read_calls, store.cas_calls);
    let (generation, fence) = claim_from(&mut store, "fresh", observed.clone()).unwrap();
    assert_eq!(store.read_calls - reads, 0);
    assert_eq!(store.cas_calls - swaps, 1);
    let pointer = decode_pointer(&store.objects[POINTER_PATH].bytes).unwrap();
    assert_eq!(store.objects[POINTER_PATH].generation, generation);
    assert!(generation > observed.generation);
    assert_eq!(pointer.active_run.unwrap().fence, fence);
}

#[test]
fn a_claim_from_a_stale_observed_pointer_loses_the_swap_and_claims_again_from_a_fresh_read() {
    let (mut store, stale) = finished_store();
    finish(&mut store, "between");
    let (reads, swaps) = (store.read_calls, store.cas_calls);
    claim_from(&mut store, "fresh", stale).unwrap();
    assert_eq!(store.read_calls - reads, 1, "the fresh read of the retry");
    assert_eq!(store.cas_calls - swaps, 2, "the lost swap, then the claim");
    let pointer = decode_pointer(&store.objects[POINTER_PATH].bytes).unwrap();
    assert_eq!(pointer.active_run.unwrap().run_id, "fresh");
    assert_eq!(pointer.terminal_outcomes.len(), 2, "nothing was lost");
}

#[test]
fn a_stale_observed_pointer_never_hides_a_terminal_record_or_a_lease() {
    let (mut store, stale) = finished_store();
    finish(&mut store, "late");
    assert_eq!(
        claim_from(&mut store, "late", stale.clone()),
        Err(CommitError::RunAlreadyTerminal)
    );
    claim_run(
        &mut store,
        "conn",
        "holder",
        "a",
        "owner",
        now(),
        lease_policy(),
        T,
    )
    .unwrap();
    assert_eq!(
        claim_from(&mut store, "other", stale),
        Err(CommitError::LeaseAlreadyHeld)
    );
}

#[test]
fn an_observed_pointer_with_an_active_run_is_read_again_before_any_answer() {
    let (mut store, _) = finished_store();
    claim_run(
        &mut store,
        "conn",
        "holder",
        "a",
        "owner",
        now(),
        lease_policy(),
        T,
    )
    .unwrap();
    let observed = store.read(POINTER_PATH, T).unwrap().unwrap();
    // The holder finished since: a lease in an earlier phase's pointer refuses nothing.
    let fence = decode_pointer(&observed.bytes)
        .unwrap()
        .active_run
        .unwrap()
        .fence;
    finish_failed_run(
        &mut store,
        "conn",
        "holder",
        "a",
        "owner",
        fence,
        now(),
        TerminalStatus::Failed,
        Some("execution_failed"),
        T,
    )
    .unwrap();
    let reads = store.read_calls;
    claim_from(&mut store, "next", observed).unwrap();
    assert_eq!(store.read_calls - reads, 1);
}

#[test]
fn abandoned_attempt_is_fenced_before_normal_recovery() {
    let mut store = MemoryStore::default();
    let policy = lease_policy();
    let timeout = std::time::Duration::from_secs(1);
    let claimed_at = now();
    let (generation, fence) = claim_run(
        &mut store, "conn", "r1", "a1", "owner", claimed_at, policy, timeout,
    )
    .unwrap();
    let renewal_at = claimed_at + ChronoDuration::seconds(10);
    let renewed = renew_run(
        &mut store, "conn", generation, "owner", fence, renewal_at, policy, timeout,
    )
    .unwrap();
    assert_eq!(
        fence_abandoned_run(&mut store, "conn", generation, timeout),
        Err(CommitError::ConcurrentModification)
    );
    let fenced = fence_abandoned_run(&mut store, "conn", renewed, timeout).unwrap();
    assert!(fenced > renewed);
    // A lagging holder must not release the fenced attempt, even when its clock
    // is earlier than the creation time used as the abandonment marker.
    assert_eq!(
        release_run_for_retry(
            &mut store,
            "conn",
            "r1",
            "a1",
            "owner",
            fence,
            claimed_at - ChronoDuration::seconds(1),
            timeout,
        ),
        Err(CommitError::LeaseExpired)
    );
    assert_eq!(
        renew_run(
            &mut store, "conn", fenced, "owner", fence, renewal_at, policy, timeout
        ),
        Err(CommitError::FencedOwner)
    );
    let manifest = recover_expired_run(&mut store, "conn", renewal_at, timeout)
        .unwrap()
        .unwrap();
    assert_eq!(manifest.run_id, "r1");
    let (_, replacement_fence) = claim_run(
        &mut store,
        "conn",
        "r2",
        "a2",
        "replacement",
        renewal_at,
        policy,
        timeout,
    )
    .unwrap();
    assert!(replacement_fence > fence);
}

#[test]
fn renewals_cannot_extend_past_the_original_run_deadline_plus_skew() {
    use std::time::Duration;
    let mut store = MemoryStore::default();
    let policy = LeasePolicy::new(
        Duration::from_secs(30),
        Duration::from_secs(5),
        Duration::from_secs(1),
        Duration::from_secs(45),
        Duration::from_secs(10),
    )
    .unwrap();
    let timeout = Duration::from_secs(1);
    let claimed_at = now();
    let (mut generation, fence) = claim_run(
        &mut store, "conn", "r1", "a1", "owner", claimed_at, policy, timeout,
    )
    .unwrap();
    for elapsed in [10, 20, 30, 40] {
        generation = renew_run(
            &mut store,
            "conn",
            generation,
            "owner",
            fence,
            claimed_at + ChronoDuration::seconds(elapsed),
            policy,
            timeout,
        )
        .unwrap();
    }
    let cap = claimed_at + ChronoDuration::seconds(46);
    let pointer =
        super::super::parse_pointer_object(&store.objects[&pointer_path("conn")]).unwrap();
    assert_eq!(pointer.active_run.unwrap().lease_deadline, cap);
    assert_eq!(
        renew_run(
            &mut store, "conn", generation, "owner", fence, cap, policy, timeout
        ),
        Err(CommitError::LeaseExpired)
    );
}

#[test]
fn initial_lease_is_also_bounded_when_ttl_exceeds_the_lifetime() {
    let mut policy = lease_policy();
    policy.ttl = std::time::Duration::from_secs(600);
    assert_eq!(
        policy.lease_deadline(now()).unwrap(),
        now() + ChronoDuration::seconds(301)
    );
}

#[cfg(feature = "otel")]
#[test]
fn a_claim_that_loses_the_pointer_write_counts_a_claim_conflict() {
    use crate::commit::tests::conflict_metrics::{attached, conflicts};
    let (exporter, provider, _guard) = attached();
    let mut store = store_with_an_idle_pointer();
    store.conflict_on_cas = Some(1);
    assert_eq!(
        claim_run(
            &mut store,
            "conn",
            "r1",
            "a1",
            "worker-a",
            now(),
            lease_policy(),
            std::time::Duration::from_secs(1)
        ),
        Err(CommitError::ConcurrentModification)
    );
    assert_eq!(
        conflicts(&exporter, &provider),
        [("conn".to_owned(), "claim".to_owned(), 1)]
    );

    // A claim that finds the pipeline held by another run lost the same race.
    let (exporter, provider, _guard) = attached();
    let mut store = store_with_an_idle_pointer();
    store.activate_on_conflict_call = Some(1);
    assert_eq!(
        claim_run(
            &mut store,
            "conn",
            "r1",
            "a1",
            "worker-a",
            now(),
            lease_policy(),
            std::time::Duration::from_secs(1)
        ),
        Err(CommitError::LeaseAlreadyHeld)
    );
    assert_eq!(
        conflicts(&exporter, &provider),
        [("conn".to_owned(), "claim".to_owned(), 1)]
    );
}
