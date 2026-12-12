//! A wall clock that steps backward during a run (an NTP correction, a VM migration) must not
//! leave a terminal record that every later read rejects: the run's finish is stored no
//! earlier than its start, on every terminal path.
use super::*;
use crate::commit::tests::*;
use crate::commit::{
    PriorRun, WriteMode, claim_run_with_manifest_inputs, commit_selected_streams,
    commit_selected_streams_or_release_idle, finish_failed_run, prior_terminal,
    recover_expired_run,
};
use chrono::Duration as ChronoDuration;
use std::collections::BTreeMap;
use std::time::Duration;

const T: Duration = Duration::from_secs(1);
const POINTER: &str = "connections/conn/commit-pointer.json";

/// The clock an hour behind the time the run was claimed at.
fn stepped_back() -> DateTime<Utc> {
    now() - ChronoDuration::hours(1)
}

fn claim(store: &mut MemoryStore, run: &str) -> (u64, u64) {
    claim_run(
        store,
        "conn",
        run,
        "attempt",
        "owner",
        now(),
        lease_policy(),
        T,
    )
    .unwrap()
}

/// The run's manifest reads, materializes, and is the prior outcome a retry of the run sees.
fn assert_readable(store: &mut MemoryStore, run: &str) -> RunManifest {
    let manifest = read_run_manifest(store, "conn", run, T).unwrap();
    assert_eq!(manifest.created_at, now());
    assert_eq!(manifest.finished_at, manifest.created_at);
    assert_eq!(
        materialize_run_manifest(store, "conn", run, T).unwrap(),
        manifest
    );
    assert!(matches!(
        prior_terminal(store, "conn", run, now()).unwrap(),
        Some(PriorRun::Terminal(prior)) if *prior == manifest
    ));
    manifest
}

/// The connection's next run commits and its manifest reads.
fn assert_next_run_proceeds(store: &mut MemoryStore) {
    commit_for_test(
        store,
        prepared(
            "next",
            "items",
            WriteMode::Append,
            "staging/conn/next/attempt/part.avro",
        ),
        T,
    )
    .unwrap();
    read_run_manifest(store, "conn", "next", T).unwrap();
}

#[test]
fn a_commit_whose_clock_stepped_back_stays_readable_and_the_next_run_proceeds() {
    let mut store = MemoryStore::default();
    let (generation, fence) = claim(&mut store, "r1");
    let mut stream = prepared(
        "r1",
        "items",
        WriteMode::Append,
        "staging/conn/r1/attempt/part.avro",
    );
    stream.expected_pointer_generation = Some(generation);
    commit_selected_streams(&mut store, vec![stream], "owner", fence, stepped_back(), T).unwrap();
    let manifest = assert_readable(&mut store, "r1");
    assert_eq!(manifest.status, TerminalStatus::Succeeded);
    assert_next_run_proceeds(&mut store);
}

#[test]
fn a_failure_or_cancellation_whose_clock_stepped_back_stays_readable_and_the_next_run_proceeds() {
    for (status, code) in [
        (TerminalStatus::Failed, "execution_failed"),
        (TerminalStatus::Cancelled, "cancelled"),
    ] {
        let mut store = MemoryStore::default();
        let (_, fence) = claim(&mut store, "r1");
        finish_failed_run(
            &mut store,
            "conn",
            "r1",
            "attempt",
            "owner",
            fence,
            stepped_back(),
            status,
            Some(code),
            T,
        )
        .unwrap();
        let manifest = assert_readable(&mut store, "r1");
        assert_eq!(manifest.status, status);
        assert_next_run_proceeds(&mut store);
    }
}

#[test]
fn an_idle_run_whose_clock_stepped_back_reports_a_finish_no_earlier_than_its_start() {
    let mut store = MemoryStore::default();
    let seed = incremental_prepared(
        "seed",
        "staging/conn/seed/attempt/part.avro",
        Some(checkpoint("cursor-a")),
        None,
        1,
    );
    commit_for_test(&mut store, seed, T).unwrap();
    let (generation, fence) = claim(&mut store, "empty");
    let mut stream = incremental_prepared(
        "empty",
        "unused",
        Some(checkpoint("cursor-a")),
        Some(generation),
        0,
    );
    stream.objects.clear();
    let receipt = commit_selected_streams_or_release_idle(
        &mut store,
        vec![stream],
        "owner",
        fence,
        &stepped_back,
        T,
        || false,
        None,
        None,
        BTreeMap::new(),
    )
    .unwrap();
    let manifest = receipt.idle.expect("idle");
    assert_eq!(manifest.created_at, now());
    assert_eq!(manifest.finished_at, manifest.created_at);
    assert_next_run_proceeds(&mut store);
}

#[test]
fn an_expired_run_still_ends_at_its_lease_deadline() {
    let mut store = MemoryStore::default();
    let policy = lease_policy();
    claim(&mut store, "r1");
    let deadline = now() + ChronoDuration::from_std(policy.ttl).unwrap();
    let later = deadline + ChronoDuration::seconds(5);
    let recovered = recover_expired_run(&mut store, "conn", later, T)
        .unwrap()
        .unwrap();
    assert_eq!(recovered.created_at, now());
    assert_eq!(recovered.finished_at, deadline);
    assert_eq!(
        read_run_manifest(&mut store, "conn", "r1", T).unwrap(),
        recovered
    );
    let pointer: CommitPointer = serde_json::from_slice(&store.objects[POINTER].bytes).unwrap();
    assert!(pointer.active_run.is_none());
    let (_, fence) = claim_run_with_manifest_inputs(
        &mut store,
        "conn",
        "next",
        "attempt",
        "owner",
        later,
        policy,
        T,
        test_manifest_inputs(vec!["items".into()]),
    )
    .unwrap();
    finish_failed_run(
        &mut store,
        "conn",
        "next",
        "attempt",
        "owner",
        fence,
        later,
        TerminalStatus::Failed,
        Some("execution_failed"),
        T,
    )
    .unwrap();
}
