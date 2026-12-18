use super::*;
use crate::commit::{
    CasResult, LeasePolicy, MANIFEST_INPUTS_SCHEMA_VERSION, ManifestInputs, POINTER_SCHEMA_VERSION,
    POINTER_SCHEMA_VERSION_ARCHIVED, PreparedStream, RunInspection, SourceSyncMode,
    TerminalOutcome, TerminalStatus, VersionedObject, WriteMode, claim_run_with_manifest_inputs,
    commit_selected_streams, compare_and_swap_external_publication, finish_failed_run,
    inspect_run_status, read_run_manifest, record_secret_versions, recover_expired_run, renew_run,
    reset_stream_state,
};
use crate::mapping::OutputIdentity;
use chrono::{DateTime, Utc};
use std::collections::{BTreeMap, HashMap};
use std::time::Duration;

// A generous wall-clock budget: claims and reads here share a monotonic history deadline, and a
// 1 s budget expired under full-suite CPU load while the fake store did no real waiting. No test
// asserts that this budget expires.
const T: Duration = Duration::from_secs(60);
const CONN: &str = "conn";
const POINTER: &str = "pipelines/conn/commit-pointer.json";

type Winner = Box<dyn FnOnce(&mut Store) + Send>;

#[derive(Default)]
struct Store {
    objects: HashMap<String, VersionedObject>,
    next_generation: u64,
    /// Simulates a worker that dies after writing records but before its
    /// pointer CAS lands: every pointer CAS fails without writing.
    crash_pointer_cas: bool,
    /// Runs once at the next pointer CAS, standing in for a writer that wins
    /// the race; the CAS then conflicts because the generation moved.
    before_pointer_cas: Option<Winner>,
}

impl CommitControlPort for Store {
    fn read(&mut self, path: &str, _: Duration) -> Result<Option<VersionedObject>, CommitError> {
        Ok(self.objects.get(path).cloned())
    }

    fn create_immutable(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        _: Duration,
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
        _: Duration,
    ) -> Result<CasResult, CommitError> {
        if path == POINTER && self.crash_pointer_cas {
            return Err(CommitError::StoreFailure);
        }
        if path == POINTER
            && let Some(winner) = self.before_pointer_cas.take()
        {
            winner(self);
        }
        if self.objects.get(path).map(|object| object.generation) != expected_generation {
            return Ok(CasResult::Conflict);
        }
        self.next_generation += 1;
        let generation = self.next_generation;
        self.objects
            .insert(path.into(), VersionedObject { bytes, generation });
        Ok(CasResult::Written { generation })
    }

    fn verify_output(&mut self, _: &ObjectRef, _: Duration) -> Result<(), CommitError> {
        Ok(())
    }
}

impl Store {
    fn pointer(&self) -> CommitPointer {
        serde_json::from_slice(&self.objects[POINTER].bytes).unwrap()
    }

    fn pointer_bytes(&self) -> Vec<u8> {
        self.objects[POINTER].bytes.clone()
    }

    fn segment_paths(&self) -> Vec<String> {
        let mut paths: Vec<_> = self
            .objects
            .keys()
            .filter(|path| path.contains("/pointer-archive/"))
            .cloned()
            .collect();
        paths.sort();
        paths
    }

    fn put_pointer(&mut self, pointer: &CommitPointer) {
        self.next_generation += 1;
        let generation = self.next_generation;
        self.objects.insert(
            POINTER.into(),
            VersionedObject {
                bytes: serde_json::to_vec(pointer).unwrap(),
                generation,
            },
        );
    }

    /// Every archived segment, newest first, through the verified reader.
    fn chain(&mut self) -> Vec<ArchiveSegment> {
        let mut segments = Vec::new();
        let mut next = self.pointer().archive_head;
        while let Some(reference) = next {
            let segment = read_archive_segment(self, CONN, &reference, T).unwrap();
            next = segment.parent.clone();
            segments.push(segment);
        }
        segments
    }
}

fn now() -> DateTime<Utc> {
    DateTime::parse_from_rfc3339("2026-09-28T12:00:00Z")
        .unwrap()
        .to_utc()
}

fn policy() -> LeasePolicy {
    LeasePolicy::new(
        Duration::from_secs(30),
        Duration::from_secs(5),
        Duration::from_secs(1),
        Duration::from_secs(300),
        Duration::from_secs(10),
    )
    .unwrap()
}

fn inputs(streams: &[&str]) -> ManifestInputs {
    ManifestInputs {
        schema_version: MANIFEST_INPUTS_SCHEMA_VERSION,
        source_sha256: "a".repeat(64),
        source_semantic_sha256: "b".repeat(64),
        pipeline_sha256: "c".repeat(64),
        pipeline_semantic_sha256: "d".repeat(64),
        destination_sha256: "e".repeat(64),
        destination_semantic_sha256: "f".repeat(64),
        source_type: Some(crate::sources::SourceType::API.as_str().into()),
        destination_type: "gcs".into(),
        destination_bucket: "test-bucket".into(),
        selected_streams: streams.len(),
        selected_stream_names: streams.iter().map(|stream| (*stream).into()).collect(),
        runtime_execution_id: None,
    }
}

fn claim(store: &mut Store, run: &str, streams: &[&str]) -> Result<(u64, u64), CommitError> {
    claim_run_with_manifest_inputs(
        store,
        CONN,
        run,
        "attempt",
        "owner",
        now(),
        policy(),
        T,
        inputs(streams),
    )
}

fn fail_run(store: &mut Store, run: &str) {
    let (_, fence) = claim(store, run, &["items"]).unwrap();
    finish_failed_run(
        store,
        CONN,
        run,
        "attempt",
        "owner",
        fence,
        now(),
        TerminalStatus::Failed,
        Some("execution_failed"),
        T,
    )
    .unwrap();
}

/// Commit an empty incremental append for every stream: one history entry
/// per stream and one terminal outcome.
fn succeed_run(store: &mut Store, run: &str, streams: &[&str]) {
    let (generation, fence) = claim(store, run, streams).unwrap();
    let prepared = streams
        .iter()
        .map(|stream| PreparedStream {
            source_schema_observation: None,
            pipeline_id: CONN.into(),
            run_id: run.into(),
            attempt_id: "attempt".into(),
            stream: (*stream).into(),
            identity: OutputIdentity {
                schema: "1".repeat(64),
                format: "2".repeat(64),
            },
            mode: WriteMode::Append,
            source_mode: SourceSyncMode::Incremental,
            cursor_checkpoint: None,
            expected_pointer_generation: Some(generation),
            objects: Vec::new(),
            evolves_from: None,
            windows_remaining: false,
            partition_states_evicted: 0,
            dedup_delta: false,
            kept_objects: Vec::new(),
        })
        .collect();
    commit_selected_streams(store, prepared, "owner", fence, now(), T).unwrap();
}

/// Write a real failed outcome record and return its pointer ref.
fn failed_outcome(store: &mut Store, run: &str) -> ObjectRef {
    let outcome = TerminalOutcome {
        source_schema_observations: Default::default(),
        schema_version: POINTER_SCHEMA_VERSION,
        pipeline_id: CONN.into(),
        run_id: run.into(),
        attempt_id: "attempt".into(),
        status: TerminalStatus::Failed,
        finished_at: now(),
        created_at: Some(now()),
        manifest_inputs: inputs(&["items"]),
        cursor_boundaries: BTreeMap::new(),
        safe_error_code: Some("execution_failed".into()),
        http_error: None,
        execution_failure: None,
        step_failure: None,
        resolved_secret_versions: BTreeMap::new(),
        ended_by_expiry: false,
    };
    let bytes = serde_json::to_vec(&outcome).unwrap();
    let path = format!("outcomes/{CONN}/{run}/attempt.json");
    let generation = store.create_immutable(&path, bytes.clone(), T).unwrap();
    ObjectRef {
        path,
        generation,
        sha256: hex::encode(sha2::Sha256::digest(&bytes)),
        bytes: bytes.len() as u64,
        records: 0,
    }
}

fn history_entry(run: &str) -> CommittedRun {
    CommittedRun {
        repair_id: None,
        source_schema_observation: None,
        run_id: run.into(),
        attempt_id: "attempt".into(),
        stream: "items".into(),
        mode: WriteMode::Append,
        source_mode: SourceSyncMode::Incremental,
        objects: Vec::new(),
        prepared_record: Some(ObjectRef {
            path: format!("commits/{CONN}/{run}/attempt.json"),
            generation: 7,
            sha256: "9".repeat(64),
            bytes: 900,
            records: 0,
        }),
    }
}

fn audit(reset: &str) -> StateResetAudit {
    StateResetAudit {
        schema_version: POINTER_SCHEMA_VERSION,
        pipeline_id: CONN.into(),
        stream_key: "items".into(),
        reset_id: reset.into(),
        reset_at: now(),
    }
}

fn status(store: &mut Store, run: &str) -> TerminalStatus {
    match inspect_run_status(store, CONN, run, T).unwrap() {
        Some(RunInspection::Terminal(terminal)) => terminal.status,
        other => panic!("{run} is not terminal: {other:?}"),
    }
}

fn assert_within_window(pointer: &CommitPointer) {
    assert!(pointer.history.len() <= INLINE_HISTORY_MAX);
    assert!(pointer.terminal_outcomes.len() <= INLINE_TERMINAL_OUTCOMES_MAX);
    assert!(pointer.state_reset_audits.len() <= INLINE_STATE_RESET_AUDITS_MAX);
}

#[test]
fn small_pipeline_pointer_is_unchanged_and_writes_no_segment() {
    let mut store = Store::default();
    for index in 0..40 {
        let run = format!("run-{index}");
        if index % 2 == 0 {
            succeed_run(&mut store, &run, &["items"]);
        } else {
            fail_run(&mut store, &run);
        }
    }
    for index in 0..3 {
        reset_stream_state(
            &mut store,
            CONN,
            "items",
            &format!("reset-{index}"),
            now(),
            T,
        )
        .unwrap();
    }
    let bytes = store.pointer_bytes();
    let pointer = store.pointer();
    assert!(store.segment_paths().is_empty());
    assert_eq!(pointer.archive_head, None);
    assert_eq!(pointer.schema_version, POINTER_SCHEMA_VERSION);
    assert!(!String::from_utf8_lossy(&bytes).contains("archive_head"));
    assert_eq!(serde_json::to_vec(&pointer).unwrap(), bytes);
    assert_eq!(pointer.terminal_outcomes.len(), 40);
    assert_eq!(pointer.history.len(), 20);
    assert_eq!(pointer.state_reset_audits.len(), 3);
}

#[test]
fn real_writers_archive_across_many_windows_without_dropping_history() {
    let mut store = Store::default();
    // Three archive cycles: outcomes overflow at 257, 385, and 513 runs.
    let runs = 520;
    for index in 0..runs {
        let run = format!("run-{index}");
        if index % 2 == 0 {
            succeed_run(&mut store, &run, &["items", "other"]);
        } else {
            fail_run(&mut store, &run);
        }
        let pointer = store.pointer();
        assert_within_window(&pointer);
        assert!(store.pointer_bytes().len() < MAX_POINTER_BYTES / 4);
    }
    let pointer = store.pointer();
    let chain = store.chain();
    assert!(
        chain.len() >= 3,
        "expected several segments, got {}",
        chain.len()
    );
    assert_eq!(store.segment_paths().len(), chain.len());
    assert_eq!(
        pointer.archive_head.as_ref().unwrap().sequence,
        chain.len() as u64
    );
    let outcomes = pointer.terminal_outcomes.len()
        + chain
            .iter()
            .map(|s| s.terminal_outcomes.len())
            .sum::<usize>();
    let history = pointer.history.len() + chain.iter().map(|s| s.history.len()).sum::<usize>();
    assert_eq!(outcomes, runs);
    assert_eq!(history, runs);
    // Oldest-to-newest order is preserved end to end.
    let ordered: Vec<_> = chain
        .iter()
        .rev()
        .flat_map(|segment| segment.terminal_outcomes.iter())
        .chain(pointer.terminal_outcomes.iter())
        .map(|reference| reference.path.split('/').nth(2).unwrap().to_owned())
        .collect();
    let expected: Vec<_> = (0..runs).map(|index| format!("run-{index}")).collect();
    assert_eq!(ordered, expected);

    // Archived runs resolve through the chain for status and manifests.
    assert_eq!(status(&mut store, "run-0"), TerminalStatus::Succeeded);
    assert_eq!(status(&mut store, "run-1"), TerminalStatus::Failed);
    let latest = format!("run-{}", runs - 1);
    assert_eq!(status(&mut store, &latest), TerminalStatus::Failed);
    let manifest = read_run_manifest(&mut store, CONN, "run-0", T).unwrap();
    assert_eq!(manifest.status, TerminalStatus::Succeeded);
    assert_eq!(
        read_run_manifest(&mut store, CONN, "run-3", T)
            .unwrap()
            .status,
        TerminalStatus::Failed
    );
    let entries = find_committed_runs(&mut store, CONN, &pointer, "run-0", T).unwrap();
    assert_eq!(
        entries
            .iter()
            .map(|e| e.stream.as_str())
            .collect::<Vec<_>>(),
        ["items", "other"]
    );
    assert!(
        find_committed_runs(&mut store, CONN, &pointer, "run-1", T)
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        inspect_run_status(&mut store, CONN, "never-ran", T).unwrap(),
        None
    );
}

#[test]
fn duplicate_invocation_of_an_archived_run_is_refused_without_a_claim() {
    let mut store = Store::default();
    for index in 0..300 {
        fail_run(&mut store, &format!("run-{index}"));
    }
    let pointer = store.pointer();
    assert!(
        !pointer
            .terminal_outcomes
            .iter()
            .any(|reference| reference.path.contains("/run-0/"))
    );
    let before = store.objects[POINTER].clone();
    assert_eq!(
        claim(&mut store, "run-0", &["items"]),
        Err(CommitError::RunAlreadyTerminal)
    );
    assert_eq!(store.objects[POINTER], before);
    let found = find_run_terminal_outcome(&mut store, CONN, &pointer, "run-0", T)
        .unwrap()
        .unwrap();
    assert_eq!(found.path, "outcomes/conn/run-0/attempt.json");
    assert_eq!(status(&mut store, "run-0"), TerminalStatus::Failed);
    // A fresh run still claims after the full chain walk finds nothing.
    claim(&mut store, "run-new", &["items"]).unwrap();
}

/// The pointer state after 10,000 committed runs, built by the archive step
/// every writer runs immediately before its CAS. Building it through the
/// full claim/commit path would spend minutes of debug-build JSON work.
#[test]
fn ten_thousand_committed_runs_keep_the_pointer_size_bounded() {
    let mut store = Store::default();
    let mut pointer = CommitPointer::empty();
    let runs = 10_000;
    let mut early_peak = 0;
    let mut late_peak = 0;
    for index in 0..runs {
        let run = format!("run-{index:05}");
        if index % 2 == 0 {
            pointer.history.push(history_entry(&run));
            pointer
                .terminal_outcomes
                .push(history_entry(&run).prepared_record.unwrap());
        } else {
            pointer
                .terminal_outcomes
                .push(failed_outcome(&mut store, &run));
        }
        if index % 97 == 0 {
            pointer
                .state_reset_audits
                .push(audit(&format!("reset-{index}")));
        }
        archive_overflow(&mut store, CONN, &mut pointer, T).unwrap();
        assert_within_window(&pointer);
        // The largest states are the ones with a list exactly at its maximum.
        let at_peak = pointer.terminal_outcomes.len() == INLINE_TERMINAL_OUTCOMES_MAX
            || pointer.history.len() == INLINE_HISTORY_MAX
            || pointer.state_reset_audits.len() == INLINE_STATE_RESET_AUDITS_MAX;
        if at_peak || index % 500 == 0 {
            let size = serde_json::to_vec(&pointer).unwrap().len();
            if index < runs / 2 {
                early_peak = early_peak.max(size);
            } else {
                late_peak = late_peak.max(size);
            }
        }
    }
    let size = serde_json::to_vec(&pointer).unwrap().len();
    assert!(
        early_peak < MAX_POINTER_BYTES / 4,
        "early peak {early_peak}"
    );
    assert!(late_peak < MAX_POINTER_BYTES / 4, "late peak {late_peak}");
    // Independent of run count: the second 5,000 runs peak no higher, up to
    // the few bytes that longer generation numbers and IDs add.
    assert!(late_peak <= early_peak + 1024, "{late_peak} > {early_peak}");
    assert!(size <= late_peak.max(early_peak));
    store.put_pointer(&pointer);

    let chain = store.chain();
    assert_eq!(store.segment_paths().len(), chain.len());
    let outcomes = pointer.terminal_outcomes.len()
        + chain
            .iter()
            .map(|s| s.terminal_outcomes.len())
            .sum::<usize>();
    let history = pointer.history.len() + chain.iter().map(|s| s.history.len()).sum::<usize>();
    let audits = pointer.state_reset_audits.len()
        + chain
            .iter()
            .map(|s| s.state_reset_audits.len())
            .sum::<usize>();
    assert_eq!(outcomes, runs);
    assert_eq!(history, runs / 2);
    assert_eq!(audits, runs.div_ceil(97));

    // The oldest run still resolves, and a redelivered invocation of it
    // cannot claim again.
    assert_eq!(status(&mut store, "run-00001"), TerminalStatus::Failed);
    assert_eq!(status(&mut store, "run-09999"), TerminalStatus::Failed);
    assert_eq!(
        claim(&mut store, "run-00001", &["items"]),
        Err(CommitError::RunAlreadyTerminal)
    );
    let found = find_state_reset_audit(&mut store, CONN, &pointer, "reset-0", T).unwrap();
    assert_eq!(found, Some(audit("reset-0")));
}

/// Build a pointer whose oldest runs live in one archived segment, as a writer before the run index
/// left it: version 2, no index, so every lookup walks the chain.
fn archived_store() -> Store {
    let mut store = Store::default();
    let mut pointer = CommitPointer::empty();
    for index in 0..=INLINE_TERMINAL_OUTCOMES_MAX {
        let reference = failed_outcome(&mut store, &format!("run-{index}"));
        pointer.terminal_outcomes.push(reference);
    }
    archive_overflow(&mut store, CONN, &mut pointer, T).unwrap();
    pointer.run_index = None;
    pointer.schema_version = POINTER_SCHEMA_VERSION_ARCHIVED;
    store.put_pointer(&pointer);
    assert_eq!(store.segment_paths().len(), 1);
    store
}

#[test]
fn a_missing_or_corrupt_segment_fails_closed() {
    let mut store = archived_store();
    assert_eq!(status(&mut store, "run-0"), TerminalStatus::Failed);
    let segment = store.segment_paths().remove(0);
    let original = store.objects[&segment].clone();

    let mut corrupt = original.clone();
    corrupt.bytes[10] ^= 1;
    store.objects.insert(segment.clone(), corrupt);
    assert_eq!(
        inspect_run_status(&mut store, CONN, "run-0", T),
        Err(CommitError::InvalidPointer)
    );
    assert_eq!(
        read_run_manifest(&mut store, CONN, "run-0", T),
        Err(CommitError::InvalidPointer)
    );
    // A claim cannot prove the run is new, so it refuses rather than claim.
    let before = store.objects[POINTER].clone();
    assert_eq!(
        claim(&mut store, "run-new", &["items"]),
        Err(CommitError::InvalidPointer)
    );
    assert_eq!(store.objects[POINTER], before);

    let mut regenerated = original.clone();
    regenerated.generation += 100;
    store.objects.insert(segment.clone(), regenerated);
    assert_eq!(
        inspect_run_status(&mut store, CONN, "run-0", T),
        Err(CommitError::InvalidPointer)
    );

    store.objects.remove(&segment);
    assert_eq!(
        inspect_run_status(&mut store, CONN, "run-0", T),
        Err(CommitError::InvalidPointer)
    );
    // Runs still in the inline window are unaffected.
    let inline = format!("run-{INLINE_TERMINAL_OUTCOMES_MAX}");
    assert_eq!(status(&mut store, &inline), TerminalStatus::Failed);
}

#[test]
fn a_segment_from_another_pipeline_or_sequence_is_rejected() {
    let mut store = archived_store();
    let pointer = store.pointer();
    let head = pointer.archive_head.clone().unwrap();
    let mut segment = read_archive_segment(&mut store, CONN, &head, T).unwrap();

    // Re-addressed and re-digested so only the identity check can catch it.
    let forge = |store: &mut Store, segment: &ArchiveSegment| {
        let bytes = serde_json::to_vec(segment).unwrap();
        let sha256 = hex::encode(sha2::Sha256::digest(&bytes));
        let path = archive_segment_path(CONN, head.sequence, &sha256);
        let generation = store.create_immutable(&path, bytes.clone(), T).unwrap();
        let mut forged = pointer.clone();
        forged.archive_head = Some(ArchiveRef {
            path,
            generation,
            sha256,
            bytes: bytes.len() as u64,
            sequence: head.sequence,
        });
        store.put_pointer(&forged);
    };
    segment.pipeline_id = "other".into();
    forge(&mut store, &segment);
    assert_eq!(
        inspect_run_status(&mut store, CONN, "run-0", T),
        Err(CommitError::InvalidPointer)
    );

    segment.pipeline_id = CONN.into();
    segment.parent = Some(head.clone());
    forge(&mut store, &segment);
    assert_eq!(
        inspect_run_status(&mut store, CONN, "run-0", T),
        Err(CommitError::InvalidPointer)
    );

    // A ref whose path does not match its own sequence and digest.
    let mut forged = pointer.clone();
    forged.archive_head.as_mut().unwrap().sequence = 2;
    store.put_pointer(&forged);
    assert_eq!(
        inspect_run_status(&mut store, CONN, "run-0", T),
        Err(CommitError::InvalidPointer)
    );
}

#[test]
fn reset_replay_resolves_an_archived_audit() {
    let mut store = Store::default();
    let mut receipts = Vec::new();
    for index in 0..=INLINE_STATE_RESET_AUDITS_MAX {
        receipts.push(
            reset_stream_state(
                &mut store,
                CONN,
                "items",
                &format!("reset-{index}"),
                now(),
                T,
            )
            .unwrap(),
        );
    }
    let pointer = store.pointer();
    assert_eq!(
        pointer.state_reset_audits.len(),
        INLINE_STATE_RESET_AUDITS_KEEP
    );
    assert!(
        !pointer
            .state_reset_audits
            .iter()
            .any(|audit| audit.reset_id == "reset-0")
    );
    let before = store.objects[POINTER].clone();
    let replay = reset_stream_state(&mut store, CONN, "items", "reset-0", now(), T).unwrap();
    assert_eq!(replay.audit, receipts[0].audit);
    assert_eq!(replay.pointer_generation, before.generation);
    assert_eq!(store.objects[POINTER], before);
    // The same ID with a different request is still not a replay.
    assert_eq!(
        reset_stream_state(
            &mut store,
            CONN,
            "items",
            "reset-0",
            now() + chrono::Duration::seconds(1),
            T
        ),
        Err(CommitError::ConcurrentModification)
    );
}

#[test]
fn a_crash_between_segment_write_and_cas_leaves_the_old_pointer_authoritative() {
    let fill = |store: &mut Store| {
        for index in 0..INLINE_TERMINAL_OUTCOMES_MAX {
            fail_run(store, &format!("run-{index}"));
        }
    };
    let mut store = Store::default();
    fill(&mut store);
    let (_, fence) = claim(&mut store, "run-edge", &["items"]).unwrap();
    let before = store.objects[POINTER].clone();
    let finish = |store: &mut Store| {
        finish_failed_run(
            store,
            CONN,
            "run-edge",
            "attempt",
            "owner",
            fence,
            now(),
            TerminalStatus::Failed,
            Some("execution_failed"),
            T,
        )
    };

    store.crash_pointer_cas = true;
    assert!(finish(&mut store).is_err());
    assert_eq!(store.objects[POINTER], before);
    let orphans = store.segment_paths();
    assert_eq!(orphans.len(), 1);
    assert_eq!(store.pointer().archive_head, None);
    // The orphan is ignored: the old pointer still answers from its window.
    assert_eq!(status(&mut store, "run-0"), TerminalStatus::Failed);
    assert!(matches!(
        inspect_run_status(&mut store, CONN, "run-edge", T).unwrap(),
        Some(RunInspection::Pending { .. })
    ));

    store.crash_pointer_cas = false;
    finish(&mut store).unwrap();
    assert_eq!(store.segment_paths(), orphans);
    let pointer = store.pointer();
    assert_eq!(pointer.archive_head.as_ref().unwrap().path, orphans[0]);
    assert_eq!(status(&mut store, "run-0"), TerminalStatus::Failed);
    assert_eq!(status(&mut store, "run-edge"), TerminalStatus::Failed);

    // A crash-free twin converges on the same segment and pointer content.
    let mut twin = Store::default();
    fill(&mut twin);
    let (_, twin_fence) = claim(&mut twin, "run-edge", &["items"]).unwrap();
    assert_eq!(twin_fence, fence);
    finish(&mut twin).unwrap();
    assert_eq!(twin.segment_paths(), orphans);
    assert_eq!(
        twin.objects[&orphans[0]].bytes,
        store.objects[&orphans[0]].bytes
    );
    let mut twin_pointer = twin.pointer();
    twin_pointer.archive_head = pointer.archive_head.clone();
    twin_pointer
        .terminal_outcomes
        .last_mut()
        .unwrap()
        .generation = pointer.terminal_outcomes.last().unwrap().generation;
    assert_eq!(twin_pointer, pointer);
}

#[test]
fn a_pointer_with_long_inline_lists_reads_unchanged_and_archives_on_next_commit() {
    let mut store = Store::default();
    let mut long_pointer = CommitPointer::empty();
    let entries = 600;
    for index in 0..entries {
        let run = format!("run-{index}");
        long_pointer
            .terminal_outcomes
            .push(failed_outcome(&mut store, &run));
        long_pointer.history.push(history_entry(&run));
    }
    for index in 0..100 {
        long_pointer
            .state_reset_audits
            .push(audit(&format!("reset-{index}")));
    }
    store.put_pointer(&long_pointer);
    let long_bytes = store.pointer_bytes();
    assert!(long_bytes.len() < MAX_POINTER_BYTES);

    assert_eq!(status(&mut store, "run-0"), TerminalStatus::Failed);
    assert_eq!(store.pointer_bytes(), long_bytes);
    assert!(store.segment_paths().is_empty());

    // The claim is the next pointer CAS, so it archives; the finish appends.
    fail_run(&mut store, "run-next");
    let pointer = store.pointer();
    assert_eq!(
        pointer.terminal_outcomes.len(),
        INLINE_TERMINAL_OUTCOMES_KEEP + 1
    );
    assert_eq!(pointer.history.len(), INLINE_HISTORY_KEEP);
    assert_eq!(
        pointer.state_reset_audits.len(),
        INLINE_STATE_RESET_AUDITS_KEEP
    );
    let chain = store.chain();
    assert_eq!(chain.len(), 1);
    assert_eq!(chain[0].sequence, 1);
    assert_eq!(chain[0].parent, None);
    assert_eq!(
        chain[0].terminal_outcomes.len(),
        entries - INLINE_TERMINAL_OUTCOMES_KEEP
    );
    assert_eq!(chain[0].history.len(), entries - INLINE_HISTORY_KEEP);
    assert_eq!(
        chain[0].terminal_outcomes,
        long_pointer.terminal_outcomes[..chain[0].terminal_outcomes.len()]
    );
    assert!(store.pointer_bytes().len() < long_bytes.len());
    assert_eq!(status(&mut store, "run-0"), TerminalStatus::Failed);
    assert_eq!(status(&mut store, "run-next"), TerminalStatus::Failed);
    let found = find_state_reset_audit(&mut store, CONN, &pointer, "reset-0", T).unwrap();
    assert_eq!(found, Some(audit("reset-0")));
}

#[test]
fn bounded_length_is_an_upper_bound_on_the_archived_pointer() {
    let mut store = Store::default();
    let mut pointer = CommitPointer::empty();
    for index in 0..=INLINE_HISTORY_MAX {
        pointer.history.push(history_entry(&format!("run-{index}")));
    }
    let bound = bounded_pointer_len(&pointer).unwrap();
    archive_overflow(&mut store, CONN, &mut pointer, T).unwrap();
    assert!(serde_json::to_vec(&pointer).unwrap().len() <= bound);
    // Within the window the bound is the exact serialized length.
    assert_eq!(
        bounded_pointer_len(&pointer).unwrap(),
        serde_json::to_vec(&pointer).unwrap().len()
    );
}

#[test]
fn an_archived_pointer_is_written_with_its_run_index_at_version_9() {
    let mut store = Store::default();
    for index in 0..INLINE_TERMINAL_OUTCOMES_MAX {
        fail_run(&mut store, &format!("run-{index}"));
    }
    assert_eq!(store.pointer().schema_version, POINTER_SCHEMA_VERSION);
    fail_run(&mut store, "run-edge");
    let pointer = store.pointer();
    let head = pointer.archive_head.clone().unwrap();
    // The first segment starts the run index in the same CAS.
    assert_eq!(
        pointer.run_index.unwrap().covers_through_sequence,
        head.sequence
    );
    assert_eq!(
        pointer.schema_version,
        crate::commit::POINTER_SCHEMA_VERSION_RUN_INDEX
    );
    assert!(String::from_utf8_lossy(&store.pointer_bytes()).starts_with(r#"{"schema_version":9,"#));
    // Later writes keep version 9, and archived pointers stay readable.
    fail_run(&mut store, "run-after");
    assert_eq!(
        store.pointer().schema_version,
        crate::commit::POINTER_SCHEMA_VERSION_RUN_INDEX
    );
    assert_eq!(status(&mut store, "run-0"), TerminalStatus::Failed);
}

#[test]
fn a_chain_archived_before_the_index_stays_at_version_2_and_gets_no_index() {
    let mut store = archived_store();
    for index in 0..INLINE_TERMINAL_OUTCOMES_MAX {
        fail_run(&mut store, &format!("more-{index}"));
    }
    let pointer = store.pointer();
    assert_eq!(pointer.archive_head.unwrap().sequence, 2);
    // Only a walk could index the older segment: the writer adds none, and lookups walk.
    assert_eq!(pointer.run_index, None);
    assert_eq!(pointer.schema_version, POINTER_SCHEMA_VERSION_ARCHIVED);
    assert_eq!(status(&mut store, "run-0"), TerminalStatus::Failed);
}

#[test]
fn a_version_that_disagrees_with_the_archive_head_is_rejected() {
    let mut archived = archived_store();
    let mut pointer = archived.pointer();
    assert_eq!(pointer.schema_version, POINTER_SCHEMA_VERSION_ARCHIVED);
    // Version 1 with a head: what an old writer would emit if it kept the field.
    pointer.schema_version = POINTER_SCHEMA_VERSION;
    archived.put_pointer(&pointer);
    let mut small = Store::default();
    fail_run(&mut small, "run-0");
    let mut unarchived = small.pointer();
    // Version 2 without a head: the archive chain was cut off.
    unarchived.schema_version = POINTER_SCHEMA_VERSION_ARCHIVED;
    small.put_pointer(&unarchived);
    for store in [&mut archived, &mut small] {
        let before = store.objects[POINTER].clone();
        assert_eq!(
            inspect_run_status(store, CONN, "run-0", T),
            Err(CommitError::InvalidPointer)
        );
        assert_eq!(
            read_run_manifest(store, CONN, "run-0", T),
            Err(CommitError::InvalidPointer)
        );
        assert_eq!(
            claim(store, "run-new", &["items"]),
            Err(CommitError::InvalidPointer)
        );
        assert_eq!(
            reset_stream_state(store, CONN, "items", "reset-1", now(), T),
            Err(CommitError::InvalidPointer)
        );
        let generation = before.generation;
        assert_eq!(
            renew_run(store, CONN, generation, "owner", 1, now(), policy(), T),
            Err(CommitError::InvalidPointer)
        );
        assert_eq!(
            record_secret_versions(
                store,
                CONN,
                generation,
                "owner",
                1,
                now(),
                &BTreeMap::new(),
                T
            ),
            Err(CommitError::InvalidPointer)
        );
        assert_eq!(
            finish_failed_run(
                store,
                CONN,
                "run-x",
                "attempt",
                "owner",
                1,
                now(),
                TerminalStatus::Failed,
                None,
                T
            ),
            Err(CommitError::InvalidPointer)
        );
        let mismatched: CommitPointer = serde_json::from_slice(&before.bytes).unwrap();
        let record = history_entry("run-x").prepared_record.unwrap();
        assert_eq!(
            compare_and_swap_external_publication(
                store,
                POINTER,
                mismatched,
                generation,
                "run-x",
                "attempt",
                "owner",
                1,
                &[],
                &BTreeMap::new(),
                &record,
                T
            ),
            Err(CommitError::InvalidPointer)
        );
        assert_eq!(
            recover_expired_run(store, CONN, now(), T),
            Err(CommitError::InvalidPointer)
        );
        assert_eq!(store.objects[POINTER], before);
    }
    // Version 3 (view segments) allows a pointer with or without a head, and 4 (continuations)
    // one that also holds an entry; 5 adds durable record metadata; 6 is unknown.
    for version in [0, 6] {
        let mut pointer = CommitPointer::empty();
        pointer.schema_version = version;
        assert!(!pointer.has_valid_schema_version());
    }
}

#[test]
fn a_finish_retry_rejects_a_mismatched_pointer_written_by_the_winner() {
    let mut store = Store::default();
    let (_, fence) = claim(&mut store, "run-a", &["items"]).unwrap();
    store.before_pointer_cas = Some(Box::new(|store: &mut Store| {
        let mut pointer = store.pointer();
        pointer.schema_version = POINTER_SCHEMA_VERSION_ARCHIVED;
        store.put_pointer(&pointer);
    }));
    let before_retry = |store: &Store| store.objects[POINTER].clone();
    let result = finish_failed_run(
        &mut store,
        CONN,
        "run-a",
        "attempt",
        "owner",
        fence,
        now(),
        TerminalStatus::Failed,
        Some("execution_failed"),
        T,
    );
    assert_eq!(result, Err(CommitError::InvalidPointer));
    let after = before_retry(&store);
    let pointer: CommitPointer = serde_json::from_slice(&after.bytes).unwrap();
    assert!(pointer.active_run.is_some(), "nothing was written back");
}

/// Twenty full output refs per run, as a multi-file stream commits them.
fn objects(run: &str, stream: &str, count: usize) -> Vec<ObjectRef> {
    (0..count)
        .map(|part| ObjectRef {
            path: format!("staging/{CONN}/{run}/attempt/{stream}/part-{part:05}.parquet"),
            generation: 1_790_000_000_000_000 + part as u64,
            sha256: hex::encode(sha2::Sha256::digest(format!("{run}{stream}{part}"))),
            bytes: 104_857_600,
            records: 250_000,
        })
        .collect()
}

fn heavy_entry(run: &str, stream: &str, count: usize) -> CommittedRun {
    CommittedRun {
        repair_id: None,
        source_schema_observation: None,
        stream: stream.into(),
        objects: objects(run, stream, count),
        ..history_entry(run)
    }
}

#[test]
fn realistic_object_lists_trigger_byte_archiving_through_real_writers() {
    let mut store = Store::default();
    let runs = 150;
    for index in 0..runs {
        let run = format!("run-{index}");
        let (generation, fence) = claim(&mut store, &run, &["items"]).unwrap();
        let prepared = PreparedStream {
            source_schema_observation: None,
            pipeline_id: CONN.into(),
            run_id: run.clone(),
            attempt_id: "attempt".into(),
            stream: "items".into(),
            identity: OutputIdentity {
                schema: "1".repeat(64),
                format: "2".repeat(64),
            },
            mode: WriteMode::Overwrite,
            source_mode: SourceSyncMode::FullRefresh,
            cursor_checkpoint: None,
            expected_pointer_generation: Some(generation),
            objects: objects(&run, "items", 20),
            evolves_from: None,
            windows_remaining: false,
            partition_states_evicted: 0,
            dedup_delta: false,
            kept_objects: Vec::new(),
        };
        commit_selected_streams(&mut store, vec![prepared], "owner", fence, now(), T).unwrap();
        // Entry windows alone would allow 512 such entries: about 2.6 MiB.
        assert!(store.pointer_bytes().len() <= POINTER_ARCHIVE_TRIGGER_BYTES);
    }
    let pointer = store.pointer();
    assert!(pointer.history.len() < INLINE_HISTORY_MAX);
    let chain = store.chain();
    assert!(!chain.is_empty());
    let history: Vec<_> = chain
        .iter()
        .rev()
        .flat_map(|segment| segment.history.iter())
        .chain(pointer.history.iter())
        .map(|entry| entry.run_id.clone())
        .collect();
    let expected: Vec<_> = (0..runs).map(|index| format!("run-{index}")).collect();
    assert_eq!(history, expected);
    let entries = find_committed_runs(&mut store, CONN, &pointer, "run-0", T).unwrap();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].objects, objects("run-0", "items", 20));
    assert_eq!(status(&mut store, "run-0"), TerminalStatus::Succeeded);
}

#[test]
fn a_claim_on_a_pointer_near_the_cap_archives_and_succeeds() {
    let mut store = Store::default();
    let mut near_cap = CommitPointer::empty();
    let mut index = 0;
    while json_len(&near_cap).unwrap() + 5_000 < MAX_POINTER_BYTES {
        near_cap
            .history
            .push(heavy_entry(&format!("run-{index}"), "items", 20));
        index += 1;
    }
    // Top up one object at a time to land just under the cap.
    let mut part: usize = 20;
    while json_len(&near_cap).unwrap() + 400 < MAX_POINTER_BYTES {
        let filler = objects("filler", "items", part + 1).pop().unwrap();
        near_cap.history.last_mut().unwrap().objects.push(filler);
        part += 1;
    }
    assert!(json_len(&near_cap).unwrap() <= MAX_POINTER_BYTES);
    store.put_pointer(&near_cap);

    claim(&mut store, "run-new", &["items"]).unwrap();
    let pointer = store.pointer();
    assert_eq!(
        pointer.schema_version,
        crate::commit::POINTER_SCHEMA_VERSION_RUN_INDEX
    );
    assert!(store.pointer_bytes().len() <= POINTER_ARCHIVE_TARGET_BYTES + 2_000);
    // Without archiving, this claim's pointer would have exceeded the cap.
    let mut unarchived = near_cap.clone();
    unarchived.active_run = pointer.active_run.clone();
    unarchived.fencing_epoch = pointer.fencing_epoch;
    assert!(json_len(&unarchived).unwrap() > MAX_POINTER_BYTES);
    let archived: usize = store.chain().iter().map(|s| s.history.len()).sum();
    assert_eq!(archived + pointer.history.len(), near_cap.history.len());
}

#[test]
fn an_overflow_larger_than_one_segment_splits_into_chained_segments() {
    let mut store = Store::default();
    let mut pointer = CommitPointer::empty();
    let runs = 300;
    for index in 0..runs {
        let run = format!("run-{index:03}");
        pointer.history.push(heavy_entry(&run, "items", 20));
        pointer.history.push(heavy_entry(&run, "other", 20));
    }
    assert!(json_len(&pointer).unwrap() > 2 * MAX_ARCHIVE_SEGMENT_BYTES);
    archive_overflow(&mut store, CONN, &mut pointer, T).unwrap();
    assert!(json_len(&pointer).unwrap() <= POINTER_ARCHIVE_TARGET_BYTES);
    store.put_pointer(&pointer);
    let chain = store.chain();
    assert!(chain.len() >= 3, "{} segments", chain.len());
    for (offset, segment) in chain.iter().enumerate() {
        assert_eq!(segment.sequence, (chain.len() - offset) as u64);
        assert!(json_len(segment).unwrap() <= MAX_ARCHIVE_SEGMENT_BYTES);
    }
    let order: Vec<_> = chain
        .iter()
        .rev()
        .flat_map(|segment| segment.history.iter())
        .chain(pointer.history.iter())
        .map(|entry| (entry.run_id.clone(), entry.stream.clone()))
        .collect();
    let expected: Vec<_> = (0..runs)
        .flat_map(|index| {
            let run = format!("run-{index:03}");
            [(run.clone(), "items".to_owned()), (run, "other".to_owned())]
        })
        .collect();
    assert_eq!(order, expected);
    // Runs at every segment edge resolve completely, even when split.
    let mut edges: Vec<String> = chain
        .iter()
        .flat_map(|segment| {
            [
                segment.history.first().unwrap().run_id.clone(),
                segment.history.last().unwrap().run_id.clone(),
            ]
        })
        .collect();
    edges.push(pointer.history.first().unwrap().run_id.clone());
    for run in edges {
        let entries = find_committed_runs(&mut store, CONN, &pointer, &run, T).unwrap();
        let streams: Vec<_> = entries.iter().map(|entry| entry.stream.as_str()).collect();
        assert_eq!(streams, ["items", "other"], "{run}");
    }
}

#[test]
fn an_entry_too_large_for_any_segment_fails_without_writing() {
    let mut store = Store::default();
    let mut pointer = CommitPointer::empty();
    pointer
        .history
        .push(heavy_entry("run-huge", "items", 6_000));
    for index in 0..10 {
        pointer
            .history
            .push(heavy_entry(&format!("run-{index}"), "items", 20));
    }
    assert!(json_len(&pointer.history[0]).unwrap() > MAX_ARCHIVE_SEGMENT_BYTES);
    assert_eq!(
        archive_overflow(&mut store, CONN, &mut pointer, T),
        Err(CommitError::ArchiveEntryTooLarge)
    );
    assert!(store.segment_paths().is_empty());
    assert_eq!(pointer.archive_head, None);
}

#[test]
fn large_single_run_object_inventory_fails_closed_before_publication() {
    let mut store = Store::default();
    let (generation, fence) = claim(&mut store, "run-large", &["items"]).unwrap();
    let prepared = PreparedStream {
        source_schema_observation: None,
        pipeline_id: CONN.into(),
        run_id: "run-large".into(),
        attempt_id: "attempt".into(),
        stream: "items".into(),
        identity: OutputIdentity {
            schema: "1".repeat(64),
            format: "2".repeat(64),
        },
        mode: WriteMode::Append,
        source_mode: SourceSyncMode::FullRefresh,
        cursor_checkpoint: None,
        expected_pointer_generation: Some(generation),
        objects: objects("run-large", "items", 5_460),
        evolves_from: None,
        windows_remaining: false,
        partition_states_evicted: 0,
        dedup_delta: false,
        kept_objects: Vec::new(),
    };
    assert!(
        store
            .pointer()
            .prepare_full_refresh(prepared.clone())
            .is_ok()
    );
    assert_eq!(
        commit_selected_streams(&mut store, vec![prepared], "owner", fence, now(), T),
        Err(CommitError::ArchiveEntryTooLarge)
    );
    assert!(store.pointer().streams.is_empty());
}

#[test]
fn expired_run_recovery_archives_inside_its_cas() {
    let mut store = Store::default();
    for index in 0..INLINE_TERMINAL_OUTCOMES_MAX {
        fail_run(&mut store, &format!("run-{index}"));
    }
    claim(&mut store, "run-expired", &["items"]).unwrap();
    assert_eq!(store.pointer().archive_head, None);
    let later = now() + chrono::Duration::hours(1);
    let manifest = recover_expired_run(&mut store, CONN, later, T)
        .unwrap()
        .unwrap();
    assert_eq!(manifest.run_id, "run-expired");
    let pointer = store.pointer();
    assert!(pointer.active_run.is_none());
    assert_eq!(
        pointer.schema_version,
        crate::commit::POINTER_SCHEMA_VERSION_RUN_INDEX
    );
    assert!(pointer.run_index.is_some());
    assert_eq!(store.chain().len(), 1);
    assert_eq!(status(&mut store, "run-0"), TerminalStatus::Failed);
    assert_eq!(status(&mut store, "run-expired"), TerminalStatus::Failed);
}

#[test]
fn a_finish_retry_chains_onto_the_head_a_winning_writer_archived() {
    let mut store = Store::default();
    for index in 0..INLINE_TERMINAL_OUTCOMES_MAX {
        fail_run(&mut store, &format!("run-{index}"));
    }
    let (_, fence) = claim(&mut store, "run-a", &["items"]).unwrap();
    // The winner archives first, then refills the window, keeping run-a's
    // lease untouched so the loser's retry is still entitled to proceed.
    store.before_pointer_cas = Some(Box::new(|store: &mut Store| {
        // Two new outcomes, so the winner's segment differs from the one the
        // loser wrote for its own first attempt.
        let mut pointer = store.pointer();
        for run in ["winner-0", "winner-1"] {
            let outcome = failed_outcome(store, run);
            pointer.terminal_outcomes.push(outcome);
        }
        archive_overflow(store, CONN, &mut pointer, T).unwrap();
        let mut index = 2;
        while pointer.terminal_outcomes.len() < INLINE_TERMINAL_OUTCOMES_MAX {
            pointer
                .terminal_outcomes
                .push(failed_outcome(store, &format!("winner-{index}")));
            index += 1;
        }
        store.put_pointer(&pointer);
    }));
    finish_failed_run(
        &mut store,
        CONN,
        "run-a",
        "attempt",
        "owner",
        fence,
        now(),
        TerminalStatus::Failed,
        Some("execution_failed"),
        T,
    )
    .unwrap();
    let pointer = store.pointer();
    let chain = store.chain();
    assert_eq!(chain.len(), 2);
    // The retry's segment chains onto the winner's: the winner archived the
    // 130 oldest outcomes, two more than the loser's first attempt did.
    assert_eq!(chain[1].sequence, 1);
    assert_eq!(chain[1].terminal_outcomes.len(), 130);
    assert_eq!(chain[0].parent.as_ref().unwrap().sequence, 1);
    // The loser's first segment (sequence 1, no parent) is an orphan.
    let reachable: Vec<_> = std::iter::successors(pointer.archive_head.clone(), |head| {
        read_archive_segment(&mut store, CONN, head, T)
            .unwrap()
            .parent
    })
    .map(|head| head.path)
    .collect();
    let orphans: Vec<_> = store
        .segment_paths()
        .into_iter()
        .filter(|path| !reachable.contains(path))
        .collect();
    assert_eq!(orphans.len(), 1);
    assert!(orphans[0].contains("/pointer-archive/1-"));
    let orphan: ArchiveSegment = serde_json::from_slice(&store.objects[&orphans[0]].bytes).unwrap();
    assert_eq!(orphan.parent, None);
    assert_eq!(orphan.terminal_outcomes.len(), 129);
    assert_eq!(status(&mut store, "run-0"), TerminalStatus::Failed);
    assert_eq!(status(&mut store, "winner-0"), TerminalStatus::Failed);
    assert_eq!(status(&mut store, "run-a"), TerminalStatus::Failed);
}

#[path = "tests/history_bounds.rs"]
mod history_bounds;

#[test]
fn an_archived_repair_entry_keeps_its_repair_and_the_pointer_keeps_version_10() {
    let mut store = Store::default();
    let mut pointer = CommitPointer::empty();
    pointer.schema_version = crate::commit::POINTER_SCHEMA_VERSION_REPAIRS;
    pointer.repairs = Some(crate::commit::Repairs::new());
    for index in 0..=INLINE_HISTORY_MAX {
        let mut entry = history_entry(&format!("run-{index}"));
        if index == 0 {
            entry.repair_id = Some("r1".into());
        }
        pointer.history.push(entry);
    }
    archive_overflow(&mut store, CONN, &mut pointer, T).unwrap();
    assert!(pointer.archive_head.is_some());
    assert_eq!(
        pointer.schema_version,
        crate::commit::POINTER_SCHEMA_VERSION_REPAIRS
    );
    store.put_pointer(&pointer);
    // The oldest entry left the pointer; the chain still names its repair.
    assert!(pointer.history.iter().all(|entry| entry.run_id != "run-0"));
    let entries = find_committed_runs(&mut store, CONN, &pointer, "run-0", T).unwrap();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].repair_id.as_deref(), Some("r1"));
    assert!(decode_pointer(&store.pointer_bytes()).is_ok());
}
