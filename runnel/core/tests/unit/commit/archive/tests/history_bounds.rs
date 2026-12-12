use super::*;
use crate::commit::{HistoryReadContext, HistoryReadFailure, audit_history};
use crate::execution::CancellationPort;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

struct Signal(Arc<AtomicBool>);
impl CancellationPort for Signal {
    fn is_cancelled(&self) -> bool {
        self.0.load(Ordering::SeqCst)
    }
}

struct Probe {
    inner: Store,
    signal: Arc<AtomicBool>,
    archive_timeouts: Vec<Duration>,
    delay: Duration,
    cancel_after: Option<usize>,
    writes: usize,
}
impl Probe {
    fn chain(count: u64) -> Self {
        let mut inner = Store::default();
        let mut parent = None;
        for sequence in 1..=count {
            let segment = ArchiveSegment {
                schema_version: ARCHIVE_SCHEMA_VERSION,
                connection_id: CONN.into(),
                sequence,
                parent,
                history: vec![history_entry(&format!("run-{sequence}"))],
                terminal_outcomes: vec![failed_outcome(&mut inner, &format!("run-{sequence}"))],
                state_reset_audits: Vec::new(),
            };
            let bytes = serde_json::to_vec(&segment).unwrap();
            let sha256 = hex::encode(sha2::Sha256::digest(&bytes));
            let path = archive_segment_path(CONN, sequence, &sha256);
            let generation = inner.create_immutable(&path, bytes.clone(), T).unwrap();
            parent = Some(ArchiveRef {
                path,
                generation,
                sha256,
                bytes: bytes.len() as u64,
                sequence,
            });
        }
        let mut pointer = CommitPointer::empty();
        pointer.archive_head = parent;
        if pointer.archive_head.is_some() {
            pointer.schema_version = POINTER_SCHEMA_VERSION_ARCHIVED;
        }
        inner.put_pointer(&pointer);
        Self {
            inner,
            signal: Arc::new(AtomicBool::new(false)),
            archive_timeouts: Vec::new(),
            delay: Duration::ZERO,
            cancel_after: None,
            writes: 0,
        }
    }
}
impl CommitControlPort for Probe {
    fn read(
        &mut self,
        path: &str,
        timeout: Duration,
    ) -> Result<Option<VersionedObject>, CommitError> {
        if path.contains("/pointer-archive/") {
            self.archive_timeouts.push(timeout);
            std::thread::sleep(self.delay);
            if self.cancel_after == Some(self.archive_timeouts.len()) {
                self.signal.store(true, Ordering::SeqCst);
            }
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

#[test]
fn history_deadline_rejects_even_a_matching_late_segment() {
    let mut probe = Probe::chain(3);
    let pointer = probe.inner.pointer();
    probe.delay = Duration::from_millis(150);
    let mut context = HistoryReadContext::new(Duration::from_millis(100), None);
    let error = find_run_terminal_outcome_with_history(
        &mut probe,
        CONN,
        &pointer,
        "run-3",
        T,
        &mut context,
    )
    .unwrap_err();
    let CommitError::HistoryRead(diagnostic) = error else {
        panic!("{error:?}")
    };
    assert_eq!(diagnostic.failure, HistoryReadFailure::DeadlineExceeded);
    assert_eq!(diagnostic.segment_sequence, Some(3));
    assert_eq!(diagnostic.segments_verified, 0);
    assert!(diagnostic.elapsed_ms >= 100);
    assert_eq!(probe.archive_timeouts.len(), 1);
    assert!(probe.archive_timeouts[0] <= Duration::from_millis(100));
    assert_eq!(probe.writes, 0);
}

#[test]
fn history_deadline_and_progress_are_shared_by_distinct_lookups() {
    let mut probe = Probe::chain(3);
    let pointer = probe.inner.pointer();
    probe.delay = Duration::from_millis(2);
    let mut context = HistoryReadContext::new(T, None);
    assert!(
        find_run_terminal_outcome_with_history(
            &mut probe,
            CONN,
            &pointer,
            "run-3",
            T,
            &mut context
        )
        .unwrap()
        .is_some()
    );
    assert!(
        find_run_terminal_outcome_with_history(
            &mut probe,
            CONN,
            &pointer,
            "run-1",
            T,
            &mut context
        )
        .unwrap()
        .is_some()
    );
    assert_eq!(context.segments_verified(), 4);
    assert_eq!(probe.archive_timeouts.len(), 4);
    assert!(
        probe
            .archive_timeouts
            .windows(2)
            .all(|pair| pair[1] < pair[0])
    );
    assert_eq!(probe.writes, 0);
}

#[test]
fn cancellation_after_final_archive_read_prevents_claim_and_all_writes() {
    let mut probe = Probe::chain(1);
    let signal = Signal(Arc::clone(&probe.signal));
    probe.cancel_after = Some(1);
    let before = probe.inner.objects.clone();
    let mut context = HistoryReadContext::new(T, Some(&signal));
    let error = crate::commit::claim_run_with_manifest_inputs_with_history(
        &mut probe,
        CONN,
        "fresh",
        "attempt",
        "owner",
        now(),
        policy(),
        T,
        inputs(&["items"]),
        &mut context,
    )
    .unwrap_err();
    let CommitError::HistoryRead(diagnostic) = error else {
        panic!("{error:?}")
    };
    assert_eq!(diagnostic.failure, HistoryReadFailure::Cancelled);
    assert_eq!(diagnostic.segment_sequence, Some(1));
    assert_eq!(probe.writes, 0);
    assert_eq!(probe.inner.objects, before);
}

#[test]
fn production_prior_lookup_uses_real_cancellation_during_archive_traversal() {
    let mut probe = Probe::chain(4);
    probe.cancel_after = Some(2);
    let signal = Signal(Arc::clone(&probe.signal));
    let mut context = HistoryReadContext::new(T, Some(&signal));
    let error =
        crate::commit::prior_terminal_with_history(&mut probe, CONN, "absent", now(), &mut context)
            .unwrap_err();
    let CommitError::HistoryRead(diagnostic) = error else {
        panic!("{error:?}")
    };
    assert_eq!(diagnostic.failure, HistoryReadFailure::Cancelled);
    assert_eq!(diagnostic.segment_sequence, Some(3));
    assert_eq!(diagnostic.segments_verified, 1);
    assert_eq!(probe.archive_timeouts.len(), 2);
    assert_eq!(probe.writes, 0);
}

#[test]
fn already_cancelled_claim_never_even_reads_the_pointer() {
    let mut probe = Probe::chain(2);
    probe.signal.store(true, Ordering::SeqCst);
    let signal = Signal(Arc::clone(&probe.signal));
    let mut context = HistoryReadContext::new(T, Some(&signal));
    let error = crate::commit::claim_run_with_manifest_inputs_with_history(
        &mut probe,
        CONN,
        "fresh",
        "attempt",
        "owner",
        now(),
        policy(),
        T,
        inputs(&["items"]),
        &mut context,
    )
    .unwrap_err();
    assert!(
        matches!(error, CommitError::HistoryRead(d) if d.failure == HistoryReadFailure::Cancelled && d.segment_sequence.is_none())
    );
    assert!(probe.archive_timeouts.is_empty());
    assert_eq!(probe.writes, 0);
}

#[test]
fn complete_history_audit_is_read_only_and_stops_at_first_invalid_link() {
    let mut probe = Probe::chain(3);
    let before = probe.inner.objects.clone();
    let report = audit_history(&mut probe, CONN, T, &mut HistoryReadContext::new(T, None))
        .unwrap()
        .unwrap();
    assert_eq!(report.segments_verified, 3);
    assert_eq!(report.head_sequence, Some(3));
    assert_eq!(report.history_entries, 3);
    assert_eq!(report.terminal_outcomes, 3);
    assert_eq!(probe.writes, 0);
    assert_eq!(probe.inner.objects, before);
    let second = probe.inner.chain()[0].parent.clone().unwrap();
    probe.inner.objects.remove(&second.path);
    probe.archive_timeouts.clear();
    let error =
        audit_history(&mut probe, CONN, T, &mut HistoryReadContext::new(T, None)).unwrap_err();
    let CommitError::HistoryRead(diagnostic) = error else {
        panic!("{error:?}")
    };
    assert_eq!(diagnostic.failure, HistoryReadFailure::InvalidSegment);
    assert_eq!(diagnostic.segment_sequence, Some(2));
    assert_eq!(diagnostic.segments_verified, 1);
    assert_eq!(probe.archive_timeouts.len(), 2);
    assert_eq!(probe.writes, 0);
}

#[test]
fn audit_diagnostics_never_include_untrusted_paths_or_record_bytes() {
    let mut probe = Probe::chain(1);
    let mut pointer = probe.inner.pointer();
    pointer.archive_head.as_mut().unwrap().path = "credentials/secret-token".into();
    probe.inner.put_pointer(&pointer);
    let error =
        audit_history(&mut probe, CONN, T, &mut HistoryReadContext::new(T, None)).unwrap_err();
    let CommitError::HistoryRead(diagnostic) = error else {
        panic!("{error:?}")
    };
    let json = serde_json::to_string(&diagnostic).unwrap();
    assert!(!json.contains("credentials"));
    assert!(!json.contains("secret-token"));
    assert_eq!(probe.archive_timeouts.len(), 0);
    assert_eq!(probe.writes, 0);
}

#[test]
fn history_audit_refuses_corrupt_bytes_and_changed_generations() {
    for change_generation in [false, true] {
        let mut probe = Probe::chain(3);
        let second = probe.inner.chain()[0].parent.clone().unwrap();
        let object = probe.inner.objects.get_mut(&second.path).unwrap();
        if change_generation {
            object.generation += 1;
        } else {
            object.bytes[0] ^= 1;
        }
        let error =
            audit_history(&mut probe, CONN, T, &mut HistoryReadContext::new(T, None)).unwrap_err();
        assert!(matches!(error, CommitError::HistoryRead(diagnostic)
            if diagnostic.failure == HistoryReadFailure::InvalidSegment
            && diagnostic.segment_sequence == Some(2)
            && diagnostic.segments_verified == 1));
        assert_eq!(probe.archive_timeouts.len(), 2);
        assert_eq!(probe.writes, 0);
    }
}

#[test]
fn nested_prior_manifest_and_checkpoint_lookups_share_the_same_progress() {
    let mut probe = Probe::chain(3);
    let mut context = HistoryReadContext::new(T, None);
    let prior =
        crate::commit::prior_terminal_with_history(&mut probe, CONN, "run-1", now(), &mut context)
            .unwrap();
    assert!(
        matches!(prior, Some(crate::commit::PriorRun::Terminal(manifest)) if manifest.run_id == "run-1")
    );
    // The initial lookup, manifest lookup and checkpoint search all visit 3 links.
    assert_eq!(context.segments_verified(), 9);
    assert_eq!(probe.archive_timeouts.len(), 9);
    assert_eq!(probe.writes, 1); // The existing deterministic manifest publication.
}

#[path = "history_bounds/effect_bounds.rs"]
mod effect_bounds;
