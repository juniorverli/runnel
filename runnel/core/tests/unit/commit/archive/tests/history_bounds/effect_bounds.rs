use super::*;

#[derive(Clone, Copy)]
enum Stop {
    Cas(usize),
    PointerReadAfterCas(usize),
    ManifestCreate,
    ManifestRead,
    ManifestReadAfterCas,
    PointerRead,
}
#[derive(Clone, Copy)]
enum Cas {
    Normal,
    LostWritten,
    LostUnwritten,
    ConflictWritten,
}
struct Effects {
    probe: Probe,
    stop: Option<Stop>,
    delay_stop: bool,
    cas_modes: Vec<Cas>,
    cas_calls: usize,
    pointer_reads: usize,
    fail_terminal: bool,
}
impl Effects {
    fn new(segments: u64) -> Self {
        Self {
            probe: Probe::chain(segments),
            stop: None,
            delay_stop: false,
            cas_modes: Vec::new(),
            cas_calls: 0,
            pointer_reads: 0,
            fail_terminal: false,
        }
    }
    fn stop(&mut self) {
        self.stop = None;
        if self.delay_stop {
            std::thread::sleep(Duration::from_millis(150));
        } else {
            self.probe.signal.store(true, Ordering::SeqCst);
        }
    }
}
impl CommitControlPort for Effects {
    fn read(
        &mut self,
        path: &str,
        timeout: Duration,
    ) -> Result<Option<VersionedObject>, CommitError> {
        if path == POINTER {
            self.pointer_reads += 1;
        }
        if self.fail_terminal && path.starts_with("outcomes/") {
            return Err(CommitError::StoreFailure);
        }
        let result = self.probe.read(path, timeout);
        let stop = match self.stop {
            Some(Stop::PointerReadAfterCas(count)) => path == POINTER && self.cas_calls == count,
            Some(Stop::PointerRead) => path == POINTER,
            Some(Stop::ManifestRead) => path.starts_with("runs/"),
            Some(Stop::ManifestReadAfterCas) => path.starts_with("runs/") && self.cas_calls > 0,
            _ => false,
        };
        if stop {
            self.stop();
        }
        result
    }
    fn create_immutable(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<u64, CommitError> {
        let result = self.probe.create_immutable(path, bytes, timeout);
        if matches!(self.stop, Some(Stop::ManifestCreate)) && path.starts_with("runs/") {
            self.stop();
        }
        result
    }
    fn compare_and_swap(
        &mut self,
        path: &str,
        generation: Option<u64>,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<CasResult, CommitError> {
        self.cas_calls += 1;
        let mode = self
            .cas_modes
            .get(self.cas_calls - 1)
            .copied()
            .unwrap_or(Cas::Normal);
        let result = match mode {
            Cas::LostUnwritten => Err(CommitError::StoreFailure),
            Cas::Normal => self
                .probe
                .compare_and_swap(path, generation, bytes, timeout),
            Cas::LostWritten | Cas::ConflictWritten => {
                self.probe
                    .compare_and_swap(path, generation, bytes, timeout)?;
                if matches!(mode, Cas::LostWritten) {
                    Err(CommitError::StoreFailure)
                } else {
                    Ok(CasResult::Conflict)
                }
            }
        };
        if matches!(self.stop, Some(Stop::Cas(count)) if count == self.cas_calls) {
            self.stop();
        }
        result
    }
}

fn assert_stop(error: CommitError, delayed: bool) {
    assert!(
        matches!(error, CommitError::HistoryRead(d)
        if d.failure == if delayed { HistoryReadFailure::DeadlineExceeded } else { HistoryReadFailure::Cancelled }),
        "{error:?}"
    );
}

#[test]
fn claim_checks_final_cas_and_every_ambiguous_reconciliation_read() {
    let cases = [
        (Stop::Cas(1), vec![Cas::Normal], 1),
        (Stop::PointerReadAfterCas(1), vec![Cas::LostWritten], 1),
        (Stop::Cas(2), vec![Cas::LostUnwritten, Cas::Normal], 2),
        (
            Stop::PointerReadAfterCas(2),
            vec![Cas::LostUnwritten, Cas::LostWritten],
            2,
        ),
    ];
    for delayed in [false, true] {
        for (stop, modes, calls) in &cases {
            let mut store = Effects::new(0);
            store.stop = Some(*stop);
            store.delay_stop = delayed;
            store.cas_modes = modes.clone();
            let signal = Signal(Arc::clone(&store.probe.signal));
            let mut history = HistoryReadContext::new(Duration::from_millis(100), Some(&signal));
            let error = crate::commit::claim_run_with_manifest_inputs_with_history(
                &mut store,
                CONN,
                "fresh",
                "attempt",
                "owner",
                now(),
                policy(),
                T,
                inputs(&["items"]),
                &mut history,
            )
            .unwrap_err();
            assert_stop(error, delayed);
            assert_eq!(store.cas_calls, *calls);
            assert_eq!(
                store.probe.inner.pointer().active_run.unwrap().run_id,
                "fresh"
            );
        }
    }
}

#[test]
fn claim_keeps_ambiguous_write_reconciliation_and_fencing_without_a_stop() {
    for modes in [
        vec![Cas::LostWritten],
        vec![Cas::LostUnwritten, Cas::LostWritten],
    ] {
        let mut store = Effects::new(0);
        store.cas_modes = modes;
        let mut history = HistoryReadContext::new(T, None);
        let (generation, fence) = crate::commit::claim_run_with_manifest_inputs_with_history(
            &mut store,
            CONN,
            "fresh",
            "attempt",
            "owner",
            now(),
            policy(),
            T,
            inputs(&["items"]),
            &mut history,
        )
        .unwrap();
        let current = &store.probe.inner.objects[POINTER];
        let pointer = store.probe.inner.pointer();
        assert_eq!(generation, current.generation);
        assert_eq!(fence, pointer.fencing_epoch);
        assert_eq!(pointer.active_run.unwrap().fence, fence);
    }
}

#[test]
fn materialize_checks_create_reconciliation_cas_and_conflict_read_results() {
    for delayed in [false, true] {
        for case in 0..4 {
            let mut store = Effects::new(1);
            let manifest = read_run_manifest(&mut store.probe.inner, CONN, "run-1", T).unwrap();
            let path = "runs/conn/run-1.json";
            if case > 0 {
                let mut previous = manifest.clone();
                if case > 1 {
                    previous.ended_by_expiry = true;
                    previous.attempt_id = "older-attempt".into();
                }
                store
                    .probe
                    .inner
                    .create_immutable(path, serde_json::to_vec(&previous).unwrap(), T)
                    .unwrap();
            }
            store.stop = Some(match case {
                0 => Stop::ManifestCreate,
                1 => Stop::ManifestRead,
                2 => Stop::Cas(1),
                _ => Stop::ManifestReadAfterCas,
            });
            if case == 3 {
                store.cas_modes = vec![Cas::ConflictWritten];
            }
            store.delay_stop = delayed;
            let signal = Signal(Arc::clone(&store.probe.signal));
            let mut history = HistoryReadContext::new(Duration::from_millis(100), Some(&signal));
            let error = crate::commit::materialize_run_manifest_with_history(
                &mut store,
                CONN,
                "run-1",
                T,
                &mut history,
            )
            .unwrap_err();
            assert_stop(error, delayed);
            assert_eq!(store.cas_calls, usize::from(case > 1));
        }
    }
}

#[test]
fn missing_pointer_reads_cannot_return_late_status_or_recovery_absence() {
    for delayed in [false, true] {
        for recovery in [false, true] {
            let mut store = Effects::new(0);
            store.probe.inner.objects.clear();
            store.stop = Some(Stop::PointerRead);
            store.delay_stop = delayed;
            let signal = Signal(Arc::clone(&store.probe.signal));
            let mut history = HistoryReadContext::new(Duration::from_millis(100), Some(&signal));
            let error = if recovery {
                crate::commit::recover_expired_run_with_history(
                    &mut store,
                    CONN,
                    now(),
                    T,
                    &mut history,
                )
                .unwrap_err()
            } else {
                crate::commit::inspect_run_status_with_history(
                    &mut store,
                    CONN,
                    "run-1",
                    T,
                    &mut history,
                )
                .unwrap_err()
            };
            assert_stop(error, delayed);
            assert_eq!(store.probe.writes, 0);
        }
    }
}

#[test]
fn storage_failure_after_verified_segments_keeps_progress_and_legacy_errors() {
    let mut store = Effects::new(3);
    store.fail_terminal = true;
    let mut history = HistoryReadContext::new(T, None);
    let error =
        crate::commit::read_run_manifest_with_history(&mut store, CONN, "run-1", T, &mut history)
            .unwrap_err();
    assert!(
        matches!(error, CommitError::HistoryRead(d) if d.failure == HistoryReadFailure::StorageFailed && d.segments_verified == 3 && d.segment_sequence == Some(1))
    );
    assert_eq!(
        crate::commit::read_run_manifest(&mut store, CONN, "run-1", T),
        Err(CommitError::StoreFailure)
    );
}
