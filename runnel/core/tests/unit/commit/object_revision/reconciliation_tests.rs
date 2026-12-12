//! Actual failed-run CAS reconciliation, including a second conflicting reply.
use super::*;
use crate::commit::{
    CasResult, CommitPointer, LeasePolicy, MemoryStore, TerminalStatus,
    claim_run_with_manifest_inputs, decode_pointer, finish_failed_run, test_manifest_inputs,
};

const NAMESPACE: &str = "https://fixture.invalid/bucket";
const PATH: &str = "connections/reconcile/commit-pointer.json";
const TIMEOUT: Duration = Duration::from_secs(2);

#[derive(Clone, Copy)]
enum Fault {
    Valid,
    Namespace,
    Schema,
    ZeroGeneration,
    Oversize,
}

struct Authority {
    inner: MemoryStore,
    writes: usize,
    final_at: usize,
    fault: Fault,
}
impl CommitControlPort for Authority {
    fn object_namespace(&self) -> Option<&str> {
        Some(NAMESPACE)
    }
    fn read(
        &mut self,
        path: &str,
        timeout: Duration,
    ) -> Result<Option<VersionedObject>, CommitError> {
        self.inner.read(path, timeout)
    }
    fn create_immutable(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<u64, CommitError> {
        self.inner.create_immutable(path, bytes, timeout)
    }
    fn compare_and_swap(
        &mut self,
        path: &str,
        expected: Option<u64>,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<CasResult, CommitError> {
        assert_eq!(path, PATH);
        self.writes += 1;
        if self.writes < self.final_at {
            // A concurrent valid lease renewal forces the finish path to rebase
            // its terminal decision and attempt the second CAS.
            let current = self.inner.objects[PATH].clone();
            let mut pointer = decode_pointer(&current.bytes)?;
            pointer.active_run.as_mut().unwrap().lease_deadline += chrono::Duration::seconds(1);
            self.inner.compare_and_swap(
                path,
                Some(current.generation),
                serde_json::to_vec(&pointer).unwrap(),
                timeout,
            )?;
            return Ok(CasResult::Conflict);
        }
        assert_eq!(
            self.writes, self.final_at,
            "fixture must reach the selected reconciliation once"
        );
        let mut pointer: CommitPointer = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(pointer.terminal_outcomes.len(), 1);
        assert!(pointer.active_run.is_none());
        match self.fault {
            Fault::Namespace => {
                pointer.object_namespace = Some("https://another.invalid/bucket".into())
            }
            Fault::Schema => pointer.schema_version = 0,
            _ => {}
        }
        self.inner.compare_and_swap(
            path,
            expected,
            serde_json::to_vec(&pointer).unwrap(),
            timeout,
        )?;
        let stored = self.inner.objects.get_mut(PATH).unwrap();
        match self.fault {
            Fault::ZeroGeneration => stored.generation = 0,
            Fault::Oversize => stored
                .bytes
                .resize(crate::commit::MAX_POINTER_BYTES + 1, b' '),
            _ => {}
        }
        // The caller cannot infer success from this deliberately lost reply.
        Err(CommitError::StoreFailure)
    }
}

#[test]
fn every_failed_finish_reconciliation_validates_actual_pointer_authority() {
    let now = chrono::DateTime::from_timestamp(1_700_000_000, 0).unwrap();
    for final_at in [1, 2] {
        for fault in [
            Fault::Valid,
            Fault::Namespace,
            Fault::Schema,
            Fault::ZeroGeneration,
            Fault::Oversize,
        ] {
            let mut inner = MemoryStore::default();
            ensure_object_namespace(&mut inner, "reconcile", NAMESPACE, TIMEOUT).unwrap();
            // Establish the run using the real scoped claim path, before arming
            // the finish-specific reply faults.
            struct Claim<'a>(&'a mut MemoryStore);
            impl CommitControlPort for Claim<'_> {
                fn object_namespace(&self) -> Option<&str> {
                    Some(NAMESPACE)
                }
                fn read(
                    &mut self,
                    p: &str,
                    t: Duration,
                ) -> Result<Option<VersionedObject>, CommitError> {
                    self.0.read(p, t)
                }
                fn create_immutable(
                    &mut self,
                    p: &str,
                    b: Vec<u8>,
                    t: Duration,
                ) -> Result<u64, CommitError> {
                    self.0.create_immutable(p, b, t)
                }
                fn compare_and_swap(
                    &mut self,
                    p: &str,
                    e: Option<u64>,
                    b: Vec<u8>,
                    t: Duration,
                ) -> Result<CasResult, CommitError> {
                    self.0.compare_and_swap(p, e, b, t)
                }
            }
            let policy = LeasePolicy::new(
                Duration::from_secs(90),
                Duration::from_secs(10),
                Duration::from_secs(2),
                Duration::from_secs(300),
                Duration::from_secs(10),
            )
            .unwrap();
            let (_, fence) = claim_run_with_manifest_inputs(
                &mut Claim(&mut inner),
                "reconcile",
                "run",
                "attempt",
                "owner",
                now,
                policy,
                TIMEOUT,
                test_manifest_inputs(vec!["items".into()]),
            )
            .unwrap();
            let mut store = Authority {
                inner,
                writes: 0,
                final_at,
                fault,
            };
            let result = finish_failed_run(
                &mut store,
                "reconcile",
                "run",
                "attempt",
                "owner",
                fence,
                now,
                TerminalStatus::Failed,
                Some("execution_failed"),
                TIMEOUT,
            );
            assert_eq!(store.writes, final_at);
            match fault {
                Fault::Valid => assert!(result.is_ok_and(|generation| generation > 0)),
                Fault::Namespace => assert_eq!(result, Err(CommitError::ManifestIntegrity)),
                _ => assert_eq!(result, Err(CommitError::InvalidPointer)),
            }
            assert_eq!(
                store.inner.create_calls, 1,
                "one real terminal record; no repeated mutation after bad authority"
            );
        }
    }
}
