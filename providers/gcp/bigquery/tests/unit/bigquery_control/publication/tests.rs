use super::*;
use runnel_core::commit::{CasResult, ManifestInputs, VersionedObject};

/// Serves one fixed object at `read` and refuses every write.
struct FixedObject(VersionedObject);

impl CommitControlPort for FixedObject {
    fn read(
        &mut self,
        _: &str,
        _: std::time::Duration,
    ) -> Result<Option<VersionedObject>, CommitError> {
        Ok(Some(self.0.clone()))
    }

    fn create_immutable(
        &mut self,
        _: &str,
        _: Vec<u8>,
        _: std::time::Duration,
    ) -> Result<u64, CommitError> {
        Err(CommitError::StoreFailure)
    }

    fn compare_and_swap(
        &mut self,
        _: &str,
        _: Option<u64>,
        _: Vec<u8>,
        _: std::time::Duration,
    ) -> Result<CasResult, CommitError> {
        Err(CommitError::StoreFailure)
    }
}

#[test]
fn recovery_read_refuses_a_zero_generation_pointer() {
    let mut store = FixedObject(VersionedObject {
        bytes: serde_json::to_vec(&CommitPointer::empty()).unwrap(),
        generation: 0,
    });
    let active = ActiveRun {
        repair_id: None,
        source_schema_observations: Default::default(),
        run_id: "run-1".into(),
        attempt_id: "attempt-1".into(),
        owner: "owner-1".into(),
        fence: 1,
        lease_deadline: Utc::now(),
        created_at: None,
        manifest_inputs: ManifestInputs::default(),
        cursor_boundaries: Default::default(),
        resolved_secret_versions: Default::default(),
    };
    let expired = ExpiredRun {
        pointer_generation: 1,
        active: &active,
    };
    let result = BigQueryTerminalRecords.recover_expired(
        &mut store,
        "conn-1",
        &expired,
        Utc::now(),
        std::time::Duration::from_secs(5),
    );
    assert_eq!(result.err(), Some(CommitError::InvalidPointer));
}
