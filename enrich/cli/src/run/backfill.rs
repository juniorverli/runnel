//! Control port overlay for `runnel-enrich run --backfill`.
use std::time::Duration;

use runnel_core::destinations::DestinationStore;

/// Control port for `runnel-enrich run --backfill`: keeps the input connection's control records in an
/// in-memory overlay so its cursor is neither read nor moved, while routing output-table commits,
/// output verification, view reads and `flat_parts` cleanup to the real destination store.
pub(super) struct BackfillControl {
    pub(super) input_connection: String,
    pub(super) memory: crate::plan::Overlay,
    pub(super) real: DestinationStore,
}

impl BackfillControl {
    fn is_input_path(&self, path: &str) -> bool {
        [
            "connections/",
            "runs/",
            "commits/",
            "outcomes/",
            "maintenance/",
        ]
        .iter()
        .any(|root| {
            path.strip_prefix(root)
                .and_then(|rest| rest.strip_prefix(self.input_connection.as_str()))
                .is_some_and(|rest| rest.starts_with('/'))
        })
    }
}

impl runnel_core::commit::CommitControlPort for BackfillControl {
    fn object_namespace(&self) -> Option<&str> {
        self.real.object_namespace()
    }

    fn read(
        &mut self,
        path: &str,
        timeout: Duration,
    ) -> Result<Option<runnel_core::commit::VersionedObject>, runnel_core::commit::CommitError>
    {
        if self.is_input_path(path) {
            self.memory.read(path, timeout)
        } else {
            self.real.read(path, timeout)
        }
    }

    fn create_immutable(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<u64, runnel_core::commit::CommitError> {
        if self.is_input_path(path) {
            self.memory.create_immutable(path, bytes, timeout)
        } else {
            self.real.create_immutable(path, bytes, timeout)
        }
    }

    fn compare_and_swap(
        &mut self,
        path: &str,
        expected_generation: Option<u64>,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<runnel_core::commit::CasResult, runnel_core::commit::CommitError> {
        if self.is_input_path(path) {
            self.memory
                .compare_and_swap(path, expected_generation, bytes, timeout)
        } else {
            self.real
                .compare_and_swap(path, expected_generation, bytes, timeout)
        }
    }

    fn verify_output(
        &mut self,
        object: &runnel_core::commit::ObjectRef,
        timeout: Duration,
    ) -> Result<(), runnel_core::commit::CommitError> {
        self.real.verify_output(object, timeout)
    }

    fn output_verification_batch_size(&self) -> usize {
        self.real.output_verification_batch_size()
    }

    fn verify_outputs(
        &mut self,
        objects: &[runnel_core::commit::ObjectRef],
        timeout: Duration,
    ) -> Result<(), runnel_core::commit::CommitError> {
        self.real.verify_outputs(objects, timeout)
    }

    fn read_output(
        &mut self,
        object: &runnel_core::commit::ObjectRef,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<Vec<u8>, runnel_core::commit::CommitError> {
        self.real.read_output(object, max_bytes, timeout)
    }

    fn collects_objects(&self) -> bool {
        self.real.collects_objects()
    }

    fn list_objects(
        &mut self,
        prefix: &str,
        max_objects: usize,
        timeout: Duration,
    ) -> Result<Vec<runnel_core::commit::ListedObject>, runnel_core::commit::CommitError> {
        self.real.list_objects(prefix, max_objects, timeout)
    }

    fn delete_object_generation(
        &mut self,
        path: &str,
        generation: u64,
        timeout: Duration,
    ) -> Result<bool, runnel_core::commit::CommitError> {
        self.real
            .delete_object_generation(path, generation, timeout)
    }
}
