//! The store a destination's runtime opens for a tool that reads and writes beside a run: the
//! control records of a connection and the data objects of its outputs. A tool (`runnel-transform`, `runnel-enrich`)
//! asks the runtime of the connection's destination type for it ([`DestinationRuntime::open_store`])
//! and never builds a store of a provider itself, so every object store Runnel writes to serves the
//! tools, and a destination without an object store refuses them.
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};

use super::SecretSource;
use crate::commit::{
    CasResult, CommitControlPort, CommitError, ListedObject, ObjectRef, VersionedObject,
};
use crate::execution::{ExecutionError, FileSinkProvider, ObjectPort};

/// Whether opening may create the store.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StoreAccess {
    /// The store is created when the destination holds nothing yet (a local directory).
    Create,
    /// Nothing is created: a destination that holds nothing yet opens as `None`.
    ExistingOnly,
}

/// Why a runtime did not open a store.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StoreRefusal {
    /// The destination type has no object store a tool can use. The caller refuses with
    /// `RNL-DESTINATION-OPERATION-UNSUPPORTED`.
    Unsupported,
    /// The store could not be opened; the stable code of the run outcome that reports it.
    Failed(&'static str),
}

/// What a runtime needs to open the store of one destination.
pub struct StoreRequest<'a> {
    /// The bytes of the destination document, which holds the settings of the store (a region, an
    /// endpoint, an account).
    pub destination_bytes: &'a [u8],
    /// The bucket, container or directory that is the destination's namespace.
    pub bucket: &'a str,
    /// The destination prefix, whose hidden root holds the control records. Empty for the data
    /// objects, which are written by their full names.
    pub prefix: &'a str,
    pub access: StoreAccess,
    /// Builds a secret backend, for a store whose credentials are a secret.
    pub secrets: SecretSource<'a>,
}

/// The ports of a store a tool uses: the commit protocol's control records and the data objects.
pub trait StorePorts: CommitControlPort + ObjectPort + Send {}

impl<T: CommitControlPort + ObjectPort + Send> StorePorts for T {}

/// The opened store of one destination, behind its ports. It names no provider, so a tool holds
/// it without knowing which store it is.
pub struct DestinationStore {
    ports: Box<dyn StorePorts>,
    directory: Option<PathBuf>,
    /// False for the control store of a table destination, which holds no data object.
    objects: bool,
}

/// The control store of a destination that keeps its rows in tables: the commit protocol's
/// records, and no data object. A write of an object is refused.
struct ControlOnly<T>(T);

impl<T: CommitControlPort> CommitControlPort for ControlOnly<T> {
    fn object_namespace(&self) -> Option<&str> {
        self.0.object_namespace()
    }

    fn read(
        &mut self,
        path: &str,
        timeout: Duration,
    ) -> Result<Option<VersionedObject>, CommitError> {
        self.0.read(path, timeout)
    }

    fn create_immutable(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<u64, CommitError> {
        self.0.create_immutable(path, bytes, timeout)
    }

    fn compare_and_swap(
        &mut self,
        path: &str,
        expected_generation: Option<u64>,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<CasResult, CommitError> {
        self.0
            .compare_and_swap(path, expected_generation, bytes, timeout)
    }

    fn supervise_lease(
        &mut self,
        now: DateTime<Utc>,
        timeout: Duration,
    ) -> Result<Duration, CommitError> {
        self.0.supervise_lease(now, timeout)
    }

    fn verify_output(&mut self, object: &ObjectRef, timeout: Duration) -> Result<(), CommitError> {
        self.0.verify_output(object, timeout)
    }

    fn collects_objects(&self) -> bool {
        self.0.collects_objects()
    }

    fn list_objects(
        &mut self,
        prefix: &str,
        max_objects: usize,
        timeout: Duration,
    ) -> Result<Vec<ListedObject>, CommitError> {
        self.0.list_objects(prefix, max_objects, timeout)
    }

    fn delete_object_generation(
        &mut self,
        path: &str,
        generation: u64,
        timeout: Duration,
    ) -> Result<bool, CommitError> {
        self.0.delete_object_generation(path, generation, timeout)
    }

    fn output_verification_batch_size(&self) -> usize {
        self.0.output_verification_batch_size()
    }

    fn verify_outputs(
        &mut self,
        objects: &[ObjectRef],
        timeout: Duration,
    ) -> Result<(), CommitError> {
        self.0.verify_outputs(objects, timeout)
    }

    fn read_output(
        &mut self,
        object: &ObjectRef,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<Vec<u8>, CommitError> {
        self.0.read_output(object, max_bytes, timeout)
    }
}

impl<T> ObjectPort for ControlOnly<T> {
    fn put(
        &mut self,
        _path: &str,
        _data: Vec<u8>,
        _timeout: Duration,
    ) -> Result<u64, ExecutionError> {
        Err(ExecutionError::Unsupported)
    }
}

impl DestinationStore {
    /// A store behind its ports.
    #[must_use]
    pub fn new(ports: impl StorePorts + 'static) -> Self {
        Self {
            ports: Box::new(ports),
            directory: None,
            objects: true,
        }
    }

    /// The control store of a destination that keeps its rows in tables. A tool keeps its records
    /// in it and writes its rows through the destination's runtime, one run per table.
    #[must_use]
    pub fn control_only(control: impl CommitControlPort + 'static) -> Self {
        Self {
            ports: Box::new(ControlOnly(control)),
            directory: None,
            objects: false,
        }
    }

    /// Whether the store holds data objects. When it does not, the rows of the destination are
    /// written by its runtime.
    #[must_use]
    pub fn holds_objects(&self) -> bool {
        self.objects
    }

    /// Names the directory that holds this store, when it is one.
    #[must_use]
    pub fn in_directory(mut self, directory: PathBuf) -> Self {
        self.directory = Some(directory);
        self
    }

    /// The directory that holds this store, when it is a local one.
    #[must_use]
    pub fn directory(&self) -> Option<&Path> {
        self.directory.as_deref()
    }
}

impl CommitControlPort for DestinationStore {
    fn object_namespace(&self) -> Option<&str> {
        self.ports.object_namespace()
    }

    fn read(
        &mut self,
        path: &str,
        timeout: Duration,
    ) -> Result<Option<VersionedObject>, CommitError> {
        self.ports.read(path, timeout)
    }

    fn create_immutable(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<u64, CommitError> {
        self.ports.create_immutable(path, bytes, timeout)
    }

    fn compare_and_swap(
        &mut self,
        path: &str,
        expected_generation: Option<u64>,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<CasResult, CommitError> {
        self.ports
            .compare_and_swap(path, expected_generation, bytes, timeout)
    }

    fn supervise_lease(
        &mut self,
        now: DateTime<Utc>,
        timeout: Duration,
    ) -> Result<Duration, CommitError> {
        self.ports.supervise_lease(now, timeout)
    }

    fn verify_output(&mut self, object: &ObjectRef, timeout: Duration) -> Result<(), CommitError> {
        self.ports.verify_output(object, timeout)
    }

    fn collects_objects(&self) -> bool {
        self.ports.collects_objects()
    }

    fn list_objects(
        &mut self,
        prefix: &str,
        max_objects: usize,
        timeout: Duration,
    ) -> Result<Vec<ListedObject>, CommitError> {
        self.ports.list_objects(prefix, max_objects, timeout)
    }

    fn delete_object_generation(
        &mut self,
        path: &str,
        generation: u64,
        timeout: Duration,
    ) -> Result<bool, CommitError> {
        self.ports
            .delete_object_generation(path, generation, timeout)
    }

    fn output_verification_batch_size(&self) -> usize {
        self.ports.output_verification_batch_size()
    }

    fn verify_outputs(
        &mut self,
        objects: &[ObjectRef],
        timeout: Duration,
    ) -> Result<(), CommitError> {
        self.ports.verify_outputs(objects, timeout)
    }

    fn read_output(
        &mut self,
        object: &ObjectRef,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<Vec<u8>, CommitError> {
        self.ports.read_output(object, max_bytes, timeout)
    }
}

impl ObjectPort for DestinationStore {
    fn file_sinks(&self) -> Option<Arc<dyn FileSinkProvider>> {
        self.ports.file_sinks()
    }

    fn put(&mut self, path: &str, data: Vec<u8>, timeout: Duration) -> Result<u64, ExecutionError> {
        self.ports.put(path, data, timeout)
    }
}
