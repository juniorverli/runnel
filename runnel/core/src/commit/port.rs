//! The control-store port the commit protocol runs against, and its error.
use super::ObjectRef;
use chrono::{DateTime, Utc};

/// The most committed bytes one object may hold when a reader takes it whole. A reader passes it as
/// `max_bytes` to [`CommitControlPort::read_output`] and lowers it with its run's own limit.
pub const MAX_OBJECT_BYTES: usize = 64 * 1024 * 1024;

/// The most rows one committed object may decode to. A reader lowers it with its run's own limit.
pub const MAX_OBJECT_RECORDS: usize = 1_000_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CommitError {
    HistoryRead(super::HistoryReadDiagnostic),
    InvalidPointer,
    InvalidPreparedOutput,
    AppendIdentityMismatch,
    /// The schema drift policy refused a change of the stream's schema, key or cursor, in the
    /// class given. Nothing was written. The stream, field and types are noted by
    /// [`crate::schema_drift::note`].
    SchemaDriftRefused(crate::schema_drift::DriftClass),
    PointerTooLarge,
    /// The compatibility view reader would exceed its documented materialization bound.
    ViewMaterializationLimitExceeded,
    InvalidPipelineId,
    StoreFailure,
    /// Readback saw the generation targeted by the failed write still current.
    PointerWriteNotApplied,
    /// A pointer write may have landed, but its result could not be verified.
    OutcomeUnknown,
    ConcurrentModification,
    SingleStreamRequired,
    FullRefreshOnly,
    IncrementalRequiresAppend,
    CursorIdentityMismatch,
    CursorStateTooLarge,
    Cancelled,
    InvalidLeasePolicy,
    RenewalTooEarly,
    LeaseAlreadyHeld,
    RunAlreadyTerminal,
    LeaseExpired,
    FencedOwner,
    ManifestIntegrity,
    InvalidManifest,
    ProviderReconciliationRequired,
    /// Control state names a destination type or terminal-record prefix that
    /// is neither built in nor registered in this process. Nothing proceeds.
    UnregisteredDestination,
    /// Control state names a destination type or terminal-record prefix this
    /// build declared not compiled. Carries the safe message naming the Cargo
    /// feature that provides the destination. Nothing proceeds.
    AdapterNotCompiled(&'static str),
    /// One history, outcome, or audit entry is too large for any archive
    /// segment, so the pointer cannot shed it.
    ArchiveEntryTooLarge,
    /// A staging listing holds more objects than the operation may retain, so garbage
    /// collection cannot know what is unused and deletes nothing.
    StagingLimitExceeded,
    /// The pointer is at a version that predates the run index, so there is no index to collect.
    RunIndexUnavailable,
    /// A local store holds a write whose directory entry could not be confirmed on disk, and this
    /// read-only handle cannot recover it, so it returns no object. A writable run is needed.
    DurabilityUnconfirmed,
    /// The pipeline holds as many repairs as the pointer may carry; a repair is created only
    /// after an existing one is abandoned.
    RepairLimit,
    /// A new repair's range overlaps an open repair of the same stream.
    RepairOverlap,
    /// No repair of the pipeline has the ID.
    RepairNotFound,
    /// The repair's run holds the pipeline's lease.
    RepairRunning,
}

impl CommitError {
    /// The registered diagnostic code of this failure, with no value, path or provider text.
    pub fn code(&self) -> &'static str {
        use super::HistoryReadFailure;
        match self {
            Self::HistoryRead(diagnostic) => match diagnostic.failure {
                HistoryReadFailure::DeadlineExceeded => "RNL-COMMIT-HISTORY-READ-DEADLINE-EXCEEDED",
                HistoryReadFailure::Cancelled => "RNL-COMMIT-HISTORY-READ-CANCELLED",
                HistoryReadFailure::InvalidSegment => "RNL-COMMIT-HISTORY-READ-INVALID-SEGMENT",
                HistoryReadFailure::StorageFailed => "RNL-COMMIT-HISTORY-READ-STORAGE-FAILED",
                HistoryReadFailure::UnregisteredDestination => {
                    "RNL-COMMIT-HISTORY-READ-UNREGISTERED-DESTINATION"
                }
            },
            Self::AdapterNotCompiled(_) => "RNL-COMMIT-DESTINATION-NOT-COMPILED",
            Self::InvalidPointer => "RNL-COMMIT-INVALID-POINTER",
            Self::InvalidPreparedOutput => "RNL-COMMIT-INVALID-PREPARED-OUTPUT",
            Self::AppendIdentityMismatch => "RNL-COMMIT-APPEND-IDENTITY-MISMATCH",
            Self::SchemaDriftRefused(class) => class.code(),
            Self::PointerTooLarge => "RNL-COMMIT-POINTER-TOO-LARGE",
            Self::ViewMaterializationLimitExceeded => {
                "RNL-COMMIT-VIEW-MATERIALIZATION-LIMIT-EXCEEDED"
            }
            Self::InvalidPipelineId => "RNL-COMMIT-INVALID-PIPELINE-ID",
            Self::OutcomeUnknown => "RNL-COMMIT-OUTCOME-UNKNOWN",
            Self::StoreFailure | Self::PointerWriteNotApplied => "RNL-COMMIT-STORE-FAILURE",
            Self::ConcurrentModification => "RNL-COMMIT-CONCURRENT-MODIFICATION",
            Self::SingleStreamRequired => "RNL-COMMIT-SINGLE-STREAM-REQUIRED",
            Self::FullRefreshOnly => "RNL-COMMIT-FULL-REFRESH-ONLY",
            Self::IncrementalRequiresAppend => "RNL-COMMIT-INCREMENTAL-REQUIRES-APPEND",
            Self::CursorIdentityMismatch => "RNL-STATE-IDENTITY-MISMATCH",
            Self::CursorStateTooLarge => "RNL-COMMIT-CURSOR-STATE-TOO-LARGE",
            Self::Cancelled => "RNL-COMMIT-CANCELLED",
            Self::InvalidLeasePolicy => "RNL-COMMIT-INVALID-LEASE-POLICY",
            Self::RenewalTooEarly => "RNL-COMMIT-RENEWAL-TOO-EARLY",
            Self::LeaseAlreadyHeld => "RNL-COMMIT-LEASE-ALREADY-HELD",
            Self::RunAlreadyTerminal => "RNL-COMMIT-RUN-ALREADY-TERMINAL",
            Self::LeaseExpired => "RNL-COMMIT-LEASE-EXPIRED",
            Self::FencedOwner => "RNL-COMMIT-FENCED-OWNER",
            Self::ManifestIntegrity => "RNL-COMMIT-RUN-RECORD-INTEGRITY",
            Self::InvalidManifest => "RNL-COMMIT-RUN-RECORD-INVALID",
            Self::ProviderReconciliationRequired => "RNL-COMMIT-PROVIDER-RECONCILIATION-REQUIRED",
            Self::UnregisteredDestination => "RNL-COMMIT-UNREGISTERED-DESTINATION",
            Self::ArchiveEntryTooLarge => "RNL-COMMIT-ARCHIVE-ENTRY-TOO-LARGE",
            Self::StagingLimitExceeded => "RNL-COMMIT-STAGING-LIMIT-EXCEEDED",
            Self::RunIndexUnavailable => "RNL-COMMIT-RUN-INDEX-UNAVAILABLE",
            Self::DurabilityUnconfirmed => "RNL-COMMIT-DURABILITY-UNCONFIRMED",
            Self::RepairLimit => "RNL-REPAIR-LIMIT",
            Self::RepairOverlap => "RNL-REPAIR-OVERLAP",
            Self::RepairNotFound => "RNL-REPAIR-NOT-FOUND",
            Self::RepairRunning => "RNL-REPAIR-RUNNING",
        }
    }
}

impl std::fmt::Display for CommitError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.code())
    }
}

impl std::error::Error for CommitError {}

/// A listing, or a collection built on one, that failed, with how many objects the listing had
/// held by then. Only the count travels with the error: no object name, path or error text.
///
/// A caller that cannot tell how far it got reports `0`, which is also what a failure before the
/// first object reports.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ListingFailure {
    /// The error the listing, or the step after it, failed with.
    pub error: CommitError,
    /// Objects listed before the failure.
    pub listed_so_far: u64,
}

impl ListingFailure {
    pub fn new(error: CommitError, listed_so_far: u64) -> Self {
        Self {
            error,
            listed_so_far,
        }
    }
}

/// A failure that carries no count: nothing had been listed, or the caller does not know.
impl From<CommitError> for ListingFailure {
    fn from(error: CommitError) -> Self {
        Self::new(error, 0)
    }
}

/// One object of a prefix listing: where it is, which incarnation, when it was last written and
/// how large it is.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ListedObject {
    pub path: String,
    pub generation: u64,
    pub updated_at: DateTime<Utc>,
    pub bytes: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VersionedObject {
    pub bytes: Vec<u8>,
    pub generation: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CasResult {
    Written { generation: u64 },
    Conflict,
}

/// Port for immutable records and the mutable visibility pointer.
/// Generations are nonzero numeric incarnation identities, durable across
/// handles and process restarts. A stale generation must never match a later
/// incarnation, even when its bytes are identical.
/// `expected_generation: None` means create only; `Some` matches the exact
/// current incarnation. The historical numeric representation is persisted.
pub trait CommitControlPort: Send {
    /// Canonical immutable namespace of separately composed data storage.
    /// A bound pointer may be claimed only through a store with the same scope.
    /// Adapters without a namespace remain unbound; wrappers forward the underlying value.
    fn object_namespace(&self) -> Option<&str> {
        None
    }

    /// Layout-aware stores must refuse a pointer found only in a retired layout. An absent
    /// pointer permits the lease protocol to initialize a pipeline.
    fn read(
        &mut self,
        path: &str,
        timeout: std::time::Duration,
    ) -> Result<Option<VersionedObject>, CommitError>;
    fn create_immutable(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        timeout: std::time::Duration,
    ) -> Result<u64, CommitError>;
    fn compare_and_swap(
        &mut self,
        path: &str,
        expected_generation: Option<u64>,
        bytes: Vec<u8>,
        timeout: std::time::Duration,
    ) -> Result<CasResult, CommitError>;

    /// Renew or supervise the active run lease before a destination effect,
    /// and bound its timeout so the effect cannot cross the renewal boundary.
    /// Stores without a run lease may keep the default implementation.
    fn supervise_lease(
        &mut self,
        _now: DateTime<Utc>,
        timeout: std::time::Duration,
    ) -> Result<std::time::Duration, CommitError> {
        Ok(timeout)
    }

    /// How long the run lease this store supervises still lasts from `now`, `None` for a store
    /// without a run lease. The commit's writes share it as one deadline.
    fn lease_remaining(&self, _now: DateTime<Utc>) -> Option<std::time::Duration> {
        None
    }

    /// Verify an immutable output object against its exact generation and digest.
    /// A separate data store must resolve any durable incarnation binding and
    /// read that exact version, including after the current key changes.
    /// Control-store adapters override this with a bounded streaming read.
    fn verify_output(
        &mut self,
        _object: &ObjectRef,
        _timeout: std::time::Duration,
    ) -> Result<(), CommitError> {
        Err(CommitError::StoreFailure)
    }

    /// Maximum number of immutable outputs this store can verify together.
    /// Adapters must keep batches bounded and verify every exact generation.
    fn output_verification_batch_size(&self) -> usize {
        1
    }

    /// Verify an entire batch before publication. The default verifies the objects
    /// sequentially and shares one deadline across every object.
    fn verify_outputs(
        &mut self,
        objects: &[ObjectRef],
        timeout: std::time::Duration,
    ) -> Result<(), CommitError> {
        let started = std::time::Instant::now();
        for object in objects {
            let remaining = timeout
                .checked_sub(started.elapsed())
                .filter(|t| !t.is_zero())
                .ok_or(CommitError::StoreFailure)?;
            self.verify_output(object, remaining)?;
        }
        Ok(())
    }

    /// Whether this store can list objects by prefix and delete one exact generation
    /// ([`Self::list_objects`], [`Self::delete_object_generation`]). Garbage collection of
    /// control objects (the run index) only runs against a store that says so; the default
    /// does not, and a store that cannot report when an object was written must not.
    fn collects_objects(&self) -> bool {
        false
    }

    /// Every object whose name starts with `prefix`, with its generation and the time it was last
    /// written. Fails with `StagingLimitExceeded` rather than return more than `max_objects`.
    /// A store that does not list objects fails with `StoreFailure`.
    fn list_objects(
        &mut self,
        _prefix: &str,
        _max_objects: usize,
        _timeout: std::time::Duration,
    ) -> Result<Vec<ListedObject>, CommitError> {
        Err(CommitError::StoreFailure)
    }

    /// Delete exactly this generation of `path`: a newer incarnation stays. `false` when that
    /// generation is no longer the object (already deleted, or rewritten since). Generation zero
    /// never means "latest".
    fn delete_object_generation(
        &mut self,
        _path: &str,
        _generation: u64,
        _timeout: std::time::Duration,
    ) -> Result<bool, CommitError> {
        Err(CommitError::StoreFailure)
    }

    /// Read the exact immutable output generation after validating its ref.
    /// Adapters must enforce `max_bytes` while streaming, before buffering.
    fn read_output(
        &mut self,
        _object: &ObjectRef,
        _max_bytes: usize,
        _timeout: std::time::Duration,
    ) -> Result<Vec<u8>, CommitError> {
        Err(CommitError::StoreFailure)
    }
}

/// A control store a destination hands out by its trait (`DestinationRuntime::open_control`): every
/// method, the defaulted ones included, goes to the store inside, so it keeps its listing, deletion
/// and verification support.
impl CommitControlPort for Box<dyn CommitControlPort> {
    fn object_namespace(&self) -> Option<&str> {
        (**self).object_namespace()
    }

    fn read(
        &mut self,
        path: &str,
        timeout: std::time::Duration,
    ) -> Result<Option<VersionedObject>, CommitError> {
        (**self).read(path, timeout)
    }

    fn create_immutable(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        timeout: std::time::Duration,
    ) -> Result<u64, CommitError> {
        (**self).create_immutable(path, bytes, timeout)
    }

    fn compare_and_swap(
        &mut self,
        path: &str,
        expected_generation: Option<u64>,
        bytes: Vec<u8>,
        timeout: std::time::Duration,
    ) -> Result<CasResult, CommitError> {
        (**self).compare_and_swap(path, expected_generation, bytes, timeout)
    }

    fn supervise_lease(
        &mut self,
        now: DateTime<Utc>,
        timeout: std::time::Duration,
    ) -> Result<std::time::Duration, CommitError> {
        (**self).supervise_lease(now, timeout)
    }

    fn lease_remaining(&self, now: DateTime<Utc>) -> Option<std::time::Duration> {
        (**self).lease_remaining(now)
    }

    fn verify_output(
        &mut self,
        object: &ObjectRef,
        timeout: std::time::Duration,
    ) -> Result<(), CommitError> {
        (**self).verify_output(object, timeout)
    }

    fn output_verification_batch_size(&self) -> usize {
        (**self).output_verification_batch_size()
    }

    fn verify_outputs(
        &mut self,
        objects: &[ObjectRef],
        timeout: std::time::Duration,
    ) -> Result<(), CommitError> {
        (**self).verify_outputs(objects, timeout)
    }

    fn collects_objects(&self) -> bool {
        (**self).collects_objects()
    }

    fn list_objects(
        &mut self,
        prefix: &str,
        max_objects: usize,
        timeout: std::time::Duration,
    ) -> Result<Vec<ListedObject>, CommitError> {
        (**self).list_objects(prefix, max_objects, timeout)
    }

    fn delete_object_generation(
        &mut self,
        path: &str,
        generation: u64,
        timeout: std::time::Duration,
    ) -> Result<bool, CommitError> {
        (**self).delete_object_generation(path, generation, timeout)
    }

    fn read_output(
        &mut self,
        object: &ObjectRef,
        max_bytes: usize,
        timeout: std::time::Duration,
    ) -> Result<Vec<u8>, CommitError> {
        (**self).read_output(object, max_bytes, timeout)
    }
}

/// A control store whose every call ends by one instant, fixed when it is built. The timeout of a
/// call is the smaller of what it asked for and what is left, and a call made with nothing left
/// fails with `LeaseExpired` without reaching the store. It makes the several calls of one step
/// (a renewal, the writes of a commit) share one deadline instead of each taking its own timeout.
pub struct UntilDeadline<'a, S: ?Sized> {
    store: &'a mut S,
    deadline: Option<std::time::Instant>,
}

impl<'a, S: ?Sized> UntilDeadline<'a, S> {
    /// `store`, ending `remaining` from now. A time the clock cannot hold is spent already.
    pub fn within(store: &'a mut S, remaining: std::time::Duration) -> Self {
        let now = std::time::Instant::now();
        Self {
            store,
            deadline: Some(now.checked_add(remaining).unwrap_or(now)),
        }
    }

    /// `store`, ending `remaining` from now, or with no bound when `remaining` is `None`.
    pub fn within_or_unbounded(store: &'a mut S, remaining: Option<std::time::Duration>) -> Self {
        match remaining {
            Some(remaining) => Self::within(store, remaining),
            None => Self {
                store,
                deadline: None,
            },
        }
    }

    fn timeout(&self, requested: std::time::Duration) -> Result<std::time::Duration, CommitError> {
        match self.deadline {
            None => Ok(requested),
            Some(deadline) => {
                let left = deadline.saturating_duration_since(std::time::Instant::now());
                Some(left.min(requested))
                    .filter(|timeout| !timeout.is_zero())
                    .ok_or(CommitError::LeaseExpired)
            }
        }
    }
}

impl<S: CommitControlPort + ?Sized> CommitControlPort for UntilDeadline<'_, S> {
    fn object_namespace(&self) -> Option<&str> {
        self.store.object_namespace()
    }

    fn read(
        &mut self,
        path: &str,
        timeout: std::time::Duration,
    ) -> Result<Option<VersionedObject>, CommitError> {
        let timeout = self.timeout(timeout)?;
        self.store.read(path, timeout)
    }

    fn create_immutable(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        timeout: std::time::Duration,
    ) -> Result<u64, CommitError> {
        let timeout = self.timeout(timeout)?;
        self.store.create_immutable(path, bytes, timeout)
    }

    fn compare_and_swap(
        &mut self,
        path: &str,
        expected_generation: Option<u64>,
        bytes: Vec<u8>,
        timeout: std::time::Duration,
    ) -> Result<CasResult, CommitError> {
        let timeout = self.timeout(timeout)?;
        self.store
            .compare_and_swap(path, expected_generation, bytes, timeout)
    }

    fn lease_remaining(&self, now: DateTime<Utc>) -> Option<std::time::Duration> {
        self.store.lease_remaining(now)
    }

    fn supervise_lease(
        &mut self,
        now: DateTime<Utc>,
        timeout: std::time::Duration,
    ) -> Result<std::time::Duration, CommitError> {
        let timeout = self.timeout(timeout)?;
        self.store.supervise_lease(now, timeout)
    }

    fn verify_output(
        &mut self,
        object: &ObjectRef,
        timeout: std::time::Duration,
    ) -> Result<(), CommitError> {
        let timeout = self.timeout(timeout)?;
        self.store.verify_output(object, timeout)
    }

    fn output_verification_batch_size(&self) -> usize {
        self.store.output_verification_batch_size()
    }

    fn verify_outputs(
        &mut self,
        objects: &[ObjectRef],
        timeout: std::time::Duration,
    ) -> Result<(), CommitError> {
        let timeout = self.timeout(timeout)?;
        self.store.verify_outputs(objects, timeout)
    }

    fn collects_objects(&self) -> bool {
        self.store.collects_objects()
    }

    fn list_objects(
        &mut self,
        prefix: &str,
        max_objects: usize,
        timeout: std::time::Duration,
    ) -> Result<Vec<ListedObject>, CommitError> {
        let timeout = self.timeout(timeout)?;
        self.store.list_objects(prefix, max_objects, timeout)
    }

    fn delete_object_generation(
        &mut self,
        path: &str,
        generation: u64,
        timeout: std::time::Duration,
    ) -> Result<bool, CommitError> {
        let timeout = self.timeout(timeout)?;
        self.store
            .delete_object_generation(path, generation, timeout)
    }

    fn read_output(
        &mut self,
        object: &ObjectRef,
        max_bytes: usize,
        timeout: std::time::Duration,
    ) -> Result<Vec<u8>, CommitError> {
        let timeout = self.timeout(timeout)?;
        self.store.read_output(object, max_bytes, timeout)
    }
}
