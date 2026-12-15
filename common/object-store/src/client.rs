//! The object storage client port: every storage call the object store, the control store and the
//! secret rotation guard make, with the bucket (or container) named per call so one client serves many.
use runnel_core::{
    commit::{CasResult, CommitError, VersionedObject},
    execution::ExecutionError,
};
use std::time::Duration;

/// A listing, or a collection built on one, that failed, with how many objects the listing had
/// held by then. Only the count travels with the error: no object name, path or error text.
///
/// A client that cannot tell how far it got reports `0`, which is also what a failure before the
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

pub trait StorageClient: Send {
    /// The scheme a message prints before the bucket of this client's locations, such as `gs://`.
    fn location_scheme(&self) -> &'static str {
        ""
    }

    /// Read the current generation of a configuration object, bounded while streaming.
    fn read_latest_bounded(
        &mut self,
        _bucket: &str,
        _object: &str,
        _max_bytes: usize,
        _timeout: Duration,
    ) -> Result<Option<VersionedObject>, CommitError> {
        Err(CommitError::StoreFailure)
    }

    /// Confirm that the caller can create output objects in the bucket without
    /// writing a probe object.
    fn check_write_access(&mut self, bucket: &str, timeout: Duration)
    -> Result<(), ExecutionError>;

    fn put(
        &mut self,
        bucket: &str,
        object: &str,
        data: Vec<u8>,
        timeout: Duration,
    ) -> Result<u64, ExecutionError>;

    fn read_control(
        &mut self,
        bucket: &str,
        object: &str,
        timeout: Duration,
    ) -> Result<Option<VersionedObject>, CommitError>;

    fn compare_exchange_control(
        &mut self,
        bucket: &str,
        object: &str,
        expected_generation: Option<u64>,
        data: Vec<u8>,
        timeout: Duration,
    ) -> Result<CasResult, CommitError>;

    /// Verify the exact immutable output. Confirmed absence or mismatched metadata returns
    /// `InvalidPreparedOutput`; failures that leave its integrity unknown return `StoreFailure`.
    fn verify_output_control(
        &mut self,
        bucket: &str,
        object: &runnel_core::commit::ObjectRef,
        timeout: Duration,
    ) -> Result<(), CommitError>;

    fn output_verification_batch_size(&self) -> usize {
        1
    }

    fn verify_outputs_control(
        &mut self,
        bucket: &str,
        objects: &[runnel_core::commit::ObjectRef],
        timeout: Duration,
    ) -> Result<(), CommitError> {
        let started = std::time::Instant::now();
        for object in objects {
            let remaining = timeout
                .checked_sub(started.elapsed())
                .filter(|t| !t.is_zero())
                .ok_or(CommitError::StoreFailure)?;
            self.verify_output_control(bucket, object, remaining)?;
        }
        Ok(())
    }

    fn read_output_control(
        &mut self,
        _bucket: &str,
        _object: &runnel_core::commit::ObjectRef,
        _max_bytes: usize,
        _timeout: Duration,
    ) -> Result<Vec<u8>, CommitError> {
        Err(CommitError::StoreFailure)
    }

    /// Every object whose name starts with `prefix`, with its generation and last update.
    fn list_objects(
        &mut self,
        _bucket: &str,
        _prefix: &str,
        _timeout: Duration,
    ) -> Result<Vec<runnel_core::commit::StagedListing>, CommitError> {
        Err(CommitError::StoreFailure)
    }

    /// As [`Self::list_objects`], failing with `StagingLimitExceeded` instead of retaining more
    /// than `max_objects` listings. An adapter should stop paging at the limit; the default
    /// lists everything first, so it only checks the result.
    fn list_objects_limited(
        &mut self,
        bucket: &str,
        prefix: &str,
        max_objects: usize,
        timeout: Duration,
    ) -> Result<Vec<runnel_core::commit::StagedListing>, CommitError> {
        let listed = self.list_objects(bucket, prefix, timeout)?;
        if listed.len() > max_objects {
            return Err(CommitError::StagingLimitExceeded);
        }
        Ok(listed)
    }

    /// As [`Self::list_objects_limited`], and a failure carries how many objects the listing held
    /// before it. The default knows no count and reports `0`; a client that pages overrides it, so
    /// a maintenance pass can tell a listing that ran out its time from one that failed at once.
    fn list_objects_limited_counted(
        &mut self,
        bucket: &str,
        prefix: &str,
        max_objects: usize,
        timeout: Duration,
    ) -> Result<Vec<runnel_core::commit::StagedListing>, ListingFailure> {
        self.list_objects_limited(bucket, prefix, max_objects, timeout)
            .map_err(ListingFailure::from)
    }

    /// As [`Self::list_objects_limited`], with each object's size. An adapter that cannot report
    /// sizes fails with `StoreFailure`.
    fn list_sized_objects(
        &mut self,
        _bucket: &str,
        _prefix: &str,
        _max_objects: usize,
        _timeout: Duration,
    ) -> Result<Vec<runnel_core::commit::ListedObject>, CommitError> {
        Err(CommitError::StoreFailure)
    }

    /// The bytes of exactly `generation` of `object`, read in a stream that stops past
    /// `max_bytes` with `ViewMaterializationLimitExceeded`. `None` when that generation is no
    /// longer the object (deleted, or rewritten since it was listed).
    fn read_generation(
        &mut self,
        _bucket: &str,
        _object: &str,
        _generation: u64,
        _max_bytes: usize,
        _timeout: Duration,
    ) -> Result<Option<Vec<u8>>, CommitError> {
        Err(CommitError::StoreFailure)
    }

    /// Delete exactly this generation of `object` (a newer one, if any, stays). `false` when
    /// that generation is no longer the object (already deleted, or rewritten since).
    fn delete_generation(
        &mut self,
        _bucket: &str,
        _object: &str,
        _generation: u64,
        _timeout: Duration,
    ) -> Result<bool, CommitError> {
        Err(CommitError::StoreFailure)
    }

    /// Copy exactly `source_generation` of `source` to `destination` in the same bucket, inside the
    /// service (no bytes pass through the caller), only when `destination` does not exist yet.
    /// `Some(generation)` is the new object's generation; `None` means `destination` already
    /// existed and was left as it is. A source generation that is gone is `InvalidPreparedOutput`.
    fn copy_object_create_only(
        &mut self,
        _bucket: &str,
        _source: &str,
        _source_generation: u64,
        _destination: &str,
        _timeout: Duration,
    ) -> Result<Option<u64>, CommitError> {
        Err(CommitError::StoreFailure)
    }

    /// The generation of the object at `object` when it holds exactly `bytes` bytes with this
    /// SHA-256 (read in a stream, stopping past `bytes`), `None` when it is absent or differs.
    fn existing_object(
        &mut self,
        _bucket: &str,
        _object: &str,
        _bytes: u64,
        _sha256: &str,
        _timeout: Duration,
    ) -> Result<Option<u64>, CommitError> {
        Ok(None)
    }
}
