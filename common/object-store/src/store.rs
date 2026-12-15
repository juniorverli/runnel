//! The object store: the control store and the output object store over a [`StorageClient`].
//! Every object destination shares it; a provider supplies only the client.
use crate::client::{ListingFailure, StorageClient};
use runnel_core::{
    commit::hidden_area::{control_object_name, hidden_root, logical_control_path},
    commit::{CasResult, CommitControlPort, CommitError, VersionedObject},
    execution::{ExecutionError, ObjectPort},
};
use std::time::Duration;

/// What a staging collection found and, when it deleted, what became of each object.
#[derive(Debug, Default)]
pub struct StagingGarbage {
    /// Objects the listing of the pipeline's staging prefix held.
    pub listed: u64,
    /// Unreferenced objects, when nothing was deleted.
    pub found: Vec<runnel_core::commit::StagedListing>,
    pub deleted: Vec<runnel_core::commit::StagedListing>,
    /// Already gone, or rewritten since it was listed.
    pub skipped: Vec<runnel_core::commit::StagedListing>,
    pub failed: Vec<runnel_core::commit::StagedListing>,
    /// Unreferenced objects whose deletion never began because the shared deadline passed or
    /// the operation was cancelled; they are untouched.
    pub not_attempted: Vec<runnel_core::commit::StagedListing>,
    /// Why deletion stopped early, when it did.
    pub stopped: Option<runnel_core::commit::HistoryReadDiagnostic>,
}

/// Bounds of one staging collection. `timeout` is the budget of the whole operation (listing,
/// reference traversal and every deletion share it) and also caps each single storage call.
pub struct StagingGcOptions<'a> {
    pub min_age: Duration,
    pub delete: bool,
    pub timeout: Duration,
    /// The most objects the listing may hold; more fails the collection before any read of
    /// history or any deletion, since the unused objects could not be told apart.
    pub max_listed_objects: usize,
    /// Observed between storage calls; a call in flight ends within the remaining budget.
    pub cancellation: Option<&'a dyn runnel_core::execution::CancellationPort>,
}

pub struct ObjectStore<C> {
    pub bucket: String,
    /// The hidden root control records live under: `[<prefix>/]_runnel`.
    pub control_root: String,
    pub client: C,
    /// Where this store lands raw files, when the run's pipeline declares any.
    file_sinks: Option<std::sync::Arc<dyn runnel_core::execution::FileSinkProvider>>,
}

impl<C: StorageClient> ObjectStore<C> {
    /// A store of `bucket` whose control records lie under `_runnel/` at the bucket root: the
    /// right root for a destination without a prefix and for a data-only store. A destination
    /// with a prefix opens its control store with [`Self::in_prefix`].
    pub fn new(bucket: String, client: C) -> Self {
        Self {
            bucket,
            control_root: hidden_root(""),
            client,
            file_sinks: None,
        }
    }

    /// The same store with its control records under `[<prefix>/]_runnel/`, the destination's own
    /// hidden root.
    #[must_use]
    pub fn in_prefix(mut self, prefix: &str) -> Self {
        self.set_control_prefix(prefix);
        self
    }

    pub fn set_control_prefix(&mut self, prefix: &str) {
        self.control_root = hidden_root(prefix);
    }

    /// The hidden root control records live under.
    pub fn control_root(&self) -> &str {
        &self.control_root
    }

    /// The location of the hidden root, for messages: the client's scheme, the bucket and the root.
    pub fn control_location(&self) -> String {
        format!(
            "{}{}/{}/",
            self.client.location_scheme(),
            self.bucket,
            self.control_root
        )
    }

    /// Land raw files through `sinks`: the store hands them to the record sink of the run.
    #[must_use]
    pub fn with_file_sinks(
        mut self,
        sinks: std::sync::Arc<dyn runnel_core::execution::FileSinkProvider>,
    ) -> Self {
        self.file_sinks = Some(sinks);
        self
    }

    /// The bucket this store reads and writes.
    pub fn bucket(&self) -> &str {
        &self.bucket
    }

    /// The storage client behind this store, for tests of other adapters that inspect their fake.
    pub fn client(&self) -> &C {
        &self.client
    }

    /// The storage client behind this store, mutably.
    pub fn client_mut(&mut self) -> &mut C {
        &mut self.client
    }
}

impl<C: StorageClient> ObjectStore<C> {
    /// Check the configured bucket's output-object permission without
    /// publishing a probe object.
    pub fn check_write_access(&mut self, timeout: Duration) -> Result<(), ExecutionError> {
        self.client.check_write_access(&self.bucket, timeout)
    }

    /// Read the whole object at `path` in this store's bucket. The client bounds the read by its own
    /// limit, and an object over `max_bytes` fails, as does a missing object.
    pub fn read_object(
        &mut self,
        path: &str,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<Vec<u8>, ExecutionError> {
        let object = self
            .client
            .read_control(&self.bucket, path, timeout)
            .map_err(|_| ExecutionError::Sink)?
            .ok_or(ExecutionError::Sink)?;
        if object.bytes.len() > max_bytes {
            return Err(ExecutionError::Configuration);
        }
        Ok(object.bytes)
    }

    /// The pipeline's staged objects (under `<prefix>/_runnel/staging/<pipeline>/`) that nothing
    /// references and that were last written before `now - min_age`; with `delete`, each is
    /// deleted at the generation listed (an object rewritten since is kept). One monotonic
    /// budget and the cancellation signal cover the listing, the reference traversal and the
    /// deletions: once either trips, no further call starts, and nothing is deleted unless
    /// every reference check completed. See [`runnel_core::commit::unreferenced_staging`].
    pub fn collect_staging_garbage(
        &mut self,
        pipeline_id: &str,
        prefix: &str,
        now: chrono::DateTime<chrono::Utc>,
        options: &StagingGcOptions<'_>,
    ) -> Result<StagingGarbage, CommitError> {
        self.collect_staging_garbage_counted(pipeline_id, prefix, now, options)
            .map_err(|failure| failure.error)
    }

    /// As [`Self::collect_staging_garbage`]; a failure also carries how many objects the listing
    /// held before it, so a caller can report that number for a collection that failed as a
    /// whole. A failure before the first object, and one the client cannot count, report `0`.
    pub fn collect_staging_garbage_counted(
        &mut self,
        pipeline_id: &str,
        prefix: &str,
        now: chrono::DateTime<chrono::Utc>,
        options: &StagingGcOptions<'_>,
    ) -> Result<StagingGarbage, ListingFailure> {
        if !runnel_core::commit::valid_segment(pipeline_id) {
            return Err(CommitError::InvalidPipelineId.into());
        }
        // The pointer that names what is referenced lies under the same prefix as the staging.
        self.set_control_prefix(prefix);
        let staging = format!(
            "{}/{pipeline_id}/",
            runnel_core::commit::hidden_area::staging_root(prefix)
        );
        let mut history =
            runnel_core::commit::HistoryReadContext::new(options.timeout, options.cancellation);
        history.check()?;
        let call_timeout = history.timeout(options.timeout)?;
        let found = self.client.list_objects_limited_counted(
            &self.bucket,
            &staging,
            options.max_listed_objects,
            call_timeout,
        );
        let before_failure = match &found {
            Ok(objects) => objects.len() as u64,
            Err(failure) => failure.listed_so_far,
        };
        let listed = history
            .complete(found.map_err(|failure| failure.error))
            .map_err(|error| ListingFailure::new(error, before_failure))?;
        let after_listing = |error: CommitError| ListingFailure::new(error, before_failure);
        let mut report = StagingGarbage {
            listed: listed.len() as u64,
            ..StagingGarbage::default()
        };
        let garbage = runnel_core::commit::unreferenced_staging_with_history(
            self,
            pipeline_id,
            &listed,
            now,
            options.min_age,
            options.timeout,
            &mut history,
        )
        .map_err(after_listing)?;
        let mut pending = garbage.into_iter();
        while let Some(object) = pending.next() {
            if !options.delete {
                report.found.push(object);
                continue;
            }
            let per_delete = match history.timeout(options.timeout) {
                Ok(timeout) => timeout,
                Err(CommitError::HistoryRead(diagnostic)) => {
                    report.stopped = Some(diagnostic);
                    report.not_attempted.push(object);
                    report.not_attempted.extend(pending);
                    break;
                }
                Err(error) => return Err(after_listing(error)),
            };
            match self.client.delete_generation(
                &self.bucket,
                &object.path,
                object.generation,
                per_delete,
            ) {
                Ok(true) => report.deleted.push(object),
                Ok(false) => report.skipped.push(object),
                Err(_) => report.failed.push(object),
            }
        }
        Ok(report)
    }
}

/// The most of an upload's timeout that the check after a failed upload keeps for itself.
const VERIFY_RESERVE: Duration = Duration::from_secs(10);

impl<C: StorageClient> ObjectPort for ObjectStore<C> {
    fn file_sinks(&self) -> Option<std::sync::Arc<dyn runnel_core::execution::FileSinkProvider>> {
        self.file_sinks.clone()
    }

    /// Create the object. An upload whose success response was lost (a timeout after the write,
    /// or the client's retry refused by the create-only precondition) still created it: when
    /// the object now holds exactly these bytes, that is the upload's result.
    fn put(&mut self, path: &str, data: Vec<u8>, timeout: Duration) -> Result<u64, ExecutionError> {
        let started = std::time::Instant::now();
        let (bytes, sha256) = (
            data.len() as u64,
            hex::encode(<sha2::Sha256 as sha2::Digest>::digest(&data)),
        );
        // The upload and the check of whether it landed anyway share the one timeout the caller
        // gave: the check keeps a share of it (ten seconds, at most a quarter), so an upload that
        // uses all its time still leaves the time to check, and nothing runs past the timeout.
        let reserve = VERIFY_RESERVE.min(timeout / 4);
        let upload = timeout.saturating_sub(reserve);
        match self.client.put(
            &self.bucket,
            path,
            data,
            if upload.is_zero() { timeout } else { upload },
        ) {
            Ok(generation) => Ok(generation),
            Err(error) => {
                let Some(remaining) = timeout
                    .checked_sub(started.elapsed())
                    .filter(|remaining| !remaining.is_zero())
                else {
                    return Err(error);
                };
                match self
                    .client
                    .existing_object(&self.bucket, path, bytes, &sha256, remaining)
                {
                    Ok(Some(generation)) if generation > 0 => Ok(generation),
                    _ => Err(error),
                }
            }
        }
    }
}

/// Why a tool that reads an existing pipeline stopped: no commit pointer under the hidden root
/// it was given. Starting the pipeline over there would lose its state, so the tool refuses.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PipelineLookup {
    /// No commit pointer for the pipeline under `location`.
    NotFound { location: String },
    /// The control store could not be read.
    Unavailable,
}

/// The diagnostic code of a pipeline that has no commit pointer under the given prefix.
pub const PIPELINE_NOT_FOUND: &str = "pipeline_not_found";

impl std::fmt::Display for PipelineLookup {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotFound { location } => write!(
                f,
                "{PIPELINE_NOT_FOUND}: no commit pointer for this pipeline under {location}; check the destination prefix (the pipeline documents' prefix, or --prefix)"
            ),
            Self::Unavailable => f.write_str("control_store_unavailable"),
        }
    }
}

/// Require that `pipeline_id` has a commit pointer in `control`, whose hidden root `location`
/// names. A read-only or maintenance tool calls it before anything else.
pub fn require_pipeline(
    control: &mut impl CommitControlPort,
    location: &str,
    pipeline_id: &str,
    timeout: Duration,
) -> Result<(), PipelineLookup> {
    match control.read(&runnel_core::commit::pointer_path(pipeline_id), timeout) {
        Ok(Some(_)) => Ok(()),
        Ok(None) => Err(PipelineLookup::NotFound {
            location: location.to_owned(),
        }),
        Err(_) => Err(PipelineLookup::Unavailable),
    }
}

/// Map logical control paths through the configured layout. Staged and published objects keep
/// their physical names.
impl<C: StorageClient> CommitControlPort for ObjectStore<C> {
    fn read(
        &mut self,
        path: &str,
        timeout: Duration,
    ) -> Result<Option<VersionedObject>, CommitError> {
        self.client.read_control(
            &self.bucket,
            &control_object_name(&self.control_root, path),
            timeout,
        )
    }

    fn create_immutable(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<u64, CommitError> {
        self.client
            .put(
                &self.bucket,
                &control_object_name(&self.control_root, path),
                bytes,
                timeout,
            )
            .map_err(|_| CommitError::StoreFailure)
    }

    fn compare_and_swap(
        &mut self,
        path: &str,
        expected_generation: Option<u64>,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<CasResult, CommitError> {
        self.client.compare_exchange_control(
            &self.bucket,
            &control_object_name(&self.control_root, path),
            expected_generation,
            bytes,
            timeout,
        )
    }

    fn collects_objects(&self) -> bool {
        true
    }

    /// A logical control prefix lists the hidden objects and answers with logical paths again.
    fn list_objects(
        &mut self,
        prefix: &str,
        max_objects: usize,
        timeout: Duration,
    ) -> Result<Vec<runnel_core::commit::ListedObject>, CommitError> {
        let name = control_object_name(&self.control_root, prefix);
        let mut listed =
            self.client
                .list_sized_objects(&self.bucket, &name, max_objects, timeout)?;
        if name != prefix {
            for object in &mut listed {
                object.path = logical_control_path(&self.control_root, &object.path)
                    .ok_or(CommitError::StoreFailure)?
                    .to_owned();
            }
        }
        Ok(listed)
    }

    fn delete_object_generation(
        &mut self,
        path: &str,
        generation: u64,
        timeout: Duration,
    ) -> Result<bool, CommitError> {
        self.client.delete_generation(
            &self.bucket,
            &control_object_name(&self.control_root, path),
            generation,
            timeout,
        )
    }

    fn verify_output(
        &mut self,
        object: &runnel_core::commit::ObjectRef,
        timeout: Duration,
    ) -> Result<(), CommitError> {
        self.client
            .verify_output_control(&self.bucket, &named(&self.control_root, object), timeout)
    }

    fn output_verification_batch_size(&self) -> usize {
        self.client.output_verification_batch_size()
    }

    fn verify_outputs(
        &mut self,
        objects: &[runnel_core::commit::ObjectRef],
        timeout: Duration,
    ) -> Result<(), CommitError> {
        let named = objects
            .iter()
            .map(|object| named(&self.control_root, object))
            .collect::<Vec<_>>();
        self.client
            .verify_outputs_control(&self.bucket, &named, timeout)
    }

    fn read_output(
        &mut self,
        object: &runnel_core::commit::ObjectRef,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<Vec<u8>, CommitError> {
        self.client.read_output_control(
            &self.bucket,
            &named(&self.control_root, object),
            max_bytes,
            timeout,
        )
    }
}

/// The reference with its object name: a control record's path moves under the hidden area's
/// `control/` directory.
fn named(root: &str, object: &runnel_core::commit::ObjectRef) -> runnel_core::commit::ObjectRef {
    runnel_core::commit::ObjectRef {
        path: control_object_name(root, &object.path).into_owned(),
        ..object.clone()
    }
}

/// A bucket of objects that other writers put there, read by a source family: its listing, with
/// generations and update times, and exact generations of its objects.
impl<C: StorageClient> runnel_core::sources::SourceObjectStore for ObjectStore<C> {
    fn list(
        &mut self,
        prefix: &str,
        max_objects: usize,
        timeout: Duration,
    ) -> Result<Vec<runnel_core::commit::StagedListing>, CommitError> {
        self.client
            .list_objects_limited(&self.bucket, prefix, max_objects, timeout)
    }

    fn read_generation(
        &mut self,
        name: &str,
        generation: u64,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<Option<Vec<u8>>, CommitError> {
        self.client
            .read_generation(&self.bucket, name, generation, max_bytes, timeout)
    }
}
