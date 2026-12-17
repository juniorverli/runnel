//! The Cloud Storage [`FileSink`]: raw files landed beside the data, on the streaming upload of
//! `runnel-gcs-client`.
//!
//! Layout: `gs://<bucket>/<prefix>/raw/<pipeline>/_files/<stream>/<name>`. The stage passes the
//! part from `raw/` on; this sink adds the destination prefix.
//!
//! Commit semantics (the design's section 3):
//! 1. An object that exists and carries `runnel-sha256` is reused: no source call, and
//!    `runnel-last-run` is patched under `if_metageneration_match`, which makes it young again for
//!    garbage collection.
//! 2. A zero-byte object is never reused; it may be replaced only under its exact generation.
//!    Otherwise the body streams into a resumable upload with `if_generation_match=0`. The content
//!    type, `runnel-key` and `runnel-run` are sent when the session starts. A source error never
//!    completes the session, so no object becomes visible.
//! 3. After the upload, `runnel-sha256` is patched under the generation and metageneration of the
//!    object that upload created. Only then does the stage let the row join the batch.
//!
//! A refused or failed upload is started again from the first byte when the store's answer was
//! `rate_limited`, `server`, `timeout` or `transport` and the sink still holds every byte it read
//! (see `upload_with_retry`). Creating a resumable session is safe to repeat: a
//! session that is not used expires, and nothing is visible until one completes.
//!
//! A crash between 2 and 3 leaves an object without `runnel-sha256`: the next run hashes it by a
//! bounded read and patches it, with no source call. A seal that fails with a deadline or a storage
//! error leaves the same object, and the stage tries that file again within its attempts: the new
//! `create` is refused as `Exists`, and the object is adopted the same way.
//!
//! Every error names its cause (`Deadline`, `Storage`, `NotFound`, `InvalidInput`, or `Client` when
//! no client can be built), so a failed run reports which call failed, never the one label
//! `Unavailable`.
use crate::upload_replay::ReplayReader;
use runnel_core::execution::FileSinkProvider;
use runnel_core::file_download::{
    CreatedFile, ExistingFile, FileCreate, FileObject, FileSink, FileSinkError, FileStage,
    SinkRetry, StorageClass,
};
use runnel_gcs_client::{
    GoogleStorageClient, ObjectError, ObjectMetadata, StreamingUpload, take_storage_class,
};
use std::collections::HashMap;
use std::io::Read;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// The custom metadata key that holds the lowercase hex SHA-256 of the object's bytes.
pub const SHA256_METADATA: &str = "runnel-sha256";
/// The custom metadata key that holds the layout name the object was written for.
pub const KEY_METADATA: &str = "runnel-key";
/// The custom metadata key that holds the run that created the object.
pub const RUN_METADATA: &str = "runnel-run";
/// The custom metadata key that holds the last run that found the object and kept it.
pub const LAST_RUN_METADATA: &str = "runnel-last-run";

/// The longest one metadata call (read or patch) may take.
const METADATA_TIMEOUT: Duration = Duration::from_secs(30);
/// How many times a metadata patch re-reads the object after another writer changed it.
const PATCH_ATTEMPTS: usize = 3;
/// Delays before rebuilding a client and retrying an idempotent operation.
const STORAGE_BACKOFF_MS: [u64; 3] = [100, 200, 400];

/// Builds a storage client; the error is a stable code that is never shown with a request.
type ClientFactory = dyn Fn() -> Result<GoogleStorageClient, &'static str> + Send + Sync;

/// Opens one [`GcsFileSink`] per worker, each with its own storage client.
pub struct GcsFileSinks {
    bucket: String,
    prefix: String,
    run_id: String,
    client: Arc<ClientFactory>,
}

impl GcsFileSinks {
    /// Sinks for `bucket` below `prefix` (slashes at either end are ignored). `run_id` is written
    /// to the objects this run creates or keeps. `client` builds one storage client per sink.
    pub fn new(
        bucket: impl Into<String>,
        prefix: &str,
        run_id: impl Into<String>,
        client: impl Fn() -> Result<GoogleStorageClient, &'static str> + Send + Sync + 'static,
    ) -> Self {
        Self {
            bucket: bucket.into(),
            prefix: prefix.trim_matches('/').to_owned(),
            run_id: run_id.into(),
            client: Arc::new(client),
        }
    }
}

impl FileSinkProvider for GcsFileSinks {
    fn open(&self, upload_chunk_bytes: usize) -> Result<Box<dyn FileSink + Send>, FileSinkError> {
        let client = (self.client)().map_err(|_| FileSinkError::Client)?;
        Ok(Box::new(GcsFileSink {
            client,
            client_factory: Arc::clone(&self.client),
            bucket: self.bucket.clone(),
            prefix: self.prefix.clone(),
            run_id: self.run_id.clone(),
            chunk_bytes: upload_chunk_bytes,
            created: None,
            stage: FileStage::Lookup,
            retries: Vec::new(),
            last_class: None,
        }))
    }
}

/// A sink over one storage client. Not shared between workers.
pub struct GcsFileSink {
    client: GoogleStorageClient,
    client_factory: Arc<ClientFactory>,
    bucket: String,
    prefix: String,
    run_id: String,
    chunk_bytes: usize,
    /// The object the last `create` made, so `seal` patches the exact generation and
    /// metageneration without another read.
    created: Option<(String, ObjectMetadata)>,
    /// The stage of the call in progress, so a repeat inside it is said with its stage.
    stage: FileStage,
    /// The repeats the call in progress made, kept for [`FileSink::take_retries`].
    retries: Vec<SinkRetry>,
    /// The class of the store's answer to the last failed call, for [`FileSink::storage_class`].
    last_class: Option<StorageClass>,
}

/// What a storage error says to the stage. Every storage error keeps its own label, so a failed
/// run names the call that failed: a deadline, a store error, a missing object or a refused request.
fn map_error(error: ObjectError) -> FileSinkError {
    match error {
        ObjectError::Conflict => FileSinkError::Exists,
        ObjectError::Source => FileSinkError::Source,
        ObjectError::Integrity => FileSinkError::Integrity,
        ObjectError::InvalidInput => FileSinkError::InvalidInput,
        ObjectError::NotFound => FileSinkError::NotFound,
        ObjectError::Deadline => FileSinkError::Deadline,
        ObjectError::Storage => FileSinkError::Storage,
    }
}

/// The class of the store's answer behind `error`. A storage error that carries none (a client that
/// could not be built) is `other`; errors that are not an answer of the store have no class.
fn class_of(error: ObjectError) -> Option<StorageClass> {
    match error {
        ObjectError::Storage => Some(take_storage_class().unwrap_or(StorageClass::Other)),
        ObjectError::Deadline => Some(StorageClass::Timeout),
        ObjectError::Conflict => Some(StorageClass::Precondition),
        ObjectError::NotFound => Some(StorageClass::NotFound),
        ObjectError::InvalidInput | ObjectError::Source | ObjectError::Integrity => None,
    }
}

/// Whether a failed upload is worth repeating for the store's answer. Only a refusal that a later
/// try can pass is: a limit (`rate_limited`), a fault of the store (`server`), a call that ran out
/// of time (`timeout`) or a wire that failed (`transport`). A refusal of the request itself
/// (`unauthenticated`, `forbidden`, `not_found`, `precondition`, `other`) is final.
const fn upload_retryable(class: StorageClass) -> bool {
    matches!(
        class,
        StorageClass::RateLimited
            | StorageClass::Server
            | StorageClass::Timeout
            | StorageClass::Transport
    )
}

impl GcsFileSink {
    /// Start a call of `stage`: forget what the last call said, so each call reports its own repeats
    /// and its own class.
    fn begin(&mut self, stage: FileStage) {
        self.stage = stage;
        self.retries.clear();
        self.last_class = None;
        let _ = take_storage_class();
    }

    /// Record the class of `result`, when it is an error. The caller returns `result` unchanged.
    fn track<T>(&mut self, result: Result<T, ObjectError>) -> Result<T, ObjectError> {
        self.last_class = result.as_ref().err().and_then(|error| class_of(*error));
        result
    }

    /// Repeat a read or a fenced mutation. The upload itself consumes a reader and is
    /// handled by the resumable upload implementation.
    ///
    /// A `Storage` or `Deadline` error repeats the call up to `STORAGE_BACKOFF_MS.len()` more times
    /// (three), after a pause of 100, 200 and 400 ms. Before each repeat the client is rebuilt with
    /// the factory. A client that cannot be rebuilt does not end the retries: the call repeats with
    /// the client already held, because every operation here is a read or a fenced mutation that
    /// can run twice. So a failed rebuild never turns into `Client` here: the call is always
    /// repeated, and the error that ends the retries is the call's own. `Client` is reported only by
    /// the provider, when no client can be built to open the sink.
    ///
    /// Each repeat is kept with its stage, its class and its number, and the stage says it once the
    /// call has ended (see [`FileSink::take_retries`]). The upload consumes its reader and has its
    /// own loop, `upload_with_retry`.
    ///
    /// Worst case of one call: four attempts, each bounded by the timeout the operation gives its
    /// call, plus 0.7 s of pauses. For a metadata read or patch that is 4 x `METADATA_TIMEOUT`
    /// (4 x 30 s) + 0.7 s = 120.7 s; for the digest read it is 4 x 300 s + 0.7 s = 1,200.7 s. Where
    /// the factory also builds a client, a rebuild adds its own time to each repeat.
    fn retry_storage<T>(
        &mut self,
        mut operation: impl FnMut(&mut GoogleStorageClient, &str) -> Result<T, ObjectError>,
    ) -> Result<T, ObjectError> {
        let max_attempts = u32::try_from(STORAGE_BACKOFF_MS.len() + 1).unwrap_or(u32::MAX);
        let _ = take_storage_class();
        let first = operation(&mut self.client, &self.bucket);
        let mut result = self.track(first);
        for (made, delay) in (1_u32..).zip(STORAGE_BACKOFF_MS) {
            if !matches!(result, Err(ObjectError::Storage | ObjectError::Deadline)) {
                break;
            }
            if let Some(class) = self.last_class {
                self.retries.push(SinkRetry {
                    stage: self.stage,
                    class,
                    attempt: made,
                    max_attempts,
                });
            }
            std::thread::sleep(Duration::from_millis(delay));
            if let Ok(client) = (self.client_factory)() {
                self.client = client;
            }
            let repeated = operation(&mut self.client, &self.bucket);
            result = self.track(repeated);
        }
        result
    }

    fn metadata(&mut self, object: &str) -> Result<Option<ObjectMetadata>, FileSinkError> {
        self.retry_storage(|client, bucket| {
            client.object_metadata(bucket, object, METADATA_TIMEOUT)
        })
        .map_err(map_error)
    }

    fn object(&self, name: &str) -> String {
        if self.prefix.is_empty() {
            name.to_owned()
        } else {
            format!("{}/{name}", self.prefix)
        }
    }

    fn uri(&self, object: &str) -> String {
        format!("gs://{}/{object}", self.bucket)
    }

    /// Repeat the upload of a body that cannot be read twice.
    ///
    /// `attempt` makes one try over `body` within the time it is given. The first try gets all of
    /// `timeout`; a repeat gets what is left of it, so the whole upload never takes longer than
    /// `timeout`. The body is read through a [`ReplayReader`] that keeps the first
    /// [`crate::upload_replay::REPLAY_LIMIT_BYTES`] bytes.
    ///
    /// A failed try is repeated, after a pause of 100, 200 and 400 ms and with a rebuilt client
    /// when one can be built, up to `STORAGE_BACKOFF_MS.len()` more times (the same count and
    /// pauses as [`Self::retry_storage`]), only when all of these hold:
    /// - the error is a storage error or a deadline whose class (see [`class_of`]) is
    ///   `rate_limited`, `server`, `timeout` or `transport`; `forbidden`, `not_found`, `invalid`,
    ///   a conflict, a source error and an integrity error end the upload at once;
    /// - the reader still holds every byte it read, so the repeat sends the body from its first
    ///   byte; a body read past the limit is gone and the failure is final;
    /// - more time is left than the pause.
    ///
    /// A try that failed after the store created the object (a lost answer) is not hidden by a
    /// repeat: the create-only precondition refuses the next try as a conflict (`Exists`), and the
    /// stage adopts the object.
    ///
    /// Each repeat is kept with the `upload` stage, its class and its number for
    /// [`FileSink::take_retries`]. The class of the last failure stays for [`FileSink::storage_class`].
    fn upload_with_retry(
        &mut self,
        source: &mut (dyn Read + Send),
        timeout: Duration,
        mut attempt: impl FnMut(
            &mut GoogleStorageClient,
            &str,
            &mut (dyn Read + Send),
            Duration,
        ) -> Result<ObjectMetadata, ObjectError>,
    ) -> Result<ObjectMetadata, ObjectError> {
        let started = Instant::now();
        let max_attempts = u32::try_from(STORAGE_BACKOFF_MS.len() + 1).unwrap_or(u32::MAX);
        let mut body = ReplayReader::new(source);
        let _ = take_storage_class();
        let first = attempt(&mut self.client, &self.bucket, &mut body, timeout);
        let mut result = self.track(first);
        for (made, pause) in (1_u32..).zip(STORAGE_BACKOFF_MS) {
            let class = match result {
                Err(ObjectError::Storage | ObjectError::Deadline) => self.last_class,
                _ => None,
            };
            let Some(class) = class.filter(|class| upload_retryable(*class)) else {
                break;
            };
            let pause = Duration::from_millis(pause);
            if timeout.saturating_sub(started.elapsed()) <= pause || !body.rewind() {
                break;
            }
            self.retries.push(SinkRetry {
                stage: self.stage,
                class,
                attempt: made,
                max_attempts,
            });
            std::thread::sleep(pause);
            if let Ok(client) = (self.client_factory)() {
                self.client = client;
            }
            let left = timeout.saturating_sub(started.elapsed());
            let repeated = attempt(&mut self.client, &self.bucket, &mut body, left);
            result = self.track(repeated);
        }
        result
    }

    fn upload(
        &mut self,
        request: &FileCreate<'_>,
        source: &mut (dyn Read + Send),
        replacement: Option<&ExistingFile>,
    ) -> Result<CreatedFile, FileSinkError> {
        self.begin(FileStage::Upload);
        let object = self.object(request.name);
        let metadata = HashMap::from([
            (KEY_METADATA.to_owned(), request.name.to_owned()),
            (RUN_METADATA.to_owned(), self.run_id.clone()),
            (LAST_RUN_METADATA.to_owned(), self.run_id.clone()),
        ]);
        let chunk_bytes = self.chunk_bytes;
        let content_type = request.content_type;
        let generation = if let Some(existing) = replacement {
            if existing.bytes != 0 || existing.path != self.uri(&object) {
                return Err(FileSinkError::InvalidInput);
            }
            let generation = existing.generation.ok_or(FileSinkError::InvalidInput)?;
            self.metadata(&object)?
                .filter(|current| current.generation == generation && current.bytes == 0)
                .ok_or(FileSinkError::Exists)?;
            Some(generation)
        } else {
            None
        };
        let uploaded =
            self.upload_with_retry(source, request.timeout, |client, bucket, body, timeout| {
                let options = StreamingUpload {
                    chunk_bytes,
                    content_type: content_type.to_owned(),
                    metadata: metadata.clone(),
                };
                match generation {
                    Some(generation) => client.replace_object_from_reader(
                        bucket, &object, generation, body, options, timeout,
                    ),
                    None => {
                        client.create_object_from_reader(bucket, &object, body, options, timeout)
                    }
                }
            });
        let stored = uploaded.map_err(map_error)?;
        let created = CreatedFile {
            path: self.uri(&object),
            generation: Some(stored.generation),
        };
        self.created = Some((object, stored));
        Ok(created)
    }

    /// The layout name a `gs://` path of this sink stands for, and its object name.
    fn object_of_path(&self, path: &str) -> Result<String, FileSinkError> {
        path.strip_prefix(&format!("gs://{}/", self.bucket))
            .map(str::to_owned)
            .ok_or(FileSinkError::InvalidInput)
    }

    /// Patch `custom` onto the exact generation, re-reading the metageneration when another writer
    /// changed the object's metadata first.
    fn patch(
        &mut self,
        object: &str,
        generation: u64,
        mut metageneration: u64,
        custom: &HashMap<String, String>,
    ) -> Result<ObjectMetadata, FileSinkError> {
        for _ in 0..PATCH_ATTEMPTS {
            match self.retry_storage(|client, bucket| {
                client.patch_metadata(
                    bucket,
                    object,
                    generation,
                    metageneration,
                    custom.clone(),
                    METADATA_TIMEOUT,
                )
            }) {
                Ok(patched) => return Ok(patched),
                Err(ObjectError::Conflict) => {
                    let current = self
                        .metadata(object)?
                        .filter(|current| current.generation == generation)
                        .ok_or(FileSinkError::Exists)?;
                    // A transient failure may have hidden a successful patch.
                    if custom
                        .iter()
                        .all(|(key, value)| current.metadata.get(key) == Some(value))
                    {
                        return Ok(current);
                    }
                    metageneration = current.metageneration;
                }
                Err(error) => return Err(map_error(error)),
            }
        }
        // Another writer changed the object's metadata every time: the store refused the update
        // under its preconditions on each attempt.
        self.last_class = Some(StorageClass::Precondition);
        Err(FileSinkError::Storage)
    }
}

impl FileSink for GcsFileSink {
    fn existing(&mut self, name: &str) -> Result<Option<ExistingFile>, FileSinkError> {
        self.begin(FileStage::Lookup);
        let object = self.object(name);
        let found = self.metadata(&object)?;
        Ok(found.map(|found| ExistingFile {
            path: self.uri(&object),
            generation: Some(found.generation),
            bytes: found.bytes,
            sha256: found.metadata.get(SHA256_METADATA).cloned(),
            content_type: Some(found.content_type).filter(|text| !text.is_empty()),
        }))
    }

    fn touch(&mut self, file: &ExistingFile) -> Result<(), FileSinkError> {
        self.begin(FileStage::Adopt);
        let object = self.object_of_path(&file.path)?;
        let current = self
            .metadata(&object)?
            .filter(|current| Some(current.generation) == file.generation)
            .ok_or(FileSinkError::Exists)?;
        let custom = HashMap::from([(LAST_RUN_METADATA.to_owned(), self.run_id.clone())]);
        self.patch(&object, current.generation, current.metageneration, &custom)
            .map(|_| ())
    }

    fn adopt(&mut self, file: &ExistingFile, max_bytes: u64) -> Result<FileObject, FileSinkError> {
        self.begin(FileStage::Adopt);
        let object = self.object_of_path(&file.path)?;
        let generation = file.generation.ok_or(FileSinkError::InvalidInput)?;
        let (bytes, sha256) = self
            .retry_storage(|client, bucket| {
                // A bounded read of a large object takes longer than a metadata call.
                client.digest_object(
                    bucket,
                    &object,
                    generation,
                    max_bytes,
                    Duration::from_secs(300),
                )
            })
            .map_err(map_error)?;
        let current = self
            .metadata(&object)?
            .filter(|current| current.generation == generation)
            .ok_or(FileSinkError::Exists)?;
        let custom = HashMap::from([
            (SHA256_METADATA.to_owned(), sha256.clone()),
            (LAST_RUN_METADATA.to_owned(), self.run_id.clone()),
        ]);
        self.patch(&object, generation, current.metageneration, &custom)?;
        Ok(FileObject {
            path: file.path.clone(),
            generation: Some(generation),
            bytes,
            sha256,
            content_type: file.content_type.clone(),
        })
    }

    fn create(
        &mut self,
        request: &FileCreate<'_>,
        source: &mut (dyn Read + Send),
    ) -> Result<CreatedFile, FileSinkError> {
        self.upload(request, source, None)
    }

    fn supports_empty_replacement(&self) -> bool {
        true
    }

    fn replace_empty(
        &mut self,
        request: &FileCreate<'_>,
        existing: &ExistingFile,
        source: &mut (dyn Read + Send),
    ) -> Result<CreatedFile, FileSinkError> {
        self.upload(request, source, Some(existing))
    }

    fn seal(
        &mut self,
        created: &CreatedFile,
        sha256: &str,
        bytes: u64,
        content_type: &str,
    ) -> Result<FileObject, FileSinkError> {
        self.begin(FileStage::Seal);
        let object = self.object_of_path(&created.path)?;
        let generation = created.generation.ok_or(FileSinkError::InvalidInput)?;
        let stored = match self.created.take() {
            Some((name, stored)) if name == object && stored.generation == generation => stored,
            _ => self
                .metadata(&object)?
                .filter(|current| current.generation == generation)
                .ok_or(FileSinkError::Integrity)?,
        };
        // The bytes the object holds are the bytes the reader counted: a difference means the
        // upload stored something else than was sent.
        if stored.bytes != bytes {
            return Err(FileSinkError::Integrity);
        }
        let custom = HashMap::from([(SHA256_METADATA.to_owned(), sha256.to_owned())]);
        self.patch(&object, generation, stored.metageneration, &custom)?;
        Ok(FileObject {
            path: created.path.clone(),
            generation: Some(generation),
            bytes,
            sha256: sha256.to_owned(),
            content_type: Some(content_type.to_owned()),
        })
    }

    fn take_retries(&mut self) -> Vec<SinkRetry> {
        std::mem::take(&mut self.retries)
    }

    fn storage_class(&self) -> Option<StorageClass> {
        self.last_class
    }
}

#[cfg(test)]
#[path = "../tests/unit/file_sink/tests.rs"]
mod tests;
