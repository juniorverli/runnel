//! Streaming file objects and their metadata, over the existing SDK clients.
use super::GoogleStorageClient;
use google_cloud_storage::streaming_source::StreamingSource;
use runnel_core::file_download::StorageClass;
use std::{cell::Cell, collections::HashMap, io::Read, time::Duration};

/// Options for a create-only resumable upload.
pub struct StreamingUpload {
    /// A positive multiple of 256 KiB.
    pub chunk_bytes: usize,
    pub content_type: String,
    pub metadata: HashMap<String, String>,
}

/// The most a reader runs ahead of the upload, in blocks.
pub const PIPE_DEPTH: usize = 2;
/// The size of one block of the pipe between the reader and the upload.
pub const PIPE_BLOCK_BYTES: usize = 256 * 1024;

#[derive(Debug)]
struct ReadFailed;
impl std::fmt::Display for ReadFailed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("upload source read failed")
    }
}
impl std::error::Error for ReadFailed {}

/// The receiving end of the pipe, as the SDK's upload source.
struct PipeSource {
    receiver: tokio::sync::mpsc::Receiver<Result<bytes::Bytes, ReadFailed>>,
}
impl StreamingSource for PipeSource {
    type Error = ReadFailed;
    async fn next(&mut self) -> Option<Result<bytes::Bytes, Self::Error>> {
        self.receiver.recv().await
    }
}

/// Read `source` to its end into the pipe. A closed pipe (the upload ended first) stops it.
fn pump(
    source: &mut (dyn Read + Send),
    sender: &tokio::sync::mpsc::Sender<Result<bytes::Bytes, ReadFailed>>,
) {
    let mut block = vec![0_u8; PIPE_BLOCK_BYTES];
    loop {
        let mut filled = 0;
        while filled < block.len() {
            match source.read(&mut block[filled..]) {
                Ok(0) => break,
                Ok(read) => filled += read,
                Err(_) => {
                    let _ = sender.blocking_send(Err(ReadFailed));
                    return;
                }
            }
        }
        if filled == 0 {
            return;
        }
        if sender
            .blocking_send(Ok(bytes::Bytes::copy_from_slice(&block[..filled])))
            .is_err()
            || filled < block.len()
        {
            return;
        }
    }
}

/// The object versions needed to guard metadata updates and garbage collection.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ObjectMetadata {
    pub generation: u64,
    pub metageneration: u64,
    pub bytes: u64,
    pub content_type: String,
    pub metadata: HashMap<String, String>,
    pub crc32c: Option<u32>,
    pub updated_at: Option<chrono::DateTime<chrono::Utc>>,
}

/// Storage errors without source URLs, provider bodies or SDK error chains.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ObjectError {
    InvalidInput,
    Conflict,
    NotFound,
    Source,
    Integrity,
    Deadline,
    Storage,
}

impl std::fmt::Display for ObjectError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::InvalidInput => "invalid object request",
            Self::Conflict => "object precondition failed",
            Self::NotFound => "object not found",
            Self::Source => "upload source failed",
            Self::Integrity => "object checksum mismatch",
            Self::Deadline => "object operation timed out",
            Self::Storage => "object storage failed",
        })
    }
}
impl std::error::Error for ObjectError {}

fn positive_version(value: u64) -> Result<i64, ObjectError> {
    i64::try_from(value)
        .ok()
        .filter(|v| *v > 0)
        .ok_or(ObjectError::InvalidInput)
}
thread_local! {
    /// The class of the store's answer behind the last [`ObjectError::Storage`] built on this
    /// thread. A call runs to its end on the thread that made it, so the caller reads it with
    /// [`take_storage_class`] right after the call returns.
    static LAST_CLASS: Cell<Option<StorageClass>> = const { Cell::new(None) };
}

/// The class of the answer behind the last [`ObjectError::Storage`] this thread built, taken: a
/// second call returns `None` until another storage error is built. `None` too when that error
/// came from no answer of the store (a client that could not be built, an object the store
/// described in a way the client rejects); the caller reads that as [`StorageClass::Other`].
pub fn take_storage_class() -> Option<StorageClass> {
    LAST_CLASS.with(Cell::take)
}

/// The class of a failed call, from the status the store answered with: its HTTP status or, for a
/// gRPC call, its status code. An error with no status is a timeout, a failure to get a credential,
/// or a failure on the wire.
fn classify(error: &google_cloud_gax::error::Error) -> StorageClass {
    use google_cloud_gax::error::rpc::Code;
    if error.is_authentication() {
        return StorageClass::Unauthenticated;
    }
    if error.is_timeout() {
        return StorageClass::Timeout;
    }
    if let Some(status) = error.http_status_code() {
        return match status {
            401 => StorageClass::Unauthenticated,
            403 => StorageClass::Forbidden,
            404 => StorageClass::NotFound,
            408 => StorageClass::Timeout,
            409 | 412 => StorageClass::Precondition,
            429 => StorageClass::RateLimited,
            500..=599 => StorageClass::Server,
            _ => StorageClass::Other,
        };
    }
    if let Some(status) = error.status() {
        return match status.code {
            Code::Unauthenticated => StorageClass::Unauthenticated,
            Code::PermissionDenied => StorageClass::Forbidden,
            Code::NotFound => StorageClass::NotFound,
            Code::FailedPrecondition | Code::Aborted | Code::AlreadyExists => {
                StorageClass::Precondition
            }
            Code::ResourceExhausted => StorageClass::RateLimited,
            Code::DeadlineExceeded => StorageClass::Timeout,
            Code::Internal | Code::Unavailable | Code::DataLoss => StorageClass::Server,
            _ => StorageClass::Other,
        };
    }
    if error.is_transport() || error.is_connect() || error.is_io() {
        return StorageClass::Transport;
    }
    StorageClass::Other
}

fn storage_error(error: google_cloud_gax::error::Error) -> ObjectError {
    if super::is_precondition_failed(&error) {
        ObjectError::Conflict
    } else if super::is_not_found(&error) {
        ObjectError::NotFound
    } else {
        LAST_CLASS.with(|last| last.set(Some(classify(&error))));
        ObjectError::Storage
    }
}
fn metadata(object: google_cloud_storage::model::Object) -> Result<ObjectMetadata, ObjectError> {
    Ok(ObjectMetadata {
        generation: u64::try_from(object.generation)
            .ok()
            .filter(|v| *v > 0)
            .ok_or(ObjectError::Storage)?,
        metageneration: u64::try_from(object.metageneration)
            .ok()
            .filter(|v| *v > 0)
            .ok_or(ObjectError::Storage)?,
        bytes: u64::try_from(object.size).map_err(|_| ObjectError::Storage)?,
        content_type: object.content_type,
        metadata: object.metadata,
        crc32c: object.checksums.and_then(|c| c.crc32c),
        updated_at: match object.update_time {
            None => None,
            Some(t) => Some(
                chrono::DateTime::from_timestamp(
                    t.seconds(),
                    u32::try_from(t.nanos()).map_err(|_| ObjectError::Storage)?,
                )
                .ok_or(ObjectError::Storage)?,
            ),
        },
    })
}

// The SDK must see end-of-stream before it finalizes. In particular, a size hint must not
// hide a source error immediately after the declared byte count.
struct UploadSource<S> {
    source: S,
    chunk_bytes: usize,
}
impl<S: StreamingSource + Send> StreamingSource for UploadSource<S> {
    type Error = ObjectError;
    async fn next(&mut self) -> Option<Result<bytes::Bytes, Self::Error>> {
        self.source.next().await.map(|next| {
            let bytes = next.map_err(|_| ObjectError::Source)?;
            if bytes.len() > self.chunk_bytes {
                return Err(ObjectError::InvalidInput);
            }
            Ok(bytes)
        })
    }
}

impl GoogleStorageClient {
    async fn object_control(
        &mut self,
    ) -> Result<&google_cloud_storage::client::StorageControl, ObjectError> {
        if self.control_client.is_none() {
            self.control_client = Some(
                google_cloud_storage::client::StorageControl::builder()
                    .build()
                    .await
                    .map_err(|_| ObjectError::Storage)?,
            );
        }
        self.control_client.as_ref().ok_or(ObjectError::Storage)
    }

    /// Classify a failed upload. A checksum mismatch removes only the generation that upload
    /// created; a failed cleanup is a storage error, not an integrity error.
    async fn upload_error(
        &mut self,
        bucket: &str,
        object: &str,
        error: google_cloud_gax::error::Error,
    ) -> ObjectError {
        use std::error::Error;
        let mut cause = error.source();
        while let Some(source) = cause {
            if let Some(error) = source.downcast_ref::<ObjectError>() {
                return *error;
            }
            if let Some(google_cloud_storage::error::WriteError::ChecksumMismatch {
                object: stored,
                ..
            }) = source.downcast_ref::<google_cloud_storage::error::WriteError>()
            {
                let Ok(generation) = u64::try_from(stored.generation) else {
                    return ObjectError::Storage;
                };
                let Ok(request) = super::exact_delete_request(bucket, object, generation) else {
                    return ObjectError::Storage;
                };
                let control = match self.object_control().await {
                    Ok(control) => control,
                    Err(error) => return error,
                };
                return match control.delete_object().with_request(request).send().await {
                    Ok(()) => ObjectError::Integrity,
                    Err(error) if super::is_not_found(&error) => ObjectError::Integrity,
                    Err(error) => storage_error(error),
                };
            }
            cause = source.source();
        }
        storage_error(error)
    }

    /// Create a resumable object with `if_generation_match=0`, without spooling or rewinding.
    /// The SDK retains one upload chunk until it is acknowledged and sends CRC32C with the
    /// final request. Source pieces must be at most `chunk_bytes`; use small bounded pieces
    /// (for example 64 KiB) to avoid a large source remainder beside the upload buffer.
    /// Custom metadata, including a known `runnel-sha256`, is sent at session creation. When
    /// SHA-256 is computed by the source in flight, publish it afterward with `patch_metadata`.
    /// A source error never finalizes the session. A checksum mismatch removes only the
    /// generation returned by that upload. The entire operation shares `timeout`.
    pub fn create_object_streaming<S: StreamingSource + Send + Sync + 'static>(
        &mut self,
        bucket: &str,
        object: &str,
        source: S,
        options: StreamingUpload,
        timeout: Duration,
    ) -> Result<ObjectMetadata, ObjectError> {
        self.write_object_streaming(bucket, object, source, options, timeout, 0)
    }

    fn write_object_streaming<S: StreamingSource + Send + Sync + 'static>(
        &mut self,
        bucket: &str,
        object: &str,
        source: S,
        options: StreamingUpload,
        timeout: Duration,
        expected_generation: i64,
    ) -> Result<ObjectMetadata, ObjectError> {
        if options.chunk_bytes == 0 || !options.chunk_bytes.is_multiple_of(256 * 1024) {
            return Err(ObjectError::InvalidInput);
        }
        if timeout.is_zero() {
            return Err(ObjectError::Deadline);
        }
        let runtime = self.runtime.take().map_err(|_| ObjectError::Storage)?;
        let result = runtime.block_on(async {
            tokio::time::timeout(timeout, async {
                self.ensure_client()
                    .await
                    .map_err(|_| ObjectError::Storage)?;
                let result = self
                    .client
                    .as_ref()
                    .ok_or(ObjectError::Storage)?
                    .write_object(
                        format!("projects/_/buckets/{bucket}"),
                        object.to_owned(),
                        UploadSource {
                            source,
                            chunk_bytes: options.chunk_bytes,
                        },
                    )
                    .set_if_generation_match(expected_generation)
                    .set_content_type(options.content_type)
                    .set_metadata(options.metadata)
                    .with_resumable_upload_threshold(0_usize)
                    .with_resumable_upload_buffer_size(options.chunk_bytes)
                    .send_buffered()
                    .await;
                match result {
                    Ok(stored) => metadata(stored),
                    Err(error) => Err(self.upload_error(bucket, object, error).await),
                }
            })
            .await
            .map_err(|_| ObjectError::Deadline)?
        });
        self.runtime.restore(runtime);
        result
    }

    /// Read object metadata without downloading its content. Confirmed absence is `None`.
    pub fn object_metadata(
        &mut self,
        bucket: &str,
        object: &str,
        timeout: Duration,
    ) -> Result<Option<ObjectMetadata>, ObjectError> {
        if timeout.is_zero() {
            return Err(ObjectError::Deadline);
        }
        let runtime = self.runtime.take().map_err(|_| ObjectError::Storage)?;
        let result = runtime.block_on(async {
            tokio::time::timeout(timeout, async {
                match self
                    .object_control()
                    .await?
                    .get_object()
                    .set_bucket(format!("projects/_/buckets/{bucket}"))
                    .set_object(object)
                    .send()
                    .await
                {
                    Ok(stored) => metadata(stored).map(Some),
                    Err(error) if super::is_not_found(&error) => Ok(None),
                    Err(error) => Err(storage_error(error)),
                }
            })
            .await
            .map_err(|_| ObjectError::Deadline)?
        });
        self.runtime.restore(runtime);
        result
    }

    /// Patch the supplied custom metadata keys, preserving other keys. Both the object
    /// generation and metageneration must match; a reused or replaced object is kept.
    #[allow(clippy::too_many_arguments)]
    pub fn patch_metadata(
        &mut self,
        bucket: &str,
        object: &str,
        generation: u64,
        metageneration: u64,
        custom: HashMap<String, String>,
        timeout: Duration,
    ) -> Result<ObjectMetadata, ObjectError> {
        let generation = positive_version(generation)?;
        let metageneration = positive_version(metageneration)?;
        if timeout.is_zero() {
            return Err(ObjectError::Deadline);
        }
        let paths = custom.keys().map(|key| format!("metadata.{key}")).collect();
        let mut request = google_cloud_storage::model::UpdateObjectRequest::new()
            .set_object(
                google_cloud_storage::model::Object::new()
                    .set_bucket(format!("projects/_/buckets/{bucket}"))
                    .set_name(object)
                    .set_generation(generation)
                    .set_metadata(custom),
            )
            .set_if_generation_match(generation)
            .set_if_metageneration_match(metageneration);
        request.update_mask.get_or_insert_default().paths = paths;
        let runtime = self.runtime.take().map_err(|_| ObjectError::Storage)?;
        let result = runtime.block_on(async {
            tokio::time::timeout(timeout, async {
                let stored = self
                    .object_control()
                    .await?
                    .update_object()
                    .with_request(request)
                    .send()
                    .await
                    .map_err(storage_error)?;
                metadata(stored)
            })
            .await
            .map_err(|_| ObjectError::Deadline)?
        });
        self.runtime.restore(runtime);
        result
    }

    /// [`Self::create_object_streaming`] from a blocking reader: a helper thread reads `source`
    /// in blocks of [`PIPE_BLOCK_BYTES`] into a pipe of [`PIPE_DEPTH`] blocks that the upload
    /// drains, so the reader never runs more than a few blocks ahead of the network. A read error
    /// reaches the upload as a source error, so the resumable session never completes and no
    /// object becomes visible (`ObjectError::Source`).
    pub fn create_object_from_reader(
        &mut self,
        bucket: &str,
        object: &str,
        source: &mut (dyn Read + Send),
        options: StreamingUpload,
        timeout: Duration,
    ) -> Result<ObjectMetadata, ObjectError> {
        let (sender, receiver) = tokio::sync::mpsc::channel(PIPE_DEPTH);
        std::thread::scope(|scope| {
            scope.spawn(move || pump(source, &sender));
            self.create_object_streaming(bucket, object, PipeSource { receiver }, options, timeout)
        })
    }

    /// Replace only the specified object generation with a streamed body.
    pub fn replace_object_from_reader(
        &mut self,
        bucket: &str,
        object: &str,
        generation: u64,
        source: &mut (dyn Read + Send),
        options: StreamingUpload,
        timeout: Duration,
    ) -> Result<ObjectMetadata, ObjectError> {
        let generation = positive_version(generation)?;
        let (sender, receiver) = tokio::sync::mpsc::channel(PIPE_DEPTH);
        std::thread::scope(|scope| {
            scope.spawn(move || pump(source, &sender));
            self.write_object_streaming(
                bucket,
                object,
                PipeSource { receiver },
                options,
                timeout,
                generation,
            )
        })
    }

    /// Hash exactly `generation` of `object` in one streamed read, without holding it in memory:
    /// its size and lowercase hex SHA-256. A read that passes `max_bytes` stops with
    /// `InvalidInput`; an absent generation is `NotFound`.
    pub fn digest_object(
        &mut self,
        bucket: &str,
        object: &str,
        generation: u64,
        max_bytes: u64,
        timeout: Duration,
    ) -> Result<(u64, String), ObjectError> {
        let generation = positive_version(generation)?;
        if timeout.is_zero() {
            return Err(ObjectError::Deadline);
        }
        let runtime = self.runtime.take().map_err(|_| ObjectError::Storage)?;
        let result = runtime.block_on(async {
            tokio::time::timeout(timeout, async {
                self.ensure_client()
                    .await
                    .map_err(|_| ObjectError::Storage)?;
                let mut response = self
                    .client
                    .as_ref()
                    .ok_or(ObjectError::Storage)?
                    .read_object(format!("projects/_/buckets/{bucket}"), object.to_owned())
                    .set_generation(generation)
                    .send()
                    .await
                    .map_err(storage_error)?;
                let mut size = 0_u64;
                let mut digest = runnel_core::digest::BodyDigest::new();
                while let Some(chunk) = response.next().await {
                    let chunk = chunk.map_err(|_| {
                        // The body broke off on the wire after the store answered.
                        LAST_CLASS.with(|last| last.set(Some(StorageClass::Transport)));
                        ObjectError::Storage
                    })?;
                    size = size
                        .checked_add(chunk.len() as u64)
                        .filter(|size| *size <= max_bytes)
                        .ok_or(ObjectError::InvalidInput)?;
                    digest.update(&chunk);
                }
                Ok((size, digest.finalize_hex()))
            })
            .await
            .map_err(|_| ObjectError::Deadline)?
        });
        self.runtime.restore(runtime);
        result
    }

    /// Delete the listed generation only if its metadata has not changed since listing.
    /// `false` means confirmed absence; a failed precondition is `Conflict`.
    pub fn delete_generation_with_metageneration(
        &mut self,
        bucket: &str,
        object: &str,
        generation: u64,
        metageneration: u64,
        timeout: Duration,
    ) -> Result<bool, ObjectError> {
        let metageneration = positive_version(metageneration)?;
        positive_version(generation)?;
        if timeout.is_zero() {
            return Err(ObjectError::Deadline);
        }
        let request = super::exact_delete_request(bucket, object, generation)
            .map_err(|_| ObjectError::InvalidInput)?
            .set_if_metageneration_match(metageneration);
        let runtime = self.runtime.take().map_err(|_| ObjectError::Storage)?;
        let result = runtime.block_on(async {
            tokio::time::timeout(timeout, async {
                match self
                    .object_control()
                    .await?
                    .delete_object()
                    .with_request(request)
                    .send()
                    .await
                {
                    Ok(()) => Ok(true),
                    Err(error) if super::is_not_found(&error) => Ok(false),
                    Err(error) => Err(storage_error(error)),
                }
            })
            .await
            .map_err(|_| ObjectError::Deadline)?
        });
        self.runtime.restore(runtime);
        result
    }
}

#[cfg(test)]
#[path = "../../tests/unit/objects.rs"]
mod tests;
