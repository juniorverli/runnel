//! The production Cloud Storage client: Google's official SDK clients, built on first use with ADC.
mod objects;
pub use objects::{ObjectError, ObjectMetadata, StreamingUpload, take_storage_class};

use google_cloud_storage::client::{Storage, StorageControl};
use runnel_core::{
    commit::{CasResult, CommitError, VersionedObject},
    execution::ExecutionError,
};
use runnel_gcp_auth::LazyRuntime;
use runnel_object_store::{ListingFailure, StorageClient};
use std::time::Duration;

/// The permissions a run needs on its bucket, which `check_write_access` asks the service about.
/// A run creates the staged parts, creates the commit pointer and then replaces it, and Cloud
/// Storage requires `storage.objects.delete` as well as `storage.objects.create` to replace an
/// object, so an identity that may only create objects passes the first run and fails the second.
/// It reads and verifies what it wrote (`get`) and lists a prefix to recover a run and to find
/// the staged objects of a collection (`list`).
pub const RUN_PERMISSIONS: [&str; 4] = [
    "storage.objects.create",
    "storage.objects.delete",
    "storage.objects.get",
    "storage.objects.list",
];

/// The permissions of [`RUN_PERMISSIONS`] that `granted` (the service's answer) does not hold.
fn missing_permissions(granted: &[String]) -> Vec<&'static str> {
    RUN_PERMISSIONS
        .into_iter()
        .filter(|needed| {
            !granted
                .iter()
                .any(|permission| permission.as_str() == *needed)
        })
        .collect()
}

fn verify_output_metadata(
    expected: &runnel_core::commit::ObjectRef,
    generation: u64,
    size: u64,
    sha256: &str,
) -> Result<(), CommitError> {
    if generation != expected.generation || size != expected.bytes || sha256 != expected.sha256 {
        return Err(CommitError::InvalidPreparedOutput);
    }
    Ok(())
}

fn output_verification_error(error: google_cloud_gax::error::Error) -> CommitError {
    // Only a confirmed absence proves the saved output cannot be resumed. Transport,
    // permission and timeout failures leave its integrity unknown.
    if is_not_found(&error) {
        CommitError::InvalidPreparedOutput
    } else {
        CommitError::StoreFailure
    }
}

fn is_not_found(error: &google_cloud_gax::error::Error) -> bool {
    error.http_status_code() == Some(404)
        || error
            .status()
            .is_some_and(|status| status.code == google_cloud_gax::error::rpc::Code::NotFound)
}

fn exact_delete_request(
    bucket: &str,
    object: &str,
    generation: u64,
) -> Result<google_cloud_storage::model::DeleteObjectRequest, CommitError> {
    // Zero means "latest" to the API and must never be used for cleanup.
    let generation = i64::try_from(generation)
        .ok()
        .filter(|generation| *generation > 0)
        .ok_or(CommitError::StoreFailure)?;
    Ok(google_cloud_storage::model::DeleteObjectRequest::new()
        .set_bucket(format!("projects/_/buckets/{bucket}"))
        .set_object(object)
        .set_generation(generation)
        .set_if_generation_match(generation))
}

fn delete_error(error: &google_cloud_gax::error::Error) -> Result<bool, CommitError> {
    if is_not_found(error) {
        Ok(false)
    } else {
        // FailedPrecondition can also mean a hold or retention policy, so it
        // does not by itself prove that the generation was replaced.
        Err(CommitError::StoreFailure)
    }
}

/// A create-only precondition the destination failed: the object already exists. JSON reports
/// HTTP 412 and gRPC `FailedPrecondition`.
fn is_precondition_failed(error: &google_cloud_gax::error::Error) -> bool {
    error.http_status_code() == Some(412)
        || error.status().is_some_and(|status| {
            status.code == google_cloud_gax::error::rpc::Code::FailedPrecondition
        })
}

/// What a failed create-only copy means: the destination exists (`None`), the source generation
/// is gone (`InvalidPreparedOutput`), or the outcome is unknown (`StoreFailure`).
fn copy_error(error: &google_cloud_gax::error::Error) -> Result<Option<u64>, CommitError> {
    if is_precondition_failed(error) {
        Ok(None)
    } else if is_not_found(error) {
        Err(CommitError::InvalidPreparedOutput)
    } else {
        Err(CommitError::StoreFailure)
    }
}

/// The request of a create-only, generation-pinned copy within one bucket.
fn copy_request(
    bucket: &str,
    source: &str,
    source_generation: u64,
    destination: &str,
) -> Result<google_cloud_storage::model::RewriteObjectRequest, CommitError> {
    // Zero means "latest" to the API: a copy always names the exact generation it publishes.
    let generation = i64::try_from(source_generation)
        .ok()
        .filter(|generation| *generation > 0)
        .ok_or(CommitError::StoreFailure)?;
    let bucket = format!("projects/_/buckets/{bucket}");
    Ok(google_cloud_storage::model::RewriteObjectRequest::new()
        .set_source_bucket(bucket.clone())
        .set_source_object(source)
        .set_source_generation(generation)
        .set_destination_bucket(bucket)
        .set_destination_name(destination)
        .set_if_generation_match(0))
}

#[derive(Default)]
pub struct GoogleStorageClient {
    client: Option<Storage>,
    control_client: Option<StorageControl>,
    runtime: LazyRuntime,
}

impl GoogleStorageClient {
    /// Use explicitly constructed clients and their still-live runtime instead of ADC.
    /// The caller is responsible for constructing both clients with the intended identity.
    pub fn from_bound_clients(
        runtime: tokio::runtime::Runtime,
        storage: Storage,
        control: StorageControl,
    ) -> Self {
        Self {
            runtime: LazyRuntime::with_runtime(runtime),
            client: Some(storage),
            control_client: Some(control),
        }
    }

    /// Lists the objects under `prefix`, page by page. A failure, a timeout included, carries the
    /// number of objects held when it happened.
    fn list_sized_counted(
        &mut self,
        bucket: &str,
        prefix: &str,
        max_objects: usize,
        timeout: Duration,
    ) -> Result<Vec<runnel_core::commit::ListedObject>, ListingFailure> {
        use google_cloud_gax::paginator::ItemPaginator;
        if timeout.is_zero() {
            return Err(CommitError::StoreFailure.into());
        }
        let runtime = self
            .runtime
            .take()
            .map_err(|_| ListingFailure::from(CommitError::StoreFailure))?;
        // The list lives outside the future: a timeout drops the future, and the count must
        // survive it.
        let mut listed: Vec<runnel_core::commit::ListedObject> = Vec::new();
        let result = runtime.block_on(async {
            tokio::time::timeout(timeout, async {
                if self.control_client.is_none() {
                    self.control_client = Some(
                        StorageControl::builder()
                            .build()
                            .await
                            .map_err(|_| CommitError::StoreFailure)?,
                    );
                }
                let mut items = self
                    .control_client
                    .as_ref()
                    .ok_or(CommitError::StoreFailure)?
                    .list_objects()
                    .set_parent(format!("projects/_/buckets/{bucket}"))
                    .set_prefix(prefix)
                    .by_item();
                while let Some(item) = items.next().await {
                    let item = item.map_err(|_| CommitError::StoreFailure)?;
                    if listed.len() >= max_objects {
                        return Err(CommitError::StagingLimitExceeded);
                    }
                    let updated = item.update_time.as_ref().ok_or(CommitError::StoreFailure)?;
                    listed.push(runnel_core::commit::ListedObject {
                        path: item.name.clone(),
                        generation: u64::try_from(item.generation)
                            .map_err(|_| CommitError::StoreFailure)?,
                        updated_at: chrono::DateTime::from_timestamp(
                            updated.seconds(),
                            u32::try_from(updated.nanos()).unwrap_or(0),
                        )
                        .ok_or(CommitError::StoreFailure)?,
                        bytes: u64::try_from(item.size).map_err(|_| CommitError::StoreFailure)?,
                    });
                }
                Ok::<(), CommitError>(())
            })
            .await
            .map_err(|_| CommitError::StoreFailure)?
        });
        self.runtime.restore(runtime);
        match result {
            Ok(()) => Ok(listed),
            Err(error) => Err(ListingFailure::new(error, listed.len() as u64)),
        }
    }

    async fn ensure_client(&mut self) -> Result<(), ExecutionError> {
        if self.client.is_none() {
            self.client = Some(
                Storage::builder()
                    .build()
                    .await
                    .map_err(|_| ExecutionError::Sink)?,
            );
        }
        Ok(())
    }

    /// Stream `spool` to a new object, only when none exists yet (generation 0), and return the
    /// generation it was written at. The whole call, including building the client, shares `timeout`.
    pub fn create_object(
        &mut self,
        bucket: &str,
        object: &str,
        spool: std::fs::File,
        timeout: Duration,
    ) -> Result<u64, ExecutionError> {
        if timeout.is_zero() {
            return Err(ExecutionError::Deadline);
        }
        let runtime = self.runtime.take().map_err(|_| ExecutionError::Sink)?;
        let result = runtime.block_on(async {
            tokio::time::timeout(timeout, async {
                self.ensure_client().await?;
                let spool = tokio::fs::File::from_std(spool);
                let stored = self
                    .client
                    .as_ref()
                    .ok_or(ExecutionError::Sink)?
                    .write_object(
                        format!("projects/_/buckets/{bucket}"),
                        object.to_owned(),
                        spool,
                    )
                    .set_if_generation_match(0)
                    .send_unbuffered()
                    .await
                    .map_err(|_| ExecutionError::Sink)?;
                u64::try_from(stored.generation).map_err(|_| ExecutionError::Sink)
            })
            .await
            .map_err(|_| ExecutionError::Deadline)?
        });
        self.runtime.restore(runtime);
        result
    }
}

async fn verify_gcs_object(
    client: &Storage,
    bucket: &str,
    expected: &runnel_core::commit::ObjectRef,
) -> Result<(), CommitError> {
    use sha2::Digest;
    let mut response = client
        .read_object(
            format!("projects/_/buckets/{bucket}"),
            expected.path.clone(),
        )
        .set_generation(
            i64::try_from(expected.generation).map_err(|_| CommitError::InvalidPreparedOutput)?,
        )
        .send()
        .await
        .map_err(output_verification_error)?;
    let generation =
        u64::try_from(response.object().generation).map_err(|_| CommitError::StoreFailure)?;
    let mut size = 0_u64;
    let mut digest = sha2::Sha256::new();
    while let Some(chunk) = response.next().await {
        let chunk = chunk.map_err(|_| CommitError::StoreFailure)?;
        size = size
            .checked_add(chunk.len() as u64)
            .ok_or(CommitError::InvalidPreparedOutput)?;
        if size > expected.bytes {
            return Err(CommitError::InvalidPreparedOutput);
        }
        digest.update(&chunk);
    }
    verify_output_metadata(expected, generation, size, &hex::encode(digest.finalize()))
}

async fn collect_verification_tasks(
    mut tasks: tokio::task::JoinSet<Result<(), CommitError>>,
) -> Result<(), CommitError> {
    let mut failed = false;
    while let Some(result) = tasks.join_next().await {
        match result {
            Ok(Ok(())) => {}
            Ok(Err(CommitError::InvalidPreparedOutput)) => {
                return Err(CommitError::InvalidPreparedOutput);
            }
            _ => failed = true,
        }
    }
    if failed {
        Err(CommitError::StoreFailure)
    } else {
        Ok(())
    }
}

impl StorageClient for GoogleStorageClient {
    fn location_scheme(&self) -> &'static str {
        "gs://"
    }

    fn read_latest_bounded(
        &mut self,
        bucket: &str,
        object: &str,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<Option<VersionedObject>, CommitError> {
        if timeout.is_zero() || max_bytes == 0 {
            return Err(CommitError::StoreFailure);
        }
        let runtime = self.runtime.take().map_err(|_| CommitError::StoreFailure)?;
        let result = runtime.block_on(async {
            tokio::time::timeout(timeout, async {
                self.ensure_client()
                    .await
                    .map_err(|_| CommitError::StoreFailure)?;
                let mut response = match self
                    .client
                    .as_ref()
                    .ok_or(CommitError::StoreFailure)?
                    .read_object(format!("projects/_/buckets/{bucket}"), object)
                    .send()
                    .await
                {
                    Ok(response) => response,
                    Err(error) if is_not_found(&error) => return Ok(None),
                    Err(_) => return Err(CommitError::StoreFailure),
                };
                let generation = u64::try_from(response.object().generation)
                    .map_err(|_| CommitError::StoreFailure)?;
                let mut bytes = Vec::new();
                while let Some(chunk) = response.next().await {
                    let chunk = chunk.map_err(|_| CommitError::StoreFailure)?;
                    if bytes.len().saturating_add(chunk.len()) > max_bytes {
                        return Err(CommitError::ViewMaterializationLimitExceeded);
                    }
                    bytes.extend_from_slice(&chunk);
                }
                Ok(Some(VersionedObject { bytes, generation }))
            })
            .await
            .map_err(|_| CommitError::StoreFailure)?
        });
        self.runtime.restore(runtime);
        result
    }
    fn check_write_access(
        &mut self,
        bucket: &str,
        timeout: Duration,
    ) -> Result<(), ExecutionError> {
        if timeout.is_zero() {
            return Err(ExecutionError::Deadline);
        }
        let runtime = self.runtime.take().map_err(|_| ExecutionError::Sink)?;
        let result = runtime.block_on(async {
            tokio::time::timeout(timeout, async {
                if self.control_client.is_none() {
                    self.control_client = Some(
                        StorageControl::builder()
                            .build()
                            .await
                            .map_err(|_| ExecutionError::Sink)?,
                    );
                }
                let response = self
                    .control_client
                    .as_ref()
                    .ok_or(ExecutionError::Sink)?
                    .test_iam_permissions()
                    .set_resource(format!("projects/_/buckets/{bucket}"))
                    .set_permissions(RUN_PERMISSIONS)
                    .send()
                    .await
                    .map_err(|_| ExecutionError::Sink)?;
                if missing_permissions(&response.permissions).is_empty() {
                    Ok(())
                } else {
                    Err(ExecutionError::Sink)
                }
            })
            .await
            .map_err(|_| ExecutionError::Deadline)?
        });
        self.runtime.restore(runtime);
        result
    }

    fn put(
        &mut self,
        bucket: &str,
        object: &str,
        data: Vec<u8>,
        timeout: Duration,
    ) -> Result<u64, ExecutionError> {
        if timeout.is_zero() {
            return Err(ExecutionError::Deadline);
        }
        let runtime = self.runtime.get().map_err(|_| ExecutionError::Sink)?;
        runtime.block_on(async {
            tokio::time::timeout(timeout, async {
                if self.client.is_none() {
                    self.client = Some(
                        Storage::builder()
                            .build()
                            .await
                            .map_err(|_| ExecutionError::Sink)?,
                    );
                }
                let stored = self
                    .client
                    .as_ref()
                    .ok_or(ExecutionError::Sink)?
                    .write_object(
                        format!("projects/_/buckets/{bucket}"),
                        object.to_owned(),
                        bytes::Bytes::from(data),
                    )
                    .set_if_generation_match(0)
                    .send_buffered()
                    .await
                    .map_err(|_| ExecutionError::Sink)?;
                u64::try_from(stored.generation).map_err(|_| ExecutionError::Sink)
            })
            .await
            .map_err(|_| ExecutionError::Deadline)?
        })
    }

    fn read_control(
        &mut self,
        bucket: &str,
        object: &str,
        timeout: Duration,
    ) -> Result<Option<VersionedObject>, CommitError> {
        if timeout.is_zero() {
            return Err(CommitError::StoreFailure);
        }
        let runtime = self.runtime.take().map_err(|_| CommitError::StoreFailure)?;
        let result = runtime.block_on(async {
            tokio::time::timeout(timeout, async {
                self.ensure_client()
                    .await
                    .map_err(|_| CommitError::StoreFailure)?;
                let response = match self
                    .client
                    .as_ref()
                    .ok_or(CommitError::StoreFailure)?
                    .read_object(format!("projects/_/buckets/{bucket}"), object)
                    .send()
                    .await
                {
                    Ok(response) => response,
                    Err(error) if is_not_found(&error) => return Ok(None),
                    Err(_) => return Err(CommitError::StoreFailure),
                };
                let generation = u64::try_from(response.object().generation)
                    .map_err(|_| CommitError::StoreFailure)?;
                let mut response = response;
                let mut bytes = Vec::new();
                while let Some(chunk) = response.next().await {
                    let chunk = chunk.map_err(|_| CommitError::StoreFailure)?;
                    if bytes.len().saturating_add(chunk.len())
                        > runnel_core::commit::MAX_POINTER_BYTES
                    {
                        return Err(CommitError::PointerTooLarge);
                    }
                    bytes.extend_from_slice(&chunk);
                }
                Ok(Some(VersionedObject { bytes, generation }))
            })
            .await
            .map_err(|_| CommitError::StoreFailure)?
        });
        self.runtime.restore(runtime);
        result
    }

    fn read_generation(
        &mut self,
        bucket: &str,
        object: &str,
        generation: u64,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<Option<Vec<u8>>, CommitError> {
        // Zero means "latest" to the API: a listed generation is never zero.
        let generation = i64::try_from(generation)
            .ok()
            .filter(|generation| *generation > 0)
            .ok_or(CommitError::StoreFailure)?;
        if timeout.is_zero() {
            return Err(CommitError::StoreFailure);
        }
        let runtime = self.runtime.take().map_err(|_| CommitError::StoreFailure)?;
        let result = runtime.block_on(async {
            tokio::time::timeout(timeout, async {
                self.ensure_client()
                    .await
                    .map_err(|_| CommitError::StoreFailure)?;
                let mut response = match self
                    .client
                    .as_ref()
                    .ok_or(CommitError::StoreFailure)?
                    .read_object(format!("projects/_/buckets/{bucket}"), object)
                    .set_generation(generation)
                    .send()
                    .await
                {
                    Ok(response) => response,
                    Err(error) if is_not_found(&error) => return Ok(None),
                    Err(_) => return Err(CommitError::StoreFailure),
                };
                let mut bytes = Vec::new();
                while let Some(chunk) = response.next().await {
                    let chunk = chunk.map_err(|_| CommitError::StoreFailure)?;
                    if bytes.len().saturating_add(chunk.len()) > max_bytes {
                        return Err(CommitError::ViewMaterializationLimitExceeded);
                    }
                    bytes.extend_from_slice(&chunk);
                }
                Ok(Some(bytes))
            })
            .await
            .map_err(|_| CommitError::StoreFailure)?
        });
        self.runtime.restore(runtime);
        result
    }

    fn verify_output_control(
        &mut self,
        bucket: &str,
        expected: &runnel_core::commit::ObjectRef,
        timeout: Duration,
    ) -> Result<(), CommitError> {
        if timeout.is_zero() {
            return Err(CommitError::StoreFailure);
        }
        let runtime = self.runtime.take().map_err(|_| CommitError::StoreFailure)?;
        let result = runtime.block_on(async {
            tokio::time::timeout(timeout, async {
                self.ensure_client()
                    .await
                    .map_err(|_| CommitError::StoreFailure)?;
                verify_gcs_object(
                    self.client.as_ref().ok_or(CommitError::StoreFailure)?,
                    bucket,
                    expected,
                )
                .await
            })
            .await
            .map_err(|_| CommitError::StoreFailure)?
        });
        self.runtime.restore(runtime);
        result
    }

    fn output_verification_batch_size(&self) -> usize {
        8
    }

    fn verify_outputs_control(
        &mut self,
        bucket: &str,
        objects: &[runnel_core::commit::ObjectRef],
        timeout: Duration,
    ) -> Result<(), CommitError> {
        if timeout.is_zero() || objects.len() > 8 {
            return Err(CommitError::StoreFailure);
        }
        let runtime = self.runtime.take().map_err(|_| CommitError::StoreFailure)?;
        let result = runtime.block_on(async {
            tokio::time::timeout(timeout, async {
                self.ensure_client()
                    .await
                    .map_err(|_| CommitError::StoreFailure)?;
                let client = self
                    .client
                    .as_ref()
                    .ok_or(CommitError::StoreFailure)?
                    .clone();
                let mut tasks = tokio::task::JoinSet::new();
                for object in objects {
                    let client = client.clone();
                    let bucket = bucket.to_owned();
                    let object = object.clone();
                    tasks.spawn(async move { verify_gcs_object(&client, &bucket, &object).await });
                }
                collect_verification_tasks(tasks).await
            })
            .await
            .map_err(|_| CommitError::StoreFailure)?
        });
        self.runtime.restore(runtime);
        result
    }

    fn list_objects(
        &mut self,
        bucket: &str,
        prefix: &str,
        timeout: Duration,
    ) -> Result<Vec<runnel_core::commit::StagedListing>, CommitError> {
        self.list_objects_limited(bucket, prefix, usize::MAX, timeout)
    }

    fn list_objects_limited(
        &mut self,
        bucket: &str,
        prefix: &str,
        max_objects: usize,
        timeout: Duration,
    ) -> Result<Vec<runnel_core::commit::StagedListing>, CommitError> {
        self.list_objects_limited_counted(bucket, prefix, max_objects, timeout)
            .map_err(|failure| failure.error)
    }

    fn list_objects_limited_counted(
        &mut self,
        bucket: &str,
        prefix: &str,
        max_objects: usize,
        timeout: Duration,
    ) -> Result<Vec<runnel_core::commit::StagedListing>, ListingFailure> {
        Ok(self
            .list_sized_counted(bucket, prefix, max_objects, timeout)?
            .into_iter()
            .map(|object| runnel_core::commit::StagedListing {
                path: object.path,
                generation: object.generation,
                updated_at: object.updated_at,
                bytes: object.bytes,
            })
            .collect())
    }

    fn list_sized_objects(
        &mut self,
        bucket: &str,
        prefix: &str,
        max_objects: usize,
        timeout: Duration,
    ) -> Result<Vec<runnel_core::commit::ListedObject>, CommitError> {
        self.list_sized_counted(bucket, prefix, max_objects, timeout)
            .map_err(|failure| failure.error)
    }

    fn delete_generation(
        &mut self,
        bucket: &str,
        object: &str,
        generation: u64,
        timeout: Duration,
    ) -> Result<bool, CommitError> {
        if timeout.is_zero() {
            return Err(CommitError::StoreFailure);
        }
        let request = exact_delete_request(bucket, object, generation)?;
        let runtime = self.runtime.take().map_err(|_| CommitError::StoreFailure)?;
        let result = runtime.block_on(async {
            tokio::time::timeout(timeout, async {
                if self.control_client.is_none() {
                    self.control_client = Some(
                        StorageControl::builder()
                            .build()
                            .await
                            .map_err(|_| CommitError::StoreFailure)?,
                    );
                }
                match self
                    .control_client
                    .as_ref()
                    .ok_or(CommitError::StoreFailure)?
                    .delete_object()
                    .with_request(request)
                    .send()
                    .await
                {
                    Ok(_) => Ok(true),
                    Err(error) => delete_error(&error),
                }
            })
            .await
            .map_err(|_| CommitError::StoreFailure)?
        });
        self.runtime.restore(runtime);
        result
    }

    fn copy_object_create_only(
        &mut self,
        bucket: &str,
        source: &str,
        source_generation: u64,
        destination: &str,
        timeout: Duration,
    ) -> Result<Option<u64>, CommitError> {
        use google_cloud_storage::builder_ext::RewriteObjectExt;
        if timeout.is_zero() {
            return Err(CommitError::StoreFailure);
        }
        let request = copy_request(bucket, source, source_generation, destination)?;
        let runtime = self.runtime.take().map_err(|_| CommitError::StoreFailure)?;
        let result = runtime.block_on(async {
            tokio::time::timeout(timeout, async {
                if self.control_client.is_none() {
                    self.control_client = Some(
                        StorageControl::builder()
                            .build()
                            .await
                            .map_err(|_| CommitError::StoreFailure)?,
                    );
                }
                match self
                    .control_client
                    .as_ref()
                    .ok_or(CommitError::StoreFailure)?
                    .rewrite_object()
                    .with_request(request)
                    .rewrite_until_done()
                    .await
                {
                    Ok(object) => u64::try_from(object.generation)
                        .ok()
                        .filter(|generation| *generation > 0)
                        .map(Some)
                        .ok_or(CommitError::StoreFailure),
                    Err(error) => copy_error(&error),
                }
            })
            .await
            .map_err(|_| CommitError::StoreFailure)?
        });
        self.runtime.restore(runtime);
        result
    }

    fn existing_object(
        &mut self,
        bucket: &str,
        object: &str,
        bytes: u64,
        sha256: &str,
        timeout: Duration,
    ) -> Result<Option<u64>, CommitError> {
        use sha2::Digest;
        if timeout.is_zero() {
            return Err(CommitError::StoreFailure);
        }
        let runtime = self.runtime.take().map_err(|_| CommitError::StoreFailure)?;
        let result = runtime.block_on(async {
            tokio::time::timeout(timeout, async {
                self.ensure_client()
                    .await
                    .map_err(|_| CommitError::StoreFailure)?;
                let mut response = match self
                    .client
                    .as_ref()
                    .ok_or(CommitError::StoreFailure)?
                    .read_object(format!("projects/_/buckets/{bucket}"), object.to_owned())
                    .send()
                    .await
                {
                    Ok(response) => response,
                    Err(error) if is_not_found(&error) => return Ok(None),
                    Err(_) => return Err(CommitError::StoreFailure),
                };
                let generation = u64::try_from(response.object().generation)
                    .map_err(|_| CommitError::StoreFailure)?;
                let mut size = 0_u64;
                let mut digest = sha2::Sha256::new();
                while let Some(chunk) = response.next().await {
                    let chunk = chunk.map_err(|_| CommitError::StoreFailure)?;
                    size = size.saturating_add(chunk.len() as u64);
                    if size > bytes {
                        return Ok(None);
                    }
                    digest.update(&chunk);
                }
                Ok((size == bytes && hex::encode(digest.finalize()) == sha256)
                    .then_some(generation))
            })
            .await
            .map_err(|_| CommitError::StoreFailure)?
        });
        self.runtime.restore(runtime);
        result
    }

    fn compare_exchange_control(
        &mut self,
        bucket: &str,
        object: &str,
        expected_generation: Option<u64>,
        data: Vec<u8>,
        timeout: Duration,
    ) -> Result<CasResult, CommitError> {
        if timeout.is_zero() || data.len() > runnel_core::commit::MAX_POINTER_BYTES {
            return Err(CommitError::StoreFailure);
        }
        let runtime = self.runtime.take().map_err(|_| CommitError::StoreFailure)?;
        let result = runtime.block_on(async {
            tokio::time::timeout(timeout, async {
                self.ensure_client()
                    .await
                    .map_err(|_| CommitError::StoreFailure)?;
                let expected = i64::try_from(expected_generation.unwrap_or(0))
                    .map_err(|_| CommitError::StoreFailure)?;
                let result = self
                    .client
                    .as_ref()
                    .ok_or(CommitError::StoreFailure)?
                    .write_object(
                        format!("projects/_/buckets/{bucket}"),
                        object.to_owned(),
                        bytes::Bytes::from(data),
                    )
                    .set_if_generation_match(expected)
                    .send_buffered()
                    .await;
                match result {
                    Ok(stored) => Ok(CasResult::Written {
                        generation: u64::try_from(stored.generation)
                            .map_err(|_| CommitError::StoreFailure)?,
                    }),
                    Err(error) if error.http_status_code() == Some(412) => Ok(CasResult::Conflict),
                    Err(_) => Err(CommitError::StoreFailure),
                }
            })
            .await
            .map_err(|_| CommitError::StoreFailure)?
        });
        self.runtime.restore(runtime);
        result
    }

    fn read_output_control(
        &mut self,
        bucket: &str,
        expected: &runnel_core::commit::ObjectRef,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<Vec<u8>, CommitError> {
        use sha2::Digest;
        if timeout.is_zero()
            || max_bytes == 0
            || expected.bytes > u64::try_from(max_bytes).unwrap_or(u64::MAX)
        {
            return Err(CommitError::InvalidPreparedOutput);
        }
        let expected_size =
            usize::try_from(expected.bytes).map_err(|_| CommitError::InvalidPreparedOutput)?;
        let runtime = self.runtime.take().map_err(|_| CommitError::StoreFailure)?;
        let result = runtime.block_on(async {
            tokio::time::timeout(timeout, async {
                self.ensure_client()
                    .await
                    .map_err(|_| CommitError::StoreFailure)?;
                let mut response = self
                    .client
                    .as_ref()
                    .ok_or(CommitError::StoreFailure)?
                    .read_object(
                        format!("projects/_/buckets/{bucket}"),
                        expected.path.clone(),
                    )
                    .set_generation(
                        i64::try_from(expected.generation)
                            .map_err(|_| CommitError::InvalidPreparedOutput)?,
                    )
                    .send()
                    .await
                    .map_err(output_verification_error)?;
                let generation = u64::try_from(response.object().generation)
                    .map_err(|_| CommitError::StoreFailure)?;
                let mut bytes = Vec::with_capacity(expected_size);
                let mut digest = sha2::Sha256::new();
                while let Some(chunk) = response.next().await {
                    let chunk = chunk.map_err(|_| CommitError::StoreFailure)?;
                    if bytes.len().saturating_add(chunk.len()) > max_bytes
                        || bytes.len().saturating_add(chunk.len()) > expected_size
                    {
                        return Err(CommitError::InvalidPreparedOutput);
                    }
                    digest.update(&chunk);
                    bytes.extend_from_slice(&chunk);
                }
                verify_output_metadata(
                    expected,
                    generation,
                    bytes.len() as u64,
                    &hex::encode(digest.finalize()),
                )?;
                Ok(bytes)
            })
            .await
            .map_err(|_| CommitError::StoreFailure)?
        });
        self.runtime.restore(runtime);
        result
    }
}

#[cfg(test)]
#[path = "../tests/unit/tests.rs"]
mod tests;
