//! The in-memory Cloud Storage client the adapters' unit tests share. The BigQuery adapter includes
//! this file by path, so one fake serves both.
use runnel_core::commit::{CasResult, CommitError, VersionedObject};
use runnel_core::execution::ExecutionError;
use runnel_gcs_client::StorageClient;
use sha2::Digest;
use std::time::Duration;

#[derive(Default)]
pub(crate) struct FakeStorage {
    pub(crate) write_access_checks: Vec<String>,
    pub(crate) requests: Vec<(String, String, Vec<u8>)>,
    pub(crate) control: std::collections::HashMap<String, VersionedObject>,
    pub(crate) output: std::collections::HashMap<String, VersionedObject>,
    pub(crate) next_generation: u64,
    pub(crate) cas_calls: usize,
    pub(crate) conflict_cas_on: Option<usize>,
    pub(crate) lose_cas_response_on: Option<usize>,
    /// Store the next upload but answer it with an error, as a lost response does.
    pub(crate) lose_put_response: bool,
    /// When a listed object was last written, by path (default: long ago).
    pub(crate) updated_at: std::collections::HashMap<String, chrono::DateTime<chrono::Utc>>,
    /// Server-side copies asked for, counting refused ones.
    pub(crate) copy_calls: usize,
    /// Fail the copy call with this number (1-based) without copying, as a crash or an outage
    /// does.
    pub(crate) fail_copy_on: Option<usize>,
    /// Wait this long inside every deletion, as a slow store does.
    pub(crate) delete_delay: Duration,
    /// An upload takes this long, or all of its timeout when that is shorter, and then fails as a
    /// timeout does without storing anything.
    pub(crate) put_delay: Duration,
    /// The timeouts each upload and each verification of an existing object were given.
    pub(crate) put_timeouts: Vec<Duration>,
    pub(crate) verify_timeouts: Vec<Duration>,
    /// Fail every counted listing with a storage failure after this many objects, as a store
    /// that errors part way through its pages does.
    pub(crate) fail_listing_after: Option<usize>,
}

impl StorageClient for FakeStorage {
    /// The scheme of the Google Cloud Storage client this double stands in for.
    fn location_scheme(&self) -> &'static str {
        "gs://"
    }

    fn check_write_access(
        &mut self,
        bucket: &str,
        timeout: Duration,
    ) -> Result<(), ExecutionError> {
        if timeout.is_zero() {
            return Err(ExecutionError::Deadline);
        }
        self.write_access_checks.push(bucket.to_owned());
        Ok(())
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
        self.put_timeouts.push(timeout);
        if !self.put_delay.is_zero() {
            std::thread::sleep(self.put_delay.min(timeout));
            if self.put_delay >= timeout {
                return Err(ExecutionError::Deadline);
            }
        }
        let key = format!("{bucket}/{object}");
        if self.control.contains_key(&key) {
            return Err(ExecutionError::Sink);
        }
        self.next_generation += 1;
        let generation = self.next_generation;
        self.requests
            .push((bucket.into(), object.into(), data.clone()));
        self.output.insert(
            key.clone(),
            VersionedObject {
                bytes: data.clone(),
                generation,
            },
        );
        self.control.insert(
            key,
            VersionedObject {
                bytes: data,
                generation,
            },
        );
        if std::mem::take(&mut self.lose_put_response) {
            return Err(ExecutionError::Sink);
        }
        Ok(generation)
    }

    fn read_control(
        &mut self,
        bucket: &str,
        object: &str,
        _: Duration,
    ) -> Result<Option<VersionedObject>, CommitError> {
        Ok(self.control.get(&format!("{bucket}/{object}")).cloned())
    }

    fn list_objects(
        &mut self,
        bucket: &str,
        prefix: &str,
        _: Duration,
    ) -> Result<Vec<runnel_core::commit::StagedListing>, CommitError> {
        let scope = format!("{bucket}/");
        let mut listed = self
            .output
            .iter()
            .filter_map(|(key, object)| {
                let path = key.strip_prefix(&scope)?;
                path.starts_with(prefix)
                    .then(|| runnel_core::commit::StagedListing {
                        path: path.to_owned(),
                        generation: object.generation,
                        // Written long ago, unless a test says otherwise.
                        updated_at: self
                            .updated_at
                            .get(path)
                            .copied()
                            .unwrap_or(chrono::DateTime::UNIX_EPOCH),
                        bytes: object.bytes.len() as u64,
                    })
            })
            .collect::<Vec<_>>();
        listed.sort_by(|a, b| a.path.cmp(&b.path));
        Ok(listed)
    }

    fn list_objects_limited_counted(
        &mut self,
        bucket: &str,
        prefix: &str,
        max_objects: usize,
        timeout: Duration,
    ) -> Result<Vec<runnel_core::commit::StagedListing>, runnel_gcs_client::ListingFailure> {
        let listed = self.list_objects(bucket, prefix, timeout)?;
        if let Some(after) = self.fail_listing_after {
            return Err(runnel_gcs_client::ListingFailure::new(
                CommitError::StoreFailure,
                after.min(listed.len()) as u64,
            ));
        }
        if listed.len() > max_objects {
            return Err(CommitError::StagingLimitExceeded.into());
        }
        Ok(listed)
    }

    fn list_sized_objects(
        &mut self,
        bucket: &str,
        prefix: &str,
        max_objects: usize,
        timeout: Duration,
    ) -> Result<Vec<runnel_core::commit::ListedObject>, CommitError> {
        let listed = self.list_objects(bucket, prefix, timeout)?;
        if listed.len() > max_objects {
            return Err(CommitError::StagingLimitExceeded);
        }
        Ok(listed
            .into_iter()
            .map(|object| runnel_core::commit::ListedObject {
                bytes: self.output[&format!("{bucket}/{}", object.path)]
                    .bytes
                    .len() as u64,
                path: object.path,
                generation: object.generation,
                updated_at: object.updated_at,
            })
            .collect())
    }

    fn delete_generation(
        &mut self,
        bucket: &str,
        object: &str,
        generation: u64,
        _: Duration,
    ) -> Result<bool, CommitError> {
        std::thread::sleep(self.delete_delay);
        let key = format!("{bucket}/{object}");
        match self.output.get(&key) {
            Some(existing) if existing.generation == generation => {
                self.output.remove(&key);
                self.control.remove(&key);
                Ok(true)
            }
            _ => Ok(false),
        }
    }

    fn read_generation(
        &mut self,
        bucket: &str,
        object: &str,
        generation: u64,
        max_bytes: usize,
        _: Duration,
    ) -> Result<Option<Vec<u8>>, CommitError> {
        match self.output.get(&format!("{bucket}/{object}")) {
            Some(stored) if stored.generation == generation => {
                if stored.bytes.len() > max_bytes {
                    return Err(CommitError::ViewMaterializationLimitExceeded);
                }
                Ok(Some(stored.bytes.clone()))
            }
            _ => Ok(None),
        }
    }

    fn copy_object_create_only(
        &mut self,
        bucket: &str,
        source: &str,
        source_generation: u64,
        destination: &str,
        _: Duration,
    ) -> Result<Option<u64>, CommitError> {
        self.copy_calls += 1;
        if self.fail_copy_on == Some(self.copy_calls) {
            return Err(CommitError::StoreFailure);
        }
        let bytes = match self.output.get(&format!("{bucket}/{source}")) {
            Some(stored) if stored.generation == source_generation => stored.bytes.clone(),
            _ => return Err(CommitError::InvalidPreparedOutput),
        };
        let key = format!("{bucket}/{destination}");
        if self.output.contains_key(&key) {
            return Ok(None);
        }
        self.next_generation += 1;
        let generation = self.next_generation;
        self.output
            .insert(key, VersionedObject { bytes, generation });
        Ok(Some(generation))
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
        self.verify_timeouts.push(timeout);
        Ok(self
            .output
            .get(&format!("{bucket}/{object}"))
            .filter(|existing| {
                existing.bytes.len() as u64 == bytes
                    && hex::encode(sha2::Sha256::digest(&existing.bytes)) == sha256
            })
            .map(|existing| existing.generation))
    }

    fn compare_exchange_control(
        &mut self,
        bucket: &str,
        object: &str,
        expected_generation: Option<u64>,
        data: Vec<u8>,
        _: Duration,
    ) -> Result<CasResult, CommitError> {
        self.cas_calls += 1;
        let key = format!("{bucket}/{object}");
        let current = self.control.get(&key).map(|value| value.generation);
        if current != expected_generation {
            return Ok(CasResult::Conflict);
        }
        if self.conflict_cas_on == Some(self.cas_calls) {
            self.requests.push((bucket.into(), object.into(), data));
            let bytes = self.control[&key].bytes.clone();
            self.next_generation += 1;
            self.control.insert(
                key,
                VersionedObject {
                    bytes,
                    generation: self.next_generation,
                },
            );
            return Ok(CasResult::Conflict);
        }
        self.requests
            .push((bucket.into(), object.into(), data.clone()));
        self.next_generation += 1;
        let generation = self.next_generation;
        self.control.insert(
            key,
            VersionedObject {
                bytes: data,
                generation,
            },
        );
        if self.lose_cas_response_on == Some(self.cas_calls) {
            Err(CommitError::StoreFailure)
        } else {
            Ok(CasResult::Written { generation })
        }
    }

    fn verify_output_control(
        &mut self,
        bucket: &str,
        expected: &runnel_core::commit::ObjectRef,
        _: Duration,
    ) -> Result<(), CommitError> {
        let object = self
            .output
            .get(&format!("{bucket}/{}", expected.path))
            .ok_or(CommitError::InvalidPreparedOutput)?;
        if object.generation != expected.generation
            || object.bytes.len() as u64 != expected.bytes
            || hex::encode(sha2::Sha256::digest(&object.bytes)) != expected.sha256
        {
            return Err(CommitError::InvalidPreparedOutput);
        }
        Ok(())
    }

    fn read_output_control(
        &mut self,
        bucket: &str,
        expected: &runnel_core::commit::ObjectRef,
        max_bytes: usize,
        _: Duration,
    ) -> Result<Vec<u8>, CommitError> {
        let object = self
            .output
            .get(&format!("{bucket}/{}", expected.path))
            .ok_or(CommitError::StoreFailure)?;
        if object.generation != expected.generation
            || object.bytes.len() as u64 != expected.bytes
            || object.bytes.len() > max_bytes
            || hex::encode(sha2::Sha256::digest(&object.bytes)) != expected.sha256
        {
            return Err(CommitError::InvalidPreparedOutput);
        }
        Ok(object.bytes.clone())
    }
}
