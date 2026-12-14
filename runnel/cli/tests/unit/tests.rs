//! Fixtures shared by the command modules' unit tests. Most serve the GCS and
//! BigQuery run tests, which a build without those features (or without `http`,
//! which every configuration needs to validate) leaves out.
#[cfg(all(test, feature = "http", any(feature = "gcs", feature = "bigquery")))]
use std::path::Path;
use std::path::PathBuf;

use chrono::{DateTime, Utc};
use runnel_core::execution::ExecutionError;
#[cfg(all(test, feature = "http", any(feature = "gcs", feature = "bigquery")))]
use runnel_core::execution::{Clock, HttpPort, HttpRequest, HttpResponse, SecretPort, SecretValue};
use sha2::Digest;
use std::sync::atomic::{AtomicU64, Ordering};
use std::{fs, time::Duration};

// Declared once here: the command modules' tests and the integration tests that include this
// file all reach the fixture through this module.
#[path = "../../../../dev/test-fixtures/src/pipeline.rs"]
pub(crate) mod fixture_pipeline;

/// Load configuration with this binary's destination adapters registered.
#[cfg(all(test, feature = "http", any(feature = "gcs", feature = "bigquery")))]
pub(crate) fn load_files(
    source: &Path,
    pipeline: &Path,
    destination: &Path,
) -> Result<runnel_core::ValidatedConfiguration, runnel_core::ValidationFailure> {
    let _ = crate::register_destinations();
    fixture_pipeline::load(source, pipeline, destination)
}

static NEXT_FIXTURE_ID: AtomicU64 = AtomicU64::new(0);

pub(crate) struct FixtureDir(PathBuf);
impl FixtureDir {
    pub(crate) fn new() -> Self {
        let path = std::env::temp_dir().join(format!(
            "runnel-cli-engine-{}-{}",
            std::process::id(),
            NEXT_FIXTURE_ID.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&path).unwrap();
        Self(path)
    }
    pub(crate) fn write(&self, name: &str, contents: &str) -> PathBuf {
        let path = self.0.join(name);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(&path, contents).unwrap();
        path
    }
    #[cfg(all(test, feature = "http", any(feature = "gcs", feature = "bigquery")))]
    #[cfg_attr(not(feature = "airbyte-import"), allow(dead_code))]
    pub(crate) fn count(&self) -> usize {
        fs::read_dir(&self.0).unwrap().count()
    }
}
impl Drop for FixtureDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[cfg(all(test, feature = "http", any(feature = "gcs", feature = "bigquery")))]
pub(crate) struct Replies {
    pub(crate) calls: usize,
}
#[cfg(all(test, feature = "http", any(feature = "gcs", feature = "bigquery")))]
impl HttpPort for Replies {
    fn send(
        &mut self,
        request: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        assert!(request.url.starts_with("https://example.invalid/items"));
        self.calls += 1;
        Ok(HttpResponse {
            status: 200,
            headers: Default::default(),
            body: br#"{"items":[{"id":1}]}"#.to_vec(),
        })
    }
}

#[cfg(all(test, feature = "http", any(feature = "gcs", feature = "bigquery")))]
pub(crate) struct NoSecrets;
#[cfg(all(test, feature = "http", any(feature = "gcs", feature = "bigquery")))]
impl SecretPort for NoSecrets {
    fn access(&mut self, _: &str, _: Duration) -> Result<SecretValue, ExecutionError> {
        panic!("no secret lookup is permitted in the no-auth fixture")
    }
}

/// A clock at a chosen instant. The incremental fixtures use window dates after the shared
/// `FixedClock`, so a read or run that must consume them needs a clock at least as late.
#[cfg(all(test, feature = "http", any(feature = "gcs", feature = "bigquery")))]
pub(crate) struct ClockAt(pub(crate) DateTime<Utc>);
#[cfg(all(test, feature = "http", any(feature = "gcs", feature = "bigquery")))]
impl Clock for ClockAt {
    fn now(&self) -> DateTime<Utc> {
        self.0
    }
    fn elapsed(&self) -> Duration {
        Duration::ZERO
    }
    fn sleep(&mut self, _: Duration) {
        panic!("no retry is expected")
    }
}

#[cfg(all(test, feature = "http", any(feature = "gcs", feature = "bigquery")))]
pub(crate) struct FixedClock;
#[cfg(all(test, feature = "http", any(feature = "gcs", feature = "bigquery")))]
impl Clock for FixedClock {
    fn now(&self) -> DateTime<Utc> {
        DateTime::from_timestamp(1_700_000_000, 0).unwrap()
    }
    fn elapsed(&self) -> Duration {
        Duration::ZERO
    }
    fn sleep(&mut self, _: Duration) {
        panic!("no retry is expected")
    }
}

pub(crate) type StagedObjects = std::sync::Arc<std::sync::Mutex<Vec<(String, Vec<u8>)>>>;

#[derive(Clone, Default)]
pub(crate) struct Store {
    pub(crate) objects: StagedObjects,
    pub(crate) control: std::sync::Arc<std::sync::Mutex<ControlObjects>>,
    pub(crate) fail_output_read: bool,
    pub(crate) fail_verify_output: bool,
    pub(crate) fail_bigquery_success_once: bool,
    /// Advances a shared test clock after each committed-object read.
    pub(crate) output_read_clock: Option<(SharedTime, chrono::Duration)>,
    /// Control-store CAS count observed at the start of each output read.
    pub(crate) output_read_cas_calls: std::sync::Arc<std::sync::Mutex<Vec<usize>>>,
    /// Timeout each committed-object read receives.
    pub(crate) output_read_timeouts: std::sync::Arc<std::sync::Mutex<Vec<Duration>>>,
    /// Fence the owner on the first CAS after the next committed-object read.
    pub(crate) fence_next_cas_after_output_read: bool,
    /// Advances a shared test clock after each staged-output verification.
    pub(crate) verify_clock: Option<(SharedTime, chrono::Duration)>,
    /// Control-store CAS count observed at the start of each verification.
    pub(crate) verify_cas_calls: std::sync::Arc<std::sync::Mutex<Vec<usize>>>,
    /// Timeout each staged-output verification receives.
    pub(crate) verify_timeouts: std::sync::Arc<std::sync::Mutex<Vec<Duration>>>,
    /// How many staged objects the store verifies together; unset means one, the port default.
    pub(crate) verify_batch_size: Option<usize>,
    /// Fails the pointer write that first publishes an object whose path holds a fragment.
    pub(crate) cas_fault: Option<CasFault>,
}

/// Fails the pointer write that first publishes an object whose path holds `path_part`: the
/// first `failures` such writes fail. With `landed`, the pointer is written and the failure is
/// reported anyway, as a lost acknowledgement; without it the write does not land.
#[derive(Clone)]
pub(crate) struct CasFault {
    pub(crate) path_part: &'static str,
    pub(crate) landed: bool,
    pub(crate) failures: usize,
}

/// Whether `bytes`, a pointer, names an object whose path holds `part`.
fn pointer_holds(bytes: &[u8], part: &str) -> bool {
    serde_json::from_slice::<runnel_core::commit::CommitPointer>(bytes).is_ok_and(|pointer| {
        pointer
            .streams
            .values()
            .flat_map(|view| &view.objects)
            .any(|object| object.path.contains(part))
    })
}

impl Store {
    /// The result of a pointer write the configured fault fails, or `None` when it is not one.
    fn faulted_write(
        &mut self,
        path: &str,
        expected_generation: Option<u64>,
        bytes: &[u8],
    ) -> Option<Result<runnel_core::commit::CasResult, runnel_core::commit::CommitError>> {
        let fault = self.cas_fault.clone().filter(|fault| {
            fault.failures > 0
                && pointer_holds(bytes, fault.path_part)
                && !self
                    .control
                    .lock()
                    .unwrap()
                    .objects
                    .get(path)
                    .is_some_and(|current| pointer_holds(&current.bytes, fault.path_part))
        })?;
        if let Some(active) = self.cas_fault.as_mut() {
            active.failures -= 1;
        }
        if fault.landed {
            // The pointer moves, and only the acknowledgement is lost.
            let mut control = self.control.lock().unwrap();
            if control.objects.get(path).map(|object| object.generation) == expected_generation {
                control.next_generation += 1;
                let generation = control.next_generation;
                control.objects.insert(
                    path.into(),
                    runnel_core::commit::VersionedObject {
                        bytes: bytes.to_vec(),
                        generation,
                    },
                );
            }
        }
        Some(Err(runnel_core::commit::CommitError::StoreFailure))
    }
}

pub(crate) type SharedTime = std::sync::Arc<std::sync::Mutex<DateTime<Utc>>>;

#[derive(Default)]
pub(crate) struct ControlObjects {
    pub(crate) objects: std::collections::HashMap<String, runnel_core::commit::VersionedObject>,
    pub(crate) next_generation: u64,
    pub(crate) cas_calls: usize,
    pub(crate) fence_on_cas: Option<usize>,
    /// A process that died: every pointer write after this many writes fails and changes nothing, and
    /// so does every immutable record it would create.
    pub(crate) dead_after_cas: Option<usize>,
}

impl runnel_core::execution::ObjectPort for Store {
    fn put(&mut self, path: &str, data: Vec<u8>, _: Duration) -> Result<u64, ExecutionError> {
        let mut objects = self.objects.lock().unwrap();
        objects.push((path.to_owned(), data));
        Ok(objects.len() as u64)
    }
}

impl runnel_core::commit::CommitControlPort for Store {
    fn read(
        &mut self,
        path: &str,
        _: Duration,
    ) -> Result<Option<runnel_core::commit::VersionedObject>, runnel_core::commit::CommitError>
    {
        Ok(self.control.lock().unwrap().objects.get(path).cloned())
    }

    fn create_immutable(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        _: Duration,
    ) -> Result<u64, runnel_core::commit::CommitError> {
        if self.fail_bigquery_success_once && path.ends_with("/query-succeeded.json") {
            self.fail_bigquery_success_once = false;
            return Err(runnel_core::commit::CommitError::StoreFailure);
        }
        let mut control = self.control.lock().unwrap();
        // A process that died after its last pointer write creates nothing either.
        if control
            .dead_after_cas
            .is_some_and(|limit| control.cas_calls >= limit)
        {
            return Err(runnel_core::commit::CommitError::StoreFailure);
        }
        if control.objects.contains_key(path) {
            return Err(runnel_core::commit::CommitError::StoreFailure);
        }
        control.next_generation += 1;
        let generation = control.next_generation;
        control.objects.insert(
            path.into(),
            runnel_core::commit::VersionedObject { bytes, generation },
        );
        Ok(generation)
    }

    fn compare_and_swap(
        &mut self,
        path: &str,
        expected_generation: Option<u64>,
        bytes: Vec<u8>,
        _: Duration,
    ) -> Result<runnel_core::commit::CasResult, runnel_core::commit::CommitError> {
        if let Some(result) = self.faulted_write(path, expected_generation, &bytes) {
            return result;
        }
        let mut control = self.control.lock().unwrap();
        control.cas_calls += 1;
        if control
            .dead_after_cas
            .is_some_and(|limit| control.cas_calls > limit)
        {
            return Err(runnel_core::commit::CommitError::StoreFailure);
        }
        if control.fence_on_cas == Some(control.cas_calls) {
            let mut pointer: runnel_core::commit::CommitPointer = serde_json::from_slice(
                &control
                    .objects
                    .get(path)
                    .ok_or(runnel_core::commit::CommitError::InvalidPointer)?
                    .bytes,
            )
            .map_err(|_| runnel_core::commit::CommitError::InvalidPointer)?;
            if let Some(active) = pointer.active_run.as_mut() {
                active.owner = "new-fenced-owner".into();
                active.fence += 1;
                pointer.fencing_epoch = active.fence;
            }
            control.next_generation += 1;
            let generation = control.next_generation;
            control.objects.insert(
                path.into(),
                runnel_core::commit::VersionedObject {
                    bytes: serde_json::to_vec(&pointer)
                        .map_err(|_| runnel_core::commit::CommitError::InvalidPointer)?,
                    generation,
                },
            );
            return Ok(runnel_core::commit::CasResult::Conflict);
        }
        let actual = control.objects.get(path).map(|object| object.generation);
        if actual != expected_generation {
            return Ok(runnel_core::commit::CasResult::Conflict);
        }
        control.next_generation += 1;
        let generation = control.next_generation;
        control.objects.insert(
            path.into(),
            runnel_core::commit::VersionedObject { bytes, generation },
        );
        Ok(runnel_core::commit::CasResult::Written { generation })
    }

    fn output_verification_batch_size(&self) -> usize {
        self.verify_batch_size.unwrap_or(1)
    }

    fn verify_output(
        &mut self,
        reference: &runnel_core::commit::ObjectRef,
        timeout: Duration,
    ) -> Result<(), runnel_core::commit::CommitError> {
        self.verify_timeouts.lock().unwrap().push(timeout);
        if self.fail_verify_output {
            return Err(runnel_core::commit::CommitError::StoreFailure);
        }
        self.verify_cas_calls
            .lock()
            .unwrap()
            .push(self.control.lock().unwrap().cas_calls);
        if let Some((time, step)) = &self.verify_clock {
            let mut now = time.lock().unwrap();
            *now += *step;
        }
        let objects = self.objects.lock().unwrap();
        let Some((_, bytes)) = objects.iter().find(|(path, _)| path == &reference.path) else {
            return Err(runnel_core::commit::CommitError::InvalidPreparedOutput);
        };
        let digest = hex::encode(sha2::Sha256::digest(bytes));
        if bytes.len() as u64 != reference.bytes || digest != reference.sha256 {
            return Err(runnel_core::commit::CommitError::InvalidPreparedOutput);
        }
        Ok(())
    }

    fn read_output(
        &mut self,
        reference: &runnel_core::commit::ObjectRef,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<Vec<u8>, runnel_core::commit::CommitError> {
        if self.fail_output_read {
            return Err(runnel_core::commit::CommitError::StoreFailure);
        }
        self.output_read_timeouts.lock().unwrap().push(timeout);
        {
            let mut control = self.control.lock().unwrap();
            self.output_read_cas_calls
                .lock()
                .unwrap()
                .push(control.cas_calls);
            if std::mem::take(&mut self.fence_next_cas_after_output_read) {
                control.fence_on_cas = Some(control.cas_calls + 1);
            }
        }
        if let Some((time, step)) = &self.output_read_clock {
            let mut now = time.lock().unwrap();
            *now += *step;
        }
        let objects = self.objects.lock().unwrap();
        let Some((generation, bytes)) = objects.iter().enumerate().find_map(|(index, object)| {
            (object.0 == reference.path).then_some((index as u64 + 1, &object.1))
        }) else {
            return Err(runnel_core::commit::CommitError::InvalidPreparedOutput);
        };
        let digest = hex::encode(sha2::Sha256::digest(bytes));
        if generation != reference.generation
            || bytes.len() > max_bytes
            || bytes.len() as u64 != reference.bytes
            || digest != reference.sha256
        {
            return Err(runnel_core::commit::CommitError::InvalidPreparedOutput);
        }
        Ok(bytes.clone())
    }
}
