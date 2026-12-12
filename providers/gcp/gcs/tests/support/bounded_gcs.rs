use runnel_core::{
    commit::{CasResult, CommitError, ObjectRef, VersionedObject},
    execution::ExecutionError,
};
use runnel_gcs_client::StorageClient;
use std::{
    collections::BTreeSet,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

// A conservative pre-effect logical payload budget. Control reads reserve the
// adapter's maximum retained control-object size, including failed/absent reads.
// This is not a provider network, SDK retry, or monetary-spend limit.
pub(crate) struct Ledger {
    pub(crate) bucket: String,
    pub(crate) prefixes: Vec<String>,
    pub(crate) confirmed: BTreeSet<(String, u64)>,
    pub(crate) operations: usize,
    pub(crate) max_operations: usize,
    pub(crate) charged: usize,
    pub(crate) max_bytes: usize,
    pub(crate) deadline: Instant,
    pub(crate) ambiguous_write: bool,
}
impl Ledger {
    pub(crate) fn new(
        bucket: &str,
        connection: &str,
        prefix: &str,
        max_operations: usize,
        max_bytes: usize,
        deadline: Instant,
    ) -> Self {
        Self {
            bucket: bucket.into(),
            prefixes: vec![
                format!("_runnel/control/connections/{connection}/"),
                format!("_runnel/control/commits/{connection}/"),
                format!("_runnel/control/outcomes/{connection}/"),
                format!("_runnel/control/runs/{connection}/"),
                format!("{prefix}/_runnel/staging/{connection}/"),
            ],
            confirmed: BTreeSet::new(),
            operations: 0,
            max_operations,
            charged: 0,
            max_bytes,
            deadline,
            ambiguous_write: false,
        }
    }
    pub(crate) fn reserve(
        &mut self,
        bucket: &str,
        path: &str,
        bytes: usize,
        writing: bool,
        timeout: Duration,
    ) -> Result<Duration, CommitError> {
        let valid_segments = path
            .split('/')
            .all(|part| !part.is_empty() && part != "." && part != "..");
        let remaining = self
            .deadline
            .checked_duration_since(Instant::now())
            .filter(|v| !v.is_zero())
            .ok_or(CommitError::StoreFailure)?;
        let charged = self
            .charged
            .checked_add(bytes)
            .ok_or(CommitError::StoreFailure)?;
        if bucket != self.bucket
            || !valid_segments
            || !self.prefixes.iter().any(|prefix| path.starts_with(prefix))
            || timeout.is_zero()
            || self.operations >= self.max_operations
            || charged > self.max_bytes
            || (writing && self.ambiguous_write)
        {
            return Err(CommitError::StoreFailure);
        }
        self.operations += 1;
        self.charged = charged;
        Ok(timeout.min(remaining))
    }
    pub(crate) fn confirm(&mut self, path: &str, generation: u64) -> Result<(), CommitError> {
        if generation == 0
            || i64::try_from(generation).is_err()
            || !self.prefixes.iter().any(|prefix| path.starts_with(prefix))
        {
            self.ambiguous_write = true;
            return Err(CommitError::StoreFailure);
        }
        self.confirmed.insert((path.into(), generation));
        Ok(())
    }
    pub(crate) fn owns(&self, object: &ObjectRef) -> bool {
        self.confirmed
            .contains(&(object.path.clone(), object.generation))
    }
}

pub(crate) struct BoundedClient<C> {
    pub(crate) inner: C,
    pub(crate) ledger: Arc<Mutex<Ledger>>,
}
impl<C: StorageClient> StorageClient for BoundedClient<C> {
    fn check_write_access(&mut self, _: &str, _: Duration) -> Result<(), ExecutionError> {
        // This scenario never calls broad bucket access probes.
        Err(ExecutionError::Sink)
    }
    fn put(
        &mut self,
        bucket: &str,
        path: &str,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<u64, ExecutionError> {
        let timeout = self
            .ledger
            .lock()
            .unwrap()
            .reserve(bucket, path, bytes.len(), true, timeout)
            .map_err(|_| ExecutionError::Budget)?;
        let result = self.inner.put(bucket, path, bytes, timeout);
        match result {
            Ok(generation) => {
                self.ledger
                    .lock()
                    .unwrap()
                    .confirm(path, generation)
                    .map_err(|_| ExecutionError::Sink)?;
                Ok(generation)
            }
            Err(error) => {
                self.ledger.lock().unwrap().ambiguous_write = true;
                Err(error)
            }
        }
    }
    fn read_control(
        &mut self,
        bucket: &str,
        path: &str,
        timeout: Duration,
    ) -> Result<Option<VersionedObject>, CommitError> {
        let timeout = self.ledger.lock().unwrap().reserve(
            bucket,
            path,
            runnel_core::commit::MAX_POINTER_BYTES,
            false,
            timeout,
        )?;
        let object = self.inner.read_control(bucket, path, timeout)?;
        if object.as_ref().is_some_and(|object| {
            !self
                .ledger
                .lock()
                .unwrap()
                .confirmed
                .contains(&(path.to_owned(), object.generation))
        }) {
            return Err(CommitError::StoreFailure);
        }
        Ok(object)
    }
    fn compare_exchange_control(
        &mut self,
        bucket: &str,
        path: &str,
        expected: Option<u64>,
        bytes: Vec<u8>,
        timeout: Duration,
    ) -> Result<CasResult, CommitError> {
        if expected.is_some_and(|generation| {
            !self
                .ledger
                .lock()
                .unwrap()
                .confirmed
                .contains(&(path.to_owned(), generation))
        }) {
            return Err(CommitError::StoreFailure);
        }
        let timeout =
            self.ledger
                .lock()
                .unwrap()
                .reserve(bucket, path, bytes.len(), true, timeout)?;
        let result = self
            .inner
            .compare_exchange_control(bucket, path, expected, bytes, timeout);
        match result {
            Ok(CasResult::Written { generation }) => {
                self.ledger.lock().unwrap().confirm(path, generation)?;
                Ok(CasResult::Written { generation })
            }
            Ok(CasResult::Conflict) => Ok(CasResult::Conflict),
            Err(error) => {
                self.ledger.lock().unwrap().ambiguous_write = true;
                Err(error)
            }
        }
    }
    fn verify_output_control(
        &mut self,
        bucket: &str,
        object: &ObjectRef,
        timeout: Duration,
    ) -> Result<(), CommitError> {
        let timeout = {
            let mut ledger = self.ledger.lock().unwrap();
            if !ledger.owns(object) {
                return Err(CommitError::StoreFailure);
            }
            ledger.reserve(
                bucket,
                &object.path,
                usize::try_from(object.bytes).map_err(|_| CommitError::StoreFailure)?,
                false,
                timeout,
            )?
        };
        self.inner.verify_output_control(bucket, object, timeout)
    }
    fn read_output_control(
        &mut self,
        bucket: &str,
        object: &ObjectRef,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<Vec<u8>, CommitError> {
        let timeout = {
            let mut ledger = self.ledger.lock().unwrap();
            if !ledger.owns(object) {
                return Err(CommitError::StoreFailure);
            }
            ledger.reserve(
                bucket,
                &object.path,
                usize::try_from(object.bytes).map_err(|_| CommitError::StoreFailure)?,
                false,
                timeout,
            )?
        };
        self.inner
            .read_output_control(bucket, object, max_bytes, timeout)
    }
    // Do not adopt a generation after an ambiguous write reply: its ownership is unknown.
    fn existing_object(
        &mut self,
        _: &str,
        _: &str,
        _: u64,
        _: &str,
        _: Duration,
    ) -> Result<Option<u64>, CommitError> {
        Err(CommitError::StoreFailure)
    }
}
