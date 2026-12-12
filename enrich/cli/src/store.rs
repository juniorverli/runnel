//! The store a run keeps its state in: the destination's own bucket or directory.
//!
//! One store holds the commit protocol's control records (pointers, manifests, leases), the data
//! objects of each output table, and what Runnel Enrich keeps beside them: the result cache and the taxonomy
//! locks. Runnel Enrich's own records lie in the destination's control area,
//! `[<prefix>/]_runnel/control/enrich/`, as the layout rules name control records, so a reader
//! pointed at `raw/` never meets them.
//!
//! - `<hidden>/control/enrich/shared/cache/<operation>/<result_id>.json`: one paid result, written
//!   create-only. The name is the content (see `runnel_enrich::result_id`), not the connection, so a new
//!   connection over the same input, or a relanded audio file, finds the results already paid for.
//!   Local destinations keep the same logical keys in the durable paid-result directory.
//! - `<hidden>/control/enrich/<connection>/taxonomies/<name>/v<N>.lock.json`: the version lock of a taxonomy.
//! - `<hidden>/control/enrich/<connection>/stats/dt=<day>/<table>/<operation>/<run_id>.json`: what an
//!   operation did in one committed run, written create-only after the commit (see [`crate::stats`]).

use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use runnel_core::ValidatedConfiguration;
use runnel_core::commit::CommitControlPort;
use runnel_core::commit::hidden_area::{control_object_name, hidden_root, logical_control_path};
use runnel_core::destinations::{DestinationStore, StoreAccess, StoreRefusal, StoreRequest};
use runnel_core::execution::SecretBackend;
use runnel_enrich::{
    CacheError, CacheKey, CachedResult, CreateOutcome, LockStoreError, MAX_CACHED_RESULT_BYTES,
    ResultCache, TaxonomyLockStore,
};
use runnel_runtime::composition;

use crate::local_paid::LocalPaid;

/// How long one read or write of a small object may take.
const STORE_TIMEOUT: Duration = Duration::from_secs(30);
/// The most objects one listing of a day's stats may return. A connection writes one per operation
/// and run, so a day over this is a connection that should not run that often.
const MAX_LISTED_OBJECTS: usize = 100_000;
/// The scope of the result cache under `enrich/`: shared by every connection of the destination.
const CACHE_SCOPE: &str = "shared";

/// Opens the stores of a destination in this process, through the runtime of its destination type.
pub struct ProcessStores;

impl ProcessStores {
    /// The store of `bucket` (a bucket name, or the directory of a local destination), with its
    /// control records under the destination `prefix`'s hidden root.
    pub fn open(
        loaded: &ValidatedConfiguration,
        bucket: &str,
        prefix: &str,
    ) -> Result<DestinationStore, &'static str> {
        Self::open_document(
            &loaded.destination_type,
            &loaded.destination_bytes,
            bucket,
            prefix,
        )
    }

    /// The store of a destination of `destination_type` whose document is `document`.
    pub fn open_document(
        destination_type: &str,
        document: &[u8],
        bucket: &str,
        prefix: &str,
    ) -> Result<DestinationStore, &'static str> {
        Self::request(
            destination_type,
            document,
            bucket,
            prefix,
            StoreAccess::Create,
        )?
        .ok_or("storage_failed")
    }

    /// The store of a destination for reading only, as `runnel-enrich plan` reads the state of a connection:
    /// `None` when the destination holds nothing yet (a local directory that does not exist), so
    /// planning creates nothing.
    pub fn open_existing(
        loaded: &ValidatedConfiguration,
        bucket: &str,
        prefix: &str,
    ) -> Result<Option<DestinationStore>, &'static str> {
        Self::request(
            &loaded.destination_type,
            &loaded.destination_bytes,
            bucket,
            prefix,
            StoreAccess::ExistingOnly,
        )
    }

    fn request(
        destination_type: &str,
        document: &[u8],
        bucket: &str,
        prefix: &str,
        access: StoreAccess,
    ) -> Result<Option<DestinationStore>, &'static str> {
        // The ledger of the installation is opened before any connection is loaded, so the
        // runtimes are registered here too. Idempotent.
        crate::documents::register();
        let runtime =
            runnel_core::destinations::runtime(destination_type).ok_or("destination_invalid")?;
        let secrets = secret_backend;
        runtime
            .open_store(StoreRequest {
                destination_bytes: document,
                bucket,
                prefix,
                access,
                secrets: &secrets,
            })
            .map_err(|refusal| match refusal {
                StoreRefusal::Unsupported => runnel_core::destinations::OPERATION_UNSUPPORTED,
                StoreRefusal::Failed(code) => code,
            })
    }

    /// The object port of one output run. It writes data objects by their full names and holds no
    /// control record.
    pub fn objects(
        loaded: &ValidatedConfiguration,
        bucket: &str,
    ) -> Box<dyn Fn() -> Result<DestinationStore, &'static str>> {
        let (destination_type, document, bucket) = (
            loaded.destination_type.clone(),
            loaded.destination_bytes.clone(),
            bucket.to_owned(),
        );
        Box::new(move || Self::open_document(&destination_type, &document, &bucket, ""))
    }
}

/// The secret backend a destination's credential is resolved with.
pub(crate) fn secret_backend() -> Result<Box<dyn SecretBackend>, &'static str> {
    composition::secrets()
        .map(|secrets| Box::new(secrets) as Box<dyn SecretBackend>)
        .map_err(|_| "secret_unavailable")
}

/// Notes the destination prefix of the connection with the destination's runtime, so the URIs it
/// reports for a run name it.
pub fn remember_prefix(loaded: &ValidatedConfiguration, prefix: &str) {
    if let Some(runtime) = runnel_core::destinations::runtime(&loaded.destination_type) {
        runtime.remember_prefix(&loaded.connection_id, prefix);
    }
}

/// The result cache and the taxonomy locks of one destination, over one store.
pub struct ResultStore<C> {
    store: Mutex<C>,
    pub(crate) local_paid: Option<LocalPaid>,
    /// `[<prefix>/]_runnel`, where Runnel Enrich's records live.
    root: String,
}

impl<C: CommitControlPort> ResultStore<C> {
    /// Runnel Enrich's records of the destination with `prefix`, in `store`.
    pub fn new(store: C, prefix: &str) -> Self {
        Self {
            store: Mutex::new(store),
            local_paid: None,
            root: hidden_root(prefix),
        }
    }

    fn store(&self) -> MutexGuard<'_, C> {
        self.store.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The object name of a path under `enrich/`.
    fn name(&self, relative: &str) -> String {
        control_object_name(&self.root, &format!("enrich/{relative}")).into_owned()
    }

    /// The text of the object at `path`, as the engine names it (`enrich/<connection>/...`).
    ///
    /// # Errors
    /// The store's failure.
    pub fn read_object(&self, path: &str) -> Result<Option<String>, String> {
        let bytes = self.read_control(path)?;
        Ok(bytes.map(|bytes| String::from_utf8_lossy(&bytes).into_owned()))
    }

    fn read_control(&self, path: &str) -> Result<Option<Vec<u8>>, String> {
        if let Some(local) = &self.local_paid
            && is_cache_path(path)
        {
            return local.read(path).map_err(|error| error.to_string());
        }
        self.read_text(&self.name_of_lock(path))
    }

    /// The text at `path` with its generation, as the engine names the path.
    ///
    /// # Errors
    /// The store's failure.
    pub fn read_versioned(&self, path: &str) -> Result<Option<(String, u64)>, String> {
        self.store()
            .read(&self.name_of_lock(path), STORE_TIMEOUT)
            .map(|found| {
                found.map(|object| {
                    (
                        String::from_utf8_lossy(&object.bytes).into_owned(),
                        object.generation,
                    )
                })
            })
            .map_err(|error| format!("read failed: {error:?}"))
    }

    /// Replaces the text at `path` when its generation is `expected` (`None`: when nothing is there).
    /// Returns the new generation, or `None` when another writer got there first.
    ///
    /// # Errors
    /// The store's failure.
    pub fn swap_object(
        &self,
        path: &str,
        expected: Option<u64>,
        text: &str,
    ) -> Result<Option<u64>, String> {
        match self.store().compare_and_swap(
            &self.name_of_lock(path),
            expected,
            text.as_bytes().to_vec(),
            STORE_TIMEOUT,
        ) {
            Ok(runnel_core::commit::CasResult::Written { generation }) => Ok(Some(generation)),
            Ok(runnel_core::commit::CasResult::Conflict) => Ok(None),
            Err(error) => Err(format!("write failed: {error:?}")),
        }
    }

    /// Writes `text` at `path`, as the engine names it, only when nothing is there.
    ///
    /// # Errors
    /// The store's failure.
    pub fn create_object(&self, path: &str, text: &str) -> Result<CreateOutcome, String> {
        self.create_only(&self.name_of_lock(path), text.as_bytes().to_vec())
    }

    /// The paths, as the engine names them, of the objects whose path starts with `prefix`, in name
    /// order.
    ///
    /// # Errors
    /// The store's failure, or a store that cannot list.
    pub fn list_objects(&self, prefix: &str) -> Result<Vec<String>, String> {
        if let Some(local) = &self.local_paid
            && is_cache_path(prefix)
        {
            let mut found = local
                .list(prefix, MAX_LISTED_OBJECTS)
                .map_err(|error| error.to_string())?;
            found.sort();
            found.dedup();
            if found.len() > MAX_LISTED_OBJECTS {
                return Err("too many Runnel Enrich objects to list".to_owned());
            }
            return Ok(found);
        }
        let root = format!("{}/", self.root);
        let listed = self
            .store()
            .list_objects(
                &self.name_of_lock(prefix),
                MAX_LISTED_OBJECTS,
                STORE_TIMEOUT,
            )
            .map_err(|error| format!("list failed: {error:?}"))?;
        let mut found: Vec<String> = listed
            .into_iter()
            .filter_map(|object| {
                logical_control_path(&self.root, &object.path)
                    .map(str::to_owned)
                    .or_else(|| object.path.strip_prefix(&root).map(str::to_owned))
            })
            .collect();
        found.sort();
        found.dedup();
        if found.len() > MAX_LISTED_OBJECTS {
            return Err("too many Runnel Enrich objects to list".to_owned());
        }
        Ok(found)
    }

    /// Deletes the object at `path` when it is there. `false` when it is not.
    ///
    /// # Errors
    /// The store's failure.
    pub fn delete_object(&self, path: &str) -> Result<bool, String> {
        if let Some(local) = &self.local_paid
            && is_cache_path(path)
        {
            return local.delete(path).map_err(|error| error.to_string());
        }
        self.delete_control_object(path)
    }

    fn delete_control_object(&self, path: &str) -> Result<bool, String> {
        let Some((_, generation)) = self.read_versioned(path)? else {
            return Ok(false);
        };
        self.store()
            .delete_object_generation(&self.name_of_lock(path), generation, STORE_TIMEOUT)
            .map_err(|error| format!("delete failed: {error:?}"))
    }

    /// The text at `name`, when there is an object.
    fn read_text(&self, name: &str) -> Result<Option<Vec<u8>>, String> {
        self.store()
            .read(name, STORE_TIMEOUT)
            .map(|found| found.map(|object| object.bytes))
            .map_err(|error| format!("read failed: {error:?}"))
    }

    /// Writes `bytes` at `name` only when nothing is there. A name that is already there is left
    /// as it is: the second writer of a content-named object holds the same content.
    fn create_only(&self, name: &str, bytes: Vec<u8>) -> Result<CreateOutcome, String> {
        // A store tells an existing object apart from a failure in its own way, so the name is
        // read again after a failed write: an object there is the outcome, nothing there is the error.
        let written = self.store().create_immutable(name, bytes, STORE_TIMEOUT);
        match written {
            Ok(_) => Ok(CreateOutcome::Created),
            Err(error) => match self.read_text(name)? {
                Some(_) => Ok(CreateOutcome::AlreadyExists),
                None => Err(format!("write failed: {error:?}")),
            },
        }
    }
}

fn cache_name(key: &CacheKey) -> String {
    format!(
        "{CACHE_SCOPE}/cache/{}/{}.json",
        key.operation, key.result_id
    )
}

impl ResultStore<DestinationStore> {
    /// Opens the result namespace behind the process store, without creating anything for a plan.
    pub fn for_process(store: DestinationStore, prefix: &str) -> Self {
        // A store in a local directory keeps the paid results of a run beside it.
        let local_paid = store.directory().map(|directory| {
            let suffix = runnel_core::digest::sha256_hex(hidden_root(prefix));
            LocalPaid::new(directory.join(format!(".enrich-paid-{suffix}")))
        });
        Self {
            local_paid,
            ..Self::new(store, prefix)
        }
    }
}

fn is_cache_path(path: &str) -> bool {
    path.starts_with("enrich/shared/cache/")
}

fn result_bytes(result: &CachedResult) -> Result<Vec<u8>, CacheError> {
    let bytes = result.to_json().to_string().into_bytes();
    if bytes.len() > MAX_CACHED_RESULT_BYTES {
        return Err(CacheError("the result is over the 1 MiB limit".to_owned()));
    }
    Ok(bytes)
}

pub(crate) fn local_results(
    entries: &[(CacheKey, CachedResult)],
) -> Result<Vec<(String, Vec<u8>)>, CacheError> {
    entries
        .iter()
        .map(|(key, result)| Ok((format!("enrich/{}", cache_name(key)), result_bytes(result)?)))
        .collect()
}

impl<C: CommitControlPort + Send> ResultCache for ResultStore<C> {
    fn get(&self, key: &CacheKey) -> Result<Option<CachedResult>, CacheError> {
        let bytes = self
            .read_control(&format!("enrich/{}", cache_name(key)))
            .map_err(CacheError)?;
        // An entry that is not a result is a miss.
        Ok(bytes
            .and_then(|bytes| serde_json::from_slice(&bytes).ok())
            .and_then(|value| CachedResult::from_json(&value)))
    }

    fn put(&self, key: &CacheKey, result: &CachedResult) -> Result<(), CacheError> {
        match &self.local_paid {
            Some(local) => local.put(
                vec![(format!("enrich/{}", cache_name(key)), result_bytes(result)?)],
                None,
                false,
            ),
            None => self
                .create_only(&self.name(&cache_name(key)), result_bytes(result)?)
                .map(|_| ()),
        }
        .map_err(CacheError)
    }

    fn put_many(&self, entries: &[(CacheKey, CachedResult)]) -> Result<(), CacheError> {
        match &self.local_paid {
            Some(local) if !entries.is_empty() => local
                .put(local_results(entries)?, None, false)
                .map_err(CacheError),
            _ => {
                for (key, result) in entries {
                    self.put(key, result)?;
                }
                Ok(())
            }
        }
    }
}

impl<C: CommitControlPort + Send> TaxonomyLockStore for ResultStore<C> {
    fn read(&self, path: &str) -> Result<Option<String>, LockStoreError> {
        let text = self.read_text(&self.name_of_lock(path)).map_err(error)?;
        Ok(text.map(|bytes| String::from_utf8_lossy(&bytes).into_owned()))
    }

    fn create(&self, path: &str, contents: &str) -> Result<CreateOutcome, LockStoreError> {
        self.create_only(&self.name_of_lock(path), contents.as_bytes().to_vec())
            .map_err(error)
    }
}

impl<C: CommitControlPort> ResultStore<C> {
    /// A control path as the engine names it (`enrich/<connection>/...`) as an object name.
    fn name_of_lock(&self, path: &str) -> String {
        control_object_name(&self.root, path).into_owned()
    }
}

fn error(message: String) -> LockStoreError {
    LockStoreError { message }
}

#[cfg(test)]
#[path = "../tests/unit/store/tests.rs"]
mod tests;
