//! The taxonomy version lock.
//!
//! The first run that uses `name@version` writes `enrich/<conn>/taxonomies/<name>/v<N>.lock.json`
//! with the digest of the label set, create-only. A later run that finds the same digest passes. A
//! different digest under the same version means somebody edited the labels without a version bump:
//! the run is refused with `ENR-TAXONOMY-EDITED-WITHOUT-VERSION`.
//!
//! The library reads no store. The adapter in `runnel-enrich-cli` implements [`TaxonomyLockStore`] over the
//! result store's create-only write; [`InMemoryLockStore`] is the fake for tests.

use std::collections::BTreeMap;
use std::sync::Mutex;

use serde_json::{Value, json};

use crate::diagnostics::Diagnostic;
use crate::taxonomy::TaxonomyIdentity;

const LOCK_API_VERSION: &str = "enrich/v1";
const LOCK_KIND: &str = "taxonomy-lock";
const DIGEST_PREFIX_CHARS: usize = 12;

/// A failure of the store that holds the locks. The message never holds a credential.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LockStoreError {
    pub message: String,
}

/// What a create-only write did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CreateOutcome {
    Created,
    /// An object is already there: the write changed nothing.
    AlreadyExists,
}

/// The small port over the store. Paths are relative to the store's root.
pub trait TaxonomyLockStore: Send + Sync {
    /// The text at `path`, or `None` when there is no object.
    fn read(&self, path: &str) -> Result<Option<String>, LockStoreError>;
    /// Writes `contents` at `path` only if nothing is there (`ifGenerationMatch=0` on GCS).
    fn create(&self, path: &str, contents: &str) -> Result<CreateOutcome, LockStoreError>;
}

/// What [`ensure_lock`] found.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LockOutcome {
    /// This call wrote the lock.
    Created,
    /// A lock with the same digest was already there.
    Matched,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LockError {
    /// The label set differs from the one the version was locked with.
    Edited(Diagnostic),
    /// The lock object is not a lock for this name and version.
    Corrupt {
        path: String,
    },
    Store(LockStoreError),
}

impl std::fmt::Display for LockError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Edited(diagnostic) => diagnostic.fmt(f),
            Self::Corrupt { path } => write!(f, "the taxonomy lock at {path} is not valid"),
            Self::Store(error) => write!(f, "the taxonomy lock store failed: {}", error.message),
        }
    }
}

impl std::error::Error for LockError {}

/// Where the lock of `name@version` lives for `connection`.
pub fn lock_path(connection: &str, name: &str, version: u32) -> String {
    format!(
        "{}v{version}.lock.json",
        crate::paths::taxonomy_dir(connection, name)
    )
}

fn lock_document(identity: &TaxonomyIdentity, at: &str) -> String {
    json!({
        "api_version": LOCK_API_VERSION,
        "kind": LOCK_KIND,
        "name": identity.name,
        "version": identity.version,
        "labels_digest": identity.labels_digest,
        "locked_at": at,
    })
    .to_string()
}

/// The digest a lock holds, when `text` is a lock for `identity`'s name and version.
fn locked_digest(text: &str, identity: &TaxonomyIdentity) -> Option<String> {
    let document: Value = serde_json::from_str(text).ok()?;
    let same = document.get("name").and_then(Value::as_str) == Some(identity.name.as_str())
        && document.get("version").and_then(Value::as_u64) == Some(u64::from(identity.version));
    if !same {
        return None;
    }
    document
        .get("labels_digest")
        .and_then(Value::as_str)
        .map(str::to_owned)
}

fn compare(text: &str, path: &str, identity: &TaxonomyIdentity) -> Result<LockOutcome, LockError> {
    let Some(digest) = locked_digest(text, identity) else {
        return Err(LockError::Corrupt {
            path: path.to_owned(),
        });
    };
    if digest == identity.labels_digest {
        return Ok(LockOutcome::Matched);
    }
    let short = |digest: &str| digest.chars().take(DIGEST_PREFIX_CHARS).collect::<String>();
    Err(LockError::Edited(
        Diagnostic::new(
            "ENR-TAXONOMY-EDITED-WITHOUT-VERSION",
            "taxonomy",
            "/labels",
            "The labels differ from the ones this taxonomy version was locked with. Raise the version instead of editing it.",
        )
        .with_detail(format!(
            "{identity}: locked {}, now {}",
            short(&digest),
            short(&identity.labels_digest)
        )),
    ))
}

/// Writes the lock of `identity` for `connection` if there is none, or compares it with the one
/// there. `at` is the RFC 3339 time recorded in a new lock. The lock is never rewritten.
pub fn ensure_lock(
    store: &dyn TaxonomyLockStore,
    connection: &str,
    identity: &TaxonomyIdentity,
    at: &str,
) -> Result<LockOutcome, LockError> {
    let path = lock_path(connection, &identity.name, identity.version);
    if let Some(text) = store.read(&path).map_err(LockError::Store)? {
        return compare(&text, &path, identity);
    }
    match store
        .create(&path, &lock_document(identity, at))
        .map_err(LockError::Store)?
    {
        CreateOutcome::Created => Ok(LockOutcome::Created),
        // Another run wrote it between the read and the create: it wins, and its digest decides.
        CreateOutcome::AlreadyExists => match store.read(&path).map_err(LockError::Store)? {
            Some(text) => compare(&text, &path, identity),
            None => Err(LockError::Corrupt { path }),
        },
    }
}

#[derive(Default)]
struct MemoryState {
    objects: BTreeMap<String, String>,
    writes: usize,
}

/// A [`TaxonomyLockStore`] in memory, for tests. It can be shared across threads.
#[derive(Default)]
pub struct InMemoryLockStore {
    state: Mutex<MemoryState>,
    failure: Option<String>,
}

impl InMemoryLockStore {
    /// A store that already holds `contents` at `path`.
    pub fn with(path: &str, contents: &str) -> Self {
        let store = Self::default();
        store
            .state()
            .objects
            .insert(path.to_owned(), contents.to_owned());
        store
    }

    /// A store whose every call fails with `message`.
    pub fn failing(message: &str) -> Self {
        Self {
            failure: Some(message.to_owned()),
            ..Self::default()
        }
    }

    /// The text at `path`.
    pub fn contents(&self, path: &str) -> Option<String> {
        self.state().objects.get(path).cloned()
    }

    /// How many objects were created.
    pub fn write_count(&self) -> usize {
        self.state().writes
    }

    fn state(&self) -> std::sync::MutexGuard<'_, MemoryState> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn check(&self) -> Result<(), LockStoreError> {
        match &self.failure {
            Some(message) => Err(LockStoreError {
                message: message.clone(),
            }),
            None => Ok(()),
        }
    }
}

impl TaxonomyLockStore for InMemoryLockStore {
    fn read(&self, path: &str) -> Result<Option<String>, LockStoreError> {
        self.check()?;
        Ok(self.contents(path))
    }

    fn create(&self, path: &str, contents: &str) -> Result<CreateOutcome, LockStoreError> {
        self.check()?;
        let mut state = self.state();
        if state.objects.contains_key(path) {
            return Ok(CreateOutcome::AlreadyExists);
        }
        state.objects.insert(path.to_owned(), contents.to_owned());
        state.writes += 1;
        Ok(CreateOutcome::Created)
    }
}
