//! The settings an object store of a `files` source is opened with, beyond its bucket: the
//! pipeline's source `config` and the one secret its `secrets` block may name.
//!
//! The family reads these as the pipeline gives them and checks none of the store's own rules: the
//! composition root opens a store through the same settings document its destination of that store
//! reads (`region`, `endpoint` and `allow_insecure_loopback` for an `s3://` path; `account`,
//! `endpoint`, `allow_insecure_loopback`, `auth`, `client_id` and the secret for an `az://` path),
//! so the rules, the credential chain and the egress policy are the destination's. A local
//! directory and a Cloud Storage bucket read none of them.
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use runnel_core::Diagnostic;
use runnel_core::execution::ExecutionError;
use runnel_core::sources::{SourceObjectStore, SourceRunContext};
use serde_json::{Map, Value};

/// The `secrets` entry (and `config` property) that names the secret of a store: the account key or
/// the signature of an `az://` path whose `auth` takes one.
pub const SECRET_FIELD: &str = "secret";
/// The longest wait for that secret.
const SECRET_TIMEOUT: Duration = Duration::from_secs(30);
/// The scheme whose store needs a storage account, which a path does not name.
const ACCOUNT_SCHEME: &str = "az";
/// The `config` property that names the storage account.
const ACCOUNT_FIELD: &str = "account";

/// The settings of the stores of one run: the pipeline's source `config`, and the secret it named
/// with its reference and its resolved value. It has no `Debug`, so the value is never printed.
#[derive(Clone)]
pub struct StoreSettings {
    config: Map<String, Value>,
    secret_reference: Option<String>,
    secret: Option<String>,
}

impl StoreSettings {
    /// Settings made of a `config` and, when the pipeline named one, its secret.
    #[must_use]
    pub fn new(config: Map<String, Value>, secret: Option<(String, String)>) -> Self {
        let (secret_reference, secret) = match secret {
            Some((reference, value)) => (Some(reference), Some(value)),
            None => (None, None),
        };
        Self {
            config,
            secret_reference,
            secret,
        }
    }

    /// The pipeline's source `config`, as it was validated against the family's specification.
    #[must_use]
    pub fn config(&self) -> &Map<String, Value> {
        &self.config
    }

    /// The reference of the secret the pipeline named, if it named one.
    #[must_use]
    pub fn secret_reference(&self) -> Option<&str> {
        self.secret_reference.as_deref()
    }

    /// The value that reference resolved to.
    #[must_use]
    pub fn secret(&self) -> Option<&str> {
        self.secret.as_deref()
    }
}

/// Opens the store of one bucket for a URI scheme the composition root registered, with the
/// settings of the run.
pub type ConfiguredStoreOpener = Arc<
    dyn Fn(&str, &str, &StoreSettings) -> Result<Box<dyn SourceObjectStore>, ExecutionError>
        + Send
        + Sync,
>;

/// The settings of a run, and the version of the secret they hold when there is one, keyed by the
/// secret's reference, as the run records its secrets. Resolves the secret only when the pipeline
/// named one.
pub(crate) fn resolve(
    context: &mut SourceRunContext<'_>,
) -> Result<(StoreSettings, BTreeMap<String, String>), ExecutionError> {
    let mut pins = BTreeMap::new();
    let mut secret = None;
    if let Some(reference) = context.secret_references.get(SECRET_FIELD) {
        let value = context.secrets.access(reference, SECRET_TIMEOUT)?;
        let reference = reference.to_string();
        if !value.version.is_empty() {
            pins.insert(reference.clone(), value.version);
        }
        secret = Some((reference, value.value));
    }
    Ok((StoreSettings::new(context.config.clone(), secret), pins))
}

/// Checks offline what the pipeline must hold for the streams `adapter_plan` compiled: a storage
/// account for an `az://` path, which names a container only.
pub(crate) fn check(adapter_plan: &Value, pipeline: &Value) -> Result<(), Diagnostic> {
    let reads_account_store = adapter_plan
        .get("streams")
        .and_then(Value::as_array)
        .is_some_and(|streams| {
            streams
                .iter()
                .any(|stream| stream.get("scheme").and_then(Value::as_str) == Some(ACCOUNT_SCHEME))
        });
    if !reads_account_store {
        return Ok(());
    }
    let account = pipeline
        .get("config")
        .and_then(|config| config.get(ACCOUNT_FIELD))
        .and_then(Value::as_str)
        .filter(|account| !account.is_empty());
    match account {
        Some(_) => Ok(()),
        None => Err(runnel_core::diagnostic(
            "RNL-FILES-STORE-CONFIG-INVALID",
            "pipeline",
            "/config/account",
            "A stream with an az:// path needs the storage account in the source config of the pipeline: an az:// path names the container only.",
        )),
    }
}
