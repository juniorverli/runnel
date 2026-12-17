//! Destination selection and the destination-neutral contract port.
//!
//! The composition root registers every destination through [`register`]. The
//! core consults its contract, storage requirements, operation capabilities and
//! terminal-record reader without selecting a provider.
mod capabilities;
mod catalog;
mod control;
mod external_control;
pub use catalog::{
    CatalogEntry, catalog_entry, catalog_ids, repair_dedup_declared, stability_declared,
};
pub use external_control::{
    CONTROL_FIELD, CONTROL_SECRET_FIELD, ControlLocation, ControlReceipt, ControlReceiptReader,
    ControlledDestination, PublicationFacts, PublishFailure, PublishedStream, SharedHttp,
    control_block, controlled_lease_policy, run_under_control,
};
mod objects;
pub use objects::destination_document;
mod service_root;
pub mod signals;
pub use service_root::valid_api_root;
mod runtime;
mod storage;
mod store;
mod table_format;
pub use capabilities::*;
pub use control::{
    ControlAccess, ControlHandle, ControlOpenError, open_control, supports_control_store,
};
pub use objects::{
    OBJECT_DESTINATION_FIELDS, ObjectDestinationContract, ObjectDestinationPlan,
    object_compression, object_specification,
};
pub(crate) use objects::{effective_destination, parse_stream_override};
pub use runtime::*;
pub use storage::{
    ControlStorage, DataStorage, MAX_DIRECTORY_PATH_BYTES, StorageRequirements,
    valid_absolute_directory,
};
pub use store::{DestinationStore, StoreAccess, StorePorts, StoreRefusal, StoreRequest};
pub use table_format::{
    TableFormat, register_table_format, registered_table_formats, table_format,
};

use std::any::Any;
use std::path::Path;
use std::sync::{Arc, PoisonError, RwLock};

use serde_json::Value;

use crate::Diagnostic;
use crate::commit::{SourceSyncMode, TerminalRecordReader, WriteMode};
use crate::mapping::{MappingConfigError, OutputIdentity};

/// Behavior a registered destination declares instead of the core branching on
/// its type.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DestinationFlags {
    /// The destination merges deduplicated views itself, so the core never
    /// reads the previous view's objects before an `append_deduped` run.
    pub skip_previous_object_reads: bool,
    /// The destination's runs claim a run ID again after recovery ended its attempt for an
    /// expired lease (see `TerminalOutcome::ended_by_expiry`); others keep that outcome final.
    pub retries_expired_runs: bool,
    /// The destination can land raw files beside its data (a stream's `files` block). Without it
    /// the pipeline is refused with `files_unsupported_destination`.
    pub accepts_files: bool,
}

/// One selected pipeline stream, as offered to a destination contract during
/// offline validation.
pub struct StreamSelection {
    /// Position of the selection in the pipeline's `streams` list.
    pub index: usize,
    /// Source stream name, for name-keyed object destination overrides.
    pub name: Option<String>,
    pub sync_mode: Option<String>,
    /// The declared source stream's `primary_key`, parsed in the source
    /// namespace. `Ok(None)` when the stream is undeclared or has no key.
    pub primary_key: Result<Option<Vec<Vec<String>>>, MappingConfigError>,
    /// The declared source stream's cursor, parsed only in deduplicated
    /// modes, where it must be a typed destination column (see
    /// [`crate::dedup::SourceCursor::typing_diagnostic`]).
    pub cursor: Option<crate::dedup::SourceCursor>,
}

/// A validated destination configuration. The core keeps it opaque and hands it
/// back to the adapter that registered the destination.
pub trait LoadedDestination: Any + Send + Sync {
    /// Canonical output schema and format identity of every selected stream.
    fn output_identity(&self) -> OutputIdentity;
    /// Destination write mode for a selected stream's source sync mode.
    ///
    /// # Errors
    /// Returns a safe diagnostic when the pair is unsupported.
    fn write_mode(&self, source_mode: SourceSyncMode) -> Result<WriteMode, Diagnostic>;
    /// Diagnostic reported when the plan rejects the output identity or the
    /// selected write modes.
    fn contract_mismatch(&self) -> Diagnostic;
    /// Object destinations return the shared mapper and writer configuration;
    /// adapter-managed destinations keep their configuration opaque.
    fn object_configuration(&self) -> Option<ObjectDestinationPlan> {
        None
    }
    fn as_any(&self) -> &dyn Any;
}

/// Offline configuration contract of a registered destination.
pub trait DestinationContract: Send + Sync {
    /// Provider-owned representation of an object reference in a run record.
    fn object_uri(&self, _namespace: &str, _path: &str) -> Option<String> {
        None
    }

    fn storage_requirements(&self) -> StorageRequirements {
        StorageRequirements::default()
    }

    /// Validate the persisted data-storage identity (`destination_bucket` keeps
    /// its historical field name). Adapter-managed data has no object namespace.
    fn valid_data_storage(&self, namespace: &str) -> bool {
        namespace.is_empty()
    }

    /// Executable capabilities of this operation. Omission fails closed.
    fn capabilities(&self, _operation: DestinationOperation) -> Option<OperationCapabilities> {
        None
    }

    /// Rewriting committed objects is a separate maintenance contract. Omission
    /// fails closed even when this adapter supports native object extraction.
    fn repartition_capabilities(&self) -> Option<RepartitionCapabilities> {
        None
    }

    /// Runnel-owned configuration contract exposed by the destination `spec`
    /// operation. Adapters may omit it while the caller still supports their
    /// run path, but `destination describe` then shows no specification for that type.
    fn specification(&self) -> Option<Value> {
        None
    }

    /// Every field the destination document may contain.
    fn allowed_fields(&self) -> &'static [&'static str];

    /// Resolve configuration that is relative to the destination document before validation.
    ///
    /// The default returns the document unchanged. An adapter whose configuration names a
    /// location on the local file system overrides it to bind a relative setting to the document
    /// directory, so the core never needs to know that adapter's fields.
    ///
    /// # Errors
    /// Returns a safe diagnostic when a relative setting cannot be resolved.
    fn resolve_document(
        &self,
        _document_path: &Path,
        _destination: &mut Value,
    ) -> Result<(), Vec<Diagnostic>> {
        Ok(())
    }

    /// Validate the destination document against the selected streams. Called
    /// only after the pipeline itself was checked; diagnostics are appended in
    /// the returned order.
    fn validate(&self, destination: &Value, streams: &[StreamSelection]) -> Vec<Diagnostic>;
    /// Parse a destination document that already passed [`Self::validate`].
    ///
    /// # Errors
    /// Returns a safe diagnostic when the configuration cannot be represented.
    fn load(&self, destination: &Value) -> Result<Arc<dyn LoadedDestination>, Diagnostic>;

    /// Whether this destination opens its commit control store through [`Self::open_control`].
    /// Checked offline by `serve` and the operator commands so no command keeps a type list.
    fn supports_control_store(&self) -> bool {
        false
    }

    /// Open the commit control store this destination's run writes: the pointer, the lease and the
    /// run history. The operator commands (`status`, `state`, `history`, `serve`) call it through
    /// [`open_control`] and never name a type. `Ok(None)` means the store does not exist yet. The
    /// default refuses, so a type that registers no opener keeps the operator commands refused.
    ///
    /// # Errors
    /// [`ControlOpenError`] when the store cannot be opened.
    fn open_control(
        &self,
        _request: ControlRequest<'_>,
    ) -> Result<Option<ControlHandle>, ControlOpenError> {
        Err(ControlOpenError::Unsupported)
    }
}

/// Everything the composition root registers for one destination type.
pub struct DestinationRegistration {
    pub destination_type: &'static str,
    pub contract: Arc<dyn DestinationContract>,
    pub flags: DestinationFlags,
    /// Reader for terminal records this destination publishes outside
    /// `commits/` and `outcomes/`.
    pub terminal_records: Option<Arc<dyn TerminalRecordReader>>,
}

/// A destination type this build knows of but did not compile in, with the
/// safe message that names the Cargo feature providing it, and the prefix of
/// the terminal records it publishes, if any.
struct NotCompiled {
    destination_type: &'static str,
    terminal_record_prefix: Option<&'static str>,
    message: &'static str,
    storage_contract: Option<Arc<dyn DestinationContract>>,
    storage_flags: DestinationFlags,
}

struct Registry {
    entries: Vec<Arc<DestinationRegistration>>,
    not_compiled: Vec<NotCompiled>,
    unsupported_message: &'static str,
}

impl Registry {
    const fn empty() -> Self {
        Self {
            entries: Vec::new(),
            not_compiled: Vec::new(),
            unsupported_message: "No destination type is compiled into this build.",
        }
    }
}

#[cfg(not(test))]
static REGISTRY: RwLock<Registry> = RwLock::new(Registry::empty());
#[cfg(test)]
static REGISTRY: std::sync::LazyLock<RwLock<Registry>> = std::sync::LazyLock::new(tests::registry);

/// Why a destination registration was rejected.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RegistrationError {
    EmptyType,
    /// The terminal-record prefix is not a safe segment or is used by the core.
    ReservedPrefix,
    /// Another registered destination already owns the terminal-record prefix.
    PrefixTaken,
    /// The type is registered, so this build compiles it in.
    Compiled,
    /// The type was declared not compiled into this build.
    NotCompiled,
}

/// Register a destination adapter. Registration is idempotent per destination
/// type: the first registration wins, and registering the type again returns
/// `Ok(false)` without changes.
///
/// # Errors
/// Rejects an empty type, a type declared not compiled (see
/// [`register_not_compiled`]), and a reserved or taken terminal-record prefix.
pub fn register(registration: DestinationRegistration) -> Result<bool, RegistrationError> {
    let kind = registration.destination_type;
    let prefix = registration
        .terminal_records
        .as_ref()
        .map(|reader| reader.record_prefix());
    if kind.is_empty() {
        return Err(RegistrationError::EmptyType);
    }
    let mut registry = REGISTRY.write().unwrap_or_else(PoisonError::into_inner);
    if registry
        .not_compiled
        .iter()
        .any(|entry| entry.destination_type == kind)
    {
        return Err(RegistrationError::NotCompiled);
    }
    if registry
        .entries
        .iter()
        .any(|entry| entry.destination_type == kind)
    {
        return Ok(false);
    }
    if let Some(prefix) = prefix {
        check_prefix(&registry, prefix)?;
    }
    registry.entries.push(Arc::new(registration));
    refresh_unsupported_message(&mut registry);
    Ok(true)
}

/// A terminal-record prefix must be a safe segment that neither the core nor
/// another destination (registered or declared not compiled) uses.
fn check_prefix(registry: &Registry, prefix: &str) -> Result<(), RegistrationError> {
    if !crate::commit::valid_segment(prefix)
        || crate::commit::BUILT_IN_TERMINAL_PREFIXES.contains(&prefix)
    {
        return Err(RegistrationError::ReservedPrefix);
    }
    let registered = registry.entries.iter().any(|entry| {
        entry
            .terminal_records
            .as_ref()
            .is_some_and(|reader| reader.record_prefix() == prefix)
    });
    let declared = registry
        .not_compiled
        .iter()
        .any(|entry| entry.terminal_record_prefix == Some(prefix));
    if registered || declared {
        return Err(RegistrationError::PrefixTaken);
    }
    Ok(())
}

/// Declare a destination type this build knows of but did not compile in,
/// with the Cargo `feature` that provides it and the prefix of the terminal
/// records it publishes, if any. Configuration that selects the type then
/// fails validation with [`crate::adapters::ADAPTER_NOT_COMPILED`] naming the
/// feature, and the unsupported-destination message stops listing it. Control
/// state of the type, or under its prefix, fails with
/// [`crate::commit::CommitError::AdapterNotCompiled`]. Idempotent per
/// destination type: the first declaration wins, and declaring a type again
/// returns `Ok(false)` without changes.
///
/// # Errors
/// Rejects an empty type, a type that is registered (so compiled in), and a
/// reserved or taken terminal-record prefix.
pub fn register_not_compiled(
    destination_type: &'static str,
    feature: &'static str,
    terminal_record_prefix: Option<&'static str>,
) -> Result<bool, RegistrationError> {
    register_not_compiled_inner(
        destination_type,
        crate::adapters::not_compiled_message(
            &format!("Destination type {destination_type}"),
            feature,
        ),
        terminal_record_prefix,
        None,
        DestinationFlags::default(),
    )
}

/// Declare a destination type this release does not provide in any build, with the prefix of the
/// terminal records it publishes, if any. Configuration that selects the type fails validation with
/// [`crate::adapters::ADAPTER_NOT_COMPILED`], and the message says the type is not available in this
/// release, so it names no Cargo feature to rebuild with. Idempotent per destination type, as
/// [`register_not_compiled`] is.
///
/// # Errors
/// Rejects an empty type, a type that is registered, and a reserved or taken terminal-record prefix.
pub fn register_unavailable(
    destination_type: &'static str,
    terminal_record_prefix: Option<&'static str>,
) -> Result<bool, RegistrationError> {
    register_not_compiled_inner(
        destination_type,
        crate::adapters::unavailable_message(&format!("Destination type {destination_type}")),
        terminal_record_prefix,
        None,
        DestinationFlags::default(),
    )
}

/// Declare an unavailable writer whose historical core object records remain
/// readable. The adapter still supplies its storage-identity validation; no
/// executable capabilities are exposed by this declaration.
///
/// # Errors
/// Returns the same registration conflicts as [`register_not_compiled`].
pub fn register_not_compiled_with_storage_contract(
    destination_type: &'static str,
    feature: &'static str,
    terminal_record_prefix: Option<&'static str>,
    contract: Arc<dyn DestinationContract>,
    flags: DestinationFlags,
) -> Result<bool, RegistrationError> {
    register_not_compiled_inner(
        destination_type,
        crate::adapters::not_compiled_message(
            &format!("Destination type {destination_type}"),
            feature,
        ),
        terminal_record_prefix,
        Some(contract),
        flags,
    )
}

fn register_not_compiled_inner(
    destination_type: &'static str,
    message: &'static str,
    terminal_record_prefix: Option<&'static str>,
    storage_contract: Option<Arc<dyn DestinationContract>>,
    storage_flags: DestinationFlags,
) -> Result<bool, RegistrationError> {
    if destination_type.is_empty() {
        return Err(RegistrationError::EmptyType);
    }
    let mut registry = REGISTRY.write().unwrap_or_else(PoisonError::into_inner);
    if registry
        .entries
        .iter()
        .any(|entry| entry.destination_type == destination_type)
    {
        return Err(RegistrationError::Compiled);
    }
    if registry
        .not_compiled
        .iter()
        .any(|entry| entry.destination_type == destination_type)
    {
        return Ok(false);
    }
    if let Some(prefix) = terminal_record_prefix {
        check_prefix(&registry, prefix)?;
    }
    registry.not_compiled.push(NotCompiled {
        destination_type,
        terminal_record_prefix,
        storage_contract,
        storage_flags,
        message,
    });
    refresh_unsupported_message(&mut registry);
    Ok(true)
}

/// Rebuild the supported-type message in stable order, independent of registration order.
fn refresh_unsupported_message(registry: &mut Registry) {
    let mut compiled = registry
        .entries
        .iter()
        .map(|entry| entry.destination_type)
        .collect::<Vec<_>>();
    compiled.sort_unstable();
    // Bounded: one message per newly registered or declared destination type.
    registry.unsupported_message = Box::leak(supported_types_message(&compiled).into_boxed_str());
}

fn supported_types_message(compiled: &[&str]) -> String {
    match compiled {
        [] => "No destination type is compiled into this build.".to_owned(),
        [only] => format!("Destination type must be {only}."),
        [first, last] => format!("Destination type must be {first} or {last}."),
        [rest @ .., last] => format!("Destination type must be {}, or {last}.", rest.join(", ")),
    }
}

/// The safe message for a destination type declared not compiled into this
/// build, naming the Cargo feature that provides it.
pub fn not_compiled(destination_type: &str) -> Option<&'static str> {
    REGISTRY
        .read()
        .unwrap_or_else(PoisonError::into_inner)
        .not_compiled
        .iter()
        .find(|entry| entry.destination_type == destination_type)
        .map(|entry| entry.message)
}

/// The safe message for a destination declared not compiled whose terminal
/// records use `prefix`.
pub(crate) fn not_compiled_prefix(prefix: &str) -> Option<&'static str> {
    REGISTRY
        .read()
        .unwrap_or_else(PoisonError::into_inner)
        .not_compiled
        .iter()
        .find(|entry| entry.terminal_record_prefix == Some(prefix))
        .map(|entry| entry.message)
}

/// The registration for a destination type, when one was registered.
pub fn registered(destination_type: &str) -> Option<Arc<DestinationRegistration>> {
    REGISTRY
        .read()
        .unwrap_or_else(PoisonError::into_inner)
        .entries
        .iter()
        .find(|entry| entry.destination_type == destination_type)
        .cloned()
}

/// Return the native-run configuration specification for a compiled destination.
pub fn specification(destination_type: &str) -> Option<Value> {
    specification_for_operation(destination_type, DestinationOperation::NativeRun)
}

/// Return a compiled destination's schema constrained to the requested operation.
pub fn specification_for_operation(
    destination_type: &str,
    operation: DestinationOperation,
) -> Option<Value> {
    let declared = capabilities(destination_type, operation)?;
    let entry = registered(destination_type)?;
    let spec = entry.contract.specification()?;
    let mut spec = declared.constrain_specification(spec);
    spec["operation_capabilities"] = capabilities::operation_specification(destination_type);
    spec["storage_requirements"] =
        serde_json::to_value(entry.contract.storage_requirements()).ok()?;
    Some(spec)
}

/// Format an object reference using the destination's persisted storage contract.
pub fn object_uri(kind: &str, namespace: &str, path: &str) -> Option<String> {
    storage_contract(kind)?.object_uri(namespace, path)
}

/// Storage required by a compiled destination.
pub fn storage_requirements(destination_type: &str) -> Option<StorageRequirements> {
    Some(
        registered(destination_type)?
            .contract
            .storage_requirements(),
    )
}

/// Whether a destination of this type keeps its data as objects, and not as tables.
pub fn uses_object_storage(destination_type: &str) -> bool {
    storage_requirements(destination_type)
        .is_some_and(|requirements| requirements.data == DataStorage::Objects)
}

/// Validation retained for persisted records, including readable unavailable writers.
pub(crate) fn storage_contract(destination_type: &str) -> Option<Arc<dyn DestinationContract>> {
    if let Some(entry) = registered(destination_type) {
        return Some(entry.contract.clone());
    }
    REGISTRY
        .read()
        .unwrap_or_else(PoisonError::into_inner)
        .not_compiled
        .iter()
        .find(|entry| entry.destination_type == destination_type)
        .and_then(|entry| entry.storage_contract.clone())
}

/// Flags declared by a registered destination type.
pub(crate) fn flags(destination_type: &str) -> Option<DestinationFlags> {
    registered(destination_type)
        .map(|entry| entry.flags)
        .or_else(|| {
            REGISTRY
                .read()
                .unwrap_or_else(PoisonError::into_inner)
                .not_compiled
                .iter()
                .find(|entry| {
                    entry.destination_type == destination_type && entry.storage_contract.is_some()
                })
                .map(|entry| entry.storage_flags)
        })
}

/// Whether runs of `destination_type` run a run ID again after its attempt ended by an
/// expired lease, as declared by its registration.
pub(crate) fn retries_expired_runs(destination_type: &str) -> bool {
    flags(destination_type).is_some_and(|flags| flags.retries_expired_runs)
}

/// Whether a run's destination merges deduplicated views itself, so the core
/// must not read the previous view's objects.
pub(crate) fn skips_previous_reads(inputs: &crate::commit::ManifestInputs) -> bool {
    flags(&inputs.destination_type).is_some_and(|flags| flags.skip_previous_object_reads)
}

/// Every registered terminal-record reader, in registration order. The lock is
/// released before a caller invokes a reader.
pub(crate) fn terminal_record_readers() -> Vec<Arc<dyn TerminalRecordReader>> {
    REGISTRY
        .read()
        .unwrap_or_else(PoisonError::into_inner)
        .entries
        .iter()
        .filter_map(|entry| entry.terminal_records.clone())
        .collect()
}

/// Safe message naming every supported destination type.
pub(crate) fn unsupported_message() -> &'static str {
    REGISTRY
        .read()
        .unwrap_or_else(PoisonError::into_inner)
        .unsupported_message
}

#[cfg(test)]
#[path = "../../tests/unit/destinations/tests.rs"]
mod tests;
