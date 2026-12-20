//! Adapters a build can leave out.
//!
//! The composition root declares each adapter its Cargo features left out:
//! declarative sources here, destinations through
//! [`crate::destinations::register_not_compiled`]. A configuration that selects
//! one fails validation with [`ADAPTER_NOT_COMPILED`], and its message names
//! the feature that provides the adapter.
use std::sync::{PoisonError, RwLock};

use crate::Diagnostic;

/// Diagnostic code for a configuration that selects an adapter this build
/// does not compile in.
pub const ADAPTER_NOT_COMPILED: &str = "RNL-TYPE-NOT-COMPILED";

/// The safe message for `adapter` (a fixed noun phrase chosen by the caller)
/// left out of this build, naming its Cargo `feature`. Leaked: callers build it
/// once per declaration, so the total is bounded.
pub(crate) fn not_compiled_message(adapter: &str, feature: &str) -> &'static str {
    Box::leak(
        format!(
            "{adapter} is not compiled into this build; rebuild with the Cargo feature `{feature}`."
        )
        .into_boxed_str(),
    )
}

/// The safe message for `adapter` (a fixed noun phrase chosen by the caller) that this release does
/// not provide in any build, so it names no Cargo feature to rebuild with. Leaked: callers build it
/// once per declaration, so the total is bounded.
pub(crate) fn unavailable_message(adapter: &str) -> &'static str {
    Box::leak(format!("{adapter} is not available in this release.").into_boxed_str())
}

/// The diagnostic for an adapter left out of this build.
pub fn not_compiled_diagnostic(
    document: &'static str,
    path: impl Into<String>,
    message: &'static str,
) -> Diagnostic {
    crate::diagnostic(ADAPTER_NOT_COMPILED, document, path, message)
}

/// Refuses a manifest document that is not a Runnel manifest, before anything else reads it. Runnel
/// runs manifests (`api_version: runnel/v1`, `kind: manifest`) only, in every build. Any other
/// document is refused with `RNL-MANIFEST-INVALID`.
pub fn require_runnel_manifest(document: &serde_json::Value) -> Result<(), Diagnostic> {
    if document["api_version"] == crate::product::document::API_VERSION
        && document["kind"] == "manifest"
    {
        Ok(())
    } else {
        Err(crate::diagnostic(
            "RNL-MANIFEST-INVALID",
            "source",
            "",
            "A manifest is a document with `api_version: runnel/v1` and `kind: manifest`.",
        ))
    }
}

static SOURCE_NOT_COMPILED: RwLock<Option<&'static str>> = RwLock::new(None);

/// Declare that this build leaves out the declarative HTTP source adapter,
/// which the Cargo `feature` provides. Every source is declarative, so every
/// configuration then fails validation with [`ADAPTER_NOT_COMPILED`] on the
/// source document. Idempotent: the first declaration wins, and declaring
/// again returns `false` without changes.
pub fn register_source_not_compiled(feature: &'static str) -> bool {
    let mut declared = SOURCE_NOT_COMPILED
        .write()
        .unwrap_or_else(PoisonError::into_inner);
    if declared.is_some() {
        return false;
    }
    *declared = Some(not_compiled_message("The api source type", feature));
    true
}

/// The safe message for the declarative source adapter, when this build
/// declared it not compiled.
pub fn source_not_compiled() -> Option<&'static str> {
    *SOURCE_NOT_COMPILED
        .read()
        .unwrap_or_else(PoisonError::into_inner)
}

#[cfg(test)]
#[path = "../tests/unit/adapters/tests.rs"]
mod tests;
