//! Manifest adaptations: the policy that gates them, their provenance, and the port a build
//! implements to supply them.
//!
//! Adaptations are opt-in for maintainer tooling ([`ManifestPolicy::scoped`]).
//! Ordinary connections run the published document. Maintainer tools may register
//! an adaptation provider through `register_manifest_adaptation`.
use crate::diagnostics::Diagnostic;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::sync::{Arc, OnceLock};

/// Policy shared by manifest loading and maintainer tooling.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ManifestPolicy {
    #[default]
    Strict,
    AllowAdaptations,
}

impl ManifestPolicy {
    /// Every policy, so a tool that mirrors the set can check it stays complete.
    pub const ALL: [Self; 2] = [Self::Strict, Self::AllowAdaptations];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Strict => "strict",
            Self::AllowAdaptations => "allow_adaptations",
        }
    }

    /// The policy spelled `text`; `None` for any other text.
    pub fn parse(text: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|policy| policy.as_str() == text)
    }

    /// The policy of the loads this thread makes: `Strict`, unless the caller is inside
    /// [`ManifestPolicy::scoped`]. No document selects a policy.
    pub fn active() -> Self {
        ACTIVE_POLICY.with(std::cell::Cell::get)
    }

    /// Run `work` with `self` as the policy of the loads this thread makes. Maintainer tooling
    /// uses it to try an explicit adaptation; a connection always loads as `Strict`.
    pub fn scoped<T>(self, work: impl FnOnce() -> T) -> T {
        struct Restore(ManifestPolicy);
        impl Drop for Restore {
            fn drop(&mut self) {
                ACTIVE_POLICY.with(|active| active.set(self.0));
            }
        }
        let _restore = Restore(ACTIVE_POLICY.with(|active| active.replace(self)));
        work()
    }
}

thread_local! {
    static ACTIVE_POLICY: std::cell::Cell<ManifestPolicy> =
        const { std::cell::Cell::new(ManifestPolicy::Strict) };
}

impl std::fmt::Display for ManifestPolicy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Safe provenance from an applied adaptation; never includes source config or patch values.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct OverlayMetadata {
    pub connector: String,
    pub label: String,
    pub note: String,
    pub manifest_sha256: String,
    pub overlay_sha256: String,
}

/// Adapts a published manifest that registered overlays cover. The core asks it only under
/// `ManifestPolicy::AllowAdaptations`. A build registers its set once; with none registered,
/// every manifest runs as published.
pub trait ManifestAdaptation: Send + Sync {
    /// Identify the adaptation for these published bytes, without applying it.
    fn metadata(&self, manifest_bytes: &[u8]) -> Option<OverlayMetadata>;
    /// Apply the adaptation for these published bytes. A failure leaves `document` unchanged.
    fn apply(
        &self,
        manifest_bytes: &[u8],
        document: &mut Value,
    ) -> Result<Option<OverlayMetadata>, Diagnostic>;
}

static ADAPTATION: OnceLock<Arc<dyn ManifestAdaptation>> = OnceLock::new();

/// Register this build's manifest adaptations. Returns false when one is already registered.
pub fn register_manifest_adaptation(adaptation: Arc<dyn ManifestAdaptation>) -> bool {
    ADAPTATION.set(adaptation).is_ok()
}

fn registered() -> Option<&'static dyn ManifestAdaptation> {
    ADAPTATION.get().map(|adaptation| &**adaptation)
}

/// Identify a candidate adaptation without applying it.
pub fn overlay_metadata(bytes: &[u8]) -> Option<OverlayMetadata> {
    registered()?.metadata(bytes)
}

/// Apply a matching adaptation only with explicit permission. Failure never changes the input.
pub fn apply_manifest_overlay(
    bytes: &[u8],
    document: &mut Value,
    policy: ManifestPolicy,
) -> Result<Option<OverlayMetadata>, Diagnostic> {
    if policy == ManifestPolicy::Strict {
        return Ok(None);
    }
    match registered() {
        Some(adaptation) => adaptation.apply(bytes, document),
        None => Ok(None),
    }
}

#[cfg(test)]
#[path = "../tests/unit/overlay/tests.rs"]
mod tests;
