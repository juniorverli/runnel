use super::*;
use crate::digest::sha256_hex;
use serde_json::json;
use std::sync::atomic::{AtomicUsize, Ordering};

#[test]
fn the_active_policy_is_strict_outside_a_scope_and_restored_after_one() {
    assert_eq!(ManifestPolicy::active(), ManifestPolicy::Strict);
    let inside = ManifestPolicy::AllowAdaptations.scoped(|| {
        let nested = ManifestPolicy::Strict.scoped(ManifestPolicy::active);
        (nested, ManifestPolicy::active())
    });
    assert_eq!(
        inside,
        (ManifestPolicy::Strict, ManifestPolicy::AllowAdaptations)
    );
    assert_eq!(ManifestPolicy::active(), ManifestPolicy::Strict);
    assert_eq!(
        serde_json::to_value(ManifestPolicy::AllowAdaptations).unwrap(),
        "allow_adaptations"
    );
    assert_eq!(
        ManifestPolicy::AllowAdaptations.to_string(),
        "allow_adaptations"
    );
}

#[test]
fn manifest_policy_parse_accepts_both_spellings_and_rejects_the_flag_form() {
    assert_eq!(
        ManifestPolicy::parse("strict"),
        Some(ManifestPolicy::Strict)
    );
    assert_eq!(
        ManifestPolicy::parse("allow_adaptations"),
        Some(ManifestPolicy::AllowAdaptations)
    );
    assert_eq!(ManifestPolicy::parse("allow-adaptations"), None);
    assert_eq!(ManifestPolicy::parse("Strict"), None);
    assert_eq!(
        ManifestPolicy::ALL,
        [ManifestPolicy::Strict, ManifestPolicy::AllowAdaptations]
    );
}

/// Answers only for its own marker bytes, so other tests that consult the port see no change.
const PROBE: &[u8] = b"port-probe-manifest";

struct Probe {
    applied: AtomicUsize,
}

fn probe_metadata() -> OverlayMetadata {
    OverlayMetadata {
        connector: "port-probe".into(),
        label: "diverges".into(),
        note: "Probe adaptation for the port test.".into(),
        manifest_sha256: sha256_hex(PROBE),
        overlay_sha256: sha256_hex(b"port-probe-overlay"),
    }
}

impl ManifestAdaptation for Probe {
    fn metadata(&self, manifest_bytes: &[u8]) -> Option<OverlayMetadata> {
        (manifest_bytes == PROBE).then(probe_metadata)
    }

    fn apply(
        &self,
        manifest_bytes: &[u8],
        document: &mut Value,
    ) -> Result<Option<OverlayMetadata>, Diagnostic> {
        if manifest_bytes != PROBE {
            return Ok(None);
        }
        self.applied.fetch_add(1, Ordering::SeqCst);
        document["probe"] = json!(true);
        Ok(Some(probe_metadata()))
    }
}

#[test]
fn a_registered_port_is_consulted_only_under_allow_adaptations() {
    let probe = Arc::new(Probe {
        applied: AtomicUsize::new(0),
    });
    assert!(register_manifest_adaptation(probe.clone()));
    assert!(!register_manifest_adaptation(probe.clone()));
    let mut document = json!({"value": "published"});
    let published = document.clone();
    assert_eq!(
        apply_manifest_overlay(PROBE, &mut document, ManifestPolicy::Strict).unwrap(),
        None
    );
    assert_eq!(document, published);
    assert_eq!(probe.applied.load(Ordering::SeqCst), 0);
    assert_eq!(
        apply_manifest_overlay(PROBE, &mut document, ManifestPolicy::AllowAdaptations).unwrap(),
        Some(probe_metadata())
    );
    assert_eq!(document["probe"], true);
    assert_eq!(probe.applied.load(Ordering::SeqCst), 1);
    assert_eq!(overlay_metadata(PROBE), Some(probe_metadata()));
    assert_eq!(overlay_metadata(b"not the probe"), None);
}
