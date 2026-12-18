//! The destination catalog: the destination manifests compiled into this binary.
//!
//! A Pipeline's `destination.manifest` is an id of this catalog and of nothing else. A
//! destination manifest describes code that is part of the same binary, so it moves with the
//! binary, and a bundle cannot hold one.
use serde_json::Value;

include!(concat!(env!("OUT_DIR"), "/destination_catalog.rs"));

/// One compiled destination manifest.
#[derive(Clone, Debug, PartialEq)]
pub struct CatalogEntry {
    /// The id the Pipeline names, the name of the manifest's directory.
    pub id: &'static str,
    /// The manifest as written.
    pub bytes: &'static [u8],
    /// The destination type that the manifest describes: the manifest's `destination_type`.
    pub connector: String,
    /// The parsed manifest.
    pub manifest: Value,
}

/// The ids of the catalog, sorted.
pub fn catalog_ids() -> Vec<&'static str> {
    CATALOG.iter().map(|(id, _)| *id).collect()
}

/// The destination manifest compiled in under `id`, if any. A manifest of the catalog that does
/// not parse as a `destination_manifest` with a `destination_type` is a defect of this build and is not
/// offered.
pub fn catalog_entry(id: &str) -> Option<CatalogEntry> {
    let (id, bytes) = CATALOG.iter().find(|(known, _)| *known == id)?;
    let manifest = crate::document::parse_config_yaml(bytes).ok()?;
    if manifest.get("kind").and_then(Value::as_str) != Some("destination_manifest") {
        return None;
    }
    let connector = manifest.get("destination_type")?.as_str()?.to_owned();
    Some(CatalogEntry {
        id,
        bytes,
        connector,
        manifest,
    })
}

/// The stability a destination manifest declares: `experimental` for a type that has no proof
/// against a real service or an emulator and may change, `stable` otherwise. `None` for a type
/// that has no manifest in the catalog, and for a manifest that names neither word.
pub fn stability_declared(destination_type: &str) -> Option<&'static str> {
    let entry = catalog_ids()
        .into_iter()
        .filter_map(catalog_entry)
        .find(|entry| entry.connector == destination_type)?;
    match entry.manifest.get("stability")?.as_str()? {
        "stable" => Some("stable"),
        "experimental" => Some("experimental"),
        _ => None,
    }
}

/// What the destination manifest of `destination_type` declares of a repair: the deduplication
/// modes (`replace`, `skip_existing`, `when_changed`) a repair may ask for, or `None` for a type whose
/// manifest has no `repair` block and so takes no part in one.
pub fn repair_dedup_declared(destination_type: &str) -> Option<Vec<String>> {
    catalog_ids()
        .into_iter()
        .filter_map(catalog_entry)
        .find(|entry| entry.connector == destination_type)?
        .manifest
        .get("repair")?
        .get("dedup")?
        .as_array()
        .map(|modes| {
            modes
                .iter()
                .filter_map(|mode| mode.as_str().map(str::to_owned))
                .collect()
        })
}
