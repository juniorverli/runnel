//! Maintainer tool: generate Airbyte declarative manifest streams for the uniform `GET` collection
//! endpoints of an OpenAPI (Swagger 2 or OpenAPI 3) document, curated by an allow and deny list, and
//! splice them into a manifest between its markers. Offline: the document is a local file that the
//! maintainer fetched once; it is never committed.
//!
//! ```sh
//! # Supply a reviewed local OpenAPI document and curation file.
//! cargo run -p openapi-streams -- --spec target/swagger.json \
//!   --curation path/to/streams-curation.yaml \
//!   --manifest path/to/manifest.yaml
//! ```
pub mod curation;
pub mod emit;
pub mod select;

use curation::Curation;
use select::{Paging, Selection};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fmt::Write as _;

/// The outcome of one generation.
#[derive(Debug)]
pub struct Generated {
    /// The manifest with both generated blocks replaced.
    pub manifest: String,
    pub selection: Selection,
    /// The provenance comment written into the manifest.
    pub provenance: String,
}

/// Read the document and the curation, select the streams and splice them into `manifest`.
///
/// # Errors
/// Every problem found: a document that is not JSON, a malformed curation, a curation entry that
/// matches nothing, a name collision or a missing marker.
pub fn generate(spec: &[u8], curation: &str, manifest: &str) -> Result<Generated, Vec<String>> {
    let document: Value = serde_json::from_slice(spec)
        .map_err(|error| vec![format!("the document is not JSON: {error}")])?;
    let curation = Curation::parse(curation)?;
    let selection = select::select(&document, &curation)?;
    let title = document
        .pointer("/info/title")
        .and_then(Value::as_str)
        .unwrap_or("an OpenAPI document");
    let provenance = format!(
        "openapi-streams: {} streams from \"{}\" (sha256 {}). Do not edit by hand.",
        selection.streams.len(),
        title.replace('"', "'"),
        hex::encode(Sha256::digest(spec))
    );
    let manifest =
        emit::splice(manifest, &selection.streams, &provenance).map_err(|error| vec![error])?;
    Ok(Generated {
        manifest,
        selection,
        provenance,
    })
}

/// A short report: streams by paging, skipped operations by reason.
#[must_use]
pub fn report(selection: &Selection) -> String {
    let mut by_paging: BTreeMap<&str, usize> = BTreeMap::new();
    for stream in &selection.streams {
        let label = match stream.paging {
            Paging::PageCount => "pageNumber, ended by pageCount",
            Paging::PageIncrement => "pageNumber, ended by a short page",
            Paging::NextUri => "nextUri",
            Paging::None => "one request",
        };
        *by_paging.entry(label).or_default() += 1;
    }
    let mut by_skip: BTreeMap<&str, usize> = BTreeMap::new();
    for skip in selection.skipped.values() {
        *by_skip.entry(skip.label()).or_default() += 1;
    }
    let mut out = String::new();
    let _ = writeln!(out, "{} streams", selection.streams.len());
    for (label, count) in by_paging {
        let _ = writeln!(out, "  {count:>4}  {label}");
    }
    let _ = writeln!(out, "{} GET operations skipped", selection.skipped.len());
    for (label, count) in by_skip {
        let _ = writeln!(out, "  {count:>4}  {label}");
    }
    out
}
