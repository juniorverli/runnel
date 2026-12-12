//! Parse a destination document and let its registered adapter resolve settings that are
//! relative to the document.
//!
//! The core does not name any adapter's fields: an adapter that has a document-relative setting
//! implements [`crate::destinations::DestinationContract::resolve_document`], and every loader
//! that reads a destination document goes through here.
use super::*;

pub(super) fn parse_destination(
    bytes: &[u8],
    document_path: &Path,
) -> Result<Value, ValidationFailure> {
    let mut destination = parse_document(bytes, "destination", document_path)
        .map_err(|error| ValidationFailure(vec![error]))?;
    let destination_type = destination
        .get("type")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();
    if let Some(registered) = crate::destinations::registered(&destination_type) {
        registered
            .contract
            .resolve_document(document_path, &mut destination)
            .map_err(ValidationFailure)?;
    }
    Ok(destination)
}
