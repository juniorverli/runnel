//! The generation of the object store port, mapped onto the ETag of a blob.
//!
//! Azure Blob Storage has no generation number. Its ETag is `"0x"` followed by an upper-case
//! hexadecimal number: the blob's last-modified time in 100-nanosecond ticks since 1601-01-01. Each
//! write gives a new ETag, and an identical rewrite does too, so the ETag identifies one write as a
//! generation does. The port's `u64` is that number. A generation is issued only when the ETag
//! formats back to exactly the text the service returned; any other ETag is refused.
//!
//! Consequences: two writes to one blob within the same tick would share an ETag, and `If-Match`
//! could not tell them apart either, so the limit belongs to the service. The tick is assumed to be
//! the ETag's whole meaning; that format is from Microsoft's documentation and was not checked
//! against the service. Version IDs are not used: the port has no field for them, and a version ID
//! is a timestamp text rather than a number. With blob versioning on, a conditional delete removes
//! the current version, and the superseded content stays as a previous version under the account's
//! versioning and retention settings.

/// The ETag text of a generation: quoted, `0x` and upper-case hexadecimal.
pub fn etag_of_generation(generation: u64) -> String {
    format!("\"0x{generation:X}\"")
}

/// The generation of an ETag as the service returned it, or `None` when the ETag is weak, not in
/// the `"0x..."` form, zero, or does not format back to the same text. A missing quote is accepted,
/// because some list responses carry the ETag without them.
pub fn generation_of_etag(etag: &str) -> Option<u64> {
    let trimmed = etag.trim();
    let quoted = if trimmed.starts_with('"') {
        trimmed.to_owned()
    } else {
        format!("\"{trimmed}\"")
    };
    let hex = quoted.strip_prefix("\"0x")?.strip_suffix('"')?;
    if hex.is_empty() || hex.len() > 16 {
        return None;
    }
    let generation = u64::from_str_radix(hex, 16).ok()?;
    (generation > 0 && etag_of_generation(generation) == quoted).then_some(generation)
}

#[cfg(test)]
#[path = "../tests/unit/generation.rs"]
mod tests;
