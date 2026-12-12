//! Offline checks from https://docs.cloud.google.com/storage/docs/buckets#bucket-names.
//! Google remains authoritative for ownership, IAM and non-enumerated reserved spellings.

pub(crate) fn violation(name: &str) -> Option<&'static str> {
    let max_length = if name.contains('.') { 222 } else { 63 };
    if !(3..=max_length).contains(&name.len()) || name.split('.').any(|part| part.len() > 63) {
        return Some(
            "Bucket names require 3–63 ASCII characters, or up to 222 with dots and at most 63 per component.",
        );
    }
    if !name.bytes().all(|byte| {
        byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'-' | b'_' | b'.')
    }) || !name.as_bytes()[0].is_ascii_alphanumeric()
        || !name.as_bytes()[name.len() - 1].is_ascii_alphanumeric()
    {
        return Some(
            "Use lowercase ASCII letters, digits, hyphens, underscores or dots; start and end with a letter or digit. Supply a bucket name, not a URI or path.",
        );
    }
    let parts: Vec<_> = name.split('.').collect();
    if parts.len() == 4
        && parts.iter().all(|part| {
            !part.is_empty()
                && part.bytes().all(|byte| byte.is_ascii_digit())
                && part.parse::<u8>().is_ok()
        })
    {
        return Some("Bucket names cannot be dotted-decimal IPv4 addresses.");
    }
    if name.starts_with("goog") || name.contains("google") || name.contains("g00gle") {
        return Some(
            "Choose a bucket name without the reserved prefix goog or substrings google and g00gle.",
        );
    }
    None
}

#[cfg(test)]
#[path = "../tests/unit/gcs_bucket/tests.rs"]
mod tests;
