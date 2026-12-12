//! The generation of the object store port, mapped onto the ETag of an S3 object.
//!
//! S3 has no numeric object generation. The ETag is the token every conditional request compares:
//! `If-Match`, `If-None-Match` and `x-amz-copy-source-if-match`. The port's `u64` is the SHA-256
//! of the ETag text, first eight bytes little-endian, with zero mapped to one. Nothing is kept
//! between calls: a generation is resolved by reading the ETag the service holds now and hashing
//! it again, so any process resolves the same generation to the same object.
//!
//! Consequences:
//! 1. Identical bytes written to one key give one ETag, so they give one generation. The port
//!    asks that a stale generation never match a later incarnation with identical bytes; a
//!    conditional write cannot guarantee that on S3. The control pointer avoids the case by
//!    construction, because its bytes carry a fencing epoch that only grows. Staged data objects
//!    must have names unique to their attempt. Both are protocol rules, not service guarantees.
//! 2. A multipart object's ETag has the form `<md5-of-part-md5s>-<part count>`. It is opaque text
//!    here and maps like any other ETag.
//! 3. An ETag that is missing, weak (`W/`), or empty is refused. The caller turns the refusal into
//!    `StoreFailure`: a generation is never guessed from a missing ETag.
//! 4. A version ID is not used. Conditional writes do not accept one, and the port has no field
//!    for it.

use sha2::{Digest, Sha256};

/// The generation of an ETag as the service returned it, or `None` when the ETag is missing, weak,
/// or not a quoted or bare token.
pub fn generation_of_etag(etag: &str) -> Option<u64> {
    token_of_etag(etag).map(token_to_generation)
}

/// The ETag text of a token, quoted as conditional request headers carry it.
pub fn quoted_etag(etag: &str) -> Option<String> {
    token_of_etag(etag).map(|token| format!("\"{token}\""))
}

/// The token inside an ETag: surrounding quotes removed, then refused when empty, weak or
/// containing a quote or whitespace.
fn token_of_etag(etag: &str) -> Option<&str> {
    let trimmed = etag.trim();
    if trimmed.starts_with("W/") {
        return None;
    }
    let token = match (trimmed.strip_prefix('"'), trimmed.ends_with('"')) {
        (Some(rest), true) => rest.strip_suffix('"')?,
        (None, false) => trimmed,
        _ => return None,
    };
    let valid = !token.is_empty()
        && !token
            .chars()
            .any(|c| c == '"' || c.is_whitespace() || c.is_control());
    valid.then_some(token)
}

/// Deterministically map an ETag token to a non-zero `u64`.
pub fn token_to_generation(token: &str) -> u64 {
    let mut hasher = Sha256::new();
    hasher.update(token.as_bytes());
    let digest = hasher.finalize();
    let mut bytes = [0u8; 8];
    bytes.copy_from_slice(&digest[..8]);
    let val = u64::from_le_bytes(bytes);
    if val == 0 { 1 } else { val }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quoted_and_bare_etags_name_the_same_generation() {
        let quoted = generation_of_etag("\"d41d8cd98f00b204e9800998ecf8427e\"");
        let bare = generation_of_etag("d41d8cd98f00b204e9800998ecf8427e");
        assert_eq!(quoted, bare);
        assert_ne!(quoted, None);
        assert_eq!(
            quoted_etag("d41d8cd98f00b204e9800998ecf8427e").as_deref(),
            Some("\"d41d8cd98f00b204e9800998ecf8427e\"")
        );
    }

    #[test]
    fn multipart_etag_is_an_opaque_token() {
        assert_eq!(
            quoted_etag("\"9b2cf535f27731c974343645a3985328-2\"").as_deref(),
            Some("\"9b2cf535f27731c974343645a3985328-2\"")
        );
        assert!(generation_of_etag("\"9b2cf535f27731c974343645a3985328-2\"").is_some());
    }

    #[test]
    fn missing_weak_and_malformed_etags_are_refused() {
        assert_eq!(generation_of_etag(""), None);
        assert_eq!(generation_of_etag("\"\""), None);
        assert_eq!(generation_of_etag("W/\"abc\""), None);
        assert_eq!(generation_of_etag("\"abc"), None);
        assert_eq!(generation_of_etag("abc\""), None);
        assert_eq!(generation_of_etag("a b"), None);
        assert_eq!(quoted_etag("W/\"abc\""), None);
    }

    #[test]
    fn generation_is_never_zero() {
        assert_ne!(token_to_generation(""), 0);
        assert_ne!(token_to_generation("abc"), 0);
    }
}
