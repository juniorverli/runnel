//! The one owner of Runnel's SHA-256 digests: lowercase hex of bytes, hex of
//! canonical JSON, and the two shape checks that accept a digest string.
use serde::Serialize;
use sha2::{Digest, Sha256};

/// Lowercase hex SHA-256 of `bytes`.
pub fn sha256_hex(bytes: impl AsRef<[u8]>) -> String {
    hex::encode(Sha256::digest(bytes))
}

/// An incremental SHA-256 for a body that is read in steps and never held whole.
#[derive(Clone, Default)]
pub struct BodyDigest(Sha256);

impl BodyDigest {
    pub fn new() -> Self {
        Self(Sha256::new())
    }

    pub fn update(&mut self, bytes: &[u8]) {
        self.0.update(bytes);
    }

    /// Raw digest of everything passed to [`update`](Self::update).
    pub(crate) fn finalize_bytes(self) -> [u8; 32] {
        self.0.finalize().into()
    }

    /// Lowercase hex of everything passed to [`update`](Self::update).
    pub fn finalize_hex(self) -> String {
        hex::encode(self.finalize_bytes())
    }
}

/// Writing to the digest is [`update`](BodyDigest::update): a serializer can feed it directly,
/// with no copy of what it writes.
impl std::io::Write for BodyDigest {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.update(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// The value has no canonical JSON form (RFC 8785).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CanonicalJsonError;

/// Lowercase hex SHA-256 of the canonical JSON of `value`.
pub fn canonical_sha256_hex<T: Serialize + ?Sized>(
    value: &T,
) -> Result<String, CanonicalJsonError> {
    let bytes = serde_json_canonicalizer::to_vec(&value).map_err(|_| CanonicalJsonError)?;
    Ok(sha256_hex(bytes))
}

/// Whether `value` is 64 ASCII hex digits, uppercase included.
pub fn is_sha256_hex(value: &str) -> bool {
    value.len() == 64 && value.bytes().all(|byte| byte.is_ascii_hexdigit())
}

/// Whether `value` is 64 lowercase hex digits (`[0-9a-f]`).
pub fn is_lowercase_sha256_hex(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

#[cfg(test)]
#[path = "../tests/unit/digest/tests.rs"]
mod tests;
