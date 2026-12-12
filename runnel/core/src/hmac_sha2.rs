//! HMAC (RFC 2104) and PBKDF2 (RFC 8018 section 5.2) over SHA-256, SHA-384 and SHA-512, written
//! over `sha2`. The encrypted-key decryption and request signing share them.
use sha2::{Digest, Sha256, Sha384, Sha512};

/// The SHA-2 function an HMAC or PBKDF2 uses.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Hash {
    Sha256,
    Sha384,
    Sha512,
}

impl Hash {
    /// The digest length, which is also the PBKDF2 block length.
    fn output_len(self) -> usize {
        match self {
            Self::Sha256 => 32,
            Self::Sha384 => 48,
            Self::Sha512 => 64,
        }
    }

    /// The input block length, which HMAC pads its key to.
    fn block_len(self) -> usize {
        match self {
            Self::Sha256 => 64,
            Self::Sha384 | Self::Sha512 => 128,
        }
    }

    /// The digest of the concatenated `parts`.
    fn digest(self, parts: &[&[u8]]) -> Vec<u8> {
        fn over<D: Digest>(parts: &[&[u8]]) -> Vec<u8> {
            let mut state = D::new();
            for part in parts {
                state.update(part);
            }
            state.finalize().to_vec()
        }
        match self {
            Self::Sha256 => over::<Sha256>(parts),
            Self::Sha384 => over::<Sha384>(parts),
            Self::Sha512 => over::<Sha512>(parts),
        }
    }
}

/// HMAC of `message` under `key`.
pub(crate) fn hmac(hash: Hash, key: &[u8], message: &[u8]) -> Vec<u8> {
    let block = hash.block_len();
    let mut padded = vec![0u8; block];
    if key.len() > block {
        let digest = hash.digest(&[key]);
        padded[..digest.len()].copy_from_slice(&digest);
    } else {
        padded[..key.len()].copy_from_slice(key);
    }
    let inner_key: Vec<u8> = padded.iter().map(|byte| byte ^ 0x36).collect();
    let outer_key: Vec<u8> = padded.iter().map(|byte| byte ^ 0x5c).collect();
    let inner = hash.digest(&[inner_key.as_slice(), message]);
    hash.digest(&[outer_key.as_slice(), inner.as_slice()])
}

/// PBKDF2 with HMAC as the PRF: fills `out` from `password`, `salt`, and `iterations`, which
/// must be at least 1. `out` may be at most `(2^32 - 1)` digests long.
pub(crate) fn pbkdf2(hash: Hash, password: &[u8], salt: &[u8], iterations: u32, out: &mut [u8]) {
    let width = hash.output_len();
    for (index, block) in out.chunks_mut(width).enumerate() {
        let counter = u32::try_from(index + 1).expect("PBKDF2 output length");
        let mut first = salt.to_vec();
        first.extend_from_slice(&counter.to_be_bytes());
        let mut u = hmac(hash, password, &first);
        let mut t = u.clone();
        for _ in 1..iterations {
            u = hmac(hash, password, &u);
            for (t, u) in t.iter_mut().zip(&u) {
                *t ^= u;
            }
        }
        block.copy_from_slice(&t[..block.len()]);
    }
}

#[cfg(test)]
#[path = "../tests/unit/hmac_sha2/tests.rs"]
mod tests;
