//! Decryption of an encrypted PKCS#8 key (`EncryptedPrivateKeyInfo`, RFC 5958 section 3) for
//! `JwtAuthenticator.passphrase`: PBES2 (RFC 8018 section 6.2) with PBKDF2 over HMAC-SHA-256,
//! -384 or -512, and AES-128, -192 or -256 in CBC mode with PKCS#7 padding. That is the form
//! current OpenSSL and the common Python `cryptography` library write. Every other form is refused.
use super::jwt::element;
use crate::hmac_sha2::{Hash, pbkdf2};
use aes::{Aes128, Aes192, Aes256};
use cbc::cipher::{BlockModeDecrypt, KeyIvInit, block_padding::Pkcs7};

/// PBES2 (1.2.840.113549.1.5.13), DER contents.
const PBES2: &[u8] = &[0x2a, 0x86, 0x48, 0x86, 0xf7, 0x0d, 0x01, 0x05, 0x0d];
/// PBKDF2 (1.2.840.113549.1.5.12).
const PBKDF2: &[u8] = &[0x2a, 0x86, 0x48, 0x86, 0xf7, 0x0d, 0x01, 0x05, 0x0c];
/// hmacWithSHA256 (1.2.840.113549.2.9).
const HMAC_SHA256: &[u8] = &[0x2a, 0x86, 0x48, 0x86, 0xf7, 0x0d, 0x02, 0x09];
/// hmacWithSHA384 (1.2.840.113549.2.10).
const HMAC_SHA384: &[u8] = &[0x2a, 0x86, 0x48, 0x86, 0xf7, 0x0d, 0x02, 0x0a];
/// hmacWithSHA512 (1.2.840.113549.2.11).
const HMAC_SHA512: &[u8] = &[0x2a, 0x86, 0x48, 0x86, 0xf7, 0x0d, 0x02, 0x0b];
/// aes128-CBC (2.16.840.1.101.3.4.1.2).
const AES128_CBC: &[u8] = &[0x60, 0x86, 0x48, 0x01, 0x65, 0x03, 0x04, 0x01, 0x02];
/// aes192-CBC (2.16.840.1.101.3.4.1.22).
const AES192_CBC: &[u8] = &[0x60, 0x86, 0x48, 0x01, 0x65, 0x03, 0x04, 0x01, 0x16];
/// aes256-CBC (2.16.840.1.101.3.4.1.42).
const AES256_CBC: &[u8] = &[0x60, 0x86, 0x48, 0x01, 0x65, 0x03, 0x04, 0x01, 0x2a];
/// The most PBKDF2 iterations a key may take; a larger count is refused before derivation.
const MAX_ITERATIONS: u64 = 1_000_000;

/// The DER `PrivateKeyInfo` inside `der`, an `EncryptedPrivateKeyInfo`, decrypted with
/// `passphrase`. `None` for every refusal and every failure: an unsupported form, a wrong
/// passphrase, or a ciphertext that does not decrypt to a DER structure. It carries no value.
pub(super) fn decrypt(der: &[u8], passphrase: &[u8]) -> Option<Vec<u8>> {
    let (info, rest) = expect(0x30, der)?;
    if !rest.is_empty() {
        return None;
    }
    let (algorithm, rest) = expect(0x30, info)?;
    let (ciphertext, rest) = expect(0x04, rest)?;
    if !rest.is_empty() {
        return None;
    }
    let (oid, rest) = expect(0x06, algorithm)?;
    if oid != PBES2 {
        return None;
    }
    let (params, rest) = expect(0x30, rest)?;
    if !rest.is_empty() {
        return None;
    }
    let (kdf, rest) = expect(0x30, params)?;
    let (scheme, rest) = expect(0x30, rest)?;
    if !rest.is_empty() {
        return None;
    }
    // keyDerivationFunc: PBKDF2 with salt, iterations, an optional keyLength, and a PRF.
    let (kdf_oid, rest) = expect(0x06, kdf)?;
    if kdf_oid != PBKDF2 {
        return None;
    }
    let (kdf_params, rest) = expect(0x30, rest)?;
    if !rest.is_empty() {
        return None;
    }
    let (salt, rest) = expect(0x04, kdf_params)?;
    let (iterations, rest) = expect(0x02, rest)?;
    let (key_length, rest) = match expect(0x02, rest) {
        Some((length, rest)) => (Some(length), rest),
        None => (None, rest),
    };
    let (prf, rest) = expect(0x30, rest)?;
    if !rest.is_empty() {
        return None;
    }
    let (prf_oid, rest) = expect(0x06, prf)?;
    let (null, rest) = expect(0x05, rest)?;
    if !null.is_empty() || !rest.is_empty() {
        return None;
    }
    let hash = hash_of(prf_oid)?;
    // encryptionScheme: the cipher and its IV, which is one AES block.
    let (cipher, rest) = expect(0x06, scheme)?;
    let (iv, rest) = expect(0x04, rest)?;
    if !rest.is_empty() || iv.len() != 16 {
        return None;
    }
    let key_len = if cipher == AES128_CBC {
        16
    } else if cipher == AES192_CBC {
        24
    } else if cipher == AES256_CBC {
        32
    } else {
        return None;
    };
    if key_length.is_some_and(|length| integer(length) != Some(key_len as u64)) {
        return None;
    }
    let iterations = integer(iterations).filter(|count| (1..=MAX_ITERATIONS).contains(count))?;
    if !(8..=64).contains(&salt.len()) {
        return None;
    }
    let mut key = vec![0u8; key_len];
    pbkdf2(
        hash,
        passphrase,
        salt,
        u32::try_from(iterations).ok()?,
        &mut key,
    );
    let plain = decrypt_cbc(&key, iv, ciphertext)?;
    // The padding check alone passes for about one wrong passphrase in 256; a key is a DER
    // SEQUENCE, so a plaintext that is not one is a wrong passphrase too.
    if !matches!(element(&plain), Some((0x30, _, _))) {
        return None;
    }
    Some(plain)
}

/// The AES-CBC plaintext of `ciphertext` with PKCS#7 padding removed, for a key of 16, 24 or 32
/// bytes. In place, so the crate needs no `alloc` feature of `cipher`.
fn decrypt_cbc(key: &[u8], iv: &[u8], ciphertext: &[u8]) -> Option<Vec<u8>> {
    let mut buffer = ciphertext.to_vec();
    let length = match key.len() {
        16 => cbc::Decryptor::<Aes128>::new_from_slices(key, iv)
            .ok()?
            .decrypt_padded::<Pkcs7>(&mut buffer)
            .ok()?
            .len(),
        24 => cbc::Decryptor::<Aes192>::new_from_slices(key, iv)
            .ok()?
            .decrypt_padded::<Pkcs7>(&mut buffer)
            .ok()?
            .len(),
        _ => cbc::Decryptor::<Aes256>::new_from_slices(key, iv)
            .ok()?
            .decrypt_padded::<Pkcs7>(&mut buffer)
            .ok()?
            .len(),
    };
    buffer.truncate(length);
    Some(buffer)
}

/// The HMAC hash of a PBKDF2 PRF OID. SHA-1 and the default PRF are not supported.
fn hash_of(oid: &[u8]) -> Option<Hash> {
    if oid == HMAC_SHA256 {
        Some(Hash::Sha256)
    } else if oid == HMAC_SHA384 {
        Some(Hash::Sha384)
    } else if oid == HMAC_SHA512 {
        Some(Hash::Sha512)
    } else {
        None
    }
}

/// The contents of the next element of `input`, when it carries `tag`, and the bytes after it.
fn expect(tag: u8, input: &[u8]) -> Option<(&[u8], &[u8])> {
    let (found, contents, rest) = element(input)?;
    (found == tag).then_some((contents, rest))
}

/// A non-negative DER INTEGER's value, when it fits in eight octets.
fn integer(contents: &[u8]) -> Option<u64> {
    match contents {
        [first, ..] if first & 0x80 == 0 && contents.len() <= 8 => Some(
            contents
                .iter()
                .fold(0, |value, &byte| (value << 8) | u64::from(byte)),
        ),
        _ => None,
    }
}

#[cfg(test)]
#[path = "../../../tests/unit/execution/auth/pbes2/tests.rs"]
mod tests;
