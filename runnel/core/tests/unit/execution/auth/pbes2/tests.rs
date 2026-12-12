use super::*;
use crate::hmac_sha2::{Hash, pbkdf2};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use cbc::cipher::{BlockModeEncrypt, KeyIvInit, block_padding::Pkcs7};
use sha2::{Digest, Sha256};

const EC_SHA256_AES256: &str =
    include_str!("../../../../../tests/fixtures/jwt/jwt-ec-p256.enc-sha256-aes256.pem");
const EC_SHA512_AES128: &str =
    include_str!("../../../../../tests/fixtures/jwt/jwt-ec-p256.enc-sha512-aes128.pem");
const RSA_SHA384_AES192: &str =
    include_str!("../../../../../tests/fixtures/jwt/jwt-rsa2048.enc-sha384-aes192.pem");
const EC_SCRYPT: &str =
    include_str!("../../../../../tests/fixtures/jwt/jwt-ec-p256.enc-scrypt.pem");
const EC_TRADITIONAL: &str =
    include_str!("../../../../../tests/fixtures/jwt/jwt-ec-p256.traditional-enc.pem");

const PASSPHRASE: &[u8] = b"runnel-test";
/// `pbeWithMD5AndDES-CBC` (1.2.840.113549.1.5.3), a PBES1 scheme.
const PBE_WITH_MD5_AND_DES: &[u8] = &[0x2a, 0x86, 0x48, 0x86, 0xf7, 0x0d, 0x01, 0x05, 0x03];
/// `des-ede3-cbc` (1.2.840.113549.3.7).
const DES_EDE3_CBC: &[u8] = &[0x2a, 0x86, 0x48, 0x86, 0xf7, 0x0d, 0x03, 0x07];
/// `id-scrypt` (1.3.6.1.4.1.11591.4.11).
const SCRYPT: &[u8] = &[0x2b, 0x06, 0x01, 0x04, 0x01, 0xda, 0x47, 0x04, 0x0b];
/// `hmacWithSHA1` (1.2.840.113549.2.7).
const HMAC_SHA1: &[u8] = &[0x2a, 0x86, 0x48, 0x86, 0xf7, 0x0d, 0x02, 0x07];

/// The DER of a PEM block's base64 body, skipping the armor and any `Name: value` header.
fn body(pem: &str) -> Vec<u8> {
    let text: String = pem
        .lines()
        .filter(|line| !line.starts_with("-----") && !line.contains(':') && !line.is_empty())
        .collect();
    STANDARD.decode(text).unwrap()
}

fn sha256_hex(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

/// A DER element with a definite length.
fn tlv(tag: u8, contents: &[u8]) -> Vec<u8> {
    let mut out = vec![tag];
    if contents.len() < 0x80 {
        out.push(contents.len() as u8);
    } else {
        let length = contents.len().to_be_bytes();
        let skip = length.iter().take_while(|&&b| b == 0).count();
        out.push(0x80 | (length.len() - skip) as u8);
        out.extend_from_slice(&length[skip..]);
    }
    out.extend_from_slice(contents);
    out
}

fn seq(parts: &[Vec<u8>]) -> Vec<u8> {
    tlv(0x30, &parts.concat())
}

/// A non-negative DER INTEGER.
fn integer(value: u32) -> Vec<u8> {
    let bytes = value.to_be_bytes();
    let start = bytes.iter().position(|&b| b != 0).unwrap_or(3);
    let mut contents = Vec::new();
    if bytes[start] & 0x80 != 0 {
        contents.push(0);
    }
    contents.extend_from_slice(&bytes[start..]);
    tlv(0x02, &contents)
}

/// The PBES2 parameters of an `EncryptedPrivateKeyInfo`, written field by field so that
/// each refusal changes exactly one of them.
#[derive(Clone)]
struct Shape {
    pbes2: &'static [u8],
    kdf: &'static [u8],
    prf: Option<&'static [u8]>,
    iterations: u32,
    salt: Vec<u8>,
    key_length: Option<u32>,
    cipher: &'static [u8],
    iv: Vec<u8>,
}

impl Shape {
    /// AES-256-CBC under PBKDF2-HMAC-SHA-256, 2048 iterations.
    fn valid() -> Self {
        Self {
            pbes2: PBES2,
            kdf: PBKDF2,
            prf: Some(HMAC_SHA256),
            iterations: 2048,
            salt: vec![7; 16],
            key_length: Some(32),
            cipher: AES256_CBC,
            iv: vec![9; 16],
        }
    }

    fn der(&self, ciphertext: &[u8]) -> Vec<u8> {
        let mut kdf_params = vec![tlv(0x04, &self.salt), integer(self.iterations)];
        if let Some(length) = self.key_length {
            kdf_params.push(integer(length));
        }
        if let Some(prf) = self.prf {
            kdf_params.push(seq(&[tlv(0x06, prf), vec![0x05, 0x00]]));
        }
        let kdf = seq(&[tlv(0x06, self.kdf), seq(&kdf_params)]);
        let scheme = seq(&[tlv(0x06, self.cipher), tlv(0x04, &self.iv)]);
        let params = seq(&[kdf, scheme]);
        let algorithm = seq(&[tlv(0x06, self.pbes2), params]);
        seq(&[algorithm, tlv(0x04, ciphertext)])
    }
}

#[test]
fn pbes2_decrypts_the_openssl_fixtures() {
    // The stored PKCS#8 bytes, not OpenSSL's canonical re-encoding (`openssl pkcs8
    // -outform DER`, whose digests are 4e9b... for the EC files and b581... for RSA). Both
    // encodings carry the same public key, which `openssl pkey -pubout` shows for each file.
    for (pem, hash) in [
        (
            EC_SHA256_AES256,
            "160b76307c4e8731b8fd0369e8ef302769519dbe2a6b98af6349adb1d3bff1b7",
        ),
        (
            EC_SHA512_AES128,
            "160b76307c4e8731b8fd0369e8ef302769519dbe2a6b98af6349adb1d3bff1b7",
        ),
        (
            RSA_SHA384_AES192,
            "3ed2834927ea6af0d13e357c4da06681fa78c19ed0b1ab3cdda9722cc0c87da3",
        ),
    ] {
        let plain = decrypt(&body(pem), PASSPHRASE).unwrap();
        assert_eq!(sha256_hex(&plain), hash);
        assert!(decrypt(&body(pem), b"wrong-passphrase").is_none());
    }
    assert!(decrypt(&body(EC_SCRYPT), PASSPHRASE).is_none());
    assert!(decrypt(&body(EC_TRADITIONAL), PASSPHRASE).is_none());
    let mut truncated = body(EC_SHA256_AES256);
    truncated.truncate(truncated.len() - 16);
    assert!(decrypt(&truncated, PASSPHRASE).is_none());
}

#[test]
fn pbes2_refuses_unsupported_forms() {
    // The builder is sound only if the valid shape decrypts; every refusal below then
    // changes one field of it.
    let plain = [0x30, 0x03, 0x02, 0x01, 0x00];
    let valid = Shape::valid();
    let mut key = [0u8; 32];
    pbkdf2(Hash::Sha256, PASSPHRASE, &valid.salt, 2048, &mut key);
    let mut buffer = plain.to_vec();
    buffer.resize(plain.len() + 16, 0);
    let length = cbc::Encryptor::<aes::Aes256>::new_from_slices(&key, &valid.iv)
        .unwrap()
        .encrypt_padded::<Pkcs7>(&mut buffer, plain.len())
        .unwrap()
        .len();
    buffer.truncate(length);
    let ciphertext = buffer;
    assert_eq!(
        decrypt(&valid.der(&ciphertext), PASSPHRASE),
        Some(plain.to_vec())
    );
    let refusals = [
        Shape {
            prf: None,
            ..Shape::valid()
        },
        Shape {
            prf: Some(HMAC_SHA1),
            ..Shape::valid()
        },
        Shape {
            key_length: Some(16),
            ..Shape::valid()
        },
        Shape {
            iterations: 0,
            ..Shape::valid()
        },
        Shape {
            iterations: 1_000_001,
            ..Shape::valid()
        },
        Shape {
            salt: vec![7; 7],
            ..Shape::valid()
        },
        Shape {
            salt: vec![7; 65],
            ..Shape::valid()
        },
        Shape {
            kdf: SCRYPT,
            ..Shape::valid()
        },
        Shape {
            pbes2: PBE_WITH_MD5_AND_DES,
            ..Shape::valid()
        },
        Shape {
            cipher: DES_EDE3_CBC,
            ..Shape::valid()
        },
    ];
    for shape in refusals {
        assert!(decrypt(&shape.der(&ciphertext), PASSPHRASE).is_none());
    }
}
