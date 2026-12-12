use super::*;
use serde_json::json;

#[test]
fn sha256_hex_is_lowercase_and_matches_the_known_vector() {
    assert_eq!(
        sha256_hex(b"abc"),
        "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
    );
}

#[test]
fn canonical_sha256_hex_hashes_the_canonical_bytes() {
    let left = json!({"a":1,"b":{"y":2,"x":[true]}});
    let right = json!({"b":{"x":[true],"y":2},"a":1});
    let digest = canonical_sha256_hex(&left).unwrap();
    assert_eq!(digest, canonical_sha256_hex(&right).unwrap());
    assert_eq!(
        digest,
        sha256_hex(serde_json_canonicalizer::to_vec(&left).unwrap())
    );
}

#[test]
fn digest_shape_checks_accept_only_64_hex_digits() {
    let upper = "A".repeat(64);
    let lower = "a".repeat(64);
    assert!(is_sha256_hex(&upper));
    assert!(is_sha256_hex(&lower));
    assert!(!is_lowercase_sha256_hex(&upper));
    assert!(is_lowercase_sha256_hex(&lower));
    let short = "a".repeat(63);
    let long = "a".repeat(65);
    let not_hex = format!("{}g", "a".repeat(63));
    for value in [short.as_str(), long.as_str(), not_hex.as_str()] {
        assert!(!is_sha256_hex(value), "{value} is not a digest");
        assert!(!is_lowercase_sha256_hex(value), "{value} is not a digest");
    }
}
