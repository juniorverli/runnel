use super::*;

#[test]
fn hmac_matches_rfc_4231() {
    // RFC 4231 test case 2.
    let message = b"what do ya want for nothing?";
    assert_eq!(
        hex::encode(hmac(Hash::Sha256, b"Jefe", message)),
        "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843"
    );
    assert_eq!(
        hex::encode(hmac(Hash::Sha384, b"Jefe", message)),
        "af45d2e376484031617f78d2b58a6b1b9c7ef464f5a01b47e42ec3736322445e8e2240ca5e69e2c78b3239ecfab21649"
    );
    assert_eq!(
        hex::encode(hmac(Hash::Sha512, b"Jefe", message)),
        "164b7a7bfcf819e2e395fbe73b56e0a387bd64222e831fd610270cd7ea2505549758bf75c05a994a6d034f65f8f0e6fdcaeab1a34d4a6b4b636e070a38bce737"
    );
    // RFC 4231 test case 6: a 131-byte key, longer than every block size here.
    let key = [0xaa_u8; 131];
    let message = b"Test Using Larger Than Block-Size Key - Hash Key First";
    assert_eq!(
        hex::encode(hmac(Hash::Sha256, &key, message)),
        "60e431591ee0b67f0d8a26aacbf5b77f8e0bc6213728c5140546040f0ee37f54"
    );
    assert_eq!(
        hex::encode(hmac(Hash::Sha384, &key, message)),
        "4ece084485813e9088d2c63a041bc5b44f9ef1012a2b588f3cd11f05033ac4c60c2ef6ab4030fe8296248df163f44952"
    );
    assert_eq!(
        hex::encode(hmac(Hash::Sha512, &key, message)),
        "80b24263c7c1a3ebb71493c1dd7be8b49b46d1f41b4aeec1121b013783f8f3526b56d037e05f2598bd0fd2215d6a1e5295e64f73f63f0aec8b915a985d786598"
    );
}

#[test]
fn pbkdf2_matches_published_vectors() {
    let mut out = [0u8; 32];
    pbkdf2(Hash::Sha256, b"password", b"salt", 1, &mut out);
    assert_eq!(
        hex::encode(out),
        "120fb6cffcf8b32c43e7225256c4f837a86548c92ccc35480805987cb70be17b"
    );
    pbkdf2(Hash::Sha384, b"password", b"salt", 1, &mut out);
    assert_eq!(
        hex::encode(out),
        "c0e14f06e49e32d73f9f52ddf1d0c5c7191609233631dadd76a567db42b78676"
    );
    pbkdf2(Hash::Sha512, b"password", b"salt", 1, &mut out);
    assert_eq!(
        hex::encode(out),
        "867f70cf1ade02cff3752599a3a53dc4af34c7a669815ae5d513554e1c8cf252"
    );
    // Two output blocks for SHA-256, and a truncated block for SHA-384 and SHA-512.
    let password = b"passwordPASSWORDpassword";
    let salt = b"saltSALTsaltSALTsaltSALTsaltSALTsalt";
    let mut out = [0u8; 40];
    pbkdf2(Hash::Sha256, password, salt, 4096, &mut out);
    assert_eq!(
        hex::encode(out),
        "348c89dbcbd32b2f32d814b8116e84cf2b17347ebc1800181c4e2a1fb8dd53e1c635518c7dac47e9"
    );
    pbkdf2(Hash::Sha384, password, salt, 4096, &mut out);
    assert_eq!(
        hex::encode(out),
        "819143ad66df9a552559b9e131c52ae6c5c1b0eed18f4d283b8c5c9eaeb92b392c147cc2d2869d58"
    );
    pbkdf2(Hash::Sha512, password, salt, 4096, &mut out);
    assert_eq!(
        hex::encode(out),
        "8c0511f4c6e597c6ac6315d8f0362e225f3c501495ba23b868c005174dc4ee71115b59f9e60cd953"
    );
}
