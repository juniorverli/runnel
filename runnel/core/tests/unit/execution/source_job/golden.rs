use super::*;
use std::collections::BTreeMap;

#[test]
fn golden_control_key_attempt_identity_and_locator_key_are_fixed() {
    let identity = SourceJobIdentity {
        run_id: "run-golden".into(),
        stream_key: "orders".into(),
        partition_key: "2026-01-01".into(),
        request_digest: "ab".repeat(32),
    };
    let retry = attempt_identity(&identity, 1).unwrap();
    let secrets = BTreeMap::from([
        ("api_key".to_owned(), "secret-one".to_owned()),
        ("client_secret".to_owned(), "secret-two".to_owned()),
    ]);
    let got = [
        identity.control_key().unwrap(),
        retry.request_digest.clone(),
        retry.control_key().unwrap(),
        async_job_locator_key(&identity, &"cd".repeat(32), &secrets).unwrap(),
    ];
    assert_eq!(
        got,
        [
            "da612f19fc19b1399d1734e84bc7c69910b62f8a9791e3f29cfff43d1f0e4c3a",
            "746589d50a7adf6e02237c4b0213859d4c4410254a6e7917b40bbce0e6b53bab",
            "524febd29b113d9d525bb07d458cb427fefef6614bd11a05a8683bd02d9c47aa",
            "4ba472f5dee094e2a2b79069dfacb3cfeb4f1315bc66f0588af9bba75143be08",
        ]
    );
}
