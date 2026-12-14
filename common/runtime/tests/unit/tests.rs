#[test]
fn compiled_feature_constants_match_runtime_crate_features() {
    assert_eq!(super::EVENTS_COMPILED, cfg!(feature = "events"));
    assert_eq!(super::ICEBERG_COMPILED, cfg!(feature = "iceberg-rest"));
}

#[test]
fn commit_protocol_reexports_the_canonical_object_ref() {
    let object = runnel_core::commit::ObjectRef {
        path: "raw/part.parquet".into(),
        generation: 1,
        sha256: "a".repeat(64),
        bytes: 42,
        records: 1,
    };
    let shared: &super::commit_protocol::ObjectRef = &object;
    assert_eq!(shared.path, "raw/part.parquet");
}
