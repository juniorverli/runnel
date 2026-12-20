use super::FILES_SCHEMES;

#[test]
fn a_store_is_read_only_in_a_build_with_its_feature() {
    assert!(FILES_SCHEMES.contains(&"file"));
    assert_eq!(
        FILES_SCHEMES.contains(&"gs"),
        cfg!(feature = "cloud-control")
    );
    assert_eq!(FILES_SCHEMES.contains(&"s3"), cfg!(feature = "s3"));
    assert_eq!(FILES_SCHEMES.contains(&"az"), cfg!(feature = "azure"));
    assert_eq!(
        FILES_SCHEMES.len(),
        1 + usize::from(cfg!(feature = "cloud-control"))
            + usize::from(cfg!(feature = "s3"))
            + usize::from(cfg!(feature = "azure"))
    );
}
