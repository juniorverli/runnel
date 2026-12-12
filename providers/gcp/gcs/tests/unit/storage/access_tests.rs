use super::*;

#[test]
fn gcs_access_check_uses_bucket_permission_without_writing_an_object() {
    let client = crate::tests::FakeStorage::default();
    let mut store = GcsObjectStore::new("example-bucket".to_owned(), client);
    store.check_write_access(Duration::from_secs(2)).unwrap();
    assert_eq!(store.client.write_access_checks, ["example-bucket"]);
    assert!(store.client.requests.is_empty());
}

#[test]
fn a_source_store_lists_with_generations_and_reads_only_the_listed_generation() {
    use runnel_core::sources::SourceObjectStore;
    let timeout = Duration::from_secs(2);
    let mut store = GcsObjectStore::new(
        "example-bucket".to_owned(),
        crate::tests::FakeStorage::default(),
    );
    ObjectPort::put(&mut store, "exports/a.parquet", b"first".to_vec(), timeout).unwrap();
    ObjectPort::put(&mut store, "other/b.parquet", b"other".to_vec(), timeout).unwrap();
    let listed = store.list("exports/", 10, timeout).unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].path, "exports/a.parquet");
    let generation = listed[0].generation;
    assert_eq!(
        store
            .read_generation("exports/a.parquet", generation, 16, timeout)
            .unwrap(),
        Some(b"first".to_vec())
    );
    assert_eq!(
        store
            .read_generation("exports/a.parquet", generation + 9, 16, timeout)
            .unwrap(),
        None
    );
    assert_eq!(
        store.read_generation("exports/a.parquet", generation, 2, timeout),
        Err(CommitError::ViewMaterializationLimitExceeded)
    );
    assert_eq!(
        store.list("", 1, timeout),
        Err(CommitError::StagingLimitExceeded)
    );
}
