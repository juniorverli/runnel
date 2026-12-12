use super::*;

const FIRST: &str = "enrich/shared/cache/transcript/first.json";
const SECOND: &str = "enrich/shared/cache/transcript/second.json";
const CACHE: &str = "enrich/shared/cache/transcript/";
const SPEND: &str = "enrich/example/spend/dt=2026-01-01/attempt-test.json";

#[test]
fn a_retry_reads_an_interrupted_checkpoint_and_recovers_its_index_once() {
    let root = std::env::temp_dir().join(format!("enrich-paid-test-{}", Uuid::new_v4()));
    fs::create_dir(&root).unwrap();
    let store = LocalPaid::new(root.clone());
    let _lock = store.write_lock().unwrap();
    let records = vec![
        (FIRST.to_owned(), b"first".to_vec()),
        (SECOND.to_owned(), b"second".to_vec()),
        (SPEND.to_owned(), br#"{"usd":0.01,"tokens":15}"#.to_vec()),
    ];
    for (path, _) in &records {
        create_parents(store.index_path(path).unwrap().parent().unwrap()).unwrap();
    }
    write_pack(&root.join(PENDING), &records).unwrap();
    sync_dir(&root).unwrap();
    fs::hard_link(root.join(PENDING), store.index_path(FIRST).unwrap()).unwrap();
    drop(_lock);
    drop(store);

    let retry = LocalPaid::new(root.clone());
    assert_eq!(retry.read(SECOND).unwrap().as_deref(), Some(&b"second"[..]));
    assert_eq!(retry.list(CACHE, 2).unwrap(), [FIRST, SECOND]);
    assert!(root.join(PENDING).exists(), "readers leave the store alone");

    retry
        .put(
            vec![(FIRST.to_owned(), b"replacement".to_vec())],
            None,
            false,
        )
        .unwrap();
    assert!(!root.join(PENDING).exists());
    assert_eq!(retry.read(FIRST).unwrap().as_deref(), Some(&b"first"[..]));
    assert_eq!(retry.read(SECOND).unwrap().as_deref(), Some(&b"second"[..]));
    assert_eq!(
        retry
            .list("enrich/example/spend/dt=2026-01-01/", 1)
            .unwrap(),
        [SPEND]
    );
    let spend: Spend = serde_json::from_slice(&retry.read(SPEND).unwrap().unwrap()).unwrap();
    assert_eq!(spend.tokens, 15);

    assert!(retry.delete(SECOND).unwrap());
    assert_eq!(retry.read(SECOND).unwrap(), None);
    assert_eq!(retry.list(CACHE, 1).unwrap(), [FIRST]);
    fs::remove_dir_all(root).unwrap();
}
