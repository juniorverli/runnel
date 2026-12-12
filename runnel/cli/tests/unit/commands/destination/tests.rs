use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};

static NEXT_DIR: AtomicUsize = AtomicUsize::new(0);

struct TestDir(std::path::PathBuf);

impl TestDir {
    fn new() -> Self {
        let serial = NEXT_DIR.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "runnel-destination-check-{}-{serial}",
            std::process::id()
        ));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    fn write(&self, name: &str, bytes: &[u8]) -> std::path::PathBuf {
        let path = self.0.join(name);
        std::fs::write(&path, bytes).unwrap();
        path
    }
}

impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[test]
fn check_destination_refuses_a_zero_timeout_before_it_reads_the_connection() {
    let dir = TestDir::new();
    let missing = dir.0.join("connections/none/connection.yaml");
    assert_eq!(
        check_destination(Some(&missing), std::time::Duration::ZERO),
        Err("RNL-DESTINATION-CHECK-DEADLINE".to_owned())
    );
}

#[test]
fn check_destination_refuses_a_connection_that_does_not_load_with_its_diagnostic() {
    let dir = TestDir::new();
    let connection = dir.write(
        "connection.yaml",
        b"api_version: runnel/v1\nkind: destination\n",
    );
    let refusal = check_destination(Some(&connection), std::time::Duration::from_secs(1))
        .expect_err("a retired document kind is not a Connection");
    assert!(refusal.contains("RNL-DOCUMENT-KIND-RETIRED"), "{refusal}");
}
