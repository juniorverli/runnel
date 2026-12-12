use super::*;

/// A directory of its own for each call. The process ID separates test processes and the counter
/// separates the tests of one process, which run in parallel: a clock reading does not, because two
/// threads can read the same instant.
fn temporary_root() -> PathBuf {
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let root = std::env::temp_dir().join(format!(
        "runnel-config-dir-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    ));
    // A directory left by an earlier process that had the same ID.
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(root.join("config").join("connections")).expect("create connections");
    root
}

#[test]
fn a_bare_name_resolves_to_the_connections_directory() {
    let root = temporary_root();
    let document = root.join("config").join("connections").join("pokeapi.yaml");
    std::fs::write(&document, b"kind: connection\n").expect("write document");
    assert_eq!(resolve_in(&root, Path::new("pokeapi")), document);
    assert_eq!(resolve_in(&root, Path::new("pokeapi.yaml")), document);
    std::fs::remove_dir_all(root).expect("clean up");
}

#[test]
fn a_bare_name_resolves_to_a_connection_directory_written_by_init() {
    let root = temporary_root();
    let directory = root.join("config").join("connections").join("pokeapi");
    std::fs::create_dir_all(&directory).expect("create connection directory");
    let document = directory.join("connection.yaml");
    std::fs::write(&document, b"kind: connection\n").expect("write document");
    assert_eq!(resolve_in(&root, Path::new("pokeapi")), document);
    std::fs::remove_dir_all(root).expect("clean up");
}

#[test]
fn a_selector_that_names_a_path_is_used_as_written() {
    let root = temporary_root();
    for selector in [
        Path::new("/etc/runnel/connections/pokeapi.yaml"),
        Path::new("./pokeapi.yaml"),
        Path::new("other/pokeapi.yaml"),
        Path::new("gs://bucket/_runnel/config/connections/pokeapi.yaml"),
    ] {
        assert_eq!(resolve_in(&root, selector), selector);
    }
    std::fs::remove_dir_all(root).expect("clean up");
}

#[test]
fn a_missing_name_is_left_for_the_loader_to_report() {
    let root = temporary_root();
    assert_eq!(
        resolve_in(&root, Path::new("missing")),
        PathBuf::from("missing")
    );
    std::fs::remove_dir_all(root).expect("clean up");
}
