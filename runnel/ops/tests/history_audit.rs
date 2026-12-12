#![cfg(feature = "duckdb")]
//! Run the built `runnel-ops` binary against a real local database.

use runnel_core::commit::{
    ARCHIVE_SCHEMA_VERSION, ArchiveRef, ArchiveSegment, CasResult, CommitControlPort,
    CommitPointer, CommittedRun, POINTER_SCHEMA_VERSION_ARCHIVED, SourceSyncMode, WriteMode,
    archive_segment_path,
};
use runnel_duckdb::DuckDbControlStore;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{
    path::{Path, PathBuf},
    process::{Command, Output},
    time::Duration,
};

const POINTER_PATH: &str = "connections/audit-conn/commit-pointer.json";
const TIMEOUT: Duration = Duration::from_secs(2);

struct Workspace(PathBuf);

impl Workspace {
    fn new() -> Self {
        let path =
            std::env::temp_dir().join(format!("runnel-history-audit-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&path).unwrap();
        Self(path)
    }

    fn database(&self) -> PathBuf {
        self.0.join("history.duckdb")
    }
}

impl Drop for Workspace {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[derive(Debug, PartialEq, Eq)]
struct Snapshot {
    control: Vec<(String, i64, Vec<u8>)>,
    rows: Vec<(i64, String)>,
    tables: Vec<String>,
}

/// Read every control byte/generation and destination row through a read-only
/// connection, then close it before starting the CLI's independent process.
fn snapshot(database: &Path) -> Snapshot {
    let store = DuckDbControlStore::open_read_only(database).unwrap();
    let shared = store.connection();
    let connection = shared.lock().unwrap();
    let mut statement = connection
        .prepare("SELECT path, generation, bytes FROM runnel_control_objects ORDER BY path")
        .unwrap();
    let control = statement
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    let mut statement = connection
        .prepare("SELECT id, payload FROM destination_rows ORDER BY id")
        .unwrap();
    let rows = statement
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    let mut statement = connection.prepare("SELECT table_name FROM information_schema.tables WHERE table_schema = 'main' ORDER BY table_name").unwrap();
    let tables = statement
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    Snapshot {
        control,
        rows,
        tables,
    }
}

fn run_entry(run_id: &str) -> CommittedRun {
    CommittedRun {
        repair_id: None,
        run_id: run_id.into(),
        attempt_id: "attempt".into(),
        stream: "items".into(),
        mode: WriteMode::Overwrite,
        source_mode: SourceSyncMode::FullRefresh,
        objects: Vec::new(),
        prepared_record: None,
        source_schema_observation: None,
    }
}

fn segment(
    store: &mut DuckDbControlStore,
    sequence: u64,
    parent: Option<ArchiveRef>,
) -> ArchiveRef {
    let bytes = serde_json::to_vec(&ArchiveSegment {
        schema_version: ARCHIVE_SCHEMA_VERSION,
        connection_id: "audit-conn".into(),
        sequence,
        parent,
        history: vec![run_entry(&format!("archived-{sequence}"))],
        terminal_outcomes: Vec::new(),
        state_reset_audits: Vec::new(),
    })
    .unwrap();
    let sha256 = hex::encode(Sha256::digest(&bytes));
    let path = archive_segment_path("audit-conn", sequence, &sha256);
    let generation = store
        .create_immutable(&path, bytes.clone(), TIMEOUT)
        .unwrap();
    ArchiveRef {
        path,
        generation,
        sha256,
        bytes: bytes.len() as u64,
        sequence,
    }
}

/// A two-link archive ensures a corrupt parent is found after a valid head.
/// Include application rows so accidental destination writes are observable too.
fn seed(database: &Path, corrupt_parent: bool) {
    let mut store = DuckDbControlStore::open(database).unwrap();
    let oldest = segment(&mut store, 1, None);
    let newest = segment(&mut store, 2, Some(oldest.clone()));
    let mut pointer = CommitPointer::empty();
    pointer.schema_version = POINTER_SCHEMA_VERSION_ARCHIVED;
    pointer.archive_head = Some(newest);
    pointer.history.push(run_entry("inline-current"));
    let bytes = serde_json::to_vec(&pointer).unwrap();
    assert_eq!(
        store
            .compare_and_swap(POINTER_PATH, None, bytes.clone(), TIMEOUT)
            .unwrap(),
        CasResult::Written { generation: 1 }
    );
    assert_eq!(
        store
            .compare_and_swap(POINTER_PATH, Some(1), bytes, TIMEOUT)
            .unwrap(),
        CasResult::Written { generation: 2 }
    );
    let shared = store.connection();
    let connection = shared.lock().unwrap();
    connection.execute_batch("CREATE TABLE destination_rows (id BIGINT PRIMARY KEY, payload VARCHAR NOT NULL); INSERT INTO destination_rows VALUES (1, 'preserved first row'), (2, 'preserved second row');").unwrap();
    if corrupt_parent {
        let mut bytes: Vec<u8> = connection
            .query_row(
                "SELECT bytes FROM runnel_control_objects WHERE path = ?",
                [oldest.path.as_str()],
                |row| row.get(0),
            )
            .unwrap();
        bytes[0] = b'!';
        // Simulate damage to the immutable archive bytes without changing its
        // generation, size, or the parent's reference in the valid head.
        assert_eq!(
            connection
                .execute(
                    "UPDATE runnel_control_objects SET bytes = ? WHERE path = ?",
                    (bytes.as_slice(), oldest.path.as_str())
                )
                .unwrap(),
            1
        );
    }
}

fn write_duckdb_connection(database: &Path, connection_id: &str) -> (PathBuf, PathBuf) {
    let dir = std::env::temp_dir().join(format!("runnel-history-conn-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&dir).unwrap();
    std::fs::create_dir_all(dir.join("manifests/pokeapi")).unwrap();
    std::fs::create_dir(dir.join("connections")).unwrap();
    std::fs::write(
        dir.join("manifests/pokeapi/manifest.yaml"),
        include_str!("../../../sources/pokeapi/manifest.yaml"),
    )
    .unwrap();
    let db_path = serde_json::to_string(&database.to_string_lossy()).unwrap();
    let connection = dir.join("connections/connection.yaml");
    std::fs::write(
        &connection,
        format!(
            "api_version: runnel/v1\nkind: connection\nid: {connection_id}\nsource:\n  manifest: pokeapi\ndestination:\n  manifest: duckdb\n  config:\n    path: {db_path}\nstreams:\n  - name: pokemon\n    sync_mode: full_refresh\noutput:\n  write_mode: append\n  table_prefix: runnel\n"
        ),
    )
    .unwrap();
    (dir, connection)
}

fn audit(database: &Path, connection_id: &str) -> Output {
    let (dir, connection) = write_duckdb_connection(database, connection_id);
    let output = Command::new(env!("CARGO_BIN_EXE_runnel-ops"))
        .args(["history", "audit", "--connection"])
        .arg(&connection)
        .args(["--timeout-seconds", "10", "--json"])
        .output()
        .unwrap();
    let _ = std::fs::remove_dir_all(&dir);
    output
}

fn json(output: &Output, exit_code: i32) -> Value {
    assert_eq!(
        output.status.code(),
        Some(exit_code),
        "stdout: {}\nstderr: {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout).expect("CLI stdout contains one JSON result")
}

#[test]
fn history_audit_database_success_and_missing_connection_are_read_only() {
    let workspace = Workspace::new();
    let database = workspace.database();
    seed(&database, false);
    let before = snapshot(&database);
    let report = json(&audit(&database, "audit-conn"), 0);
    assert_eq!(report["pointer_generation"], 2);
    assert_eq!(
        report["pointer_schema_version"],
        POINTER_SCHEMA_VERSION_ARCHIVED
    );
    assert_eq!(report["head_sequence"], 2);
    assert_eq!(report["segments_verified"], 2);
    assert_eq!(report["history_entries"], 3);
    assert_eq!(report["terminal_outcomes"], 0);
    assert_eq!(report["state_reset_audits"], 0);
    assert!(report["elapsed_ms"].as_u64().is_some());
    assert!(report.get("code").is_none());
    assert_eq!(snapshot(&database), before);

    let missing = json(&audit(&database, "missing-conn"), 1);
    assert_eq!(
        missing,
        serde_json::json!({"code":"connection_not_found","hint":"Check the connection ID and control location and confirm the connection has run."})
    );
    assert_eq!(snapshot(&database), before);
}

#[test]
fn history_audit_database_corrupt_parent_preserves_control_and_destination_rows() {
    let workspace = Workspace::new();
    let database = workspace.database();
    seed(&database, true);
    let before = snapshot(&database);
    let report = json(&audit(&database, "audit-conn"), 2);
    assert_eq!(report["code"], "control_state_invalid");
    assert_eq!(report["history_error"]["failure"], "invalid_segment");
    assert_eq!(report["history_error"]["segment_sequence"], 1);
    assert_eq!(report["history_error"]["segments_verified"], 1);
    assert!(report["history_error"]["elapsed_ms"].as_u64().is_some());
    assert_eq!(snapshot(&database), before);
}

#[test]
fn history_audit_database_missing_file_is_not_created() {
    let workspace = Workspace::new();
    let database = workspace.database();
    assert!(!database.exists());
    let report = json(&audit(&database, "audit-conn"), 2);
    assert_eq!(
        report,
        serde_json::json!({"code":"history_unavailable","hint":"Check the control store location and access."})
    );
    assert!(!database.exists());
    assert_eq!(
        std::fs::read_dir(&workspace.0).unwrap().count(),
        0,
        "read-only open must not create a database or sidecar file"
    );
}

#[test]
fn inspection_database_selectors_are_local_and_refused_before_open() {
    let workspace = Workspace::new();
    let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    probe.set_nonblocking(true).unwrap();
    let endpoint = format!(
        "http://{}/must-not-open.duckdb",
        probe.local_addr().unwrap()
    );
    for selector in [
        "",
        " ",
        ":memory:",
        "md:must-not-open",
        "MD:must-not-open",
        "motherduck:must-not-open",
        "MOTHERDUCK:must-not-open",
        "file:must-not-open.duckdb",
        endpoint.as_str(),
    ] {
        let (dir, connection) = write_duckdb_connection(Path::new(selector), "audit-conn");
        let output = Command::new(env!("CARGO_BIN_EXE_runnel-ops"))
            .args(["history", "audit", "--connection"])
            .arg(&connection)
            .arg("--json")
            .current_dir(&workspace.0)
            .output()
            .unwrap();
        let _ = std::fs::remove_dir_all(&dir);
        let report = json(&output, 2);
        assert!(
            matches!(
                report["code"].as_str(),
                Some("RNL-CONFIGURATION-INVALID" | "history_unavailable")
            ),
            "unexpected report for selector {selector:?}: {report}"
        );
        assert_eq!(
            std::fs::read_dir(&workspace.0).unwrap().count(),
            0,
            "invalid selectors must not create a local database or sidecar"
        );
        assert!(
            matches!(probe.accept(), Err(error) if error.kind() == std::io::ErrorKind::WouldBlock),
            "invalid selectors must not contact a database endpoint"
        );
    }
}

fn index(database: &Path, remove: bool) -> Output {
    let (dir, connection) = write_duckdb_connection(database, "audit-conn");
    let mut command = Command::new(env!("CARGO_BIN_EXE_runnel-ops"));
    command
        .args(["history", "index", "--connection"])
        .arg(&connection)
        .args(["--timeout-seconds", "10", "--json"]);
    if remove {
        command.arg("--remove");
    }
    let output = command.output().unwrap();
    let _ = std::fs::remove_dir_all(&dir);
    output
}

fn stored_pointer(database: &Path) -> CommitPointer {
    let mut store = DuckDbControlStore::open(database).unwrap();
    let object = store.read(POINTER_PATH, TIMEOUT).unwrap().unwrap();
    serde_json::from_slice(&object.bytes).unwrap()
}

#[test]
fn history_index_database_builds_and_removes_the_run_index() {
    let workspace = Workspace::new();
    let database = workspace.database();
    seed(&database, false);
    let built = json(&index(&database, false), 0);
    assert_eq!(built["status"], "indexed");
    assert_eq!(built["covers_through_sequence"], 2);
    assert_eq!(built["segments_verified"], 2);
    let pointer = stored_pointer(&database);
    assert_eq!(
        pointer.run_index.map(|index| index.covers_through_sequence),
        Some(2)
    );
    // The audit still verifies the indexed pointer and its chain.
    let report = json(&audit(&database, "audit-conn"), 0);
    assert_eq!(report["segments_verified"], 2);
    assert_eq!(json(&index(&database, false), 0)["status"], "current");
    let removed = json(&index(&database, true), 0);
    assert_eq!(removed["status"], "removed");
    assert_eq!(removed["pointer_schema_version"], 8);
    assert_eq!(stored_pointer(&database).run_index, None);
}
