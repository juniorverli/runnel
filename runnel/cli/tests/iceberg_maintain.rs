#![cfg(feature = "iceberg")]

//! `runnel iceberg maintain` as a binary: its arguments, its default retention, and the refusals that
//! come before any catalog request. The expiry over a REST catalog is tested in `iceberg_rest.rs`,
//! which serves the same command function over an in-memory catalog.

#[path = "support/legacy_args.rs"]
mod legacy_args;

use std::{
    path::PathBuf,
    process::{Command, Output},
};

struct Workspace(PathBuf);

impl Workspace {
    fn new(name: &str) -> Self {
        let dir =
            std::env::temp_dir().join(format!("runnel-maintain-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }

    fn write(&self, name: &str, text: &str) -> PathBuf {
        let path = self.0.join(name);
        std::fs::write(&path, text).unwrap();
        path
    }
}

impl Drop for Workspace {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

const SOURCE: &str = r#"{"api_version":"runnel/v1","kind":"manifest","id":"source","version":"0.1.0","base_url":"https://example.invalid/","auth":{"type":"none"},"streams":[{"name":"items","path":"items","method":"GET","records_path":["items"],"schema":{"type":"object","properties":{"id":{"type":"integer"}}}}]}"#;

const CONNECTION: &str =
    r#"{"id":"iceberg-maintain","streams":[{"name":"items","sync_mode":"full_refresh"}]}"#;

const SCHEMA: &str = r#""schema":{"type":"object","properties":{"id":{"type":"integer"}}}"#;

/// Runs `runnel iceberg maintain` with the given arguments.
fn maintain(args: &[&str]) -> Output {
    let mut full = vec!["iceberg".to_owned(), "maintain".to_owned()];
    full.extend(args.iter().map(|argument| (*argument).to_owned()));
    Command::new(env!("CARGO_BIN_EXE_runnel"))
        .args(legacy_args::expand(&full))
        .output()
        .expect("the binary runs")
}

#[test]
fn iceberg_maintain_help_states_the_retained_default() {
    let output = maintain(&["--help"]);
    assert!(output.status.success());
    let text = String::from_utf8_lossy(&output.stdout);
    assert!(text.contains("--retain-snapshots"), "{text}");
    assert!(text.contains("[default: 20]"), "{text}");
}

#[test]
fn iceberg_maintain_help_says_the_retained_count_includes_main_when_main_is_newest() {
    // The code keeps the newest N snapshots in total, and `main` is one of them when it is the
    // newest. It also keeps every ref's snapshot. "Besides `main`" said N more than that.
    let output = maintain(&["--help"]);
    let text = String::from_utf8_lossy(&output.stdout);
    let flat = text.split_whitespace().collect::<Vec<_>>().join(" ");
    assert!(!flat.contains("besides `main`"), "{flat}");
    assert!(
        flat.contains("`main` counts among the newest when it is one of them"),
        "{flat}"
    );
}

#[test]
fn iceberg_maintain_refuses_zero_retained_snapshots_before_reading_any_document() {
    // The argument parser refuses the value, and a command line the parser rejects exits 64
    // (`docs/reference/cli.md`, "Exit codes"); 2 is for a refusal of a command line that parsed.
    let output = maintain(&["--retain-snapshots", "0"]);
    assert_eq!(output.status.code(), Some(64));
    assert_eq!(String::from_utf8_lossy(&output.stdout), "");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("--retain-snapshots"), "{stderr}");
}

#[test]
fn iceberg_maintain_refuses_a_destination_that_does_not_declare_an_iceberg_table() {
    let workspace = Workspace::new("no-table");
    let source = workspace.write("source.json", SOURCE);
    let connection = workspace.write("connection.json", CONNECTION);
    let destination = workspace.write(
        "destination.json",
        &format!(
            r#"{{"type":"gcs","bucket":"warehouse-bucket","format":"parquet","write_mode":"append",{SCHEMA}}}"#
        ),
    );
    let output = maintain(&[
        "--source",
        source.to_str().unwrap(),
        "--connection",
        connection.to_str().unwrap(),
        "--destination",
        destination.to_str().unwrap(),
    ]);
    assert_eq!(output.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains(
            "iceberg maintenance failed (the destination does not declare table: iceberg)"
        ),
        "{stderr}"
    );
}

#[test]
fn iceberg_maintain_reports_an_unreachable_rest_catalog_by_its_code() {
    // No secret is read: the catalog takes no credential. The first catalog request fails, and the
    // command names the catalog refusal code, not the address or any value.
    let workspace = Workspace::new("unreachable");
    let source = workspace.write("source.json", SOURCE);
    let connection = workspace.write("connection.json", CONNECTION);
    let destination = workspace.write(
        "destination.json",
        &format!(
            r#"{{"type":"gcs","bucket":"warehouse-bucket","format":"parquet","write_mode":"append","table":"iceberg","iceberg":{{"catalog":{{"type":"rest","uri":"https://catalog.invalid/api/catalog"}},"namespace":"raw","table":"example_records"}},{SCHEMA}}}"#
        ),
    );
    let output = maintain(&[
        "--source",
        source.to_str().unwrap(),
        "--connection",
        connection.to_str().unwrap(),
        "--destination",
        destination.to_str().unwrap(),
    ]);
    assert_eq!(output.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("iceberg maintenance failed (RNL-ICEBERG-PUBLICATION-CATALOG)"),
        "{stderr}"
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.contains("iceberg table example_records: refused (RNL-ICEBERG-PUBLICATION-CATALOG)"),
        "an unreachable catalog is a refusal, not a missing table: {stdout}"
    );
}
