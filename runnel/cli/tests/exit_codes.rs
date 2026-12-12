#![cfg(all(feature = "http", feature = "duckdb"))]
//! Exit codes an orchestrator can branch on: `2` means the run could not start
//! from its input, `3` means a started run failed.

#[path = "support/legacy_args.rs"]
mod legacy_args;

use serde_json::Value;
use std::{path::PathBuf, process::Command};

struct Workspace(PathBuf);

impl Workspace {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!("runnel-exit-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
}

impl Drop for Workspace {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

const SOURCE: &str = "api_version: runnel/v1
kind: manifest
id: source
version: 0.1.0
base_url: https://runnel-exit-code-test.invalid/
auth:
  type: none
streams:
  - name: items
    path: items
    method: GET
    records_path: []
    schema: {type: object, properties: {id: {type: integer}}}
";

fn run(workspace: &Workspace, source: &str) -> std::process::Output {
    run_with_key(workspace, source, None)
}

fn run_with_key(workspace: &Workspace, source: &str, key: Option<&str>) -> std::process::Output {
    run_with_options(workspace, source, key, &[])
}

fn run_with_options(
    workspace: &Workspace,
    source: &str,
    key: Option<&str>,
    options: &[&str],
) -> std::process::Output {
    let dir = &workspace.0;
    std::fs::write(dir.join("source.yaml"), SOURCE).unwrap();
    std::fs::write(
        dir.join("connection.yaml"),
        "id: exit-codes\nlimits:\n  max_retries: 0\nstreams:\n  - name: items\n    sync_mode: full_refresh\n",
    )
    .unwrap();
    std::fs::write(
        dir.join("destination.yaml"),
        format!(
            "type: duckdb\npath: {:?}\nwrite_mode: overwrite\nschema: {{type: object, properties: {{id: {{type: integer}}}}}}\n",
            dir.join("out.duckdb")
        ),
    )
    .unwrap();
    let mut args = vec![
        "run".to_owned(),
        "--source".to_owned(),
        dir.join(source).to_string_lossy().into_owned(),
        "--connection".to_owned(),
        dir.join("connection.yaml").to_string_lossy().into_owned(),
        "--destination".to_owned(),
        dir.join("destination.yaml").to_string_lossy().into_owned(),
        "--json".to_owned(),
    ];
    args.extend(options.iter().map(|option| (*option).to_owned()));
    if let Some(key) = key {
        args.extend(["--idempotency-key".to_owned(), (*key).to_owned()]);
    }
    Command::new(env!("CARGO_BIN_EXE_runnel"))
        .args(legacy_args::expand_in(&args, dir))
        .output()
        .unwrap()
}

#[test]
fn a_run_that_starts_and_fails_exits_3() {
    let workspace = Workspace::new("failed");
    let output = run(&workspace, "source.yaml");
    assert_eq!(
        output.status.code(),
        Some(3),
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("\"status\":\"failed\"") || stdout.contains("error"));
}

#[test]
fn input_the_run_cannot_start_from_exits_2() {
    let workspace = Workspace::new("invalid");
    let output = Command::new(env!("CARGO_BIN_EXE_runnel"))
        .args([
            "run",
            "--connection",
            &workspace.0.join("missing.yaml").to_string_lossy(),
            "--json",
        ])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(2));
}

#[test]
fn a_failed_run_that_is_returned_again_for_the_same_key_still_exits_3() {
    let workspace = Workspace::new("reused");
    let first = run_with_key(&workspace, "source.yaml", Some("same-key"));
    assert_eq!(first.status.code(), Some(3));
    let again = run_with_key(&workspace, "source.yaml", Some("same-key"));
    assert_eq!(
        again.status.code(),
        Some(3),
        "{}{}",
        String::from_utf8_lossy(&again.stdout),
        String::from_utf8_lossy(&again.stderr)
    );
    // The reused outcome carries the registered code of the stored failure, not only a status.
    let first_report: Value = serde_json::from_slice(&first.stdout).unwrap();
    let again_report: Value = serde_json::from_slice(&again.stdout).unwrap();
    let code = first_report["code"]
        .as_str()
        .expect("the first failure names its registered code");
    assert_eq!(again_report["code"], code, "{again_report}");
}

#[test]
fn memory_options_that_no_run_could_use_exit_2_before_anything_starts() {
    let workspace = Workspace::new("resources");
    for options in [
        // Below the budget floor.
        &["--memory-limit-bytes", "1048576"][..],
        // The memory is too small to hold a batch and a record at the default sizes.
        &["--memory-limit-bytes", "33554432"],
    ] {
        let output = run_with_options(&workspace, "source.yaml", None, options);
        // A run that cannot start reports on stderr.
        let report = String::from_utf8_lossy(&output.stderr);
        assert_eq!(output.status.code(), Some(2), "{options:?}: {report}");
        assert!(
            report.contains("resources_invalid"),
            "{options:?}: {report}"
        );
    }
    // The refusal names the setting to change, not only the code.
    let output = run_with_options(
        &workspace,
        "source.yaml",
        None,
        &["--memory-limit-bytes", "33554432"],
    );
    let report = String::from_utf8_lossy(&output.stderr);
    assert!(
        report.contains("raise --memory-limit-bytes to at least 75497472"),
        "{report}"
    );
}

#[test]
fn memory_options_a_run_can_use_do_not_change_how_it_starts() {
    let workspace = Workspace::new("resources-valid");
    let output = run_with_options(
        &workspace,
        "source.yaml",
        None,
        &["--memory-limit-bytes", "268435456"],
    );
    // The provider host does not resolve, so the started run fails exactly as it does without
    // the options.
    assert_eq!(
        output.status.code(),
        Some(3),
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}
