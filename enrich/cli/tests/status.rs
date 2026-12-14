//! `runnel-enrich status` over the repository's example, and its refusals.

use std::path::{Path, PathBuf};
use std::process::Command;

use serde_json::Value;

fn example() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../examples/herbarium-memos")
}

/// A copy of the example whose destination is a local folder: the repository's own pipeline names
/// an object store, and `status` reads the destination's control area, which needs a network and
/// credentials there.
fn local_example(name: &str) -> PathBuf {
    fn copy(from: &Path, to: &Path) {
        std::fs::create_dir_all(to).expect("create the copy");
        for entry in std::fs::read_dir(from).expect("read the example") {
            let entry = entry.expect("entry");
            let target = to.join(entry.file_name());
            if entry.file_type().expect("type").is_dir() {
                copy(&entry.path(), &target);
            } else {
                std::fs::copy(entry.path(), &target).expect("copy a file");
            }
        }
    }
    let root = std::env::temp_dir().join(format!(
        "runnel-enrich-status-{name}-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&root);
    copy(&example(), &root);
    let file = root.join("pipelines/herbarium-memos-enriched.yaml");
    let text = std::fs::read_to_string(&file).expect("read the pipeline");
    let object_store =
        "  manifest: gcs\n  config:\n    bucket: example-derived-bucket\n    format: parquet\n";
    assert!(
        text.contains(object_store),
        "the example's destination changed"
    );
    let local = format!(
        "  manifest: local\n  config:\n    path: {}\n    format: parquet\n",
        root.join("derived").display()
    );
    std::fs::write(&file, text.replace(object_store, &local)).expect("write the pipeline");
    root
}

fn status(pipeline: &str, args: &[&str]) -> (Option<i32>, String, String) {
    status_in(&example(), pipeline, args)
}

fn status_in(dir: &Path, pipeline: &str, args: &[&str]) -> (Option<i32>, String, String) {
    let output = Command::new(env!("CARGO_BIN_EXE_runnel-enrich"))
        .arg("status")
        .args(args)
        .arg("--pipeline")
        .arg(pipeline)
        .env_remove("RUNNEL_ENRICH_LOG_LEVEL")
        .env_remove("RUNNEL_TOKEN_LIMIT")
        .env_remove("RUNNEL_TOKEN_LIMIT_PERIOD")
        .env_remove("RUNNEL_TOKEN_LEDGER")
        .current_dir(dir)
        .output()
        .expect("run runnel-enrich status");
    (
        output.status.code(),
        String::from_utf8(output.stdout).expect("UTF-8"),
        String::from_utf8(output.stderr).expect("UTF-8"),
    )
}

#[test]
fn a_stage_that_has_run_nothing_has_no_jobs_and_no_ledger() {
    let dir = local_example("nothing-run");
    let (code, stdout, stderr) =
        status_in(&dir, "pipelines/herbarium-memos-enriched.yaml", &["--json"]);
    assert_eq!(code, Some(0), "{stderr}");
    let _ = std::fs::remove_dir_all(&dir);
    let value: Value = serde_json::from_str(&stdout).expect("JSON");
    assert_eq!(value["schema_version"], 1);
    assert_eq!(value["tool"], "runnel-enrich");
    assert_eq!(value["jobs"], serde_json::json!([]));
    // Without `RUNNEL_TOKEN_LIMIT` there is no installation ledger to list.
    assert!(value["reservations"].is_null(), "{value}");
}

#[test]
fn a_pipeline_that_does_not_exist_is_a_refusal_that_calls_no_model() {
    let (code, stdout, stderr) = status("pipelines/missing.yaml", &["--json"]);
    assert_eq!(code, Some(2), "{stderr}");
    assert_eq!(stdout, "");
}

#[test]
fn a_limit_without_a_ledger_does_not_start() {
    // A local destination, so the refusal is the ledger's and not an unreadable object store.
    let dir = local_example("limit-without-ledger");
    let output = Command::new(env!("CARGO_BIN_EXE_runnel-enrich"))
        .args([
            "status",
            "--pipeline",
            "pipelines/herbarium-memos-enriched.yaml",
        ])
        .env("RUNNEL_TOKEN_LIMIT", "1000")
        .env_remove("RUNNEL_TOKEN_LEDGER")
        .current_dir(&dir)
        .output()
        .expect("run runnel-enrich status");
    let _ = std::fs::remove_dir_all(&dir);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(2), "{stderr}");
    assert!(
        stderr.contains("LEDGER") || stderr.contains("ledger"),
        "the refusal names the missing ledger: {stderr}"
    );
}
