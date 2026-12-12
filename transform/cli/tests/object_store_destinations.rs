//! A Runnel Transform stage on Amazon S3 and on Azure Blob Storage, each behind an in-memory loopback double:
//! the stage reads an origin in a local directory and writes its output table as objects under the
//! output's own connection, and nothing under the stream it read.
#![cfg(any(feature = "s3", feature = "azure"))]

#[path = "support/local_origin.rs"]
mod local_origin;
#[path = "../../../runnel/cli/tests/support/object_doubles.rs"]
mod object_doubles;

use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use serde_json::{Value, json};

/// Runs the stage once on the destination block `destination` holds and returns the result it prints.
fn run_stage(name: &str, destination: &str, environment: &[(&str, &str)]) -> Value {
    let bundle = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("transform-objects-{name}"));
    let _ = std::fs::remove_dir_all(&bundle);
    // The `connections` folder of a bundle, so that a connection finds its manifests beside it.
    let dir: PathBuf = bundle.join("connections");
    std::fs::create_dir_all(&dir).expect("create the test directory");
    let origin = dir.join("origin");
    local_origin::publish(
        &dir.join("origin-documents"),
        &origin,
        "origin-1",
        vec![
            json!({"reading_id": "a", "value": 1}),
            json!({"reading_id": "b", "value": 2}),
        ],
    );
    let connection = local_origin::write_stage(&dir, &origin, "reading-stage", destination);
    let output = Command::new(env!("CARGO_BIN_EXE_runnel-transform"))
        .args([
            "run",
            "--json",
            "--idempotency-key",
            "objects-1",
            "--connection",
        ])
        .arg(&connection)
        .env_remove("RUNNEL_CONNECTION_CONFIG_SHA256")
        .env_remove("RUNNEL_TRANSFORM_LOG_LEVEL")
        .envs(environment.iter().copied())
        .current_dir(&dir)
        .stdin(Stdio::null())
        .output()
        .expect("run runnel-transform");
    let result: Value = serde_json::from_slice(&output.stdout).unwrap_or(Value::Null);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(0), "{result} {stderr}");
    assert_eq!(result["status"], "succeeded", "{result}");
    result
}

/// The stage's table is the only data written: Parquet under the output's connection, and none
/// under the connection of the stream the stage read.
fn assert_only_the_stage_table(keys: &[String]) {
    let data: Vec<&String> = keys
        .iter()
        .filter(|key| key.ends_with(".parquet"))
        .collect();
    assert!(!data.is_empty(), "no data object: {keys:?}");
    assert!(
        data.iter()
            .all(|key| key.contains("reading-stage--reading_totals")),
        "a data object outside the stage's table: {data:?}"
    );
}

#[cfg(feature = "s3")]
#[test]
fn a_stage_writes_its_table_to_an_s3_bucket() {
    let fake = object_doubles::FakeS3::start();
    run_stage(
        "s3",
        &format!(
            "destination:\n  manifest: s3\n  config:\n    bucket: stage-bucket\n    region: us-east-1\n    endpoint: {}\n    allow_insecure_loopback: true\n    format: parquet\n",
            fake.endpoint()
        ),
        &[
            ("AWS_ACCESS_KEY_ID", "test"),
            ("AWS_SECRET_ACCESS_KEY", "test"),
        ],
    );
    assert_only_the_stage_table(&fake.keys());
}

#[cfg(feature = "azure")]
#[test]
fn a_stage_writes_its_table_to_an_azure_blob_container() {
    const KEY_ENV: &str = "RUNNEL_TEST_AZURE_STAGE_KEY";
    let fake = object_doubles::FakeAzureBlob::start();
    run_stage(
        "azure",
        &format!(
            "destination:\n  manifest: azure_blob\n  config:\n    account: devacct\n    container: stage-container\n    endpoint: {}\n    allow_insecure_loopback: true\n    auth: shared_key\n    format: parquet\n  secrets:\n    secret: env:{KEY_ENV}\n",
            fake.endpoint()
        ),
        &[(KEY_ENV, "cnVubmVsLWVtdWxhdG9yLXRlc3Qta2V5LTAwMDA=")],
    );
    assert_only_the_stage_table(&fake.keys());
}
