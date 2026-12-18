//! `runnel validate` prints a notice, not a failure, for a Pipeline whose destination type is
//! declared `experimental` in its manifest, and prints none for a stable destination. The JSON
//! report carries the same notice as an `experimental_destination` block.
#![cfg(all(feature = "http", any(feature = "localfs", feature = "pubsub")))]

use std::{
    fs,
    path::{Path, PathBuf},
    process::Command,
};

const POKEAPI_PIPELINE: &str =
    include_str!("../../core/tests/fixtures/pokeapi/pipelines/pokeapi-example/pipeline.yaml");

/// A scratch directory that holds the pokeapi source and one Pipeline whose destination and output
/// blocks are `destination_and_output`.
fn project(name: &str, destination_and_output: &str) -> (PathBuf, PathBuf) {
    let dir = std::env::temp_dir().join(format!("runnel-notice-{name}-{}", uuid::Uuid::new_v4()));
    fs::create_dir_all(dir.join("manifests/pokeapi")).unwrap();
    fs::create_dir_all(dir.join("pipelines")).unwrap();
    fs::write(
        dir.join("manifests/pokeapi/manifest.yaml"),
        include_str!("../../../sources/pokeapi/0.1.0/manifest.yaml"),
    )
    .unwrap();
    let head = POKEAPI_PIPELINE
        .split("destination:\n")
        .next()
        .expect("the fixture has a destination block");
    let document = format!(
        "{head}{destination_and_output}streams:\n  - name: pokemon\n    sync_mode: full_refresh\n"
    );
    let pipeline = dir.join("pipelines/pipeline.yaml");
    fs::write(&pipeline, document).unwrap();
    (dir, pipeline)
}

fn validate(pipeline: &Path, json: bool) -> std::process::Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_runnel"));
    if json {
        command.arg("--json");
    }
    command
        .args(["validate", "--pipeline"])
        .arg(pipeline)
        .output()
        .expect("run the Runnel CLI")
}

#[cfg(feature = "localfs")]
#[test]
fn a_stable_destination_gets_no_notice() {
    let (dir, pipeline) = project(
        "stable",
        "destination:\n  manifest: local\n  config:\n    path: /tmp/runnel-notice-data\n    format: parquet\noutput:\n  write_mode: overwrite\n",
    );
    let text = validate(&pipeline, false);
    let json = validate(&pipeline, true);
    fs::remove_dir_all(&dir).unwrap();
    assert!(
        text.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&text.stderr)
    );
    let stdout = String::from_utf8_lossy(&text.stdout);
    assert!(!stdout.contains("experimental"), "{stdout}");
    let report: serde_json::Value = serde_json::from_slice(&json.stdout).expect("a JSON report");
    assert!(report.get("experimental_destination").is_none(), "{report}");
}

#[cfg(feature = "pubsub")]
#[test]
fn an_experimental_destination_gets_a_notice_and_the_run_still_validates() {
    let (dir, pipeline) = project(
        "experimental",
        "destination:\n  manifest: pubsub\n  config:\n    project: example-project\n    topic: example-topic\noutput:\n  write_mode: append\n",
    );
    let text = validate(&pipeline, false);
    let json = validate(&pipeline, true);
    fs::remove_dir_all(&dir).unwrap();
    assert!(
        text.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&text.stderr)
    );
    let stdout = String::from_utf8_lossy(&text.stdout);
    assert!(
        stdout.contains("Notice: Destination pubsub is experimental"),
        "{stdout}"
    );
    assert!(json.status.success());
    let report: serde_json::Value = serde_json::from_slice(&json.stdout).expect("a JSON report");
    assert_eq!(
        report["experimental_destination"]["destination_type"],
        "pubsub"
    );
    assert_eq!(
        report["experimental_destination"]["stability"],
        "experimental"
    );
}
