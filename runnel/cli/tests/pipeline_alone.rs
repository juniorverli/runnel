//! The CLI loads a Pipeline document of a bundle on its own.
#![cfg(all(feature = "gcs", feature = "http"))]
use serde_json::Value;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
#[path = "support/project_args.rs"]
mod project_args;

fn pipeline_document() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../core/tests/fixtures/pokeapi/pipelines/pokeapi-example/pipeline.yaml")
}

fn runnel(args: &[&str]) -> Output {
    project_args::command(args)
        .output()
        .expect("run the Runnel CLI")
}

/// The digest lines a validation prints for the configuration's identity.
fn identity_lines(stdout: &[u8]) -> Vec<String> {
    String::from_utf8_lossy(stdout)
        .lines()
        .filter(|line| {
            line.contains("semantic SHA-256") || line.starts_with("Cursor definition SHA-256")
        })
        .map(str::to_owned)
        .collect()
}

#[test]
fn validate_accepts_a_pipeline_document_alone() {
    let three = runnel(&[
        "validate",
        "--pipeline",
        pipeline_document().to_str().unwrap(),
    ]);
    assert_eq!(three.status.code(), Some(0), "{three:?}");
    assert_eq!(identity_lines(&three.stdout).len(), 4);
    assert!(!String::from_utf8_lossy(&three.stdout).contains("Warning:"));
}

#[test]
fn wrong_pin_is_refused_for_a_pipeline_document() {
    let output = Command::new(env!("CARGO_BIN_EXE_runnel"))
        .args(["run", "--pipeline"])
        .arg(pipeline_document())
        .arg("--json")
        .env("RUNNEL_PIPELINE_CONFIG_SHA256", "0".repeat(64))
        .output()
        .expect("run the CLI with an incorrect packaged-config digest");
    assert_eq!(output.status.code(), Some(2));
    // A refused `--json` run prints its error document on stdout and the code on stderr.
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(report["code"], "RNL-RUN-PIPELINE-CONFIG-MISMATCH");
}
