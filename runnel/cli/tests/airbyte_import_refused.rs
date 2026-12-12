//! A build without the `airbyte-import` feature refuses both import commands before it reads the
//! input, with `RNL-TYPE-NOT-COMPILED` and a message that names the feature. The openapi format of
//! `manifest import` is not affected.
#![cfg(not(feature = "airbyte-import"))]

use std::process::{Command, Output};

fn runnel(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_runnel"))
        .args(args)
        .output()
        .expect("run the Runnel CLI")
}

#[test]
fn manifest_import_from_airbyte_is_refused_before_the_input_is_read() {
    let output = runnel(&[
        "manifest",
        "import",
        "--from",
        "airbyte",
        "no-such-file.yaml",
    ]);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success(), "{stderr}");
    assert!(output.stdout.is_empty());
    assert!(stderr.contains("RNL-TYPE-NOT-COMPILED"), "{stderr}");
    assert!(stderr.contains("airbyte-import"), "{stderr}");
    assert!(!stderr.contains("RNL-FILE-READ"), "{stderr}");
}

#[test]
fn the_refusal_keeps_the_json_report_shape() {
    let output = runnel(&[
        "manifest",
        "import",
        "--from",
        "airbyte",
        "no-such-file.yaml",
        "--report-json",
    ]);
    let report: serde_json::Value =
        serde_json::from_slice(&output.stderr).expect("a JSON report on stderr");
    assert_eq!(report["status"], "error");
    assert!(
        report["message"]
            .as_str()
            .is_some_and(|message| message.starts_with("RNL-TYPE-NOT-COMPILED")),
        "{report}"
    );
}

#[test]
fn state_import_from_airbyte_is_refused_before_the_state_file_is_read() {
    let output = runnel(&[
        "state",
        "import",
        "--from",
        "airbyte",
        "--state-file",
        "no-such-state.json",
        "--connection",
        "no-such-connection.yaml",
    ]);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success(), "{stderr}");
    assert!(stderr.contains("RNL-TYPE-NOT-COMPILED"), "{stderr}");
    assert!(stderr.contains("airbyte-import"), "{stderr}");
}
