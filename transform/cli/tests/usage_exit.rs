//! Process-level coverage of the shared command-line exit contract.
use std::process::Command;

#[test]
fn help_succeeds_and_invalid_arguments_are_usage_errors() {
    for (args, expected) in [(&["--help"][..], 0), (&["--definitely-invalid"][..], 64)] {
        let output = Command::new(env!("CARGO_BIN_EXE_runnel-transform"))
            .args(args)
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(expected), "{args:?}");
        if expected == 0 {
            assert!(!output.stdout.is_empty());
        } else {
            assert!(!output.stderr.is_empty());
        }
    }
}

#[test]
fn machine_version_reports_product_and_release() {
    let output = Command::new(env!("CARGO_BIN_EXE_runnel-transform"))
        .args(["--version", "--json"])
        .output()
        .unwrap();
    assert!(output.status.success());
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&output.stdout).unwrap(),
        serde_json::json!({"product": "runnel-transform", "version": env!("CARGO_PKG_VERSION")})
    );
}
