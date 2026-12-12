//! Integration tests for `runnel-mcp help`, `help <path>`, `help --json`, golden snapshot,
//! and usage refusals naming the help path.
use std::process::{Command, Output};

use serde_json::Value;

fn mcp(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_runnel-mcp"))
        .args(args)
        .output()
        .expect("runnel-mcp binary runs")
}

fn stdout(output: &Output) -> String {
    String::from_utf8(output.stdout.clone()).expect("stdout is UTF-8")
}

fn stderr(output: &Output) -> String {
    String::from_utf8(output.stderr.clone()).expect("stderr is UTF-8")
}

#[test]
fn u14_t24_runnel_mcp_help_text_subtree_and_refusals() {
    for path in [&[][..], &["help"][..]] {
        let mut help_args = vec!["help"];
        help_args.extend_from_slice(path);
        let via_help = mcp(&help_args);
        assert_eq!(via_help.status.code(), Some(0), "{}", stderr(&via_help));

        let mut flag_args = path.to_vec();
        flag_args.push("--help");
        let via_flag = mcp(&flag_args);
        assert_eq!(via_flag.status.code(), Some(0));
        assert_eq!(stdout(&via_help), stdout(&via_flag), "{path:?}");
    }

    let sub = mcp(&["help", "help", "--json"]);
    assert_eq!(sub.status.code(), Some(0), "{}", stderr(&sub));
    let tree: Value = serde_json::from_str(&stdout(&sub)).expect("valid JSON");
    assert_eq!(tree["commands"].as_array().unwrap().len(), 1);
    assert_eq!(tree["commands"][0]["path"], serde_json::json!(["help"]));

    let missing_workdir = mcp(&[]);
    assert_eq!(missing_workdir.status.code(), Some(64));
    assert!(
        stderr(&missing_workdir)
            .trim_end()
            .ends_with("Run 'runnel-mcp help' for its arguments."),
        "{}",
        stderr(&missing_workdir)
    );

    let json_err = mcp(&["--json", "--bogus"]);
    assert_eq!(json_err.status.code(), Some(64));
    let parsed: Value = serde_json::from_str(&stderr(&json_err)).expect("JSON error");
    assert_eq!(parsed["help"], serde_json::json!([]));
}

#[test]
fn u14_t25_runnel_mcp_golden_help_json() {
    let output = mcp(&["help", "--json"]);
    assert_eq!(output.status.code(), Some(0), "{}", stderr(&output));
    let actual: Value = serde_json::from_str(&stdout(&output)).expect("valid JSON");
    assert_eq!(actual["schema_version"], 1);
    assert_eq!(actual["binary"], "runnel-mcp");
    assert_eq!(actual["version"], env!("CARGO_PKG_VERSION"));

    let expected: Value =
        serde_json::from_str(include_str!("fixtures/help/runnel-mcp-help.golden.json"))
            .expect("golden help JSON parses");
    assert_eq!(actual, expected);
}
