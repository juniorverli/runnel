//! Integration tests for `runnel-ops help`, `help <path>`, `help --json`, golden snapshot,
//! and usage refusals naming the help path.
use std::process::{Command, Output};

use serde_json::Value;

fn ops(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_runnel-ops"))
        .args(args)
        .output()
        .expect("runnel-ops binary runs")
}

fn stdout(output: &Output) -> String {
    String::from_utf8(output.stdout.clone()).expect("stdout is UTF-8")
}

fn stderr(output: &Output) -> String {
    String::from_utf8(output.stderr.clone()).expect("stderr is UTF-8")
}

#[test]
fn u14_t24_runnel_ops_help_text_subtree_and_refusals() {
    for path in [
        &[][..],
        &["history"][..],
        &["history", "audit"][..],
        &["repartition"][..],
        &["repartition", "plan"][..],
        &["gc"][..],
    ] {
        let mut help_args = vec!["help"];
        help_args.extend_from_slice(path);
        let via_help = ops(&help_args);
        assert_eq!(via_help.status.code(), Some(0), "{}", stderr(&via_help));

        let mut flag_args = path.to_vec();
        flag_args.push("--help");
        let via_flag = ops(&flag_args);
        assert_eq!(via_flag.status.code(), Some(0));
        assert_eq!(stdout(&via_help), stdout(&via_flag), "{path:?}");
    }

    let sub = ops(&["help", "history", "--json"]);
    assert_eq!(sub.status.code(), Some(0), "{}", stderr(&sub));
    let tree: Value = serde_json::from_str(&stdout(&sub)).expect("valid JSON");
    let paths: Vec<Vec<&str>> = tree["commands"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| {
            c["path"]
                .as_array()
                .unwrap()
                .iter()
                .map(|s| s.as_str().unwrap())
                .collect()
        })
        .collect();
    assert_eq!(
        paths,
        vec![vec!["history", "audit"], vec!["history", "index"]]
    );

    let missing_verb = ops(&["history"]);
    assert_eq!(missing_verb.status.code(), Some(64));
    let err = stderr(&missing_verb);
    assert!(err.contains("audit") && err.contains("index"), "{err}");
    assert!(
        err.trim_end()
            .ends_with("Run 'runnel-ops help history' for its arguments."),
        "{err}"
    );

    let missing_arg = ops(&["--json", "repartition", "apply"]);
    assert_eq!(missing_arg.status.code(), Some(64));
    let parsed: Value = serde_json::from_str(&stderr(&missing_arg)).expect("JSON error");
    assert_eq!(parsed["help"], serde_json::json!(["repartition", "apply"]));

    let bash = ops(&["completions", "bash"]);
    assert_eq!(bash.status.code(), Some(0));
    let bash_out = stdout(&bash);
    for top in [
        "attachments",
        "export",
        "flat-parts",
        "gc",
        "history",
        "migrate",
        "repartition",
        "completions",
        "help",
    ] {
        assert!(
            bash_out.contains(top),
            "completions missing `{top}`: {bash_out}"
        );
    }
}

#[test]
fn u14_t25_runnel_ops_golden_help_json() {
    let output = ops(&["help", "--json"]);
    assert_eq!(output.status.code(), Some(0), "{}", stderr(&output));
    let actual: Value = serde_json::from_str(&stdout(&output)).expect("valid JSON");
    assert_eq!(actual["schema_version"], 1);
    assert_eq!(actual["binary"], "runnel-ops");
    assert_eq!(actual["version"], env!("CARGO_PKG_VERSION"));

    #[cfg(not(all(feature = "gcs", feature = "http", unix)))]
    {
        let expected: Value =
            serde_json::from_str(include_str!("fixtures/help/runnel-ops-help.golden.json"))
                .expect("golden help JSON parses");
        assert_eq!(actual, expected);
    }
}

#[cfg(not(all(feature = "gcs", feature = "http", unix)))]
#[test]
fn u14_t26_attachments_sync_without_feature_refuses_naming_the_feature() {
    let out = ops(&[
        "attachments",
        "sync",
        "--pipeline",
        "c.yaml",
        "--stream",
        "s",
        "--pointer-generation",
        "1",
        "--descriptor",
        "d.json",
        "--format",
        "parquet",
        "--target-bucket",
        "b",
        "--target-prefix",
        "p",
        "--allowed-origin",
        "https://example.invalid",
    ]);
    assert_eq!(out.status.code(), Some(2), "{}", stderr(&out));
    let err = stderr(&out);
    assert!(err.contains("RNL-COMMAND-NOT-COMPILED"), "{err}");
    assert!(err.contains("http"), "{err}");

    let help = ops(&["help", "attachments", "sync", "--json"]);
    assert_eq!(help.status.code(), Some(0), "{}", stderr(&help));
    let tree: Value = serde_json::from_str(&stdout(&help)).expect("valid JSON");
    assert_eq!(tree["commands"][0]["available"], false);
    assert_eq!(tree["commands"][0]["feature"], "http");
}
