//! Integration tests for `runnel-enrich help`, `help <path>`, `help --json`, golden snapshot,
//! and usage refusals naming the help path.
use std::process::{Command, Output};

use serde_json::Value;

fn enrich(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_runnel-enrich"))
        .args(args)
        .output()
        .expect("runnel-enrich binary runs")
}

fn stdout(output: &Output) -> String {
    String::from_utf8(output.stdout.clone()).expect("stdout is UTF-8")
}

fn stderr(output: &Output) -> String {
    String::from_utf8(output.stderr.clone()).expect("stderr is UTF-8")
}

#[test]
fn u14_t24_enrich_help_text_subtree_and_refusals() {
    for path in [
        &[][..],
        &["cache"][..],
        &["cache", "prune"][..],
        &["taxonomy"][..],
        &["taxonomy", "propose"][..],
        &["validate"][..],
    ] {
        let mut help_args = vec!["help"];
        help_args.extend_from_slice(path);
        let via_help = enrich(&help_args);
        assert_eq!(via_help.status.code(), Some(0), "{}", stderr(&via_help));

        let mut flag_args = path.to_vec();
        flag_args.push("--help");
        let via_flag = enrich(&flag_args);
        assert_eq!(via_flag.status.code(), Some(0));
        assert_eq!(stdout(&via_help), stdout(&via_flag), "{path:?}");
    }

    let sub = enrich(&["help", "taxonomy", "--json"]);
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
        vec![
            vec!["taxonomy", "propose"],
            vec!["taxonomy", "approve"],
            vec!["taxonomy", "drift"],
        ]
    );

    let missing_verb = enrich(&["taxonomy"]);
    assert_eq!(missing_verb.status.code(), Some(64));
    let err = stderr(&missing_verb);
    assert!(
        err.contains("propose") && err.contains("approve") && err.contains("drift"),
        "{err}"
    );
    assert!(
        err.trim_end()
            .ends_with("Run 'runnel-enrich help taxonomy' for its arguments."),
        "{err}"
    );

    let json_err = enrich(&["--json", "cache", "prune"]);
    assert_eq!(json_err.status.code(), Some(64));
    let parsed: Value = serde_json::from_str(&stderr(&json_err)).expect("JSON error");
    assert_eq!(parsed["help"], serde_json::json!(["cache", "prune"]));

    let bash = enrich(&["completions", "bash"]);
    assert_eq!(bash.status.code(), Some(0));
    let bash_out = stdout(&bash);
    for top in [
        "run",
        "plan",
        "validate",
        "cache",
        "taxonomy",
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
fn u14_t25_enrich_golden_help_json() {
    let output = enrich(&["help", "--json"]);
    assert_eq!(output.status.code(), Some(0), "{}", stderr(&output));
    let actual: Value = serde_json::from_str(&stdout(&output)).expect("valid JSON");
    assert_eq!(actual["schema_version"], 1);
    assert_eq!(actual["binary"], "runnel-enrich");
    assert_eq!(actual["version"], env!("CARGO_PKG_VERSION"));

    let expected: Value =
        serde_json::from_str(include_str!("fixtures/help/enrich-help.golden.json"))
            .expect("golden help JSON parses");
    assert_eq!(actual, expected);
}
