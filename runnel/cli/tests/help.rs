//! Integration tests for `runnel help`, `runnel help --json`, group listings, completions
//! generated from the parser, and usage refusals naming the help path to run.
use std::collections::BTreeSet;
use std::process::{Command, Output};

use serde_json::Value;

fn runnel(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_runnel"))
        .args(args)
        .output()
        .expect("runnel binary runs")
}

fn stdout(output: &Output) -> String {
    String::from_utf8(output.stdout.clone()).expect("stdout is UTF-8")
}

fn stderr(output: &Output) -> String {
    String::from_utf8(output.stderr.clone()).expect("stderr is UTF-8")
}

#[test]
fn u12_t19_help_text_matches_dash_dash_help_and_completions_stay_in_sync() {
    for path in [
        &[][..],
        &["destination"][..],
        &["destination", "check"][..],
        &["manifest"][..],
        &["manifest", "import"][..],
        &["state"][..],
        &["state", "reset"][..],
        &["validate"][..],
        &["help"][..],
    ] {
        let mut help_args = vec!["help"];
        help_args.extend_from_slice(path);
        let via_help = runnel(&help_args);
        assert_eq!(
            via_help.status.code(),
            Some(0),
            "runnel {help_args:?} failed: {}",
            stderr(&via_help)
        );

        let mut flag_args = path.to_vec();
        flag_args.push("--help");
        let via_flag = runnel(&flag_args);
        assert_eq!(via_flag.status.code(), Some(0));

        if path.is_empty() {
            assert!(
                stdout(&via_help).starts_with(&stdout(&via_flag)),
                "`runnel help` must begin with `runnel --help`"
            );
            assert!(
                stdout(&via_help).contains("Companion tools (separate executables, same release):"),
                "`runnel help` must list companion tools:\n{}",
                stdout(&via_help)
            );
        } else {
            assert_eq!(
                stdout(&via_help),
                stdout(&via_flag),
                "`runnel help {}` must print the same text as `--help`",
                path.join(" ")
            );
        }
    }

    // Completions come from the same parser walk as `help --json`: every visible top-level
    // subcommand appears in `completions` and no hidden stub does.
    let help_json = runnel(&["help", "--json"]);
    assert_eq!(
        help_json.status.code(),
        Some(0),
        "help --json failed: {}",
        stderr(&help_json)
    );
    let tree: Value = serde_json::from_str(&stdout(&help_json)).expect("valid JSON");
    let expected_top: BTreeSet<String> = tree["commands"]
        .as_array()
        .expect("commands array")
        .iter()
        .map(|cmd| {
            cmd["path"]
                .as_array()
                .expect("path array")
                .first()
                .expect("non-empty path")
                .as_str()
                .expect("path segment string")
                .to_owned()
        })
        .collect();

    let bash = runnel(&["completions", "bash"]);
    assert_eq!(bash.status.code(), Some(0));
    let bash_out = stdout(&bash);
    for top in &expected_top {
        assert!(
            bash_out.contains(&format!("{top} ")) || bash_out.contains(&format!("\"{top}")),
            "bash completions missing `{top}`: {bash_out}"
        );
    }
    for hidden in [
        "history",
        "gc",
        "repartition",
        "attachments",
        "transform",
        "enrich",
    ] {
        assert!(
            !bash_out.contains(hidden),
            "bash completions must omit hidden stub `{hidden}`: {bash_out}"
        );
    }
    assert!(
        expected_top.contains("destination") && expected_top.contains("inspect"),
        "top-level commands must include destination and inspect: {expected_top:?}"
    );
}

#[test]
fn u12_t19_help_json_subtree_filtering_and_unknown_help_path() {
    let group = runnel(&["help", "destination", "--json"]);
    assert_eq!(group.status.code(), Some(0), "stderr: {}", stderr(&group));
    let tree: Value = serde_json::from_str(&stdout(&group)).expect("valid JSON");
    let paths: Vec<Vec<&str>> = tree["commands"]
        .as_array()
        .expect("commands array")
        .iter()
        .map(|cmd| {
            cmd["path"]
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
            vec!["destination", "list"],
            vec!["destination", "describe"],
            vec!["destination", "check"]
        ]
    );

    let leaf = runnel(&["help", "destination", "check", "--json"]);
    assert_eq!(leaf.status.code(), Some(0), "stderr: {}", stderr(&leaf));
    let leaf_tree: Value = serde_json::from_str(&stdout(&leaf)).expect("valid JSON");
    let leaf_commands = leaf_tree["commands"].as_array().unwrap();
    assert_eq!(leaf_commands.len(), 1);
    assert_eq!(
        leaf_commands[0]["path"],
        serde_json::json!(["destination", "check"])
    );

    // Unknown path in `runnel help` exits 64 and names the deepest valid help path.
    let unknown_root = runnel(&["help", "no-such-command"]);
    assert_eq!(unknown_root.status.code(), Some(64));
    assert!(
        stderr(&unknown_root).contains("Run 'runnel help' for its arguments."),
        "stderr: {}",
        stderr(&unknown_root)
    );

    let unknown_verb = runnel(&["help", "destination", "no-such-verb"]);
    assert_eq!(unknown_verb.status.code(), Some(64));
    assert!(
        stderr(&unknown_verb).contains("Run 'runnel help destination' for its arguments."),
        "stderr: {}",
        stderr(&unknown_verb)
    );

    // Hidden stubs are left out of `help`.
    let hidden = runnel(&["help", "gc"]);
    assert_eq!(hidden.status.code(), Some(64));
    assert!(
        stderr(&hidden).contains("Run 'runnel help' for its arguments."),
        "stderr: {}",
        stderr(&hidden)
    );
}

#[test]
fn u12_t20_golden_help_json() {
    let output = runnel(&["help", "--json"]);
    assert_eq!(
        output.status.code(),
        Some(0),
        "help --json failed: {}",
        stderr(&output)
    );
    let actual: Value = serde_json::from_str(&stdout(&output)).expect("valid JSON");
    assert_eq!(actual["schema_version"], 1);
    assert_eq!(actual["binary"], "runnel");
    assert_eq!(actual["version"], env!("CARGO_PKG_VERSION"));

    #[cfg(not(feature = "iceberg-rest"))]
    {
        let mut actual_commands = actual.clone();
        actual_commands
            .as_object_mut()
            .unwrap()
            .remove("companions");
        let expected: Value =
            serde_json::from_str(include_str!("fixtures/help/runnel-help.golden.json"))
                .expect("golden help JSON parses");
        assert_eq!(
            actual_commands, expected,
            "`runnel help --json` drifted from tests/fixtures/help/runnel-help.golden.json"
        );
    }

    let commands = actual["commands"].as_array().expect("commands array");
    assert!(!commands.is_empty());

    // Hidden commands must not appear.
    for cmd in commands {
        let first = cmd["path"][0].as_str().unwrap();
        assert!(
            !matches!(
                first,
                "history" | "gc" | "repartition" | "attachments" | "transform" | "enrich"
            ),
            "hidden command leaked into help --json: {first}"
        );
        assert!(cmd["about"].is_string());
        assert!(cmd["takes_documents"].is_array());
        assert!(cmd["effect"].is_string());
        assert!(cmd["arguments"].is_array());
    }

    // Spot-check key entries for exact shape: annotations, arguments, possible_values, defaults, conflicts.
    let find = |path: &[&str]| -> &Value {
        commands
            .iter()
            .find(|c| {
                c["path"].as_array().is_some_and(|p| {
                    p.iter()
                        .map(|v| v.as_str().unwrap())
                        .eq(path.iter().copied())
                })
            })
            .unwrap_or_else(|| panic!("missing command {path:?} in help --json"))
    };

    let create = find(&["pipeline", "create"]);
    assert_eq!(create["effect"], "writes_files");
    let create_conflicts = create["conflicts"]
        .as_array()
        .expect("pipeline create has conflicts");
    assert!(
        create_conflicts.contains(&serde_json::json!(["--interactive", "--yes"])),
        "pipeline create conflicts should include [--interactive, --yes]: {create_conflicts:?}"
    );
    let create_args = create["arguments"].as_array().unwrap();
    let mode = create_args
        .iter()
        .find(|a| a["long"] == "--mode")
        .expect("pipeline create --mode");
    assert_eq!(mode["value_type"], "string");
    assert_eq!(mode["default"], "full_refresh");
    assert_eq!(
        mode["possible_values"],
        serde_json::json!(["full_refresh", "incremental"])
    );
    let value = create_args
        .iter()
        .find(|a| a["long"] == "--source-value")
        .expect("pipeline create --source-value");
    assert_eq!(value["value_name"], "NAME=VALUE");
    assert_eq!(value["value_type"], "key_value");
    assert_eq!(value["repeatable"], true);

    let import = find(&["manifest", "import"]);
    assert_eq!(import["effect"], "none");
    assert_eq!(import["effect_flags"]["--out"], "writes_files");

    let run = find(&["run"]);
    assert_eq!(run["effect"], "writes_destination");
    assert_eq!(
        run["takes_documents"],
        serde_json::json!(["pipeline:reads"])
    );

    let state_reset = find(&["state", "reset"]);
    assert_eq!(state_reset["effect"], "changes_state");

    let validate = find(&["validate"]);
    assert_eq!(validate["effect"], "none");
    assert!(
        validate["conflicts"]
            .as_array()
            .unwrap()
            .contains(&serde_json::json!(["--pipeline", "--serve-project"]))
    );
}

#[test]
fn u12_t21_missing_argument_unknown_argument_and_missing_verb_name_the_help_path() {
    // Missing required argument on nested and top-level commands.
    for (args, expected_path) in [
        (&["destination", "check"][..], "destination check"),
        (&["inspect"][..], "inspect"),
        (&["state", "reset"][..], "state reset"),
        (&["manifest", "import"][..], "manifest import"),
        (&["explain"][..], "explain"),
    ] {
        let out = runnel(args);
        assert_eq!(out.status.code(), Some(64), "{args:?}");
        let err = stderr(&out);
        let expected_line = format!("Run 'runnel help {expected_path}' for its arguments.");
        assert!(
            err.trim_end().ends_with(&expected_line),
            "expected `{expected_line}` at end of stderr for {args:?}, got:\n{err}"
        );
        assert!(
            !err.contains("try '--help'"),
            "must replace Clap's try '--help' line for {args:?}, got:\n{err}"
        );
    }

    // Unknown argument on root, leaf, and nested command.
    for (args, expected_cmd) in [
        (&["--definitely-invalid"][..], "runnel help"),
        (&["validate", "--no-such-flag"][..], "runnel help validate"),
        (
            &["destination", "check", "--no-such-flag"][..],
            "runnel help destination check",
        ),
    ] {
        let out = runnel(args);
        assert_eq!(out.status.code(), Some(64), "{args:?}");
        let err = stderr(&out);
        let expected_line = format!("Run '{expected_cmd}' for its arguments.");
        assert!(
            err.trim_end().ends_with(&expected_line),
            "expected `{expected_line}` at end of stderr for {args:?}, got:\n{err}"
        );
        assert!(
            !err.contains("try '--help'"),
            "must replace Clap's try '--help' line for {args:?}, got:\n{err}"
        );
    }

    // Unknown command at root and under a group.
    for (args, expected_cmd) in [
        (&["no-such-command"][..], "runnel help"),
        (
            &["destination", "no-such-verb"][..],
            "runnel help destination",
        ),
    ] {
        let out = runnel(args);
        assert_eq!(out.status.code(), Some(64), "{args:?}");
        let err = stderr(&out);
        let expected_line = format!("Run '{expected_cmd}' for its arguments.");
        assert!(
            err.trim_end().ends_with(&expected_line),
            "expected `{expected_line}` at end of stderr for {args:?}, got:\n{err}"
        );
    }

    // Missing verb on every group prints its verbs with one line each, exits 64, and names help.
    for (group, verbs) in [
        ("destination", &["list", "describe", "check"][..]),
        (
            "manifest",
            &["import", "infer-schema", "detect-pagination"][..],
        ),
        ("state", &["show", "reset", "import"][..]),
    ] {
        let out = runnel(&[group]);
        assert_eq!(out.status.code(), Some(64), "group `{group}`");
        let err = stderr(&out);
        for verb in verbs {
            assert!(
                err.contains(verb),
                "group `{group}` without a verb must list `{verb}`, got:\n{err}"
            );
        }
        let expected_line = format!("Run 'runnel help {group}' for its arguments.");
        assert!(
            err.trim_end().ends_with(&expected_line),
            "group `{group}` without a verb must end with `{expected_line}`, got:\n{err}"
        );
    }

    // JSON refusals include `"help": [...]` with the command path.
    for (args, expected_help) in [
        (
            &["--json", "destination", "check"][..],
            serde_json::json!(["destination", "check"]),
        ),
        (
            &["destination", "check", "--no-such-flag", "--json"][..],
            serde_json::json!(["destination", "check"]),
        ),
        (
            &["--json", "destination"][..],
            serde_json::json!(["destination"]),
        ),
        (&["--json", "no-such-command"][..], serde_json::json!([])),
    ] {
        let out = runnel(args);
        assert_eq!(out.status.code(), Some(64), "{args:?}");
        let err = stderr(&out);
        let parsed: Value = serde_json::from_str(&err)
            .unwrap_or_else(|e| panic!("expected JSON on stderr for {args:?}, got `{err}`: {e}"));
        assert_eq!(parsed["help"], expected_help, "{args:?}: {parsed}");
    }
}

#[test]
fn u14_companions_section_lists_found_commands_and_missing_install_hint() {
    let dir = std::env::temp_dir().join(format!(
        "runnel-help-companions-{}-{}",
        std::process::id(),
        uuid::Uuid::new_v4()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let fake_transform = dir.join("runnel-transform");
    let version = env!("CARGO_PKG_VERSION");
    std::fs::write(
        &fake_transform,
        format!(
            "#!/bin/sh\nif [ \"$*\" = '--version --json' ]; then echo '{{\"product\":\"runnel-transform\",\"version\":\"{version}\"}}'; exit 0; fi\nif [ \"$*\" = 'help --json' ]; then echo '{{\"schema_version\":1,\"binary\":\"runnel-transform\",\"version\":\"{version}\",\"commands\":[{{\"path\":[\"run\"],\"about\":\"\",\"takes_documents\":[],\"effect\":\"writes_destination\",\"arguments\":[]}},{{\"path\":[\"validate\"],\"about\":\"\",\"takes_documents\":[],\"effect\":\"none\",\"arguments\":[]}}]}}'; exit 0; fi\nexit 0\n"
        ),
    )
    .unwrap();
    #[cfg(unix)]
    std::fs::set_permissions(
        &fake_transform,
        std::os::unix::fs::PermissionsExt::from_mode(0o755),
    )
    .unwrap();
    let missing_enrich = dir.join("absent-enrich");

    let text_out = Command::new(env!("CARGO_BIN_EXE_runnel"))
        .arg("help")
        .env("RUNNEL_TRANSFORM_BIN", &fake_transform)
        .env("RUNNEL_ENRICH_BIN", &missing_enrich)
        .output()
        .unwrap();
    assert_eq!(text_out.status.code(), Some(0));
    let text = stdout(&text_out);
    assert!(
        text.contains("Companion tools (separate executables, same release):"),
        "{text}"
    );
    assert!(
        text.contains("transform")
            && text.contains("commands: run, validate")
            && text.contains("run `runnel-transform help`"),
        "{text}"
    );
    assert!(
        text.contains("enrich")
            && text.contains("not found:")
            && text.contains("RUNNEL_ENRICH_BIN"),
        "{text}"
    );

    let json_out = Command::new(env!("CARGO_BIN_EXE_runnel"))
        .args(["help", "--json"])
        .env("RUNNEL_TRANSFORM_BIN", &fake_transform)
        .env("RUNNEL_ENRICH_BIN", &missing_enrich)
        .output()
        .unwrap();
    assert_eq!(json_out.status.code(), Some(0));
    let tree: Value = serde_json::from_str(&stdout(&json_out)).expect("valid JSON");
    let companions = tree["companions"].as_array().expect("companions array");
    assert_eq!(companions.len(), 2);
    assert_eq!(companions[0]["binary"], "runnel-transform");
    assert_eq!(companions[0]["available"], true);
    assert_eq!(companions[0]["version"], version);
    assert_eq!(companions[0]["path"], fake_transform.display().to_string());
    assert_eq!(companions[1]["binary"], "runnel-enrich");
    assert_eq!(companions[1]["available"], false);
    assert!(
        companions[1]["install"]
            .as_str()
            .unwrap()
            .contains("RUNNEL_ENRICH_BIN")
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(not(feature = "iceberg-rest"))]
#[test]
fn u14_t26_iceberg_maintain_without_feature_refuses_naming_the_feature() {
    let out = runnel(&["iceberg", "maintain"]);
    assert_eq!(out.status.code(), Some(2), "{}", stderr(&out));
    let err = stderr(&out);
    assert!(err.contains("RNL-COMMAND-NOT-COMPILED"), "{err}");
    assert!(err.contains("iceberg"), "{err}");

    let json_out = runnel(&["--json", "iceberg", "maintain"]);
    assert_eq!(json_out.status.code(), Some(2), "{}", stderr(&json_out));
    let parsed: Value = serde_json::from_str(&stderr(&json_out)).expect("JSON refusal");
    assert_eq!(parsed["code"], "RNL-COMMAND-NOT-COMPILED");
    assert_eq!(parsed["feature"], "iceberg");

    // `help --json` marks the compiled-out command unavailable and names its feature.
    let help = runnel(&["help", "iceberg", "maintain", "--json"]);
    assert_eq!(help.status.code(), Some(0), "{}", stderr(&help));
    let tree: Value = serde_json::from_str(&stdout(&help)).expect("valid JSON");
    assert_eq!(tree["commands"][0]["available"], false);
    assert_eq!(tree["commands"][0]["feature"], "iceberg");
}

#[test]
fn exported_argument_ranges_match_the_parser_boundaries() {
    let output = runnel(&["help", "--json"]);
    assert!(output.status.success());
    let tree: Value = serde_json::from_slice(&output.stdout).unwrap();
    let mut checked = BTreeSet::new();
    for command in tree["commands"].as_array().unwrap() {
        let path: Vec<_> = command["path"]
            .as_array()
            .unwrap()
            .iter()
            .map(|part| part.as_str().unwrap())
            .collect();
        for argument in command["arguments"].as_array().unwrap() {
            let Some(minimum) = argument["minimum"].as_u64() else {
                continue;
            };
            let maximum = argument["maximum"].as_u64().unwrap();
            let flag = argument["long"].as_str().unwrap();
            let minimum = i128::from(minimum);
            let maximum = i128::from(maximum);
            for (value, status) in [
                (minimum, 0),
                (maximum, 0),
                (minimum - 1, 64),
                (maximum + 1, 64),
            ] {
                let option = format!("{flag}={value}");
                let mut args = path.clone();
                args.extend([option.as_str(), "--help"]);
                let output = runnel(&args);
                assert_eq!(
                    output.status.code(),
                    Some(status),
                    "{args:?}: {}",
                    stderr(&output)
                );
            }
            checked.insert((path.clone(), flag));
        }
    }
    assert!(checked.contains(&(vec!["serve"], "--max-active-runs")));
    #[cfg(feature = "iceberg-rest")]
    assert!(
        checked
            .iter()
            .any(|(_, flag)| *flag == "--retain-snapshots")
    );
}
