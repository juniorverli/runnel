//! The two streams on failure. A failing command exits with the code of its row, writes the
//! diagnostic with its code on stderr, and leaves stdout empty or holding the one `--json` document:
//! a wrapper that reads only stdout never receives a diagnostic record in place of data, and one that
//! reads only stderr always finds the code. `exit_code_matrix.rs` pins the bytes of each row; this
//! table pins the rule across the main commands and fails for a command that breaks it.
//! Rows assume the default features (`http` and `gcs`) and stop before any network or cloud call.
#![cfg(all(feature = "http", feature = "gcs"))]

use std::process::{Command, Stdio};

struct Row {
    args: &'static [&'static str],
    exit: i32,
    /// The code the diagnostic on stderr names.
    code: &'static str,
}

const ROWS: &[Row] = &[
    Row {
        args: &["validate"],
        exit: 2,
        code: "RNL-CLI-PIPELINE-REQUIRED",
    },
    Row {
        args: &["validate", "--pipeline", "missing.yaml"],
        exit: 2,
        code: "RNL-FILE-READ",
    },
    Row {
        args: &["dry-run", "--pipeline", "missing.yaml"],
        exit: 2,
        code: "RNL-FILE-READ",
    },
    Row {
        args: &["check", "--pipeline", "missing.yaml"],
        exit: 2,
        code: "RNL-FILE-READ",
    },
    Row {
        args: &["discover", "--pipeline", "missing.yaml"],
        exit: 2,
        code: "RNL-FILE-READ",
    },
    Row {
        args: &["read", "--pipeline", "missing.yaml"],
        exit: 2,
        code: "RNL-FILE-READ",
    },
    Row {
        args: &["run"],
        exit: 2,
        code: "RNL-CLI-PIPELINE-REQUIRED",
    },
    Row {
        args: &["destination", "check", "--pipeline", "missing.yaml"],
        exit: 2,
        code: "RNL-FILE-READ",
    },
    Row {
        args: &["status", "--pipeline", "c.yaml", "--run-id", "r"],
        exit: 2,
        code: "RNL-STATUS-RUN-ID-INVALID",
    },
    Row {
        args: &[
            "state",
            "reset",
            "--pipeline",
            "c.yaml",
            "--stream-key",
            "s",
        ],
        exit: 2,
        code: "RNL-STATE-RESET-CONFIRMATION-REQUIRED",
    },
];

fn run(args: &[&str]) -> (Option<i32>, String, String) {
    let dir = std::env::temp_dir().join(format!("runnel-failure-streams-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_runnel"))
        .args(args)
        .env_remove("RUNNEL_PIPELINE_CONFIG_SHA256")
        .current_dir(&dir)
        .stdin(Stdio::null())
        .output()
        .expect("run runnel");
    (
        output.status.code(),
        String::from_utf8_lossy(&output.stdout).into_owned(),
        String::from_utf8_lossy(&output.stderr).into_owned(),
    )
}

#[test]
fn a_failing_command_names_its_code_on_stderr_and_keeps_stdout_for_the_json_document() {
    let mut violations = Vec::new();
    for row in ROWS {
        for json in [false, true] {
            let mut args = row.args.to_vec();
            if json {
                args.push("--json");
            }
            let (exit, stdout, stderr) = run(&args);
            if exit != Some(row.exit) {
                violations.push(format!("{args:?}: exit {exit:?}, want {}", row.exit));
            }
            if !stderr.contains(row.code) {
                violations.push(format!("{args:?}: stderr lacks {}: {stderr:?}", row.code));
            }
            if !json && !stdout.is_empty() {
                violations.push(format!(
                    "{args:?}: stdout is not empty without --json: {stdout:?}"
                ));
            }
            if json && !stdout.trim().is_empty() {
                let documents = stdout
                    .lines()
                    .filter(|line| !line.trim().is_empty())
                    .count();
                if documents != 1
                    || serde_json::from_str::<serde_json::Value>(stdout.trim()).is_err()
                {
                    violations.push(format!(
                        "{args:?}: stdout is not one JSON document: {stdout:?}"
                    ));
                }
            }
        }
    }
    assert!(violations.is_empty(), "{}", violations.join("\n"));
}
