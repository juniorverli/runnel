//! Pins the exit code and the exact stdout and stderr of the `repartition` refusals that stop
//! before any cloud call. The rows are the same ones the `runnel` matrix pins for the copy that
//! the CLI kept before the split, so both binaries answer identically, except that a `--json`
//! refusal now also writes the diagnostic with its code on stderr, as the other commands do.
#![cfg(feature = "gcs")]

use std::process::{Command, Output, Stdio};

struct Row {
    args: &'static [&'static str],
    code: i32,
    stdout: &'static str,
    stderr: &'static str,
}

fn rows() -> Vec<Row> {
    vec![
        Row {
            args: &[
                "repartition",
                "plan",
                "--pipeline",
                "missing.yaml",
                "--plan",
                "p.json",
                "--json",
            ],
            code: 2,
            stdout: "{\"code\":\"RNL-CONFIGURATION-INVALID\",\"hint\":\"Run runnel validate against the same pipeline and fix the diagnostics.\"}\n",
            stderr: "Repartition failed: RNL-CONFIGURATION-INVALID\n",
        },
        Row {
            args: &[
                "repartition",
                "plan",
                "--pipeline",
                "missing.yaml",
                "--plan",
                "p.json",
            ],
            code: 2,
            stdout: "",
            stderr: "Repartition failed: RNL-CONFIGURATION-INVALID\n",
        },
        Row {
            args: &[
                "repartition",
                "plan",
                "--pipeline",
                "missing.yaml",
                "--plan",
                "p.json",
                "--max-objects",
                "0",
                "--json",
            ],
            code: 2,
            stdout: "{\"code\":\"repartition_limits_invalid\",\"hint\":\"Use valid positive values for the operation's limits.\"}\n",
            stderr: "Repartition failed: repartition_limits_invalid\n",
        },
        Row {
            args: &[
                "repartition",
                "plan",
                "--pipeline",
                "missing.yaml",
                "--plan",
                "p.json",
                "--timeout-seconds",
                "19",
            ],
            code: 2,
            stdout: "",
            stderr: "Repartition failed: repartition_limits_invalid\n",
        },
        Row {
            args: &["repartition", "apply", "--plan", "missing.json", "--json"],
            code: 2,
            stdout: "{\"code\":\"repartition_plan_read_failed\",\"hint\":\"Check the plan path and read permissions.\"}\n",
            stderr: "Repartition failed: repartition_plan_read_failed\n",
        },
        Row {
            args: &["repartition", "apply", "--plan", "missing.json"],
            code: 2,
            stdout: "",
            stderr: "Repartition failed: repartition_plan_read_failed\n",
        },
    ]
}

/// Runs one invocation in a fresh directory named `name` that holds `files`.
fn run_in(name: &str, args: &[&str], files: &[(&str, &str)]) -> Output {
    let dir = std::env::temp_dir().join(format!(
        "runnel-ops-exit-matrix-{}-{name}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    for (file, contents) in files {
        std::fs::write(dir.join(file), contents).unwrap();
    }
    let output = Command::new(env!("CARGO_BIN_EXE_runnel-ops"))
        .args(args)
        .current_dir(&dir)
        .stdin(Stdio::null())
        .output()
        .expect("run runnel-ops");
    let _ = std::fs::remove_dir_all(&dir);
    output
}

/// Records each way the output of one invocation differs from its expectation.
fn compare(
    mismatches: &mut Vec<String>,
    args: &[&str],
    output: &Output,
    code: i32,
    stdout: &str,
    stderr: &str,
) {
    let actual_stdout = String::from_utf8_lossy(&output.stdout);
    let actual_stderr = String::from_utf8_lossy(&output.stderr);
    if output.status.code() != Some(code) {
        mismatches.push(format!(
            "exit of {args:?}: {:?}, want {code}",
            output.status.code()
        ));
    }
    if actual_stdout != stdout {
        mismatches.push(format!(
            "stdout of {args:?}: {actual_stdout:?}, want {stdout:?}"
        ));
    }
    if actual_stderr != stderr {
        mismatches.push(format!(
            "stderr of {args:?}: {actual_stderr:?}, want {stderr:?}"
        ));
    }
}

#[test]
fn every_repartition_refusal_keeps_its_exit_code_and_output() {
    let mut mismatches = Vec::new();
    for (index, row) in rows().iter().enumerate() {
        let output = run_in(&index.to_string(), row.args, &[]);
        compare(
            &mut mismatches,
            row.args,
            &output,
            row.code,
            row.stdout,
            row.stderr,
        );
    }
    assert!(mismatches.is_empty(), "{}", mismatches.join("\n"));
}

#[test]
fn a_malformed_repartition_plan_file_keeps_its_exit_code_and_output() {
    // A plan file that is not strict JSON stops `apply` before any configuration or cloud call.
    let args: &[&str] = &["repartition", "apply", "--plan", "plan.json", "--json"];
    let output = run_in("plan-malformed", args, &[("plan.json", "{")]);
    let mut mismatches = Vec::new();
    compare(
        &mut mismatches,
        args,
        &output,
        2,
        "{\"code\":\"repartition_plan_invalid\",\"hint\":\"Generate a fresh plan with runnel-ops repartition plan.\"}\n",
        "Repartition failed: repartition_plan_invalid\n",
    );
    assert!(mismatches.is_empty(), "{}", mismatches.join("\n"));
}
