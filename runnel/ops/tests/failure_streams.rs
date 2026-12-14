//! The two streams on failure, for `runnel-ops`. With a missing pipeline each command exits with its
//! code and writes the diagnostic with its code on stderr; stdout stays empty or holds the one `--json`
//! document. Export in JSON Lines mode keeps its data stream clean: the error is only on stderr.

use std::process::{Command, Stdio};

struct Row {
    args: &'static [&'static str],
    exit: i32,
    code: &'static str,
}

/// The code of a command that needs the `gcs` feature: it names the missing pipeline when the feature
/// is compiled in and `RNL-COMMAND-NOT-COMPILED` when it is not.
const GCS_CODE: &str = if cfg!(feature = "gcs") {
    "RNL-CONFIGURATION-INVALID"
} else {
    "RNL-COMMAND-NOT-COMPILED"
};

/// The same for `gc`, which also runs with the `local` feature alone.
const GC_CODE: &str = if cfg!(any(feature = "gcs", feature = "local")) {
    "RNL-CONFIGURATION-INVALID"
} else {
    "RNL-COMMAND-NOT-COMPILED"
};

const ROWS: &[Row] = &[
    Row {
        args: &["history", "audit", "--pipeline", "missing.yaml"],
        exit: 2,
        code: "RNL-CONFIGURATION-INVALID",
    },
    Row {
        args: &["history", "index", "--pipeline", "missing.yaml"],
        exit: 2,
        code: "RNL-CONFIGURATION-INVALID",
    },
    Row {
        args: &["gc", "--pipeline", "missing.yaml"],
        exit: 2,
        code: GC_CODE,
    },
    Row {
        args: &["gc", "--min-age-hours", "0"],
        exit: 2,
        code: "gc_scope_invalid",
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
        exit: 2,
        code: GCS_CODE,
    },
    Row {
        args: &["repartition", "apply", "--plan", "missing.json"],
        exit: 2,
        code: if cfg!(feature = "gcs") {
            "repartition_plan_read_failed"
        } else {
            "RNL-COMMAND-NOT-COMPILED"
        },
    },
    // `attachments` writes its refusal document on stderr whether or not `--json` is given and keeps
    // stdout empty, so its code is on stderr already.
    Row {
        args: &[
            "attachments",
            "inventory",
            "--pipeline",
            "missing.yaml",
            "--stream",
            "s",
            "--pointer-generation",
            "1",
            "--descriptor",
            "missing.json",
            "--format",
            "parquet",
        ],
        exit: 2,
        code: GCS_CODE,
    },
];

/// Commands whose `--json` failure still writes the document on stdout and nothing on stderr, as
/// `runnel-ops` did before this rule. Each is to move to the rule above and leave this list; a command
/// that is not named here and breaks the rule fails the table. `flat-parts` is the one left: its
/// refusals are pinned byte for byte in `flat_parts_inputs.rs`.
#[allow(dead_code)]
const NOT_YET_ON_THE_RULE: &[&str] = &["flat-parts"];

#[test]
fn a_failing_ops_command_names_its_code_on_stderr_and_keeps_stdout_for_the_json_document() {
    let dir =
        std::env::temp_dir().join(format!("runnel-ops-failure-streams-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let mut violations = Vec::new();
    for row in ROWS {
        for json in [false, true] {
            let mut args = row.args.to_vec();
            if json {
                args.push("--json");
            }
            let output = Command::new(env!("CARGO_BIN_EXE_runnel-ops"))
                .args(&args)
                .env_remove("RUNNEL_PIPELINE_CONFIG_SHA256")
                .current_dir(&dir)
                .stdin(Stdio::null())
                .output()
                .expect("run runnel-ops");
            let stdout = String::from_utf8_lossy(&output.stdout);
            let stderr = String::from_utf8_lossy(&output.stderr);
            if output.status.code() != Some(row.exit) {
                violations.push(format!(
                    "{args:?}: exit {:?}, want {}",
                    output.status.code(),
                    row.exit
                ));
            }
            if !stderr.contains(row.code) {
                violations.push(format!("{args:?}: stderr lacks {}: {stderr:?}", row.code));
            }
            let jsonl = args.contains(&"--jsonl");
            if (!json || jsonl) && !stdout.is_empty() {
                violations.push(format!("{args:?}: stdout is not empty: {stdout:?}"));
            }
            if json && !jsonl && !stdout.trim().is_empty() {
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
