//! Pins the exit code and the exact stdout and stderr of the `history audit` refusals that stop
//! before any storage call. The rows are the `history` rows of the `runnel` exit code matrix that
//! were removed from `runnel`, so both answers stay byte for byte the same.
#![cfg(feature = "gcs")]

use std::process::{Command, Output, Stdio};

/// Whether this build has a writer for the `duckdb` destination. The feature of this package is not the
/// only way to it: a workspace build can turn on `duckdb` of `runnel-destinations` for another package.
/// The `runnel-ops` binary of this package is built in the same Cargo invocation as this test
/// executable, so both have the same answer, provided no test replaces the binary (the nested builds of
/// the tests of other packages go to a target directory of their own).
fn duckdb_compiled() -> bool {
    runnel_destinations::register().expect("destination registration");
    runnel_core::destinations::runtime("duckdb").is_some()
}

/// Runs `runnel-ops` with `args` in a fresh directory named `name` that holds no file.
fn run_in(name: &str, args: &[&str]) -> Output {
    let dir = std::env::temp_dir().join(format!(
        "runnel-ops-history-matrix-{}-{name}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_runnel-ops"))
        .args(args)
        .current_dir(&dir)
        .stdin(Stdio::null())
        .output()
        .expect("run runnel-ops");
    let _ = std::fs::remove_dir_all(&dir);
    output
}

/// Records each way the output of one run differs from the expected code and output.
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
fn history_audit_scope_refusal_matches_the_runnel_matrix_rows() {
    let rows: [(&[&str], &str, &str); 4] = [
        (
            &["history", "audit", "--pipeline", "missing.yaml", "--json"],
            "{\"code\":\"RNL-CONFIGURATION-INVALID\",\"hint\":\"Run runnel validate against the same pipeline and fix the diagnostics.\"}\n",
            "History audit failed: RNL-CONFIGURATION-INVALID\n",
        ),
        (
            &["history", "audit", "--pipeline", "missing.yaml"],
            "",
            "History audit failed: RNL-CONFIGURATION-INVALID\n",
        ),
        (
            &["history", "index", "--pipeline", "missing.yaml", "--json"],
            "{\"code\":\"RNL-CONFIGURATION-INVALID\",\"hint\":\"Run runnel validate against the same pipeline and fix the diagnostics.\"}\n",
            "History index failed: RNL-CONFIGURATION-INVALID\n",
        ),
        (
            &["history", "index", "--pipeline", "missing.yaml", "--remove"],
            "",
            "History index failed: RNL-CONFIGURATION-INVALID\n",
        ),
    ];
    let mut mismatches = Vec::new();
    for (index, (args, stdout, stderr)) in rows.iter().enumerate() {
        let output = run_in(&index.to_string(), args);
        compare(&mut mismatches, args, &output, 2, stdout, stderr);
    }
    assert!(mismatches.is_empty(), "{}", mismatches.join("\n"));
}

/// The DuckDB row of the matrix: DuckDB opens read-only through `--pipeline`, so a missing file
/// is refused as unavailable; a build without DuckDB refuses the destination as not compiled.
#[test]
fn history_audit_database_refusal_matches_the_runnel_matrix_row() {
    let dir = std::env::temp_dir().join(format!("runnel-ops-history-db-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::create_dir_all(dir.join("manifests/pokeapi")).unwrap();
    std::fs::create_dir(dir.join("pipelines")).unwrap();
    std::fs::write(
        dir.join("manifests/pokeapi/manifest.yaml"),
        include_str!("../../../sources/pokeapi/0.1.0/manifest.yaml"),
    )
    .unwrap();
    let pipeline = dir.join("pipelines/pipeline.yaml");
    std::fs::write(
        &pipeline,
        "api_version: runnel/v1\nkind: pipeline\nid: c\nsource:\n  manifest: pokeapi\ndestination:\n  manifest: duckdb\n  config:\n    path: missing.duckdb\nstreams:\n  - name: pokemon\n    sync_mode: full_refresh\noutput:\n  write_mode: append\n  table_prefix: runnel\n",
    )
    .unwrap();
    let args: &[&str] = &[
        "history",
        "audit",
        "--pipeline",
        pipeline.to_str().unwrap(),
        "--json",
    ];
    let output = run_in("database", args);
    let _ = std::fs::remove_dir_all(&dir);
    let mut mismatches = Vec::new();
    // A refused `--json` command prints its document on stdout and the failing code on stderr, the
    // not-compiled refusal included (`refuse` in `commands/history.rs`).
    let (stdout, stderr) = if duckdb_compiled() {
        (
            "{\"code\":\"history_unavailable\",\"hint\":\"Check the control store location and access.\"}\n",
            "History audit failed: history_unavailable\n",
        )
    } else {
        (
            "{\"code\":\"RNL-TYPE-NOT-COMPILED\",\"hint\":\"Rebuild with the Cargo feature the message names, or select another type. A type that is not available in this release has no such feature.\",\"message\":\"Destination type duckdb is not compiled into this build; rebuild with the Cargo feature `duckdb`.\"}\n",
            "History audit failed: RNL-TYPE-NOT-COMPILED\n",
        )
    };
    compare(&mut mismatches, args, &output, 2, stdout, stderr);
    assert!(mismatches.is_empty(), "{}", mismatches.join("\n"));
}
