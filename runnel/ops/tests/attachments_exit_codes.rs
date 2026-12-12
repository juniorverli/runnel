//! Pins the exit code and the exact stdout and stderr of `runnel-ops attachments` refusals that
//! stop before any network or cloud call. The rows are the `attachments` rows of the `runnel`
//! exit code matrix, so both binaries refuse with the same bytes.
use std::process::{Command, Output, Stdio};

/// Runs `runnel-ops` with `args` in a fresh directory named `name` that holds `files`.
fn run_in(name: &str, args: &[&str], files: &[(&str, &str)]) -> Output {
    let dir = std::env::temp_dir().join(format!(
        "runnel-ops-attachments-matrix-{}-{name}",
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

/// The inventory arguments every attachments row shares, with the descriptor path and the
/// pointer generation the row changes.
fn inventory_args<'a>(descriptor: &'a str, pointer_generation: &'a str) -> Vec<&'a str> {
    vec![
        "attachments",
        "inventory",
        "--connection",
        "missing.yaml",
        "--stream",
        "s",
        "--pointer-generation",
        pointer_generation,
        "--descriptor",
        descriptor,
        "--format",
        "parquet",
    ]
}

/// A descriptor whose item limit is above the inventory bound. It parses and validates, so only
/// the inventory bound refuses it.
#[cfg(feature = "gcs")]
const OVER_LIMIT_DESCRIPTOR: &str = "{\"resource\":\"contacts\",\"parent_id\":[\"id\"],\"collection\":{\"kind\":\"array\",\"path\":[\"items\"],\"item_id\":[\"id\"],\"url\":[\"url\"],\"size\":null,\"observed_version\":null},\"max_items_per_parent\":10001,\"max_item_bytes\":1024}";

#[cfg(feature = "gcs")]
#[test]
fn attachments_refusals_match_the_runnel_matrix_rows() {
    let rows: [(Vec<&str>, &str, &str); 2] = [
        // The connection document is read first: a missing one is refused before the descriptor.
        (
            inventory_args("missing.json", "1"),
            "",
            "{\"code\":\"RNL-CONFIGURATION-INVALID\",\"hint\":\"Run runnel validate against the same connection and fix the diagnostics.\"}\n",
        ),
        // Pointer generation 0 is also refused behind the same missing connection document.
        (
            inventory_args("missing.json", "0"),
            "",
            "{\"code\":\"RNL-CONFIGURATION-INVALID\",\"hint\":\"Run runnel validate against the same connection and fix the diagnostics.\"}\n",
        ),
    ];
    let mut mismatches = Vec::new();
    for (index, (args, stdout, stderr)) in rows.iter().enumerate() {
        let output = run_in(&index.to_string(), args, &[]);
        compare(&mut mismatches, args, &output, 2, stdout, stderr);
    }
    assert!(mismatches.is_empty(), "{}", mismatches.join("\n"));
}

#[cfg(feature = "gcs")]
#[test]
fn attachments_descriptor_over_the_item_limit_matches_the_runnel_matrix_row() {
    let args = inventory_args("descriptor.json", "1");
    let output = run_in(
        "limit",
        &args,
        &[("descriptor.json", OVER_LIMIT_DESCRIPTOR)],
    );
    let mut mismatches = Vec::new();
    compare(
        &mut mismatches,
        &args,
        &output,
        2,
        "",
        "{\"code\":\"RNL-CONFIGURATION-INVALID\",\"hint\":\"Run runnel validate against the same connection and fix the diagnostics.\"}\n",
    );
    assert!(mismatches.is_empty(), "{}", mismatches.join("\n"));
}

/// Without `gcs` the inventory is compiled out and refuses before it reads its inputs.
#[cfg(not(feature = "gcs"))]
#[test]
fn attachments_refuse_as_not_compiled_without_the_gcs_feature() {
    let args = inventory_args("missing.json", "1");
    let output = run_in("not-compiled", &args, &[]);
    let mut mismatches = Vec::new();
    compare(
        &mut mismatches,
        &args,
        &output,
        2,
        "",
        "{\"code\":\"RNL-COMMAND-NOT-COMPILED\",\"hint\":\"Use a runnel-ops build with the feature that provides the command enabled.\"}\n",
    );
    assert!(mismatches.is_empty(), "{}", mismatches.join("\n"));
}
