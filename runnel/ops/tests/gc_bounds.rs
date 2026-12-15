//! `runnel-ops gc` refusals, pinned by exit code and exact output. The bounds, input and
//! destination refusals keep the bytes that the `runnel` matrix pinned before `gc` moved here,
//! except that a `--json` refusal now also writes the diagnostic with its code on stderr, as the
//! other commands do. Each refusal stops before it touches storage, so a mistyped flag can neither
//! run unbounded nor start a scan.
use std::process::{Command, Output};

fn gc_json(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_runnel-ops"))
        .arg("gc")
        .args(args)
        .arg("--json")
        .output()
        .expect("run runnel-ops gc")
}

#[test]
fn gc_bounds_outside_their_ranges_are_refused() {
    for args in [
        ["--max-objects", "0"],
        ["--max-objects", "5000001"],
        ["--timeout-seconds", "0"],
        ["--timeout-seconds", "86401"],
        ["--min-age-hours", "0"],
    ] {
        let output = gc_json(&args);
        assert_eq!(output.status.code(), Some(2), "{args:?}");
        assert_eq!(
            String::from_utf8_lossy(&output.stdout),
            "{\"code\":\"gc_scope_invalid\",\"hint\":\"Specify a valid pipeline and control store scope.\"}\n",
            "{args:?}"
        );
        assert_eq!(
            String::from_utf8_lossy(&output.stderr),
            "Garbage collection failed: gc_scope_invalid\n",
            "{args:?}"
        );
    }
}

/// The `gc` rows of the `runnel` exit code matrix, each in a fresh directory that holds none of
/// the named inputs.
#[cfg(feature = "gcs")]
#[test]
fn gc_refusals_match_the_runnel_matrix_rows() {
    let rows: [(&[&str], &str, &str); 5] = [
        (
            &["gc", "--min-age-hours", "0", "--json"],
            "{\"code\":\"gc_scope_invalid\",\"hint\":\"Specify a valid pipeline and control store scope.\"}\n",
            "Garbage collection failed: gc_scope_invalid\n",
        ),
        (
            &["gc", "--pipeline", "missing.yaml", "--json"],
            "{\"code\":\"RNL-CONFIGURATION-INVALID\",\"hint\":\"Run runnel validate against the same pipeline and fix the diagnostics.\"}\n",
            "Garbage collection failed: RNL-CONFIGURATION-INVALID\n",
        ),
        (
            &["gc", "--pipeline", "missing.yaml"],
            "",
            "Garbage collection failed: RNL-CONFIGURATION-INVALID\n",
        ),
        (
            &["gc", "--json"],
            "{\"code\":\"RNL-CONFIGURATION-INVALID\",\"hint\":\"Run runnel validate against the same pipeline and fix the diagnostics.\"}\n",
            "Garbage collection failed: RNL-CONFIGURATION-INVALID\n",
        ),
        (
            &["gc"],
            "",
            "Garbage collection failed: RNL-CONFIGURATION-INVALID\n",
        ),
    ];
    for (index, (args, stdout, stderr)) in rows.iter().enumerate() {
        let dir = std::env::temp_dir().join(format!(
            "runnel-ops-gc-matrix-{}-{index}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let output = Command::new(env!("CARGO_BIN_EXE_runnel-ops"))
            .args(*args)
            .current_dir(&dir)
            .stdin(std::process::Stdio::null())
            .output()
            .expect("run runnel-ops");
        let _ = std::fs::remove_dir_all(&dir);
        assert_eq!(output.status.code(), Some(2), "{args:?}");
        assert_eq!(String::from_utf8_lossy(&output.stdout), *stdout, "{args:?}");
        assert_eq!(String::from_utf8_lossy(&output.stderr), *stderr, "{args:?}");
    }
}

#[cfg(feature = "gcs")]
#[test]
fn gc_without_a_complete_input_selection_is_refused_before_storage() {
    let cases: [&[&str]; 3] = [
        &[],
        &["--pipeline", "missing-gc-pipeline.yaml"],
        &["--files", "--delete"],
    ];
    for args in cases {
        let output = gc_json(args);
        assert_eq!(output.status.code(), Some(2), "{args:?}");
        assert_eq!(
            String::from_utf8_lossy(&output.stdout),
            "{\"code\":\"RNL-CONFIGURATION-INVALID\",\"hint\":\"Run runnel validate against the same pipeline and fix the diagnostics.\"}\n",
            "{args:?}"
        );
        assert_eq!(
            String::from_utf8_lossy(&output.stderr),
            "Garbage collection failed: RNL-CONFIGURATION-INVALID\n",
            "{args:?}"
        );
    }
}

#[cfg(all(feature = "gcs", feature = "duckdb"))]
#[test]
fn gc_refuses_a_non_gcs_destination_before_storage() {
    let source = r#"api_version: runnel/v1
kind: manifest
id: local-test
version: 0.1.0
base_url: https://example.invalid/
auth:
  type: none
streams:
  - name: items
    path: items
    method: GET
    records_path: []
    schema: { type: object }
"#;
    let pipeline = "api_version: runnel/v1\nkind: pipeline\nid: local-test\nsource:\n  manifest: local-test\ndestination:\n  manifest: duckdb\n  config:\n    path: gc-refusal.duckdb\nstreams:\n  - name: items\n    sync_mode: full_refresh\noutput:\n  table_prefix: runnel\n  write_mode: overwrite\n  schema: {type: object, additionalProperties: true}\n";
    let dir = std::env::temp_dir().join(format!("runnel-ops-gc-not-gcs-{}", std::process::id()));
    std::fs::create_dir_all(dir.join("pipelines")).unwrap();
    std::fs::create_dir_all(dir.join("manifests/local-test")).unwrap();
    std::fs::write(dir.join("manifests/local-test/manifest.yaml"), source).unwrap();
    std::fs::write(dir.join("pipelines/pipeline.yaml"), pipeline).unwrap();
    let mut outputs = Vec::new();
    for json in [true, false] {
        let mut command = Command::new(env!("CARGO_BIN_EXE_runnel-ops"));
        command
            .current_dir(&dir)
            .args(["gc", "--pipeline", "pipelines/pipeline.yaml"])
            .stdin(std::process::Stdio::null());
        if json {
            command.arg("--json");
        }
        outputs.push(command.output().expect("run runnel-ops gc"));
    }
    // Only the two folders of the bundle written above: no database file and no sidecar.
    let mut entries: Vec<String> = std::fs::read_dir(&dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    entries.sort();
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(
        entries,
        ["manifests", "pipelines"],
        "a refused gc must not create a database or sidecar"
    );
    let json_output = &outputs[0];
    assert_eq!(json_output.status.code(), Some(2));
    assert_eq!(
        String::from_utf8_lossy(&json_output.stdout),
        "{\"code\":\"RNL-DESTINATION-OPERATION-UNSUPPORTED\",\"destination_type\":\"duckdb\",\"hint\":\"Select a pipeline whose destination type supports the command; the output names the refused type.\"}\n"
    );
    assert_eq!(
        String::from_utf8_lossy(&json_output.stderr),
        "Operation refused for destination type duckdb: RNL-DESTINATION-OPERATION-UNSUPPORTED\n"
    );
    let text_output = &outputs[1];
    assert_eq!(text_output.status.code(), Some(2));
    assert!(text_output.stdout.is_empty());
    assert_eq!(
        String::from_utf8_lossy(&text_output.stderr),
        "Operation refused for destination type duckdb: RNL-DESTINATION-OPERATION-UNSUPPORTED\n"
    );
}

#[cfg(not(feature = "gcs"))]
#[test]
fn valid_gc_bounds_without_cloud_support_are_refused_before_reading_configuration() {
    let output = gc_json(&[
        "--max-objects",
        "1",
        "--timeout-seconds",
        "1",
        "--min-age-hours",
        "1",
        "--pipeline",
        "missing-gc-pipeline-must-not-be-read.yaml",
    ]);
    assert_eq!(output.status.code(), Some(2));
    assert_eq!(
        String::from_utf8_lossy(&output.stdout),
        "{\"code\":\"RNL-COMMAND-NOT-COMPILED\",\"hint\":\"Use a runnel-ops build with the feature that provides the command enabled.\"}\n"
    );
    assert_eq!(
        String::from_utf8_lossy(&output.stderr),
        "Garbage collection failed: RNL-COMMAND-NOT-COMPILED\n"
    );
}
