//! Pins the exit code and the exact stdout and stderr of every failure path that
//! stops before any network or cloud call. The rows were read from the binary
//! before `main` returned `ExitCode`; the conversion must not change one byte.
//! Rows assume the default features (`http` and `gcs`).
#![cfg(all(feature = "http", feature = "gcs"))]

#[path = "support/legacy_args.rs"]
mod legacy_args;
#[path = "support/native.rs"]
mod native;
use std::process::{Command, Output, Stdio};

struct Row {
    args: &'static [&'static str],
    code: i32,
    stdout: &'static str,
    stderr: &'static str,
}

fn rows() -> Vec<Row> {
    let rows = vec![
        Row {
            args: &["validate"],
            code: 2,
            stdout: "",
            stderr: "RNL-CLI-PIPELINE-REQUIRED [pipeline] Provide --pipeline.\n",
        },
        Row {
            args: &["validate", "--json"],
            code: 2,
            stdout: "",
            stderr: "[{\"code\":\"RNL-CLI-PIPELINE-REQUIRED\",\"document\":\"pipeline\",\"path\":\"\",\"message\":\"Provide --pipeline.\"}]\n",
        },
        Row {
            args: &["validate", "--pipeline", "missing.yaml"],
            code: 2,
            stdout: "",
            stderr: "RNL-FILE-READ [pipeline] Document file could not be read.\n",
        },
        Row {
            args: &["validate", "--pipeline", "missing.yaml", "--json"],
            code: 2,
            stdout: "",
            stderr: "[{\"code\":\"RNL-FILE-READ\",\"document\":\"pipeline\",\"path\":\"\",\"message\":\"Document file could not be read.\"}]\n",
        },
        Row {
            args: &["manifest", "config-schema", "--source", "missing.yaml"],
            code: 2,
            stdout: "",
            stderr: "RNL-COMMAND-MOVED: manifest config-schema moved to runnel source describe <id>\n",
        },
        Row {
            args: &["discover", "--pipeline", "missing.yaml"],
            code: 2,
            stdout: "",
            stderr: "RNL-FILE-READ [pipeline] Document file could not be read.\n\n",
        },
        Row {
            args: &["dry-run", "--pipeline", "missing.yaml", "--json"],
            code: 2,
            stdout: "",
            stderr: "[{\"code\":\"RNL-FILE-READ\",\"document\":\"pipeline\",\"path\":\"\",\"message\":\"Document file could not be read.\"}]\n",
        },
        Row {
            args: &["check", "--pipeline", "missing.yaml", "--json"],
            code: 2,
            stdout: "",
            stderr: "[{\"code\":\"RNL-FILE-READ\",\"document\":\"pipeline\",\"path\":\"\",\"message\":\"Document file could not be read.\"}]\n",
        },
        Row {
            args: &["read", "--pipeline", "missing.yaml"],
            code: 2,
            stdout: "",
            stderr: "RNL-FILE-READ [pipeline] Document file could not be read.\n\n",
        },
        Row {
            args: &[
                "read",
                "--pipeline",
                "missing.yaml",
                "--state",
                "missing.json",
            ],
            code: 2,
            stdout: "",
            stderr: "Unable to read read-state file.\n",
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
            code: 2,
            stdout: "",
            stderr: "State reset failed: RNL-STATE-RESET-CONFIRMATION-REQUIRED\n",
        },
        Row {
            args: &[
                "state",
                "import",
                "--from",
                "airbyte",
                "--state-file",
                "missing.json",
                "--json",
            ],
            code: 2,
            stdout: "",
            stderr: "State import failed: RNL-STATE-IMPORT-CONFIGURATION-INVALID\n",
        },
        Row {
            args: &["status", "--pipeline", "c.yaml", "--run-id", "r"],
            code: 2,
            stdout: "",
            stderr: "Status unavailable: RNL-STATUS-RUN-ID-INVALID\n",
        },
        Row {
            args: &["status", "--pipeline", "c.yaml", "--run-id", "r", "--json"],
            code: 2,
            stdout: "{\"code\":\"RNL-STATUS-RUN-ID-INVALID\",\"hint\":\"Pass the run id as a UUID, as run prints it.\"}\n",
            stderr: "Status unavailable: RNL-STATUS-RUN-ID-INVALID\n",
        },
        Row {
            args: &["gc", "--min-age-hours", "0", "--json"],
            code: 2,
            stdout: "",
            stderr: "RNL-COMMAND-MOVED: gc moved to runnel-ops\n",
        },
        Row {
            args: &["repartition", "apply", "--plan", "missing.json", "--json"],
            code: 2,
            stdout: "",
            stderr: "RNL-COMMAND-MOVED: repartition moved to runnel-ops\n",
        },
        Row {
            args: &[
                "attachments",
                "inventory",
                "--bucket",
                "bkt",
                "--pipeline-id",
                "c",
                "--stream",
                "s",
                "--pointer-generation",
                "1",
                "--descriptor",
                "missing.json",
                "--format",
                "parquet",
            ],
            code: 2,
            stdout: "",
            stderr: "RNL-COMMAND-MOVED: attachments moved to runnel-ops\n",
        },
        Row {
            args: &[
                "history",
                "audit",
                "--pipeline-id",
                "c",
                "--bucket",
                "b",
                "--json",
            ],
            code: 2,
            stdout: "",
            stderr: "RNL-COMMAND-MOVED: history moved to runnel-ops\n",
        },
        Row {
            args: &["run"],
            code: 2,
            stdout: "",
            stderr: "configuration_invalid\nRNL-CLI-PIPELINE-REQUIRED [pipeline] Provide --pipeline.\n",
        },
        Row {
            args: &["run", "--json"],
            code: 2,
            stdout: "{\"code\":\"configuration_invalid\",\"diagnostics\":[{\"code\":\"RNL-CLI-PIPELINE-REQUIRED\",\"document\":\"pipeline\",\"message\":\"Provide --pipeline.\",\"path\":\"\"}],\"hint\":\"Run runnel validate against the same pipeline and fix the diagnostics.\"}\n",
            stderr: "configuration_invalid\nRNL-CLI-PIPELINE-REQUIRED [pipeline] Provide --pipeline.\n",
        },
        Row {
            args: &["serve"],
            code: 2,
            stdout: "",
            stderr: "runnel serve configuration is invalid\nRNL-CLI-PIPELINE-REQUIRED [pipeline] Provide --pipeline.\n",
        },
        Row {
            args: &["destination", "spec", "--type", "nope"],
            code: 2,
            stdout: "",
            stderr: "RNL-COMMAND-MOVED: destination spec moved to runnel destination describe <id>\n",
        },
        Row {
            args: &["destination", "check", "--pipeline", "missing.yaml"],
            code: 2,
            stdout: "",
            stderr: "RNL-FILE-READ [pipeline] Document file could not be read.\n",
        },
        Row {
            args: &["destination", "check", "--destination", "missing.yaml"],
            code: 2,
            stdout: "",
            stderr: "RNL-COMMAND-MOVED: destination check --destination moved to runnel destination check --pipeline <file>\n",
        },
        Row {
            args: &[
                "destination",
                "check",
                "--pipeline",
                "missing.yaml",
                "--timeout-seconds",
                "0",
            ],
            code: 2,
            stdout: "",
            stderr: "RNL-DESTINATION-CHECK-DEADLINE\n",
        },
        Row {
            args: &[
                "state",
                "reset",
                "--pipeline",
                "c.yaml",
                "--stream-key",
                "",
                "--confirm",
                "",
            ],
            code: 2,
            stdout: "",
            stderr: "State reset failed: RNL-STATE-RESET-SCOPE-INVALID\n",
        },
        Row {
            args: &["read"],
            code: 2,
            stdout: "",
            stderr: "RNL-CLI-PIPELINE-REQUIRED [pipeline] Provide --pipeline.\n\n",
        },
        Row {
            args: &["discover", "--pipeline", "missing.yaml", "--json"],
            code: 2,
            stdout: "",
            stderr: "{\"error\":\"RNL-FILE-READ [pipeline] Document file could not be read.\\n\"}\n",
        },
    ];
    rows
}

/// Rows that start from a valid document trio, so the run or the service gets past every
/// check before the one the row names.
struct InputRow {
    args: &'static [&'static str],
    env: &'static [(&'static str, &'static str)],
    code: i32,
    stdout: &'static str,
    stderr: &'static str,
}

const SOURCE: &str = "type: DeclarativeSource
version: 0.1.0
check: {type: CheckStream, stream_names: [items]}
streams:
  - type: DeclarativeStream
    name: items
    retriever:
      type: SimpleRetriever
      requester:
        type: HttpRequester
        url_base: https://runnel-exit-code-test.invalid/
        path: items
        http_method: GET
        authenticator: {type: NoAuth}
      record_selector:
        type: RecordSelector
        extractor: {type: DpathExtractor, field_path: []}
    schema_loader:
      type: InlineSchemaLoader
      schema: {type: object, properties: {id: {type: integer}}}
";

const PIPELINE: &str = "id: exit-matrix\nstreams:\n  - name: items\n    sync_mode: full_refresh\n";

/// A GCS destination, so the rows need no Cargo feature beyond the default ones.
const DESTINATION: &str =
    "type: gcs\nbucket: example-bucket\nformat: avro\nwrite_mode: append\nschema: {type: object}\n";

const TRIO: [(&str, &str); 3] = [
    ("source.yaml", SOURCE),
    ("pipeline.yaml", PIPELINE),
    ("destination.yaml", DESTINATION),
];

fn input_rows() -> Vec<InputRow> {
    vec![
        InputRow {
            args: &[
                "run",
                "--source",
                "source.yaml",
                "--pipeline",
                "pipeline.yaml",
                "--destination",
                "destination.yaml",
                "--idempotency-key",
                "has a space",
            ],
            env: &[],
            code: 2,
            stdout: "",
            stderr: "RNL-RUN-IDEMPOTENCY-KEY-INVALID\n",
        },
        InputRow {
            args: &[
                "run",
                "--source",
                "source.yaml",
                "--pipeline",
                "pipeline.yaml",
                "--destination",
                "destination.yaml",
                "--idempotency-key",
                "matrix-key",
                "--max-runs",
                "0",
                "--json",
            ],
            env: &[],
            code: 2,
            stdout: "{\"code\":\"RNL-RUN-MAX-RUNS-INVALID\",\"hint\":\"Pass a --max-runs from 1 to 1000.\"}\n",
            stderr: "RNL-RUN-MAX-RUNS-INVALID\n",
        },
        InputRow {
            args: &[
                "run",
                "--source",
                "source.yaml",
                "--pipeline",
                "pipeline.yaml",
                "--destination",
                "destination.yaml",
                "--idempotency-key",
                "matrix-key",
            ],
            // A pin that cannot match the Pipeline document's digest.
            env: &[(
                "RUNNEL_PIPELINE_CONFIG_SHA256",
                "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
            )],
            code: 2,
            stdout: "",
            stderr: "RNL-RUN-PIPELINE-CONFIG-MISMATCH\n",
        },
        InputRow {
            args: &[
                "serve",
                "--source",
                "source.yaml",
                "--pipeline",
                "pipeline.yaml",
                "--destination",
                "destination.yaml",
                "--bind",
                "256.0.0.1",
            ],
            env: &[],
            code: 2,
            stdout: "",
            stderr: "runnel serve could not bind its configured address\n",
        },
    ]
}

/// Runs one row in a fresh directory that holds none of the named inputs.
fn run(index: usize, args: &[&str]) -> Output {
    run_in(&index.to_string(), args, &[], &[])
}

/// Runs one row in a fresh directory named `name` that holds `files`, with `env` set. The
/// Pipeline pin and the source manifest variable are always unset first, so a row never
/// inherits either from the shell.
fn run_in(name: &str, args: &[&str], files: &[(&str, &str)], env: &[(&str, &str)]) -> Output {
    let dir =
        std::env::temp_dir().join(format!("runnel-exit-matrix-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    for (file, contents) in files {
        std::fs::write(dir.join(file), native::native_text(contents)).unwrap();
    }
    let args = legacy_args::expand_in(
        &args
            .iter()
            .map(|argument| (*argument).to_owned())
            .collect::<Vec<_>>(),
        &dir,
    );
    let output = Command::new(env!("CARGO_BIN_EXE_runnel"))
        .args(args)
        .env_remove("RUNNEL_PIPELINE_CONFIG_SHA256")
        .envs(env.iter().copied())
        .current_dir(&dir)
        .stdin(Stdio::null())
        .output()
        .expect("run runnel");
    let _ = std::fs::remove_dir_all(&dir);
    output
}

/// The text `stderr` holds without the `runnel_run_start_failed` event line that follows the text
/// diagnostic of a command that could not start. The rows pin the text byte for byte; the event has
/// its own test.
fn without_start_event(stderr: &str) -> String {
    stderr
        .split_inclusive('\n')
        .filter(|line| {
            !(line.starts_with("{\"") && line.contains("\"event\":\"runnel_run_start_failed\""))
        })
        .collect()
}

/// Records each way the output of one row differs from the row's expectation.
fn compare(
    mismatches: &mut Vec<String>,
    args: &[&str],
    output: &Output,
    code: i32,
    stdout: &str,
    stderr: &str,
) {
    let actual_stdout = String::from_utf8_lossy(&output.stdout);
    let actual_stderr = without_start_event(&String::from_utf8_lossy(&output.stderr));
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
fn every_failure_before_cloud_access_keeps_its_exit_code_and_output() {
    let rows = rows();
    assert!(rows.len() >= 20, "the matrix must keep at least 20 rows");
    let mut mismatches = Vec::new();
    for (index, row) in rows.iter().enumerate() {
        let output = run(index, row.args);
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

/// Rows that read input files of their own. Each runs in a fresh directory that holds `files`.
struct FileRow {
    args: &'static [&'static str],
    files: &'static [(&'static str, &'static str)],
    code: i32,
    stdout: &'static str,
    stderr: &'static str,
}

/// An incremental stream with a `datetime` cursor, so a state file can name a cursor.
const INCREMENTAL_SOURCE: &str = r#"{"type":"DeclarativeSource","version":"7.28.0","check":{"type":"CheckStream","stream_names":["items"]},"streams":[{"type":"DeclarativeStream","name":"items","retriever":{"type":"SimpleRetriever","requester":{"type":"HttpRequester","url":"https://example.invalid/items"},"record_selector":{"type":"RecordSelector","extractor":{"type":"DpathExtractor","field_path":["items"]}}},"schema_loader":{"type":"InlineSchemaLoader","schema":{"type":"object","properties":{"updated_at":{"type":"string","format":"date-time"}}}},"incremental_sync":{"type":"DatetimeBasedCursor","cursor_field":"updated_at","datetime_format":"%Y-%m-%d","cursor_datetime_formats":["%Y-%m-%d","%Y-%m-%dT%H:%M:%SZ"],"start_datetime":{"type":"MinMaxDatetime","datetime":"2020-01-01"},"end_datetime":"{{ today_utc() }}","start_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"start"},"end_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"end"}}}]}"#;

const INCREMENTAL_PIPELINE: &str =
    "id: import-test\nstreams:\n  - name: items\n    sync_mode: incremental\n";

const INCREMENTAL_DESTINATION: &str = "type: gcs
bucket: example-bucket
format: avro
write_mode: append
schema:
  type: object
  properties:
    updated_at: {type: string, format: date-time}
";

const BAD_CURSOR_STATE: &str = r#"{"type":"STREAM","stream":{"stream_descriptor":{"name":"items"},"stream_state":{"updated_at":"not-a-date"}}}"#;

fn file_rows() -> Vec<FileRow> {
    vec![
        FileRow {
            args: &[
                "state",
                "import",
                "--from",
                "airbyte",
                "--source",
                "source.yaml",
                "--pipeline",
                "pipeline.yaml",
                "--destination",
                "destination.yaml",
                "--state-file",
                "missing.json",
            ],
            files: &TRIO,
            code: 2,
            stdout: "",
            stderr: "State import failed: RNL-STATE-IMPORT-INPUT-INVALID\n",
        },
        FileRow {
            args: &[
                "state",
                "import",
                "--from",
                "airbyte",
                "--source",
                "source.yaml",
                "--pipeline",
                "pipeline.yaml",
                "--destination",
                "destination.yaml",
                "--state-file",
                "state.json",
                "--dry-run",
            ],
            files: &[
                ("source.yaml", SOURCE),
                ("pipeline.yaml", PIPELINE),
                ("destination.yaml", DESTINATION),
                ("state.json", "{"),
            ],
            code: 2,
            stdout: "",
            stderr: "State import failed: RNL-STATE-IMPORT-INPUT-INVALID\n",
        },
        FileRow {
            args: &[
                "state",
                "import",
                "--from",
                "airbyte",
                "--source",
                "source.yaml",
                "--pipeline",
                "pipeline.yaml",
                "--destination",
                "destination.yaml",
                "--state-file",
                "state.json",
                "--dry-run",
            ],
            files: &[
                ("source.yaml", SOURCE),
                ("pipeline.yaml", PIPELINE),
                ("destination.yaml", DESTINATION),
                ("state.json", "[]"),
            ],
            code: 2,
            stdout: "",
            stderr: "State import failed: RNL-STATE-IMPORT-EQUIVALENCE-FAILED\n",
        },
        FileRow {
            args: &[
                "state",
                "import",
                "--from",
                "airbyte",
                "--source",
                "source.yaml",
                "--pipeline",
                "pipeline.yaml",
                "--destination",
                "destination.yaml",
                "--state-file",
                "state.json",
                "--dry-run",
            ],
            files: &[
                ("source.yaml", SOURCE),
                ("pipeline.yaml", PIPELINE),
                ("destination.yaml", DESTINATION),
                ("state.json", "{}"),
            ],
            code: 2,
            stdout: "",
            stderr: "State import failed: RNL-STATE-IMPORT-FORMAT-UNSUPPORTED\n",
        },
        FileRow {
            args: &[
                "state",
                "import",
                "--from",
                "airbyte",
                "--source",
                "source.yaml",
                "--pipeline",
                "pipeline.yaml",
                "--destination",
                "destination.yaml",
                "--state-file",
                "state.json",
                "--dry-run",
            ],
            files: &[
                ("source.yaml", INCREMENTAL_SOURCE),
                ("pipeline.yaml", INCREMENTAL_PIPELINE),
                ("destination.yaml", INCREMENTAL_DESTINATION),
                ("state.json", BAD_CURSOR_STATE),
            ],
            code: 2,
            stdout: "",
            stderr: "State import failed: RNL-STATE-IMPORT-CURSOR-INVALID\n",
        },
        FileRow {
            args: &[
                "dry-run",
                "--source",
                "source.yaml",
                "--pipeline",
                "pipeline.yaml",
                "--destination",
                "destination.yaml",
                "--sample-pages",
                "0",
            ],
            files: &TRIO,
            code: 2,
            stdout: "",
            stderr: "RNL-RUN-BUDGET\n",
        },
        FileRow {
            args: &[
                "dry-run",
                "--source",
                "source.yaml",
                "--pipeline",
                "pipeline.yaml",
                "--destination",
                "destination.yaml",
                "--sample-pages",
                "0",
                "--json",
            ],
            files: &TRIO,
            code: 2,
            stdout: "",
            stderr: "{\"code\":\"RNL-RUN-BUDGET\",\"message\":\"RNL-RUN-BUDGET\"}\n",
        },
    ]
}

#[test]
fn a_command_that_reads_its_own_input_files_keeps_its_exit_code_and_output() {
    let mut mismatches = Vec::new();
    for (index, row) in file_rows().iter().enumerate() {
        let output = run_in(&format!("file-{index}"), row.args, row.files, &[]);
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
fn a_valid_trio_that_fails_a_later_check_keeps_its_exit_code_and_output() {
    let mut mismatches = Vec::new();
    for (index, row) in input_rows().iter().enumerate() {
        let output = run_in(&format!("input-{index}"), row.args, &TRIO, row.env);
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

/// Codes the rows print that the registry does not hold. It is empty and stays empty: a code is
/// registered before a row prints it. An entry that is registered, or that no row prints, fails
/// the test below.
const PRINTED_BUT_UNREGISTERED: &[&str] = &[];

fn code_shaped(word: &str) -> bool {
    let snake = word.contains('_')
        && word
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_');
    let upper = word.starts_with("RNL-")
        && word
            .bytes()
            .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'-');
    snake || upper
}

/// The codes one expected output prints: the value of every JSON `code` member, every `RNL-`
/// word, and the word that ends a line or is a whole line when it has the form of a code.
fn printed_codes(text: &str) -> Vec<String> {
    let mut codes = Vec::new();
    for part in text.split("\"code\":\"").skip(1) {
        codes.extend(part.split('"').next().map(str::to_owned));
    }
    for line in text.lines() {
        let words = line.split(|c: char| !(c.is_ascii_alphanumeric() || c == '_' || c == '-'));
        for word in words.clone().filter(|word| word.starts_with("RNL-")) {
            codes.push(word.to_owned());
        }
        if !line.starts_with(['{', '[']) {
            let mut words = words;
            codes.extend(
                words
                    .next_back()
                    .filter(|word| code_shaped(word))
                    .map(str::to_owned),
            );
        }
    }
    codes
}

/// Every code a failure path prints is one `runnel explain` knows. The rows above pin what is
/// printed; this pins that each printed code has a row in the registry.
#[test]
fn every_code_the_rows_print_is_registered() {
    let mut outputs: Vec<&str> = Vec::new();
    for row in rows() {
        outputs.extend([row.stdout, row.stderr]);
    }
    for row in input_rows() {
        outputs.extend([row.stdout, row.stderr]);
    }
    for row in file_rows() {
        outputs.extend([row.stdout, row.stderr]);
    }
    let printed: std::collections::BTreeSet<String> = outputs
        .iter()
        .flat_map(|text| printed_codes(text))
        .collect();
    assert!(
        printed.len() > 10,
        "the scan found too few codes: {printed:?}"
    );
    let unregistered: Vec<&String> = printed
        .iter()
        .filter(|code| code_shaped(code))
        .filter(|code| runnel_core::diagnostic_registry::lookup(code).is_none())
        .filter(|code| !PRINTED_BUT_UNREGISTERED.contains(&code.as_str()))
        .collect();
    assert!(
        unregistered.is_empty(),
        "codes printed but not in runnel/core/registry: {unregistered:?}"
    );
    let stale: Vec<&&str> = PRINTED_BUT_UNREGISTERED
        .iter()
        .filter(|code| {
            !printed.contains(**code) || runnel_core::diagnostic_registry::lookup(code).is_some()
        })
        .collect();
    assert!(
        stale.is_empty(),
        "PRINTED_BUT_UNREGISTERED is stale: {stale:?}"
    );
}
