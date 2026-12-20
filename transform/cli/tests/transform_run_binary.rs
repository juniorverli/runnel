//! `runnel-transform run` through the binary, for every failure that stops before any cloud access: the exit
//! codes and the output of the rows of `runnel/cli/tests/exit_code_matrix.rs` that apply to a
//! transform pipeline, and the refusals that belong to `runnel-transform run` (a pipeline without a block,
//! and an `events` block when compiled without `events`). The run itself is in `transform_run.rs`,
//! in process, over in-memory stores.

use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};

const PIN: &str = "RUNNEL_PIPELINE_CONFIG_SHA256";

/// A project whose pipeline holds a valid `transform` block on a `runnel-view` source, with a GCS
/// destination that declares the output table. Every document loads offline.
struct Project {
    dir: PathBuf,
}

impl Project {
    fn new(name: &str) -> Self {
        let bundle = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("transform-run-{name}"));
        let _ = std::fs::remove_dir_all(&bundle);
        let dir = bundle.join("pipelines");
        std::fs::create_dir_all(dir.join("transform")).expect("create the project directory");
        std::fs::create_dir_all(bundle.join("manifests/origin"))
            .expect("create the manifest directory");
        let project = Self { dir };
        for (file, text) in [
            (
                "../manifests/origin/manifest.yaml",
                "api_version: runnel/v1\nkind: runnel-view\norigin:\n  pipeline_id: herbarium-memos\n  bucket: raw-bucket\n  format: parquet\nstreams:\n  - name: surveys\n",
            ),
            (
                "transform/survey_readings.sql",
                "SELECT 'a' AS reading_id FROM surveys",
            ),
        ] {
            project.write(file, text);
        }
        project.write("pipeline.yaml", &Self::pipeline("", ""));
        project
    }

    /// The Pipeline document; `destination_extra` is appended to the configuration of its
    /// `destination` block and `output_extra` to the `output` of its stage, both indented.
    fn pipeline(destination_extra: &str, output_extra: &str) -> String {
        format!(
            "api_version: runnel/v1\nkind: pipeline\nid: derived-surveys\nsource:\n  manifest: origin\ndestination:\n  manifest: gcs\n  config:\n    bucket: example-bucket\n    format: parquet\n{destination_extra}streams:\n  - name: surveys\n    sync_mode: incremental\ntransform:\n  derived-surveys:\n    inputs: [{{stream: surveys}}]\n    outputs:\n      survey_readings:\n        sql: transform/survey_readings.sql\n        primary_key: [reading_id]\n        schema:\n          type: object\n          properties:\n            reading_id: {{type: string}}\n          required: [reading_id]\n    output:\n      prefix: derived/\n{output_extra}"
        )
    }

    fn write(&self, file: &str, text: &str) {
        std::fs::write(self.dir.join(file), text).expect("write the fixture");
    }

    fn project_file(&self) -> PathBuf {
        self.dir.join("pipeline.yaml")
    }
}

fn transform(args: &[&str], env: &[(&str, &str)], dir: &Path) -> Output {
    Command::new(env!("CARGO_BIN_EXE_runnel-transform"))
        .args(args)
        .env_remove(PIN)
        .env_remove("RUNNEL_TRANSFORM_LOG_LEVEL")
        .envs(env.iter().copied())
        .current_dir(dir)
        .stdin(Stdio::null())
        .output()
        .expect("run runnel-transform")
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

/// The text `stderr` holds without the `runnel_run_start_failed` event line that follows the text
/// diagnostic of a command that could not start. These rows pin the text diagnostic byte for byte;
/// the event has its own test.
fn without_start_event(stderr: &str) -> String {
    stderr
        .split_inclusive('\n')
        .filter(|line| {
            !(line.starts_with("{\"") && line.contains("\"event\":\"runnel_run_start_failed\""))
        })
        .collect()
}

/// An empty directory to run in, for the rows that name files that do not exist.
fn empty_dir(name: &str) -> PathBuf {
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("transform-run-empty-{name}"));
    std::fs::create_dir_all(&dir).expect("create the directory");
    dir
}

#[test]
fn a_run_without_inputs_refuses_with_the_input_selection_code_and_exit_code_2() {
    let dir = empty_dir("selection");
    // The rows of the `runnel run` matrix, byte for byte.
    let output = transform(&["run"], &[], &dir);
    assert_eq!(output.status.code(), Some(2));
    assert_eq!(text(&output.stdout), "");
    assert_eq!(
        without_start_event(&text(&output.stderr)),
        "configuration_invalid\nAction: Run runnel validate against the same pipeline and fix the diagnostics.\nRun `runnel explain configuration_invalid` for what this code means.\nRNL-CLI-PIPELINE-REQUIRED [pipeline] Provide --pipeline.\n  Action: Add --pipeline <file> with the path of the Pipeline document.\nRun `runnel explain RNL-CLI-PIPELINE-REQUIRED` for what this code means.\n"
    );
    // A failed `--json` run prints its error document on stdout and the code as text on stderr.
    let output = transform(&["run", "--json"], &[], &dir);
    assert_eq!(output.status.code(), Some(2));
    assert_eq!(
        text(&output.stdout),
        "{\"code\":\"configuration_invalid\",\"diagnostics\":[{\"code\":\"RNL-CLI-PIPELINE-REQUIRED\",\"document\":\"pipeline\",\"hint\":\"Add --pipeline <file> with the path of the Pipeline document.\",\"message\":\"Provide --pipeline.\",\"path\":\"\"}],\"hint\":\"Run runnel validate against the same pipeline and fix the diagnostics.\",\"retry_class\":\"input\",\"retryable\":false}\n"
    );
    assert_eq!(
        without_start_event(&text(&output.stderr)),
        "configuration_invalid\nAction: Run runnel validate against the same pipeline and fix the diagnostics.\nRun `runnel explain configuration_invalid` for what this code means.\nRNL-CLI-PIPELINE-REQUIRED [pipeline] Provide --pipeline.\n  Action: Add --pipeline <file> with the path of the Pipeline document.\nRun `runnel explain RNL-CLI-PIPELINE-REQUIRED` for what this code means.\n"
    );
}

#[test]
fn a_missing_document_refuses_with_the_file_read_code_and_exit_code_2() {
    let dir = empty_dir("missing");
    let output = transform(&["run", "--pipeline", "missing.yaml"], &[], &dir);
    assert_eq!(output.status.code(), Some(2));
    assert_eq!(text(&output.stdout), "");
    assert_eq!(
        without_start_event(&text(&output.stderr)),
        "configuration_invalid\nAction: Run runnel validate against the same pipeline and fix the diagnostics.\nRun `runnel explain configuration_invalid` for what this code means.\nRNL-FILE-READ [pipeline] Document file could not be read.\n  Action: Check that the file exists, that the path is right and that this process may read it.\nRun `runnel explain RNL-FILE-READ` for what this code means.\n"
    );
}

#[test]
fn an_invalid_idempotency_key_max_runs_deadline_and_a_wrong_pin_stop_the_run_with_exit_code_2() {
    let project = Project::new("start");
    let file = project.project_file();
    let file = file.to_str().unwrap();
    for (args, env, stdout, stderr) in [
        (
            vec![
                "run",
                "--pipeline",
                file,
                "--idempotency-key",
                "has a space",
            ],
            vec![],
            "",
            "RNL-RUN-IDEMPOTENCY-KEY-INVALID\nAction: Pass a key in that form, or leave it out to have one generated.\nRun `runnel explain RNL-RUN-IDEMPOTENCY-KEY-INVALID` for what this code means.\n",
        ),
        (
            vec![
                "run",
                "--pipeline",
                file,
                "--idempotency-key",
                "matrix-key",
                "--max-runs",
                "0",
                "--json",
            ],
            vec![],
            "{\"code\":\"RNL-RUN-MAX-RUNS-INVALID\",\"hint\":\"Pass a --max-runs from 1 to 1000.\",\"retry_class\":\"unknown\",\"retryable\":true}\n",
            "RNL-RUN-MAX-RUNS-INVALID\nAction: Pass a --max-runs from 1 to 1000.\nRun `runnel explain RNL-RUN-MAX-RUNS-INVALID` for what this code means.\n",
        ),
        (
            vec!["run", "--pipeline", file, "--idempotency-key", "matrix-key"],
            // A pin that cannot match the Pipeline document's digest.
            vec![(
                PIN,
                "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
            )],
            "",
            "RNL-RUN-PIPELINE-CONFIG-MISMATCH\nAction: Deploy the Pipeline document the pin names, or set the pin to the SHA-256 that validate prints for the document.\nRun `runnel explain RNL-RUN-PIPELINE-CONFIG-MISMATCH` for what this code means.\n",
        ),
    ] {
        let output = transform(&args, &env, &project.dir);
        assert_eq!(
            output.status.code(),
            Some(2),
            "{args:?}: {}",
            text(&output.stderr)
        );
        assert_eq!(text(&output.stdout), stdout, "{args:?}");
        assert_eq!(
            without_start_event(&text(&output.stderr)),
            stderr,
            "{args:?}"
        );
    }
}

/// A plain Runnel pipeline: a declarative source, a GCS destination, no `transform` block.
const PLAIN_SOURCE: &str = "api_version: runnel/v1
kind: manifest
id: plain-source
version: 0.1.0
config_schema: {type: object, additionalProperties: false, properties: {}}
base_url: https://transform-run-test.invalid/
auth: {type: none}
check: {stream_names: [items]}
streams:
  - name: items
    path: items
    method: GET
    records_path: []
    schema: {type: object, properties: {id: {type: integer}}}
";

#[test]
fn a_pipeline_without_a_transform_block_is_refused_and_names_runnel_run() {
    let bundle = empty_dir("no-block");
    let dir = bundle.join("pipelines");
    std::fs::create_dir_all(&dir).expect("create the pipelines directory");
    std::fs::create_dir_all(bundle.join("manifests/plain")).expect("create the manifest directory");
    for (file, text) in [
        ("../manifests/plain/manifest.yaml", PLAIN_SOURCE),
        (
            "pipeline.yaml",
            "api_version: runnel/v1\nkind: pipeline\nid: plain\nsource:\n  manifest: plain\ndestination:\n  manifest: gcs\n  config:\n    bucket: example-bucket\n    format: avro\nstreams:\n  - name: items\n    sync_mode: full_refresh\noutput:\n  write_mode: append\n  schema: {type: object}\n",
        ),
    ] {
        std::fs::write(dir.join(file), text).expect("write the fixture");
    }
    let output = transform(&["run", "--pipeline", "pipeline.yaml"], &[], &dir);
    let stderr = text(&output.stderr);
    assert_eq!(output.status.code(), Some(2), "{stderr}");
    assert_eq!(text(&output.stdout), "");
    assert!(stderr.starts_with("configuration_invalid\n"), "{stderr}");
    assert!(stderr.contains("RNL-TRANSFORM-STAGE-REQUIRED"), "{stderr}");
    assert!(stderr.contains("`runnel run`"), "{stderr}");
}

#[test]
fn a_missing_sql_file_is_refused_before_any_cloud_access() {
    let project = Project::new("no-sql");
    std::fs::remove_file(project.dir.join("transform/survey_readings.sql")).unwrap();
    let file = project.project_file();
    let output = transform(
        &["run", "--pipeline", file.to_str().unwrap()],
        &[],
        &project.dir,
    );
    let stderr = text(&output.stderr);
    assert_eq!(output.status.code(), Some(2), "{stderr}");
    assert!(stderr.contains("RNL-TRANSFORM-SQL-UNREADABLE"), "{stderr}");
}

#[test]
fn domain_events_on_the_destination_fail_closed_without_the_events_feature() {
    if runnel_runtime::EVENTS_COMPILED {
        return;
    }
    let project = Project::new("events");
    project.write(
        "pipeline.yaml",
        &Project::pipeline(
            "",
            "      events:\n        topic: projects/example-project/topics/survey-events\n        source: urn:runnel:example-org:pipelines:example-pipeline\n        key: \"{{ record['reading_id'] }}\"\n",
        ),
    );
    let file = project.project_file();
    let output = transform(
        &["run", "--pipeline", file.to_str().unwrap(), "--json"],
        &[],
        &project.dir,
    );
    let stderr = text(&output.stderr);
    assert_eq!(output.status.code(), Some(2), "{stderr}");
    let stdout = text(&output.stdout);
    let failure: serde_json::Value = serde_json::from_str(stdout.trim()).expect("a JSON failure");
    assert_eq!(failure["code"], "configuration_invalid", "{stdout}");
    assert_eq!(
        failure["diagnostics"][0]["code"], "RNL-DESTINATION-EVENTS-NOT-COMPILED",
        "{stdout}"
    );
}

#[test]
fn iceberg_table_on_the_destination_fails_closed_without_the_iceberg_feature() {
    if runnel_runtime::ICEBERG_COMPILED {
        return;
    }
    let project = Project::new("iceberg");
    project.write(
        "pipeline.yaml",
        &Project::pipeline(
            "    table: iceberg\n    iceberg:\n      catalog:\n        type: biglake\n        uri: https://biglake.googleapis.com/iceberg/v1/restcatalog\n        warehouse: bl://projects/example-project/catalogs/example\n      namespace: derived\n      table: survey_readings\n",
            "",
        ),
    );
    let file = project.project_file();
    let output = transform(
        &["run", "--pipeline", file.to_str().unwrap(), "--json"],
        &[],
        &project.dir,
    );
    let stderr = text(&output.stderr);
    assert_eq!(output.status.code(), Some(2), "{stderr}");
    let stdout = text(&output.stdout);
    let failure: serde_json::Value = serde_json::from_str(stdout.trim()).expect("a JSON failure");
    assert_eq!(failure["code"], "configuration_invalid", "{stdout}");
    assert_eq!(
        failure["diagnostics"][0]["code"], "RNL-DESTINATION-ICEBERG-NOT-COMPILED",
        "{stdout}"
    );
}

#[test]
fn an_unknown_log_level_refuses_the_command_with_exit_code_2() {
    let dir = empty_dir("log-level");
    let output = transform(&["--log-level", "loud", "run"], &[], &dir);
    assert_eq!(output.status.code(), Some(2));
    assert_eq!(text(&output.stderr), "RNL-LOG-LEVEL-INVALID\n");
    let output = transform(&["run"], &[("RUNNEL_TRANSFORM_LOG_LEVEL", "loud")], &dir);
    assert_eq!(output.status.code(), Some(2));
    assert_eq!(text(&output.stderr), "RNL-LOG-LEVEL-INVALID\n");
}

#[test]
fn unusable_memory_options_exit_2_naming_the_setting_to_change() {
    let project = Project::new("resources-invalid");
    let file = project.project_file();
    let output = transform(
        &[
            "run",
            "--pipeline",
            file.to_str().unwrap(),
            "--memory-limit-bytes",
            "33554432",
        ],
        &[],
        &project.dir,
    );
    let stderr = text(&output.stderr);
    assert_eq!(output.status.code(), Some(2), "{stderr}");
    assert!(stderr.contains("resources_invalid"), "{stderr}");
    assert!(
        stderr.contains("raise --memory-limit-bytes to at least 75497472"),
        "{stderr}"
    );
    let output = transform(
        &[
            "run",
            "--pipeline",
            file.to_str().unwrap(),
            "--memory-limit-bytes",
            "33554432",
            "--json",
        ],
        &[],
        &project.dir,
    );
    assert_eq!(output.status.code(), Some(2));
    let failure: serde_json::Value =
        serde_json::from_str(text(&output.stdout).trim()).expect("JSON failure");
    assert_eq!(failure["code"], "resources_invalid", "{failure}");
    assert!(
        failure["message"]
            .as_str()
            .unwrap()
            .contains("raise --memory-limit-bytes to at least 75497472"),
        "{failure}"
    );
}

#[test]
fn transform_run_help_describes_memory_flag_without_removed_limit_flags_or_runnel_commands() {
    let dir = empty_dir("help-neutral");
    let output = transform(&["run", "--help"], &[], &dir);
    assert_eq!(output.status.code(), Some(0));
    let help = text(&output.stdout);
    assert!(!help.contains("--deadline-seconds"), "{help}");
    assert!(!help.contains("--max-records"), "{help}");
    assert!(!help.contains("--max-total-bytes"), "{help}");
    assert!(help.contains("--memory-limit-bytes"), "{help}");
    assert!(help.contains("several runs at once"), "{help}");
    assert!(
        !help.contains("the other commands") && !help.contains("serve"),
        "shared flag help must stay neutral across tools: {help}"
    );
}

#[test]
fn a_command_that_cannot_start_also_writes_one_error_event_with_its_class() {
    let dir = empty_dir("start-event");
    let output = transform(&["run"], &[], &dir);
    assert_eq!(output.status.code(), Some(2));
    let stderr = text(&output.stderr);
    let events: Vec<serde_json::Value> = stderr
        .lines()
        .filter_map(|line| serde_json::from_str(line).ok())
        .filter(|event: &serde_json::Value| event["event"] == "runnel_run_start_failed")
        .collect();
    assert_eq!(events.len(), 1, "{stderr}");
    let event = &events[0];
    assert_eq!(event["severity"], "ERROR", "{event}");
    assert_eq!(event["error_code"], "configuration_invalid", "{event}");
    assert_eq!(event["reason"], "validation", "{event}");
    assert_eq!(event["component"], "run", "{event}");
    assert_eq!(event["step"], "start", "{event}");
    assert_eq!(event["exit_code"], 2, "{event}");
    // The text diagnostic comes first and is unchanged.
    assert!(stderr.starts_with("configuration_invalid\n"), "{stderr}");
}
