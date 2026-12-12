//! `ouzel validate`: the offline check of an enrich connection. The tests run the real `ouzel`
//! binary over a copy of the example project (`ouzel/examples/herbarium-memos`) and read its exit
//! code, its standard output and its standard error.

use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};

use serde_json::Value;

const CONNECTION: &str = "connections/herbarium-memos-enriched.yaml";

/// A copy of the example project that a test may edit.
struct Project {
    dir: PathBuf,
}

fn copy_dir(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).expect("create the directory");
    for entry in std::fs::read_dir(from).expect("read the directory") {
        let entry = entry.expect("directory entry");
        let target = to.join(entry.file_name());
        if entry.path().is_dir() {
            copy_dir(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).expect("copy the file");
        }
    }
}

impl Project {
    fn new(name: &str) -> Self {
        let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("ouzel-validate-{name}"));
        let _ = std::fs::remove_dir_all(&dir);
        let example = Path::new(env!("CARGO_MANIFEST_DIR")).join("../examples/herbarium-memos");
        copy_dir(&example, &dir);
        Self { dir }
    }

    fn read(&self, file: &str) -> String {
        std::fs::read_to_string(self.dir.join(file)).expect("read the fixture")
    }

    fn write(&self, file: &str, text: &str) {
        std::fs::write(self.dir.join(file), text).expect("write the fixture");
    }

    /// Replaces `from` with `to` in the connection document; `from` must be there.
    fn edit(&self, from: &str, to: &str) {
        let text = self.read(CONNECTION);
        assert!(text.contains(from), "the connection has no `{from}`");
        self.write(CONNECTION, &text.replacen(from, to, 1));
    }

    fn ouzel(&self, args: &[&str]) -> Output {
        Command::new(env!("CARGO_BIN_EXE_ouzel"))
            .args(args)
            .arg("--connection")
            .arg(self.dir.join(CONNECTION))
            .env_remove("RUNNEL_CONNECTION_CONFIG_SHA256")
            .env_remove("OUZEL_LOG_LEVEL")
            .current_dir(&self.dir)
            .stdin(Stdio::null())
            .output()
            .expect("run ouzel")
    }

    fn validate_json(&self) -> Output {
        self.ouzel(&["validate", "--json"])
    }
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

fn succeeded(output: &Output) -> Value {
    let stderr = text(&output.stderr);
    assert_eq!(output.status.code(), Some(0), "{stderr}");
    assert_eq!(stderr, "");
    serde_json::from_str(&text(&output.stdout)).expect("a JSON report")
}

/// The diagnostics a failing `--json` run prints on standard error.
fn failure(output: &Output) -> Vec<Value> {
    let stderr = text(&output.stderr);
    assert_eq!(output.status.code(), Some(2), "{stderr}");
    assert_eq!(
        text(&output.stdout),
        "",
        "a failure prints nothing on stdout"
    );
    match serde_json::from_str::<Value>(stderr.trim()).expect("a JSON array") {
        Value::Array(items) => items,
        other => panic!("not an array: {other}"),
    }
}

fn codes(findings: &[Value]) -> Vec<&str> {
    findings
        .iter()
        .map(|finding| finding["code"].as_str().unwrap())
        .collect()
}

#[test]
fn a_drift_policy_is_accepted_in_the_connection_output() {
    let project = Project::new("drift-policy");
    project.edit(
        "output:\n  prefix: ouzel/\n",
        "output:\n  schema_drift: {additive: refuse}\n  prefix: ouzel/\n",
    );
    let report = succeeded(&project.validate_json());
    assert_eq!(report["ouzel"]["stream"], "survey_memos");
}

#[test]
fn a_drift_policy_value_that_is_not_one_is_refused_in_the_connection_output() {
    let project = Project::new("drift-policy-invalid");
    project.edit(
        "output:\n  prefix: ouzel/\n",
        "output:\n  schema_drift: {additive: sometimes}\n  prefix: ouzel/\n",
    );
    let findings = failure(&project.validate_json());
    assert!(
        codes(&findings)
            .iter()
            .any(|code| code.starts_with("RNL-SCHEMA-DRIFT-POLICY")),
        "{findings:?}"
    );
}

#[test]
fn the_example_validates_and_reports_each_operation_digest() {
    let project = Project::new("example");
    let report = succeeded(&project.validate_json());
    assert_eq!(report["ouzel"]["stream"], "survey_memos");
    assert_eq!(report["ouzel"]["model"], "gemini-2.5-flash");
    let outputs = report["ouzel"]["outputs"].as_array().unwrap();
    assert_eq!(outputs.len(), 1);
    assert_eq!(outputs[0]["table"], "memo_enrichment");
    let operations: Vec<(&str, &str, &str)> = outputs[0]["operations"]
        .as_array()
        .unwrap()
        .iter()
        .map(|op| {
            (
                op["name"].as_str().unwrap(),
                op["kind"].as_str().unwrap(),
                op["digest"].as_str().unwrap(),
            )
        })
        .collect();
    // The digests are the engine's golden digests: the prompt file and the taxonomy file are read.
    assert_eq!(
        operations,
        [
            (
                "growth_topic",
                "classification",
                "686267bd52963286c55afcb1281aedc165171491a061abeb685a4bfa5794de87"
            ),
            (
                "sentiment",
                "sentiment",
                "9d0132ef5b8db9e2598944fa298da3ff0c8fa316b9f707cc421766b1818ca7af"
            ),
            (
                "summary",
                "summary",
                "1b307d148a3a4780cadea6c267b84af63ea25bb68ed260c688aa895989356742"
            ),
            (
                "transcript",
                "transcription",
                "83ff2118b7542d2be4349fa98751bd0e474a6f9c524088598bd6922542dcd68e"
            ),
            (
                "visit_reason",
                "classification",
                "c83f20eb0508fd54ce4b7d16dae1a6fbc3832d176b41a20a953afb4d6dc37925"
            ),
        ]
    );
    // A runnel-view input has no columns offline, and the report says so.
    let warnings = report["warnings"].as_array().unwrap();
    assert_eq!(codes(warnings), ["OUZ-INPUT-SCHEMA-UNDECLARED"]);
    // The loader's own report is kept.
    assert_eq!(report["source_type"], "view");
}

#[test]
fn a_valid_connection_prints_a_summary_without_json() {
    let project = Project::new("summary");
    let output = project.ouzel(&["validate"]);
    let stdout = text(&output.stdout);
    assert_eq!(output.status.code(), Some(0), "{}", text(&output.stderr));
    assert!(stdout.contains("Connection is valid"), "{stdout}");
    assert!(
        stdout.contains("Output memo_enrichment: 5 operation(s)"),
        "{stdout}"
    );
    assert!(
        stdout.contains("Warning: OUZ-INPUT-SCHEMA-UNDECLARED"),
        "{stdout}"
    );
}

#[test]
fn describe_prints_the_complete_table_schema_and_skips_the_schema_check() {
    let project = Project::new("describe-schema");
    // A connection whose stream_schemas would fail the check still describes the schema to copy.
    project.edit("      required: [survey_id, memo_id, _ouzel_status, visit_reason_taxonomy_version, growth_topic_taxonomy_version]\n", "      required: [survey_id]\n");
    assert_eq!(project.validate_json().status.code(), Some(2));
    let output = project.ouzel(&["describe", "--json", "--table", "memo_enrichment"]);
    let description = succeeded(&output);
    let schema = &description["stages"][0]["outputs"][0]["schema"];
    assert_eq!(schema["type"], "object");
    assert_eq!(schema["additionalProperties"], false);
    assert_eq!(schema["required"].as_array().unwrap().len(), 5);
    assert!(schema["properties"]["growth_topic_taxonomy_version"].is_object());
    assert!(schema["properties"]["_ouzel_cost_usd"].is_object());
}

#[test]
fn describe_for_an_unknown_table_fails() {
    let project = Project::new("describe-unknown");
    let findings = failure(&project.ouzel(&["describe", "--json", "--table", "nope"]));
    assert_eq!(codes(&findings), ["OUZ-TABLE-UNKNOWN"]);
}

#[test]
fn an_unknown_key_fails_with_its_code_pointer_and_exit_code_2() {
    let project = Project::new("unknown-key");
    project.edit("  model:\n", "  surprise: true\n  model:\n");
    let findings = failure(&project.validate_json());
    assert_eq!(codes(&findings), ["OUZ-UNKNOWN-KEY"]);
    assert_eq!(findings[0]["path"], "/ouzel/surprise");
    assert_eq!(findings[0]["document"], "connection");
}

#[test]
fn a_failure_prints_the_diagnostics_as_text_without_json() {
    let project = Project::new("text");
    project.edit("  model:\n", "  surprise: true\n  model:\n");
    let output = project.ouzel(&["validate"]);
    assert_eq!(output.status.code(), Some(2));
    assert_eq!(text(&output.stdout), "");
    let stderr = text(&output.stderr);
    assert!(stderr.contains("OUZ-UNKNOWN-KEY [connection]"), "{stderr}");
    assert!(stderr.contains("at /ouzel/surprise"), "{stderr}");
}

#[test]
fn a_classification_that_lacks_its_taxonomy_version_column_fails() {
    let project = Project::new("required");
    project.edit(
        "required: [survey_id, memo_id, _ouzel_status, visit_reason_taxonomy_version, growth_topic_taxonomy_version]",
        "required: [survey_id, memo_id, _ouzel_status, growth_topic_taxonomy_version]",
    );
    let findings = failure(&project.validate_json());
    assert_eq!(codes(&findings), ["OUZ-REQUIRED-COLUMN-MISSING"]);
    assert_eq!(
        findings[0]["path"],
        "/output/stream_schemas/memo_enrichment/required"
    );
    assert!(
        findings[0]["detail"]
            .as_str()
            .unwrap()
            .contains("visit_reason_taxonomy_version")
    );
}

#[test]
fn a_connection_without_an_enrich_block_fails_and_names_the_other_tools() {
    let project = Project::new("no-block");
    let before = project.read(CONNECTION);
    let cut = before.find("ouzel:\n").unwrap();
    // Without the block, `output.stream_schemas` has no table to describe either.
    let without = format!(
        "{}output:\n  write_mode: append_deduped\n  schema: {{type: object}}\n",
        &before[..cut]
    );
    project.write(CONNECTION, &without);
    let findings = failure(&project.validate_json());
    assert_eq!(codes(&findings), ["OUZ-BLOCK-REQUIRED"]);
    assert!(
        findings[0]["message"]
            .as_str()
            .unwrap()
            .contains("`runnel run`")
    );
}

/// The block is named `ouzel`: the capability's old name is an ordinary unknown field.
#[test]
fn the_old_spelling_of_the_block_key_is_an_unknown_field() {
    let project = Project::new("old-key");
    project.edit("\nouzel:\n", "\nenrich:\n");
    let findings = failure(&project.validate_json());
    assert!(
        findings
            .iter()
            .any(|finding| finding["code"] == "RNL-DOCUMENT-UNKNOWN-FIELD"
                && finding["path"] == "/enrich"),
        "{findings:?}"
    );
}

#[test]
fn a_connection_with_both_blocks_is_refused_by_the_loader() {
    let project = Project::new("both");
    project.edit(
        "output:\n",
        "sluice:\n  outputs:\n    t:\n      sql: t.sql\n      primary_key: [a]\noutput:\n",
    );
    let findings = failure(&project.validate_json());
    assert!(
        codes(&findings).contains(&"RNL-OUZEL-WITH-SLUICE"),
        "{findings:?}"
    );
}

#[test]
fn a_bad_document_fails_with_the_loader_code() {
    let project = Project::new("bad-document");
    project.edit("api_version: runnel/v1", "api_version: runnel/v9");
    let findings = failure(&project.validate_json());
    assert!(
        codes(&findings).iter().all(|c| c.starts_with("RNL-")),
        "{findings:?}"
    );
}

#[test]
fn a_missing_prompt_file_fails_at_the_operation() {
    let project = Project::new("prompt-missing");
    std::fs::remove_file(project.dir.join("prompts/memo_summary.j2")).unwrap();
    let findings = failure(&project.validate_json());
    assert_eq!(codes(&findings), ["OUZ-PROMPT-FILE-UNREADABLE"]);
    assert_eq!(
        findings[0]["path"],
        "/ouzel/outputs/memo_enrichment/operations/summary/prompt"
    );
}

#[test]
fn a_prompt_that_is_not_a_template_fails() {
    let project = Project::new("prompt-syntax");
    project.write("prompts/memo_summary.j2", "Summarize {{ text ");
    let findings = failure(&project.validate_json());
    assert_eq!(codes(&findings), ["OUZ-PROMPT-FILE-UNREADABLE"]);
}

#[test]
fn a_taxonomy_file_that_is_a_draft_is_refused() {
    let project = Project::new("taxonomy-draft");
    let text = project.read("taxonomies/growth-topic.yaml");
    project.write(
        "taxonomies/growth-topic.yaml",
        &text.replace("status: approved", "status: draft"),
    );
    let findings = failure(&project.validate_json());
    assert_eq!(codes(&findings), ["OUZ-TAXONOMY-DRAFT"]);
    assert_eq!(findings[0]["document"], "taxonomy");
}

#[test]
fn an_invalid_taxonomy_file_fails_with_the_taxonomy_pointer() {
    let project = Project::new("taxonomy-invalid");
    let text = project.read("taxonomies/growth-topic.yaml");
    project.write(
        "taxonomies/growth-topic.yaml",
        &text.replace("id: opening_hours", "id: other"),
    );
    let findings = failure(&project.validate_json());
    assert_eq!(codes(&findings), ["OUZ-LABEL-INVALID"]);
    assert_eq!(findings[0]["document"], "taxonomy");
    assert_eq!(findings[0]["path"], "/labels/1/id");
}

#[test]
fn a_taxonomy_file_that_does_not_exist_yet_is_a_warning() {
    let project = Project::new("taxonomy-missing");
    std::fs::remove_file(project.dir.join("taxonomies/growth-topic.yaml")).unwrap();
    let report = succeeded(&project.validate_json());
    let warnings = report["warnings"].as_array().unwrap();
    assert_eq!(
        codes(warnings),
        [
            "OUZ-INPUT-SCHEMA-UNDECLARED",
            "OUZ-TAXONOMY-NOT-APPROVED-YET"
        ]
    );
}

#[test]
fn validation_takes_no_network_and_no_store() {
    // The example's bucket does not exist and no credentials are set: validate never reaches them.
    let project = Project::new("offline");
    let output = Command::new(env!("CARGO_BIN_EXE_ouzel"))
        .args(["validate", "--json", "--connection"])
        .arg(project.dir.join(CONNECTION))
        .env("GOOGLE_APPLICATION_CREDENTIALS", "/nonexistent")
        .env("HTTPS_PROXY", "http://127.0.0.1:9")
        .env_remove("RUNNEL_CONNECTION_CONFIG_SHA256")
        .stdin(Stdio::null())
        .output()
        .expect("run ouzel");
    succeeded(&output);
}

#[test]
fn an_invalid_log_level_is_refused_with_exit_code_2() {
    let project = Project::new("log-level");
    let output = project.ouzel(&["--log-level", "loud", "validate"]);
    assert_eq!(output.status.code(), Some(2), "{}", text(&output.stderr));
}

#[test]
fn memo_skip_example_with_files_source_validates() {
    let project = Project::new("memo-skip-files");
    let output = Command::new(env!("CARGO_BIN_EXE_ouzel"))
        .args(["validate", "--json", "--connection"])
        .arg(
            project
                .dir
                .join("connections/herbarium-memos-memo-skip.yaml"),
        )
        .env_remove("RUNNEL_CONNECTION_CONFIG_SHA256")
        .env_remove("OUZEL_LOG_LEVEL")
        .current_dir(&project.dir)
        .stdin(Stdio::null())
        .output()
        .expect("run ouzel");
    let report = succeeded(&output);
    assert_eq!(report["source_type"], "files");
    assert!(report.get("warnings").is_none(), "{report}");
}

#[test]
fn the_population_examples_validate_with_their_lists_recency_media_floor_and_run_cap() {
    for (file, adapter, has_list) in [
        ("connections/growth-cause-analysis.yaml", "files", true),
        (
            "connections/pollination-check-analysis.yaml",
            "files",
            false,
        ),
    ] {
        let project = Project::new(&format!("population-{}", file.len()));
        let output = Command::new(env!("CARGO_BIN_EXE_ouzel"))
            .args(["validate", "--json", "--connection"])
            .arg(project.dir.join(file))
            .env_remove("RUNNEL_CONNECTION_CONFIG_SHA256")
            .env_remove("OUZEL_LOG_LEVEL")
            .current_dir(&project.dir)
            .stdin(Stdio::null())
            .output()
            .expect("run ouzel");
        let report = succeeded(&output);
        assert_eq!(report["source_type"], adapter, "{file}: {report}");
        assert!(report.get("warnings").is_none(), "{file}: {report}");
        let text = std::fs::read_to_string(project.dir.join(file)).unwrap();
        assert!(text.contains("recency:"), "{file} sets the recency guard");
        assert!(
            text.contains("min_bytes: 51200"),
            "{file} sets a media floor"
        );
        assert!(
            text.contains("max_calls_per_run: 200"),
            "{file} sets a run cap"
        );
        assert_eq!(text.contains("only:"), has_list, "{file}: population list");
    }
}

// Every stage declares a token total.

#[test]
fn a_stage_without_max_tokens_is_refused_and_the_refusal_names_the_key() {
    let project = Project::new("no-total");
    project.edit(
        "    max_tokens: 50000000\n    period: day\n",
        "    max_output_tokens_per_item: 8192\n",
    );
    let findings = failure(&project.validate_json());
    assert_eq!(codes(&findings), ["OUZ-TOKEN-LIMIT-REQUIRED"]);
    assert_eq!(findings[0]["path"], "/ouzel/budget/max_tokens");
    assert!(
        findings[0]["message"]
            .as_str()
            .unwrap()
            .contains("ouzel.budget.max_tokens"),
        "{findings:?}"
    );
}

#[test]
fn a_stage_without_a_budget_block_is_refused_the_same_way() {
    let project = Project::new("no-budget");
    project.edit(
        "  budget:\n    # The most tokens (input plus output) this stage may use in a day, over all its runs.\n    max_tokens: 50000000\n    period: day\n",
        "",
    );
    assert_eq!(
        codes(&failure(&project.validate_json())),
        ["OUZ-TOKEN-LIMIT-REQUIRED"]
    );
}

#[test]
fn run_and_plan_load_through_the_same_check() {
    let project = Project::new("no-total-run");
    project.edit(
        "    max_tokens: 50000000\n    period: day\n",
        "    max_output_tokens_per_item: 8192\n",
    );
    for command in [["plan", "--json"], ["run", "--json"]] {
        let output = project.ouzel(&command);
        let stderr = text(&output.stderr);
        assert_eq!(output.status.code(), Some(2), "{command:?}: {stderr}");
        assert!(
            stderr.contains("OUZ-TOKEN-LIMIT-REQUIRED"),
            "{command:?}: {stderr}"
        );
    }
}

#[test]
fn the_removed_caps_are_refused_and_say_where_they_went() {
    let project = Project::new("removed-caps");
    project.edit(
        "    max_tokens: 50000000\n    period: day\n",
        "    max_tokens: 50000000\n    max_usd_per_day: 100\n",
    );
    let findings = failure(&project.validate_json());
    assert_eq!(codes(&findings), ["OUZ-UNKNOWN-KEY"]);
    assert_eq!(findings[0]["path"], "/ouzel/budget/max_usd_per_day");
}
