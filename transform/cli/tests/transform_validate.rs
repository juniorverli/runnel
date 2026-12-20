//! `runnel-transform validate`: the offline check of a transform pipeline and its SQL.
//!
//! The binary tests run the real `runnel-transform` over a project on disk and read its exit code, its
//! standard output and its standard error. The in-process tests register counting store openers
//! before `runnel-transform validate` loads anything, and assert that no opener, and so no store, request or
//! lease, is touched.

use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Once};

use runnel_core::execution::ExecutionError;
use runnel_runtime::result::Collect;
use runnel_transform_cli::validate::{self, ValidateArgs};
use serde_json::Value;

/// The source kinds a project can have.
#[derive(Clone, Copy)]
enum Kind {
    /// A `files` source and a complete (closed) declaration of the input stream.
    Files,
    /// A `runnel-view` source.
    View,
    /// A `files` source whose stream declares its `columns`, and a stage whose stream only samples
    /// the input.
    Columns,
}

/// A project on disk whose documents load offline.
struct Project {
    dir: PathBuf,
    kind: Kind,
}

const ORDERS_SQL: &str = "SELECT order_id, lower(customer) AS customer, updated_at FROM orders";

impl Project {
    fn new(name: &str, kind: Kind) -> Self {
        let bundle =
            Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("transform-validate-{name}"));
        let _ = std::fs::remove_dir_all(&bundle);
        // The project directory is the `pipelines` folder of a bundle.
        let dir = bundle.join("pipelines");
        std::fs::create_dir_all(dir.join("transform")).expect("create the project directory");
        let project = Self { dir, kind };
        let source = match kind {
            Kind::Files => {
                "api_version: runnel/v1\nkind: files\nformat: parquet\nstreams:\n  - name: orders\n    path: gs://example-bucket/exports/orders/\n    primary_key: [order_id]\n"
            }
            Kind::Columns => COLUMNS_SOURCE,
            Kind::View => {
                "api_version: runnel/v1\nkind: runnel-view\norigin:\n  pipeline_id: shop-orders\n  bucket: example-bucket\n  format: parquet\nstreams:\n  - name: orders\n"
            }
        };
        project.write("source.yaml", source);
        project.write("pipeline.yaml", &project.doc().text());
        project.write("transform/orders_clean.sql", ORDERS_SQL);
        project.write("destination.yaml", &Self::destination(""));
        project
    }

    /// The Pipeline document of the project's kind: one stage over the stream `orders`.
    fn doc(&self) -> Doc {
        Doc {
            primary_key: "order_id".to_owned(),
            order_by: None,
            input: match self.kind {
                Kind::Columns => OPEN_INPUT,
                Kind::Files => CLOSED_INPUT,
                // The columns of a runnel-view input are never planned, so none are declared.
                Kind::View => "",
            }
            .to_owned(),
            output_extra: String::new(),
            tables: vec![("orders_clean".to_owned(), "orders_clean".to_owned())],
            closed_tables: false,
            declared: String::new(),
        }
    }

    /// The destination document: its type, bucket and format, then `extra` (more configuration).
    fn destination(extra: &str) -> String {
        format!("type: gcs\nbucket: example-bucket\nformat: parquet\n{extra}")
    }

    fn write(&self, file: &str, text: &str) {
        std::fs::write(self.dir.join(file), text).expect("write the fixture");
    }

    fn sql(&self, sql: &str) {
        self.write("transform/orders_clean.sql", sql);
    }

    /// Composes the Pipeline of the bundle from the fixture's `pipeline.yaml`, the values of
    /// `destination.yaml` and the manifest in `source.yaml`, so tests can overwrite any of the
    /// three files freely.
    fn pipeline_file(&self) -> PathBuf {
        use runnel_core::documents::read_document_value;
        use serde_json::json;
        let manifest = self.dir.join("../manifests/shop-orders");
        std::fs::create_dir_all(&manifest).unwrap();
        std::fs::copy(self.dir.join("source.yaml"), manifest.join("manifest.yaml")).unwrap();
        let mut pipeline =
            read_document_value(&self.dir.join("pipeline.yaml"), "pipeline").unwrap();
        let mut settings =
            read_document_value(&self.dir.join("destination.yaml"), "destination").unwrap();
        if let (Some(fields), Some(settings)) = (pipeline.as_object_mut(), settings.as_object_mut())
        {
            fields.insert("api_version".into(), json!("runnel/v1"));
            fields.insert("kind".into(), json!("pipeline"));
            fields.insert("source".into(), json!({"manifest": "shop-orders"}));
            let manifest = settings.remove("type").unwrap_or(Value::Null);
            fields.insert(
                "destination".into(),
                json!({"manifest": manifest, "config": settings}),
            );
        }
        let path = self.dir.join("composed-pipeline.json");
        std::fs::write(&path, serde_json::to_vec(&pipeline).unwrap()).unwrap();
        path
    }

    fn args(&self, json: bool) -> ValidateArgs {
        ValidateArgs {
            pipeline: Some(self.pipeline_file()),
            stage: None,
            json,
        }
    }

    /// `runnel-transform validate --pipeline composed-pipeline.json [--json]`.
    fn validate(&self, json: bool) -> Output {
        let _ = self.pipeline_file();
        let mut args = vec!["validate", "--pipeline", "composed-pipeline.json"];
        if json {
            args.push("--json");
        }
        transform(&args, &self.dir)
    }
}

/// The Pipeline document of a project: one stage `orders-derived` over the stream `orders`.
struct Doc {
    /// The primary key of every output, as the text between the brackets.
    primary_key: String,
    order_by: Option<String>,
    /// The `schema` of the stream `orders`, as the lines of its item of `streams`, or none.
    input: String,
    /// Lines appended to the `output` of the stage.
    output_extra: String,
    /// Each output: its table, and the file under `transform/` that holds its SQL.
    tables: Vec<(String, String)>,
    /// Whether the schema of each output table says it has no column besides its properties.
    closed_tables: bool,
    /// Property lines added to the schema of each output table, so that a primary key column the
    /// SQL does not produce is still a property of the schema the stage declares.
    declared: String,
}

impl Doc {
    fn primary_key(mut self, key: &str) -> Self {
        self.primary_key = key.to_owned();
        self
    }

    fn order_by(mut self, column: &str) -> Self {
        self.order_by = Some(column.to_owned());
        self
    }

    fn input(mut self, schema: &str) -> Self {
        self.input = schema.to_owned();
        self
    }

    fn output(mut self, extra: &str) -> Self {
        self.output_extra = extra.to_owned();
        self
    }

    fn tables(mut self, tables: &[(&str, &str)]) -> Self {
        self.tables = tables
            .iter()
            .map(|(table, file)| ((*table).to_owned(), (*file).to_owned()))
            .collect();
        self
    }

    /// Declares `column` (of the type `kind`) in the schema of each output table.
    fn declared(mut self, column: &str, kind: &str) -> Self {
        self.declared
            .push_str(&format!("            {column}: {{type: {kind}}}\n"));
        self
    }

    fn closed_tables(mut self) -> Self {
        self.closed_tables = true;
        self
    }

    fn text(&self) -> String {
        let closed = if self.closed_tables {
            "          additionalProperties: false\n"
        } else {
            ""
        };
        let order_by = self
            .order_by
            .as_ref()
            .map(|column| format!("        order_by: {column}\n"))
            .unwrap_or_default();
        let outputs: String = self
            .tables
            .iter()
            .map(|(table, file)| {
                format!(
                    "      {table}:\n        sql: transform/{file}.sql\n        primary_key: [{}]\n{order_by}        schema:\n          type: object\n          properties:\n            order_id: {{type: integer}}\n            customer: {{type: string}}\n            updated_at: {{type: string, format: date-time}}\n{declared}{closed}          required: [order_id]\n",
                    self.primary_key,
                    declared = self.declared
                )
            })
            .collect();
        format!(
            "id: orders-derived\nstreams:\n  - name: orders\n    sync_mode: incremental\n{}transform:\n  orders-derived:\n    inputs: [{{stream: orders}}]\n    outputs:\n{outputs}    output:\n      prefix: derived/\n{}",
            self.input, self.output_extra
        )
    }
}

/// The input stream `orders`, declared completely.
const CLOSED_INPUT: &str = "    schema:\n      type: object\n      additionalProperties: false\n      properties:\n        order_id: {type: integer}\n        customer: {type: string}\n        amount: {type: number}\n        updated_at: {type: string, format: date-time}\n      required: [order_id]\n";

/// A `files` source whose stream `orders` declares its columns.
const COLUMNS_SOURCE: &str = "api_version: runnel/v1\nkind: files\nformat: parquet\nstreams:\n  - name: orders\n    path: gs://example-bucket/exports/orders/\n    primary_key: [order_id]\n    columns:\n      - {name: order_id, type: integer, nullable: false}\n      - {name: customer, type: string}\n      - {name: amount, type: number}\n      - {name: updated_at, type: timestamp}\n";

/// The input stream `orders`, declared as a sample of its columns.
const OPEN_INPUT: &str =
    "    schema:\n      type: object\n      properties:\n        order_id: {type: integer}\n";

fn transform(args: &[&str], dir: &Path) -> Output {
    Command::new(env!("CARGO_BIN_EXE_runnel-transform"))
        .args(args)
        .env_remove("RUNNEL_PIPELINE_CONFIG_SHA256")
        .env_remove("RUNNEL_TRANSFORM_LOG_LEVEL")
        .current_dir(dir)
        .stdin(Stdio::null())
        .output()
        .expect("run runnel-transform")
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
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

fn succeeded(output: &Output) -> Value {
    let stderr = text(&output.stderr);
    assert_eq!(output.status.code(), Some(0), "{stderr}");
    assert_eq!(stderr, "");
    serde_json::from_str(&text(&output.stdout)).expect("a JSON report")
}

#[test]
fn a_valid_pipeline_passes_and_its_sql_is_planned_over_the_declared_input() {
    let project = Project::new("valid", Kind::Files);
    let report = succeeded(&project.validate(true));
    assert_eq!(report["selected_streams"], 1);
    assert_eq!(report["source_type"], "files");
    assert_eq!(
        report["transform"]["outputs"],
        serde_json::json!([{
            "table": "orders_clean",
            "sql_check": "plan",
            "columns": ["order_id", "customer", "updated_at"],
        }])
    );
    assert!(report.get("warnings").is_none(), "{report}");
}

#[test]
fn a_drift_policy_is_accepted_in_the_output_of_a_stage() {
    let project = Project::new("drift-policy", Kind::Files);
    project.write(
        "pipeline.yaml",
        &project
            .doc()
            .output("      schema_drift:\n        additive: refuse\n")
            .text(),
    );
    let report = succeeded(&project.validate(true));
    assert_eq!(report["selected_streams"], 1);
}

#[test]
fn a_drift_policy_value_that_is_not_one_is_refused_in_the_output_of_a_stage() {
    let project = Project::new("drift-policy-invalid", Kind::Files);
    project.write(
        "pipeline.yaml",
        &project
            .doc()
            .output("      schema_drift:\n        additive: sometimes\n")
            .text(),
    );
    let findings = failure(&project.validate(true));
    assert!(
        codes(&findings)
            .iter()
            .any(|code| code.starts_with("RNL-SCHEMA-DRIFT-POLICY")),
        "{findings:?}"
    );
}

#[test]
fn a_valid_pipeline_prints_a_summary_without_json() {
    let project = Project::new("valid-text", Kind::Files);
    let output = project.validate(false);
    let stdout = text(&output.stdout);
    assert_eq!(output.status.code(), Some(0), "{}", text(&output.stderr));
    assert!(stdout.starts_with("Pipeline is valid (1 selected stream(s)).\n"));
    assert!(
        stdout.contains("Output orders_clean: SQL planned over the declared input, 3 column(s)."),
        "{stdout}"
    );
}

#[test]
fn the_document_flags_of_transform_run_load_the_documents_with_the_same_diagnostics() {
    let project = Project::new("flags", Kind::Files);
    assert_eq!(project.validate(false).status.code(), Some(0));
    let alone = transform(&["validate", "--pipeline", "pipeline.yaml"], &project.dir);
    let run_alone = transform(&["run", "--pipeline", "pipeline.yaml"], &project.dir);
    assert_eq!(alone.status.code(), Some(2));
    // The event line a refused start also writes is not part of the text diagnostic.
    let run_stderr: String = text(&run_alone.stderr)
        .split_inclusive('\n')
        .filter(|line| !line.contains("\"event\":\"runnel_run_start_failed\""))
        .collect();
    // Under its code the refusal shows the registry action of the code and the `explain` command;
    // the diagnostics follow as `validate` prints them.
    let hint = runnel_core::diagnostic_hint_lines("configuration_invalid").join("\n");
    assert_eq!(
        run_stderr,
        format!("configuration_invalid\n{hint}\n{}", text(&alone.stderr))
    );
}

#[test]
fn bad_sql_syntax_fails_with_its_code_the_output_name_and_exit_code_2() {
    let project = Project::new("syntax", Kind::Files);
    project.sql("SELEC order_id FROM orders");
    let findings = failure(&project.validate(true));
    assert_eq!(codes(&findings), ["RNL-TRANSFORM-SQL-SYNTAX"]);
    let finding = &findings[0];
    assert_eq!(finding["document"], "pipeline");
    assert_eq!(
        finding["path"],
        "/transform/orders-derived/outputs/orders_clean/sql"
    );
    let detail = finding["detail"].as_str().unwrap();
    assert!(detail.starts_with("output `orders_clean`: "), "{detail}");
    assert!(detail.len() <= 512);
}

#[test]
fn a_statement_that_is_not_one_select_fails_as_a_syntax_error() {
    let project = Project::new("not-select", Kind::Files);
    project.sql("DROP TABLE orders");
    assert_eq!(
        codes(&failure(&project.validate(true))),
        ["RNL-TRANSFORM-SQL-SYNTAX"]
    );
}

#[test]
fn an_unknown_column_fails_with_the_plan_code_and_the_engine_message() {
    let project = Project::new("unknown-column", Kind::Files);
    project.sql("SELECT order_id, custmer AS customer, updated_at FROM orders");
    let findings = failure(&project.validate(true));
    assert_eq!(codes(&findings), ["RNL-TRANSFORM-SQL-PLAN"]);
    assert_eq!(
        findings[0]["path"],
        "/transform/orders-derived/outputs/orders_clean/sql"
    );
    let detail = findings[0]["detail"].as_str().unwrap();
    assert!(detail.starts_with("output `orders_clean`: "), "{detail}");
    assert!(detail.contains("custmer"), "{detail}");
    assert!(detail.len() <= 512);
}

#[test]
fn a_type_error_fails_with_the_plan_code() {
    let project = Project::new("type-error", Kind::Files);
    project.sql("SELECT order_id + customer AS order_id, customer, updated_at FROM orders");
    assert_eq!(
        codes(&failure(&project.validate(true))),
        ["RNL-TRANSFORM-SQL-PLAN"]
    );
}

#[test]
fn an_unknown_table_fails_with_the_input_code_in_both_modes() {
    for (name, kind) in [
        ("unknown-table-files", Kind::Files),
        ("unknown-table-view", Kind::View),
    ] {
        let project = Project::new(name, kind);
        project.sql("SELECT order_id FROM order_lines");
        let findings = failure(&project.validate(true));
        assert_eq!(codes(&findings), ["RNL-TRANSFORM-INPUT-INVALID"], "{name}");
        assert!(
            findings[0]["detail"]
                .as_str()
                .unwrap()
                .contains("order_lines"),
            "{name}"
        );
    }
}

#[test]
fn a_primary_key_column_the_sql_does_not_produce_fails_and_lists_the_columns() {
    let project = Project::new("primary-key", Kind::Files);
    project.write(
        "pipeline.yaml",
        &project
            .doc()
            .primary_key("order_id, customer_id")
            .declared("customer_id", "integer")
            .text(),
    );
    let findings = failure(&project.validate(true));
    assert_eq!(
        codes(&findings),
        ["RNL-TRANSFORM-PRIMARY-KEY-NOT-IN-OUTPUT"]
    );
    assert_eq!(
        findings[0]["path"],
        "/transform/orders-derived/outputs/orders_clean/primary_key"
    );
    let detail = findings[0]["detail"].as_str().unwrap();
    assert!(detail.contains("`customer_id`"), "{detail}");
    assert!(
        detail.contains("columns: order_id, customer, updated_at"),
        "{detail}"
    );
}

#[test]
fn an_order_by_column_the_sql_does_not_produce_fails() {
    let project = Project::new("order-missing", Kind::Files);
    project.write(
        "pipeline.yaml",
        &project.doc().order_by("updated_at").text(),
    );
    project.sql("SELECT order_id, customer FROM orders");
    let findings = failure(&project.validate(true));
    assert_eq!(codes(&findings), ["RNL-TRANSFORM-ORDER-NOT-IN-OUTPUT"]);
    assert_eq!(
        findings[0]["path"],
        "/transform/orders-derived/outputs/orders_clean/order_by"
    );
}

#[test]
fn an_order_by_column_that_is_not_an_integer_or_a_timestamp_in_the_sql_fails() {
    let project = Project::new("order-type", Kind::Files);
    project.write(
        "pipeline.yaml",
        &project.doc().order_by("updated_at").text(),
    );
    project.sql("SELECT order_id, customer, CAST(updated_at AS VARCHAR) AS updated_at FROM orders");
    let findings = failure(&project.validate(true));
    assert_eq!(codes(&findings), ["RNL-TRANSFORM-ORDER-TYPE-INVALID"]);
    assert!(
        findings[0]["detail"].as_str().unwrap().contains("Utf8"),
        "{}",
        findings[0]
    );
}

#[test]
fn an_order_by_column_typed_in_the_sql_passes() {
    let project = Project::new("order-ok", Kind::Files);
    project.write(
        "pipeline.yaml",
        &project.doc().order_by("updated_at").text(),
    );
    let report = succeeded(&project.validate(true));
    assert_eq!(report["transform"]["outputs"][0]["sql_check"], "plan");
}

#[test]
fn an_order_by_the_stream_schema_does_not_type_is_refused_as_transform_run_refuses_it() {
    let project = Project::new("order-declared", Kind::Files);
    project.write("pipeline.yaml", &project.doc().order_by("customer").text());
    assert_eq!(
        codes(&failure(&project.validate(true))),
        ["RNL-TRANSFORM-ORDER-INVALID"]
    );
}

#[test]
fn a_pipeline_without_a_transform_block_fails_and_names_runnel_run() {
    let project = Project::new("no-block", Kind::Files);
    project.write(
        "pipeline.yaml",
        "id: orders-derived\nstreams:\n  - name: orders\n    sync_mode: incremental\noutput:\n  write_mode: append\n  schema: {type: object}\n",
    );
    let output = project.validate(true);
    let findings = failure(&output);
    assert_eq!(codes(&findings), ["RNL-TRANSFORM-STAGE-REQUIRED"]);
    assert!(
        findings[0]["message"]
            .as_str()
            .unwrap()
            .contains("`runnel run`")
    );
    // The same diagnostic `runnel-transform run` gives.
    let run = transform(
        &["run", "--pipeline", "composed-pipeline.json"],
        &project.dir,
    );
    assert!(text(&run.stderr).contains("RNL-TRANSFORM-STAGE-REQUIRED"));
}

#[test]
fn a_pipeline_with_an_enrich_block_is_refused_by_validate_and_run() {
    let project = Project::new("enrich", Kind::View);
    project.write(
        "pipeline.yaml",
        "id: orders-enriched\nstreams:\n  - name: orders\n    sync_mode: incremental\nenrich:\n  orders-enriched:\n    input: {stream: orders}\n    model: {provider: vertex, project: p, location: us-central1, name: gemini-2.5-flash}\n    outputs:\n      out:\n        primary_key: [order_id]\n        operations:\n          transcript: {kind: transcription}\n        schema: {type: object}\n",
    );
    let output = project.validate(true);
    let findings = failure(&output);
    assert_eq!(codes(&findings), ["RNL-ENRICH-NOT-IN-RUNNEL"]);
    assert_eq!(findings[0]["path"], "/enrich");
    assert_eq!(findings[0]["document"], "pipeline");
    let run = transform(
        &["run", "--pipeline", "composed-pipeline.json"],
        &project.dir,
    );
    assert_eq!(run.status.code(), Some(2));
    assert!(text(&run.stderr).contains("RNL-ENRICH-NOT-IN-RUNNEL"));
}

#[test]
fn a_bad_document_fails_with_the_loader_code_and_exit_code_2() {
    let project = Project::new("bad-document", Kind::Files);
    project.write(
        "source.yaml",
        "api_version: runnel/v1\nkind: files\nformat: yaml\nstreams: []\n",
    );
    let findings = failure(&project.validate(true));
    assert_eq!(codes(&findings), ["RNL-FILES-FORMAT-UNSUPPORTED"]);
    assert!(findings[0].get("detail").is_none());
}

#[test]
fn a_missing_document_fails_like_runnel_validate() {
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join("transform-validate-empty");
    std::fs::create_dir_all(&dir).unwrap();
    let output = transform(&["validate", "--pipeline", "missing.yaml", "--json"], &dir);
    assert_eq!(output.status.code(), Some(2));
    assert_eq!(text(&output.stdout), "");
    let output = transform(&["validate", "--pipeline", "missing.yaml"], &dir);
    assert_eq!(output.status.code(), Some(2));
    assert!(
        text(&output.stderr).starts_with("RNL-"),
        "{}",
        text(&output.stderr)
    );
    let output = transform(&["validate"], &dir);
    assert_eq!(output.status.code(), Some(2));
    assert!(text(&output.stderr).contains("RNL-CLI-PIPELINE-REQUIRED"));
}

#[test]
fn every_failing_output_is_reported_together() {
    let project = Project::new("several", Kind::Files);
    project.write(
        "pipeline.yaml",
        &project
            .doc()
            .tables(&[
                ("orders_clean", "orders_clean"),
                ("orders_copy", "orders_copy"),
            ])
            .text(),
    );
    project.sql("SELEC 1");
    project.write("transform/orders_copy.sql", "SELECT nothing FROM orders");
    let findings = failure(&project.validate(true));
    assert_eq!(
        codes(&findings),
        ["RNL-TRANSFORM-SQL-SYNTAX", "RNL-TRANSFORM-SQL-PLAN"]
    );
    assert_eq!(
        findings[0]["path"],
        "/transform/orders-derived/outputs/orders_clean/sql"
    );
    assert_eq!(
        findings[1]["path"],
        "/transform/orders-derived/outputs/orders_copy/sql"
    );
}

#[test]
fn a_failure_prints_its_detail_line_without_json() {
    let project = Project::new("human", Kind::Files);
    project.sql("SELECT nothing FROM orders");
    let output = project.validate(false);
    let stderr = text(&output.stderr);
    assert_eq!(output.status.code(), Some(2), "{stderr}");
    assert_eq!(text(&output.stdout), "");
    assert!(
        stderr.starts_with("RNL-TRANSFORM-SQL-PLAN [pipeline] "),
        "{stderr}"
    );
    assert!(stderr.contains(
        " at /transform/orders-derived/outputs/orders_clean/sql\n  output `orders_clean`: "
    ));
}

#[test]
fn a_runnel_view_input_checks_syntax_and_names_only_and_says_so() {
    let project = Project::new("view", Kind::View);
    // An unknown column cannot be found: the origin's columns are known only to a run.
    project.sql("SELECT order_id, nothing AS customer, updated_at FROM orders");
    let report = succeeded(&project.validate(true));
    assert_eq!(report["transform"]["outputs"][0]["sql_check"], "syntax");
    assert!(report["transform"]["outputs"][0].get("columns").is_none());
    let warnings = report["warnings"].as_array().unwrap();
    assert_eq!(warnings.len(), 1);
    assert_eq!(warnings[0]["code"], "RNL-TRANSFORM-INPUT-SCHEMA-UNDECLARED");
    assert_eq!(
        warnings[0]["path"],
        "/transform/orders-derived/outputs/orders_clean/sql"
    );
    assert!(
        warnings[0]["detail"]
            .as_str()
            .unwrap()
            .contains("runnel-view"),
        "{}",
        warnings[0]
    );
    // The syntax is still checked.
    project.sql("SELEC 1");
    assert_eq!(
        codes(&failure(&project.validate(true))),
        ["RNL-TRANSFORM-SQL-SYNTAX"]
    );
}

#[test]
fn a_runnel_view_warning_is_printed_without_json() {
    let project = Project::new("view-text", Kind::View);
    let output = project.validate(false);
    let stdout = text(&output.stdout);
    assert_eq!(output.status.code(), Some(0), "{}", text(&output.stderr));
    assert!(
        stdout.contains("Output orders_clean: SQL checked for syntax and input names only."),
        "{stdout}"
    );
    assert!(
        stdout.contains("Warning: RNL-TRANSFORM-INPUT-SCHEMA-UNDECLARED"),
        "{stdout}"
    );
}

#[test]
fn an_input_declared_as_a_sample_is_not_planned_and_the_warning_says_how_to_plan() {
    let project = Project::new("open-input", Kind::Files);
    project.write("pipeline.yaml", &project.doc().input(OPEN_INPUT).text());
    // `customer` is not in the sample, and the run would read it from the Parquet file.
    let report = succeeded(&project.validate(true));
    assert_eq!(report["transform"]["outputs"][0]["sql_check"], "syntax");
    let detail = report["warnings"][0]["detail"].as_str().unwrap();
    assert!(detail.contains("input stream `orders`"), "{detail}");
    assert!(detail.contains("additionalProperties: false"), "{detail}");
}

#[test]
fn an_input_with_a_column_that_is_not_a_scalar_is_not_planned() {
    let project = Project::new("nested-input", Kind::Files);
    project.write(
        "pipeline.yaml",
        &project
            .doc()
            .input(
                "    schema:\n      type: object\n      additionalProperties: false\n      properties:\n        order_id: {type: integer}\n        lines: {type: array, items: {type: object}}\n",
            )
            .text(),
    );
    let report = succeeded(&project.validate(true));
    assert_eq!(report["transform"]["outputs"][0]["sql_check"], "syntax");
    assert!(
        report["warnings"][0]["detail"]
            .as_str()
            .unwrap()
            .contains("cannot be typed offline"),
        "{report}"
    );
}

#[test]
fn an_output_named_like_the_input_stream_does_not_take_its_table_schema_as_the_input() {
    let project = Project::new("same-name", Kind::Files);
    // The table `orders` is declared completely: were it taken as the input's columns, the SQL
    // would be planned over them.
    project.write(
        "pipeline.yaml",
        &project
            .doc()
            .input("")
            .tables(&[("orders", "orders_clean")])
            .closed_tables()
            .text(),
    );
    let report = succeeded(&project.validate(true));
    assert_eq!(report["transform"]["outputs"][0]["sql_check"], "syntax");
    let detail = report["warnings"][0]["detail"].as_str().unwrap();
    assert!(detail.contains("input stream `orders`"), "{detail}");
}

#[cfg(not(feature = "events"))]
#[test]
fn an_events_block_fails_closed_without_the_events_feature() {
    let project = Project::new("events", Kind::Files);
    project.write(
        "pipeline.yaml",
        &project
            .doc()
            .output(
                "      events:\n        topic: projects/example-project/topics/order-events\n        source: urn:runnel:example-org:pipelines:example-pipeline\n        key: \"{{ record['order_id'] }}\"\n",
            )
            .text(),
    );
    let findings = failure(&project.validate(true));
    assert_eq!(codes(&findings), ["RNL-DESTINATION-EVENTS-NOT-COMPILED"]);
}

#[cfg(feature = "events")]
#[test]
fn an_events_block_that_does_not_validate_fails() {
    let project = Project::new("events-bad", Kind::Files);
    project.write(
        "pipeline.yaml",
        &project
            .doc()
            .output(
                "      events:\n        topic: not-a-topic\n        source: urn:runnel:example-org:pipelines:example-pipeline\n        key: \"{{ record['order_id'] }}\"\n",
            )
            .text(),
    );
    let findings = failure(&project.validate(true));
    assert!(
        codes(&findings).iter().all(|code| code.starts_with("RNL-")),
        "{findings:?}"
    );
}

#[cfg(not(feature = "iceberg-rest"))]
#[test]
fn an_iceberg_table_fails_closed_without_the_iceberg_feature() {
    // Another package of a workspace build can turn the iceberg feature of `runnel-runtime` on, which
    // is what the refusal asks about: then this build accepts the table.
    if runnel_runtime::ICEBERG_COMPILED {
        return;
    }
    let project = Project::new("iceberg", Kind::Files);
    project.write(
        "destination.yaml",
        &Project::destination(
            "table: iceberg\niceberg:\n  catalog:\n    type: biglake\n    uri: https://biglake.googleapis.com/iceberg/v1/restcatalog\n    warehouse: bl://projects/example-project/catalogs/example\n  namespace: derived\n  table: orders_clean\n",
        ),
    );
    let findings = failure(&project.validate(true));
    assert_eq!(codes(&findings), ["RNL-DESTINATION-ICEBERG-NOT-COMPILED"]);
}

#[cfg(feature = "iceberg-rest")]
#[test]
fn an_iceberg_declaration_that_does_not_validate_fails() {
    let project = Project::new("iceberg-bad", Kind::Files);
    project.write(
        "destination.yaml",
        &Project::destination("table: iceberg\niceberg:\n  namespace: derived\n"),
    );
    let findings = failure(&project.validate(true));
    assert!(
        codes(&findings).iter().all(|code| code.starts_with("RNL-")),
        "{findings:?}"
    );
}

/// How many times a store opener ran.
static OPENED: AtomicUsize = AtomicUsize::new(0);

/// Registers store openers that count their calls and fail, before `runnel-transform validate` registers its
/// own: a registration of a family is idempotent and the first wins.
fn counting_openers() {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        runnel_files::register(
            &["gs"],
            Arc::new(|_scheme: &str, _bucket: &str| {
                OPENED.fetch_add(1, Ordering::SeqCst);
                Err(ExecutionError::Configuration)
            }),
        )
        .expect("register the files family");
        runnel_view::register(Arc::new(|_origin: &runnel_view::OriginLocation| {
            OPENED.fetch_add(1, Ordering::SeqCst);
            Err(ExecutionError::Configuration)
        }))
        .expect("register the runnel-view family");
    });
}

#[test]
fn validation_opens_no_store_for_either_source_valid_or_not() {
    counting_openers();
    let before = OPENED.load(Ordering::SeqCst);
    for (name, kind) in [("opens-files", Kind::Files), ("opens-view", Kind::View)] {
        let project = Project::new(name, kind);
        for sql in [ORDERS_SQL, "SELEC 1", "SELECT nothing FROM orders"] {
            project.sql(sql);
            for json in [false, true] {
                let mut console = Collect::default();
                let code = validate::execute(&project.args(json), &mut console);
                let expected = u8::from(sql != ORDERS_SQL) * 2;
                // `SELECT nothing` is found only where the columns are declared.
                let expected = if matches!(kind, Kind::View) && sql.contains("nothing") {
                    0
                } else {
                    expected
                };
                assert_eq!(code, expected, "{name}: {sql}: {}", console.stderr);
            }
        }
    }
    assert_eq!(
        OPENED.load(Ordering::SeqCst),
        before,
        "validate opened a store"
    );
}

#[test]
fn the_check_takes_no_lease_because_it_has_no_control_store_to_take_one_in() {
    // A lease lives in a destination's control store, which `runnel-transform run` opens through its
    // `Stores`. `validate` has no such argument, and a missing bucket proves it reaches none.
    counting_openers();
    let project = Project::new("no-lease", Kind::Files);
    project.write(
        "destination.yaml",
        &Project::destination("").replace("example-bucket", "bucket-that-does-not-exist"),
    );
    let mut console = Collect::default();
    assert_eq!(
        validate::execute(&project.args(true), &mut console),
        0,
        "{}",
        console.stderr
    );
    assert_eq!(console.stderr, "");
}

#[test]
fn the_in_process_json_report_is_the_binary_report() {
    counting_openers();
    let project = Project::new("in-process", Kind::Files);
    let mut console = Collect::default();
    assert_eq!(validate::execute(&project.args(true), &mut console), 0);
    let report: Value = serde_json::from_str(&console.stdout).unwrap();
    let binary = succeeded(&project.validate(true));
    assert_eq!(report, binary);
}

// ---- a files stream that declares its columns ----------------------------------------------------

#[test]
fn a_stage_needs_no_schema_for_its_input_stream() {
    // The input stream is never written, so only the schema of each output table counts.
    let project = Project::new("no-schema", Kind::View);
    project.write("pipeline.yaml", &project.doc().input("").text());
    let report = succeeded(&project.validate(true));
    assert_eq!(report["transform"]["outputs"][0]["table"], "orders_clean");
}

#[test]
fn declared_columns_plan_the_sql_without_a_complete_schema_on_the_stream() {
    // The stream only samples the input, which alone would be a syntax-only check.
    let project = Project::new("columns-valid", Kind::Columns);
    let report = succeeded(&project.validate(true));
    assert_eq!(
        report["transform"]["outputs"],
        serde_json::json!([{
            "table": "orders_clean",
            "sql_check": "plan",
            "columns": ["order_id", "customer", "updated_at"],
        }])
    );
    assert!(report.get("warnings").is_none(), "{report}");
    let text_output = project.validate(false);
    let stdout = text(&text_output.stdout);
    assert!(
        stdout.contains("Output orders_clean: SQL planned over the declared input, 3 column(s)."),
        "{stdout}"
    );
    assert!(
        !stdout.contains("RNL-TRANSFORM-INPUT-SCHEMA-UNDECLARED"),
        "{stdout}"
    );
}

#[test]
fn declared_columns_take_precedence_over_a_complete_schema_on_the_stream() {
    let project = Project::new("columns-precedence", Kind::Columns);
    // The stream's complete declaration has no `customer`; the source's columns do.
    project.write(
        "pipeline.yaml",
        &project
            .doc()
            .input(
                "    schema:\n      type: object\n      additionalProperties: false\n      properties:\n        order_id: {type: integer}\n        updated_at: {type: string, format: date-time}\n",
            )
            .text(),
    );
    let report = succeeded(&project.validate(true));
    assert_eq!(report["transform"]["outputs"][0]["sql_check"], "plan");
    // And a column only the stream declares is not an input column.
    project.write(
        "pipeline.yaml",
        &project
            .doc()
            .input(
                "    schema:\n      type: object\n      additionalProperties: false\n      properties:\n        order_id: {type: integer}\n        customer: {type: string}\n        updated_at: {type: string, format: date-time}\n        extra: {type: string}\n",
            )
            .text(),
    );
    project.sql("SELECT order_id, customer, updated_at, extra FROM orders");
    assert_eq!(
        codes(&failure(&project.validate(true))),
        ["RNL-TRANSFORM-SQL-PLAN"]
    );
}

#[test]
fn an_unknown_input_column_fails_over_declared_columns() {
    let project = Project::new("columns-unknown", Kind::Columns);
    project.sql("SELECT order_id, custmer AS customer, updated_at FROM orders");
    let findings = failure(&project.validate(true));
    assert_eq!(codes(&findings), ["RNL-TRANSFORM-SQL-PLAN"]);
    assert!(findings[0]["detail"].as_str().unwrap().contains("custmer"));
    // A column the objects may hold but the document does not declare is hidden from the SQL.
    project.sql("SELECT order_id, customer, noise AS updated_at FROM orders");
    assert_eq!(
        codes(&failure(&project.validate(true))),
        ["RNL-TRANSFORM-SQL-PLAN"]
    );
}

#[test]
fn a_type_error_over_declared_columns_fails_with_the_plan_code() {
    let project = Project::new("columns-type", Kind::Columns);
    // `amount` is declared a number, `customer` a string.
    project.sql("SELECT order_id + customer AS order_id, customer, updated_at FROM orders");
    assert_eq!(
        codes(&failure(&project.validate(true))),
        ["RNL-TRANSFORM-SQL-PLAN"]
    );
}

#[test]
fn a_primary_key_the_sql_does_not_produce_fails_over_declared_columns() {
    let project = Project::new("columns-primary-key", Kind::Columns);
    project.write(
        "pipeline.yaml",
        &project
            .doc()
            .primary_key("order_id, amount")
            .declared("amount", "number")
            .text(),
    );
    let findings = failure(&project.validate(true));
    assert_eq!(
        codes(&findings),
        ["RNL-TRANSFORM-PRIMARY-KEY-NOT-IN-OUTPUT"]
    );
    let detail = findings[0]["detail"].as_str().unwrap();
    assert!(detail.contains("`amount`"), "{detail}");
    assert!(
        detail.contains("columns: order_id, customer, updated_at"),
        "{detail}"
    );
}

#[test]
fn an_order_by_over_declared_columns_is_checked_for_presence_and_type() {
    let project = Project::new("columns-order", Kind::Columns);
    project.write(
        "pipeline.yaml",
        &project.doc().order_by("updated_at").text(),
    );
    // A declared timestamp in the output is a valid order column.
    let report = succeeded(&project.validate(true));
    assert_eq!(report["transform"]["outputs"][0]["sql_check"], "plan");
    // Not in the output.
    project.sql("SELECT order_id, customer FROM orders");
    assert_eq!(
        codes(&failure(&project.validate(true))),
        ["RNL-TRANSFORM-ORDER-NOT-IN-OUTPUT"]
    );
    // In the output, but a string.
    project.sql("SELECT order_id, customer, CAST(updated_at AS VARCHAR) AS updated_at FROM orders");
    let findings = failure(&project.validate(true));
    assert_eq!(codes(&findings), ["RNL-TRANSFORM-ORDER-TYPE-INVALID"]);
    assert!(findings[0]["detail"].as_str().unwrap().contains("Utf8"));
}

#[test]
fn an_invalid_columns_declaration_is_refused_offline_with_its_code_and_path() {
    let cases = [
        (
            "columns-duplicate",
            "      - {name: order_id, type: integer}\n      - {name: order_id, type: string}\n",
            "RNL-FILES-COLUMN-DUPLICATE",
            "/streams/0/columns/1/name",
        ),
        (
            "columns-empty-name",
            "      - {name: '', type: integer}\n",
            "RNL-FILES-COLUMN-NAME-INVALID",
            "/streams/0/columns/0/name",
        ),
        (
            "columns-unknown-type",
            "      - {name: order_id, type: decimal}\n",
            "RNL-FILES-COLUMN-TYPE-UNKNOWN",
            "/streams/0/columns/0/type",
        ),
        (
            "columns-not-a-list",
            "",
            "RNL-FILES-COLUMNS-INVALID",
            "/streams/0/columns",
        ),
    ];
    for (name, entries, code, path) in cases {
        let project = Project::new(name, Kind::Columns);
        let head = "api_version: runnel/v1\nkind: files\nformat: parquet\nstreams:\n  - name: orders\n    path: gs://example-bucket/exports/orders/\n    primary_key: [order_id]\n    columns:";
        let source = if entries.is_empty() {
            format!("{head} []\n")
        } else {
            format!("{head}\n{entries}")
        };
        project.write("source.yaml", &source);
        let findings = failure(&project.validate(true));
        assert_eq!(codes(&findings), [code], "{name}");
        assert_eq!(findings[0]["document"], "source", "{name}");
        assert_eq!(findings[0]["path"], path, "{name}");
    }
}
