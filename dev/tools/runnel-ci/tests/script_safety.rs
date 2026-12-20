#![cfg(feature = "test-fixtures")]
mod common;
use common::*;
use serde_json::{Value, json};
use std::{
    fs,
    os::unix::fs::{PermissionsExt, symlink},
    path::Path,
    process::{Command, Output},
};
const DISPOSABLE: &str = r#"{"labels":{"runnel-smoke":"disposable"}}"#;
const UNLABELLED: &str = r#"{"labels":{}}"#;
const TARGET: &str = "smoke_0123456789ab_abc";
const BQ_LABEL: &str = "f8613153db9e1636841cd5bd97a6694a";
const IAM_LABEL: &str = "353811963e098976770c99793803880c";
/// The source checks of the PostgreSQL script. `--local-podman` does not run them: they use fixed
/// credentials.
const POSTGRES_SOURCE_RUNS: usize = 6;
/// The cargo runs of the PostgreSQL script: the six source checks, the 37 destination checks of
/// the adapter, the 2 end-to-end checks of the binary and the 2 stage checks (a Transform and an
/// Enrich stage writing a table), each one exact ignored test. The logical-replication check runs
/// only when `RUNNEL_TEST_PG_CDC_PORT` names a second server, which these tests do not set.
const POSTGRES_CARGO_RUNS: usize = POSTGRES_SOURCE_RUNS + 37 + 2 + 2;
/// The cargo runs of the MySQL script: 6 adapter checks (the two source tests included), 39
/// destination checks, the 2 end-to-end checks of the binary and the 3 operator checks (`serve`,
/// `status`, `history`), each one exact ignored test.
const MYSQL_CARGO_RUNS: usize = 6 + 39 + 2 + 3;
struct Fixture {
    temp: Temp,
    kind: String,
}
impl Fixture {
    fn new(kind: &str) -> Self {
        let f = Self {
            temp: Temp::new(),
            kind: kind.into(),
        };
        fs::create_dir(f.temp.0.join("bin")).unwrap();
        for name in if kind == "postgres" || kind == "mysql" || kind == "features" {
            vec!["docker", "podman", "cargo", "nc", "sleep", "uname"]
        } else {
            vec!["gcloud", "bq", "runnel"]
        } {
            symlink(
                env!("CARGO_BIN_EXE_runnel-ci-fixture"),
                f.temp.0.join("bin").join(name),
            )
            .unwrap();
        }
        fs::write(f.temp.0.join("calls"), "").unwrap();
        f.tables(vec![
            table(TARGET, None),
            table("smoke_ffffffffffff_abc", None),
            table("production_table", None),
        ]);
        f
    }
    fn tables(&self, v: Vec<Value>) {
        fs::write(self.temp.0.join("tables.json"), json!(v).to_string()).unwrap();
    }
    fn command(&self, script: &str) -> Command {
        let mut c = Command::new(Path::new(ROOT).join("dev/scripts").join(script));
        c.env_clear()
            .env(
                "PATH",
                format!(
                    "{}:{}",
                    self.temp.0.join("bin").display(),
                    std::env::var("PATH").unwrap()
                ),
            )
            .env("HOME", &self.temp.0)
            .env("FAKE_KIND", &self.kind)
            .env("FAKE_CALLS", self.temp.0.join("calls"))
            .env("FAKE_TABLES", self.temp.0.join("tables.json"))
            .env("RUNNEL_CI_BIN", env!("CARGO_BIN_EXE_runnel-ci"))
            .env("RUNNEL_CLOUD_SMOKE", "disposable-gcp-writes")
            .env("RUNNEL_SMOKE_PROJECT", "disposable-proj-1")
            .env("RUNNEL_SMOKE_LOCATION", "US")
            .env("RUNNEL_SMOKE_BUCKET", "runnel-smoke-t")
            .env("RUNNEL_SMOKE_DATASET", "runnel_smoke_t")
            .env("RUNNEL_SMOKE_SKIP_IAM", "1")
            .env("RUNNEL_SMOKE_RUN_ID", "0123456789ab")
            .env("RUNNEL_SMOKE_BIN", self.temp.0.join("bin/runnel"))
            .env("FAKE_BUCKET_LABELS", UNLABELLED)
            .env("FAKE_DATASET_LABELS", UNLABELLED)
            .env("FAKE_READY", "1")
            .env("FAKE_PASSED", "1")
            .env("FAKE_CARGO_STATUS", "0")
            .current_dir(&self.temp.0);
        c
    }
    fn hosted(&self, script: &str) -> Command {
        let mut c = self.command(script);
        c.env("GITHUB_ACTIONS", "true")
            .env("RUNNER_OS", "Linux")
            .env("RUNNEL_RUNNER_ENVIRONMENT", "github-hosted")
            .env("FAKE_SYSTEM", "Linux");
        c
    }
    fn smoke(&self, out: &str, vars: &[(&str, &str)]) -> Output {
        let mut c = self.command("cloud-release-smoke.sh");
        c.arg(self.temp.0.join(out));
        for (k, v) in vars {
            c.env(k, v);
        }
        c.output().unwrap()
    }
    fn status(&self, out: &str, scenario: &str) -> String {
        let evidence = json(&self.temp.0.join(out).join("evidence.json"));
        evidence["scenarios"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| r["scenario"] == scenario)
            .unwrap()["status"]
            .as_str()
            .unwrap()
            .to_owned()
    }
    fn calls(&self) -> Vec<Value> {
        fs::read_to_string(self.temp.0.join("calls"))
            .unwrap()
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect()
    }
}
fn table(name: &str, label: Option<&str>) -> Value {
    let mut v = json!({"tableReference":{"projectId":"disposable-proj-1","datasetId":"runnel_smoke_t","tableId":name}});
    if let Some(label) = label {
        v["labels"] = json!({"runnel-pipeline":label});
    }
    v
}
fn valid() -> Vec<(&'static str, &'static str)> {
    vec![
        ("FAKE_BUCKET_LABELS", DISPOSABLE),
        ("FAKE_DATASET_LABELS", DISPOSABLE),
    ]
}
fn mutation(c: &Value) -> bool {
    let name = c["name"].as_str().unwrap();
    let args = c["args"].as_array().unwrap();
    (name == "runnel")
        || (name == "gcloud" && args.iter().any(|v| v == "rm"))
        || (name == "bq"
            && args
                .iter()
                .any(|v| ["rm", "update", "query", "mk"].iter().any(|s| v == s)))
}
#[test]
fn smoke_refuses_missing_optin_targets_invalid_names_and_iam_without_effects() {
    let f = Fixture::new("smoke");
    for key in [
        "RUNNEL_CLOUD_SMOKE",
        "RUNNEL_SMOKE_PROJECT",
        "RUNNEL_SMOKE_LOCATION",
        "RUNNEL_SMOKE_BUCKET",
        "RUNNEL_SMOKE_DATASET",
        "RUNNEL_SMOKE_SKIP_IAM",
    ] {
        let r = f
            .command("cloud-release-smoke.sh")
            .env_remove(key)
            .output()
            .unwrap();
        code(&r, 64);
        contains(&r, "refused");
    }
    for (k, v) in [
        ("RUNNEL_CLOUD_SMOKE", "1"),
        ("RUNNEL_SMOKE_BUCKET", "prod-data"),
        ("RUNNEL_SMOKE_DATASET", "analytics"),
        ("RUNNEL_SMOKE_BUCKET", "runnel-smoke-x;rm"),
        ("RUNNEL_SMOKE_PROJECT", "BAD PROJECT"),
        ("RUNNEL_SMOKE_RUN_ID", "../x"),
    ] {
        code(
            &f.command("cloud-release-smoke.sh")
                .env(k, v)
                .output()
                .unwrap(),
            64,
        );
    }
    assert!(f.calls().is_empty());
}
#[test]
fn smoke_dryrun_any_position_unknown_flags_and_extra_args() {
    let f = Fixture::new("smoke");
    for args in [vec!["--dry-run"], vec!["out-dir", "--dry-run"]] {
        let r = f
            .command("cloud-release-smoke.sh")
            .args(args)
            .output()
            .unwrap();
        code(&r, 0);
        contains(&r, "no cloud, no CLI call");
    }
    for args in [vec!["--dryrun"], vec!["a", "b"]] {
        code(
            &f.command("cloud-release-smoke.sh")
                .args(args)
                .output()
                .unwrap(),
            64,
        );
    }
    assert!(f.calls().is_empty());
}
#[test]
fn unlabelled_targets_are_never_mutated_and_evidence_is_incomplete() {
    for (bucket, dataset) in [(UNLABELLED, DISPOSABLE), (DISPOSABLE, UNLABELLED)] {
        let f = Fixture::new("smoke");
        code(
            &f.smoke(
                "out",
                &[
                    ("FAKE_BUCKET_LABELS", bucket),
                    ("FAKE_DATASET_LABELS", dataset),
                ],
            ),
            64,
        );
        assert!(!f.calls().iter().any(mutation));
        assert_eq!(f.status("out", "preflight"), "failed");
        assert_eq!(f.status("out", "cleanup"), "skipped");
        assert_eq!(f.status("out", "bigquery-foreign-table-refused"), "not-run");
        let e = json(&f.temp.0.join("out/evidence.json"));
        assert_eq!(e["complete"], false);
        assert_eq!(e["scenarios"].as_array().unwrap().len(), 8);
    }
}
#[test]
fn valid_preflight_failure_cleans_only_owned_resources() {
    let f = Fixture::new("smoke");
    let r = f.smoke("out", &valid());
    assert!(!r.status.success());
    let calls = f.calls();
    let deletes: Vec<_> = calls
        .iter()
        .filter(|c| c["args"].as_array().unwrap().iter().any(|v| v == "rm"))
        .collect();
    assert_eq!(deletes.len(), 2);
    let text = serde_json::to_string(&deletes).unwrap();
    assert!(text.contains(TARGET));
    assert!(text.contains("smoke-0123456789ab-gcs"));
    assert!(!text.contains("someone-else"));
    assert!(!text.contains("production_table"));
    assert_eq!(f.status("out", "cleanup"), "passed");
}
#[test]
fn failed_object_cleanup_is_visible() {
    let f = Fixture::new("smoke");
    let mut vars = valid();
    vars.push(("FAKE_OBJECT_DELETE_FAILURE", "1"));
    let r = f.smoke("out", &vars);
    assert!(!r.status.success());
    contains(&r, "could not delete every owned object");
    assert_eq!(f.status("out", "cleanup"), "failed");
}
#[test]
fn owned_attempt_stages_only_and_literal_hash_vectors() {
    assert_eq!(
        runnel_ci::smoke::ownership_label("runnel-smoke-t", "smoke-0123456789ab-bq"),
        BQ_LABEL
    );
    assert_eq!(
        runnel_ci::smoke::ownership_label("runnel-smoke-t", "smoke-0123456789ab-iam"),
        IAM_LABEL
    );
    let f = Fixture::new("smoke");
    let a = format!("stage_{}", "a".repeat(32));
    let b = format!("stage_{}", "b".repeat(32));
    let c = format!("stage_{}", "c".repeat(32));
    let d = format!("stage_{}", "d".repeat(32));
    f.tables(vec![
        table(TARGET, None),
        table(&a, Some(BQ_LABEL)),
        table(&b, Some(IAM_LABEL)),
        table(&c, Some("00000000000000000000000000000000")),
        table(&d, None),
    ]);
    let mut vars = valid();
    vars.push(("FAKE_SCENARIOS", "1"));
    let r = f.smoke("out", &vars);
    code(&r, 0);
    let remaining = json(&f.temp.0.join("tables.json"));
    assert_eq!(remaining.as_array().unwrap().len(), 2);
    assert!(remaining.to_string().contains(&c));
    assert!(remaining.to_string().contains(&d));
    assert_eq!(f.status("out", "cleanup"), "passed");
}

#[test]
fn smoke_consumes_current_cli_streams_and_rejects_obsolete_envelopes() {
    for (obsolete, scenario) in [
        (
            "FAKE_OBSOLETE_STATUS_ENVELOPE",
            "gcs-status-after-publication",
        ),
        (
            "FAKE_OBSOLETE_RUN_ERROR_ENVELOPE",
            "gcs-concurrent-conflict",
        ),
        ("FAKE_LIFECYCLE_ERROR_ONLY", "gcs-concurrent-conflict"),
        ("FAKE_RC2_RUN_ERROR", "gcs-concurrent-conflict"),
    ] {
        let f = Fixture::new("smoke");
        let mut vars = valid();
        vars.extend([("FAKE_SCENARIOS", "1"), (obsolete, "1")]);
        code(&f.smoke("out", &vars), 1);
        assert_eq!(f.status("out", scenario), "failed");
        assert_eq!(f.status("out", "cleanup"), "passed");
    }
}
#[test]
fn incomplete_discovery_and_capped_listing_fail_without_partial_deletion() {
    let stage = format!("stage_{}", "a".repeat(32));
    for (key, value) in [
        ("FAKE_TABLE_LIST_FAILURE", "1"),
        ("FAKE_TABLE_LIST_OUTPUT", "not-json"),
        ("FAKE_TABLE_LIST_OUTPUT", ""),
        ("FAKE_TABLE_SHOW_FAILURE", stage.as_str()),
        ("FAKE_WRONG_METADATA_IDENTITY", "1"),
    ] {
        let f = Fixture::new("smoke");
        f.tables(vec![table(TARGET, None), table(&stage, Some(BQ_LABEL))]);
        let mut vars = valid();
        vars.push((key, value));
        let r = f.smoke("out", &vars);
        assert!(!r.status.success());
        contains(&r, "could not discover owned tables");
        assert_eq!(f.status("out", "cleanup"), "failed");
        assert!(
            !f.calls()
                .iter()
                .any(|c| c["name"] == "bq"
                    && c["args"].as_array().unwrap().iter().any(|v| v == "rm"))
        );
    }
    let f = Fixture::new("smoke");
    let mut rows: Vec<_> = (0..1000)
        .map(|i| table(&format!("foreign_{i}"), None))
        .collect();
    rows.push(table(&stage, Some(BQ_LABEL)));
    f.tables(rows);
    let r = f.smoke("out", &valid());
    assert!(!r.status.success());
    assert_eq!(f.status("out", "cleanup"), "failed");
}
#[test]
fn stage_deletion_failure_or_noop_fails_cleanup() {
    let stage = format!("stage_{}", "a".repeat(32));
    for key in ["FAKE_TABLE_DELETE_FAILURE", "FAKE_TABLE_DELETE_NOOP"] {
        let f = Fixture::new("smoke");
        f.tables(vec![table(TARGET, None), table(&stage, Some(BQ_LABEL))]);
        let mut vars = valid();
        vars.extend([("FAKE_SCENARIOS", "1"), (key, stage.as_str())]);
        let r = f.smoke("out", &vars);
        assert!(!r.status.success());
        assert_eq!(f.status("out", "cleanup"), "failed");
        contains(&r, "owned tables remain");
    }
}
#[test]
fn iam_denial_must_not_create_stage_and_cleanup_still_removes_it() {
    for creates in ["0", "1"] {
        let f = Fixture::new("smoke");
        f.tables(vec![table(TARGET, None)]);
        let restricted = f.temp.0.join("restricted.json");
        fs::write(&restricted, "{}").unwrap();
        let mut vars = valid();
        vars.extend([
            ("FAKE_SCENARIOS", "1"),
            ("RUNNEL_SMOKE_SKIP_IAM", "0"),
            (
                "RUNNEL_SMOKE_RESTRICTED_CREDENTIALS",
                restricted.to_str().unwrap(),
            ),
            ("FAKE_IAM_CREATES_STAGE", creates),
        ]);
        code(&f.smoke("out", &vars), if creates == "1" { 1 } else { 0 });
        assert_eq!(
            f.status("out", "bigquery-metadata-permission-denied"),
            if creates == "1" { "failed" } else { "passed" }
        );
        assert_eq!(f.status("out", "cleanup"), "passed");
        assert_eq!(json(&f.temp.0.join("tables.json")), json!([]));
    }
}
fn pg_cleanup(calls: &[Value]) {
    let started = calls
        .iter()
        .find(|c| c["name"] == "docker" && c["args"][0] == "run")
        .unwrap();
    let args = started["args"].as_array().unwrap();
    let name = &args[args.iter().position(|a| a == "--name").unwrap() + 1];
    assert_eq!(
        calls.last().unwrap()["args"],
        json!(["rm", "--force", name])
    );
    assert!(args.iter().any(|a| a == "127.0.0.1::5432"));
}
#[test]
fn postgres_exact_ignored_test_with_lockfile_loopback_port_and_cleanup() {
    let f = Fixture::new("postgres");
    let r = f.hosted("test-postgres-local.sh").output().unwrap();
    code(&r, 0);
    let calls = f.calls();
    let cargo: Vec<_> = calls.iter().filter(|c| c["name"] == "cargo").collect();
    assert_eq!(cargo.len(), POSTGRES_CARGO_RUNS);
    let expected = [
        "tests::local_postgres_snapshot_and_incremental_resume",
        "tests::json_contract::local_postgres_json_values_and_rejections",
        "tests::json_contract::local_postgres_datetime_cursor_resumes_with_typed_bounds",
        "tests::json_contract::local_postgres_integer_cursor_boundaries",
        "tests::json_contract::local_postgres_json_row_batch_and_run_budgets",
        "tests::publication::local_postgres_json_committed_reads_and_retry",
    ];
    for (call, name) in cargo.iter().zip(expected) {
        assert_eq!(call["args"][4], name);
        assert_eq!(call["port"], "54321");
        assert_eq!(call["disposable"], "1");
    }
    assert_eq!(
        cargo[0]["args"],
        json!([
            "test",
            "--locked",
            "-p",
            "runnel-postgres",
            "tests::local_postgres_snapshot_and_incremental_resume",
            "--",
            "--ignored",
            "--exact",
            "--nocapture"
        ])
    );
    assert_eq!(cargo[0]["port"], "54321");
    assert_eq!(
        Path::new(cargo[0]["cwd"].as_str().unwrap())
            .canonicalize()
            .unwrap(),
        Path::new(ROOT).canonicalize().unwrap()
    );
    pg_cleanup(&calls);
}
#[test]
fn local_podman_starts_one_limited_loopback_container_with_a_generated_password() {
    let f = Fixture::new("postgres");
    let r = f
        .command("test-postgres-local.sh")
        .arg("--local-podman")
        .output()
        .unwrap();
    code(&r, 0);
    let calls = f.calls();
    assert!(!calls.iter().any(|c| c["name"] == "docker"));
    let started = calls
        .iter()
        .find(|c| c["name"] == "podman" && c["args"][0] == "run")
        .unwrap();
    let args: Vec<&str> = started["args"]
        .as_array()
        .unwrap()
        .iter()
        .map(|a| a.as_str().unwrap())
        .collect();
    // Published on loopback only, with a memory limit, and the password given by name: its value
    // is on no command line.
    assert!(args.contains(&"127.0.0.1::5432"));
    let memory = args.iter().position(|a| *a == "--memory").unwrap();
    assert_eq!(args[memory + 1], "512m");
    assert!(args.contains(&"POSTGRES_PASSWORD"));
    assert!(args.iter().all(|a| !a.contains("POSTGRES_PASSWORD=")));
    assert!(args.contains(&"docker.io/library/postgres:17"));
    // The destination and end-to-end checks run against it with that password, and the source
    // checks, which use fixed credentials, do not.
    let cargo: Vec<_> = calls.iter().filter(|c| c["name"] == "cargo").collect();
    assert_eq!(cargo.len(), POSTGRES_CARGO_RUNS - POSTGRES_SOURCE_RUNS);
    for call in &cargo {
        assert_eq!(call["port"], "54321");
        assert_eq!(call["password_length"], 24);
    }
    let name = &started["args"][started["args"]
        .as_array()
        .unwrap()
        .iter()
        .position(|a| a == "--name")
        .unwrap()
        + 1];
    assert_eq!(
        calls.last().unwrap()["args"],
        json!(["rm", "--force", name])
    );
    assert_eq!(calls.last().unwrap()["name"], "podman");
}
#[test]
fn postgres_cargo_failure_or_zero_tests_propagate_and_cleanup() {
    for (key, value, status, message) in [
        ("FAKE_CARGO_STATUS", "101", 101, ""),
        (
            "FAKE_PASSED",
            "0",
            1,
            "exactly one passing integration test",
        ),
    ] {
        let f = Fixture::new("postgres");
        let r = f
            .hosted("test-postgres-local.sh")
            .env(key, value)
            .output()
            .unwrap();
        code(&r, status);
        contains(&r, message);
        pg_cleanup(&f.calls());
    }
}
#[test]
fn postgres_unready_never_runs_cargo_and_still_cleans_up() {
    let f = Fixture::new("postgres");
    let r = f
        .hosted("test-postgres-local.sh")
        .env("FAKE_READY", "0")
        .output()
        .unwrap();
    code(&r, 1);
    contains(&r, "did not become ready");
    let calls = f.calls();
    assert!(!calls.iter().any(|c| c["name"] == "cargo"));
    pg_cleanup(&calls);
}

#[test]
fn local_feature_matrix_requires_no_gcp_tree_and_type_checks_or_builds_each_set() {
    let f = Fixture::new("features");
    let r = f.command("check-features.sh").output().unwrap();
    code(&r, 0);
    let calls = f.calls();
    // A set that is not a full profile is type-checked and linted, and nothing else runs for it.
    for features in ["local", "http,gcs", "http,gcs,bigquery"] {
        assert_eq!(actions_for(&calls, features), ["clippy"], "{features}");
    }
    // The small host and the two builds that only a build with a feature off runs are full.
    for features in ["http,localfs", "gcs", "http,otel"] {
        assert_eq!(
            actions_for(&calls, features),
            ["build", "test", "clippy"],
            "{features}"
        );
    }
    for (package, features) in [
        ("runnel-gcs", None),
        ("runnel", None),
        ("runnel", Some("http,events")),
        ("runnel", Some("http,gcs,bigquery")),
        ("runnel", Some("http,gcs,sheets")),
        ("runnel", Some("s3,iceberg-rest")),
        ("runnel-iceberg", Some("rest,publish,sigv4")),
        ("runnel-runtime", Some("iceberg-rest")),
    ] {
        assert!(calls.iter().any(|c| {
            let args = c["args"].as_array().unwrap();
            args[0] == "tree"
                && args
                    .windows(2)
                    .any(|pair| pair[0] == "-p" && pair[1] == package)
                && match features {
                    Some(value) => args
                        .windows(2)
                        .any(|pair| pair[0] == "--features" && pair[1] == value),
                    None => !args
                        .iter()
                        .any(|arg| arg == "--features" || arg == "--all-features"),
                }
        }));
    }
    let f = Fixture::new("features");
    let r = f
        .command("check-features.sh")
        .env("FAKE_DEFAULT_BIGQUERY", "1")
        .output()
        .unwrap();
    code(&r, 1);
    contains(
        &r,
        "runnel default build (GCS only) unexpectedly lists runnel-bigquery",
    );

    let f = Fixture::new("features");
    let r = f
        .command("check-features.sh")
        .env("FAKE_CLOUD_TREE", "1")
        .output()
        .unwrap();
    code(&r, 1);
    contains(&r, "local profile unexpectedly includes GCP dependencies");
    // The matrix stops at the cloud-free tree guard: every call it made is a `cargo tree`, the
    // last one is the tree of the local profile, and nothing was built, tested or linted.
    let calls = f.calls();
    assert!(calls.iter().all(|c| c["args"][0] == "tree"), "{calls:?}");
    let last = calls.last().unwrap()["args"].as_array().unwrap().clone();
    assert!(
        last.windows(2)
            .any(|pair| pair[0] == "--features" && pair[1] == "local"),
        "{last:?}"
    );
    assert!(!last.iter().any(|arg| arg == "-i"), "{last:?}");
}

/// The cargo actions of the fixture that build, test or lint `runnel` with `features`.
fn actions_for(calls: &[Value], features: &str) -> Vec<String> {
    calls
        .iter()
        .filter(|c| {
            let args = c["args"].as_array().unwrap();
            args.windows(2)
                .any(|pair| pair[0] == "-p" && pair[1] == "runnel")
                && args
                    .windows(2)
                    .any(|pair| pair[0] == "--features" && pair[1] == features)
        })
        .filter_map(|c| c["args"][0].as_str())
        .filter(|action| matches!(*action, "build" | "test" | "clippy"))
        .map(str::to_owned)
        .collect()
}

/// The cargo actions of the fixture that build, test or lint `package` with exactly `selection`
/// after the package name (`--all-targets` of a lint is not counted as part of it).
fn actions_with(calls: &[Value], package: &str, selection: &[&str]) -> Vec<String> {
    calls
        .iter()
        .filter(|c| {
            let args: Vec<&str> = c["args"]
                .as_array()
                .unwrap()
                .iter()
                .map(|word| word.as_str().unwrap())
                .collect();
            let Some(at) = args
                .windows(2)
                .position(|pair| pair[0] == "-p" && pair[1] == package)
            else {
                return false;
            };
            let rest: Vec<&str> = args[at + 2..]
                .iter()
                .copied()
                .take_while(|word| *word != "--")
                .filter(|word| *word != "--all-targets")
                .collect();
            rest == selection
        })
        .filter_map(|c| c["args"][0].as_str())
        .filter(|action| matches!(*action, "build" | "test" | "clippy"))
        .map(str::to_owned)
        .collect()
}

#[test]
fn every_package_with_features_is_built_and_tested_with_all_features_and_with_its_defaults() {
    let f = Fixture::new("features");
    code(&f.command("check-features.sh").output().unwrap(), 0);
    let calls = f.calls();
    let full = ["build", "test", "clippy"];
    // Every feature at once: the one build that runs a test gated on a feature.
    for package in [
        "runnel",
        "runnel-runtime",
        "runnel-core",
        "runnel-transform-cli",
        "runnel-enrich-cli",
        "runnel-iceberg",
        "runnel-postgres",
        "runnel-gcs",
        "runnel-bigquery",
        "runnel-pubsub",
        "runnel-duckdb",
        "runnel-mysql",
    ] {
        assert_eq!(
            actions_with(&calls, package, &["--all-features"]),
            full,
            "{package} --all-features"
        );
    }
    // The default features, where a test gated on the absence of a feature runs. `runnel-runtime`
    // has no default features and the matrix names that as `--no-default-features`.
    assert_eq!(actions_with(&calls, "runnel", &[]), full);
    assert_eq!(
        actions_with(&calls, "runnel-runtime", &["--no-default-features"]),
        full
    );
    for package in [
        "runnel-core",
        "runnel-transform-cli",
        "runnel-enrich-cli",
        "runnel-iceberg",
        "runnel-postgres",
    ] {
        assert_eq!(actions_with(&calls, package, &[]), full, "{package}");
    }
    // A feature set between the two is type-checked and linted only.
    for (package, selection) in [
        ("runnel-core", vec!["--features", "protobuf"]),
        ("runnel-transform-cli", vec!["--features", "events"]),
        ("runnel-transform-cli", vec!["--features", "iceberg"]),
        ("runnel-enrich-cli", vec!["--features", "events"]),
        ("runnel-iceberg", vec!["--features", "biglake,publish"]),
        ("runnel-postgres", vec!["--features", "destination"]),
        (
            "runnel-runtime",
            vec!["--no-default-features", "--features", "gcs"],
        ),
    ] {
        assert_eq!(
            actions_with(&calls, package, &selection),
            ["clippy"],
            "{package} {selection:?}"
        );
    }
}

#[test]
fn the_matrix_runs_every_combination_and_lists_each_failure_at_the_end() {
    let f = Fixture::new("features");
    let r = f
        .command("check-features.sh")
        .env(
            "FAKE_FAIL",
            "build:http,localfs test:gcs clippy:bigquery clippy:http,gcs,bigquery",
        )
        .output()
        .unwrap();
    code(&r, 1);
    let calls = f.calls();
    // A failed build of a full profile skips the test run and the lint of the same combination.
    assert_eq!(actions_for(&calls, "http,localfs"), ["build"]);
    // A failed test run still lints; a failed lint is the last step.
    assert_eq!(actions_for(&calls, "gcs"), ["build", "test", "clippy"]);
    // A combination that is only type-checked has one step, and its failure is listed too.
    assert_eq!(actions_for(&calls, "bigquery"), ["clippy"]);
    // Every combination after the first failure ran, and so did the groups after the combinations.
    assert_eq!(actions_for(&calls, "http,gcs,bigquery"), ["clippy"]);
    assert!(
        calls.iter().any(|c| c["args"]
            .as_array()
            .unwrap()
            .iter()
            .any(|a| a == "runnel-core")),
        "the last group ran"
    );
    let stderr = String::from_utf8_lossy(&r.stderr);
    let summary = stderr.split_once("feature matrix failed: ").unwrap().1;
    assert_eq!(
        summary.lines().collect::<Vec<_>>(),
        [
            "4 failure(s)",
            "  test failed: runnel --no-default-features --features gcs",
            "  clippy failed: runnel --no-default-features --features bigquery",
            "  clippy failed: runnel --no-default-features --features http,gcs,bigquery",
            "  build failed: runnel --no-default-features --features http,localfs",
        ],
        "{stderr}"
    );
    assert!(!stderr.contains("feature matrix passed"));
}

#[test]
fn a_matrix_without_a_failure_prints_no_summary_of_failures() {
    let f = Fixture::new("features");
    let r = f.command("check-features.sh").output().unwrap();
    code(&r, 0);
    let stderr = String::from_utf8_lossy(&r.stderr);
    assert!(stderr.contains("feature matrix passed"), "{stderr}");
    assert!(!stderr.contains("feature matrix failed"), "{stderr}");
}

/// The build, test and lint calls of the fixture, one sorted line per call.
fn work_calls(calls: &[Value]) -> Vec<String> {
    let mut work: Vec<String> = calls
        .iter()
        .filter(|c| matches!(c["args"][0].as_str(), Some("build" | "test" | "clippy")))
        .map(|c| {
            let words: Vec<&str> = c["args"]
                .as_array()
                .unwrap()
                .iter()
                .map(|word| word.as_str().unwrap())
                .collect();
            words.join(" ")
        })
        .collect();
    work.sort();
    work
}

#[test]
fn the_groups_together_run_exactly_the_checks_of_the_whole_matrix() {
    let whole = Fixture::new("features");
    code(&whole.command("check-features.sh").output().unwrap(), 0);
    let whole = work_calls(&whole.calls());
    let listing = Fixture::new("features")
        .command("check-features.sh")
        .arg("list")
        .output()
        .unwrap();
    code(&listing, 0);
    let groups: Vec<String> = String::from_utf8(listing.stdout)
        .unwrap()
        .lines()
        .map(str::to_owned)
        .collect();
    assert!(groups.len() > 1, "{groups:?}");
    let mut together = Vec::new();
    for group in &groups {
        let f = Fixture::new("features");
        code(
            &f.command("check-features.sh").arg(group).output().unwrap(),
            0,
        );
        let work = work_calls(&f.calls());
        assert!(!work.is_empty(), "group {group} runs no check");
        together.extend(work);
    }
    together.sort();
    // No check is left out, and no check runs in two groups.
    assert_eq!(together, whole);
}

#[test]
fn a_named_group_states_the_proofs_first_and_runs_only_its_own_checks() {
    let f = Fixture::new("features");
    let r = f
        .command("check-features.sh")
        .arg("enrich-runtime-core")
        .output()
        .unwrap();
    code(&r, 0);
    let calls = f.calls();
    let first_work = calls
        .iter()
        .position(|c| matches!(c["args"][0].as_str(), Some("build" | "test" | "clippy")))
        .unwrap();
    assert!(
        calls[..first_work].iter().all(|c| c["args"][0] == "tree"),
        "only the proofs come before the first build"
    );
    assert!(
        calls[..first_work].iter().any(|c| {
            let args = c["args"].as_array().unwrap();
            args.windows(2)
                .any(|pair| pair[0] == "--features" && pair[1] == "local")
        }),
        "the cloud-free tree proof runs in every group"
    );
    assert!(actions_for(&calls, "local").is_empty());
    assert!(calls.iter().any(|c| {
        c["args"]
            .as_array()
            .unwrap()
            .iter()
            .any(|a| a == "runnel-core")
    }));
    assert!(contains_text(
        &r,
        "feature matrix passed: enrich-runtime-core"
    ));
}

/// Whether the standard error of an output holds `needle`.
fn contains_text(output: &Output, needle: &str) -> bool {
    String::from_utf8_lossy(&output.stderr).contains(needle)
}

#[test]
fn a_failure_in_a_named_group_is_listed_and_fails_the_script() {
    let f = Fixture::new("features");
    let r = f
        .command("check-features.sh")
        .arg("profiles")
        .env("FAKE_FAIL", "test:gcs")
        .output()
        .unwrap();
    code(&r, 1);
    let stderr = String::from_utf8_lossy(&r.stderr);
    let summary = stderr.split_once("feature matrix failed: ").unwrap().1;
    assert_eq!(
        summary.lines().collect::<Vec<_>>(),
        [
            "1 failure(s)",
            "  test failed: runnel --no-default-features --features gcs",
        ],
        "{stderr}"
    );
}

#[test]
fn an_unknown_group_or_a_second_argument_is_refused_before_any_cargo_call() {
    for arguments in [vec!["nonsense"], vec!["profiles", "databases"]] {
        let f = Fixture::new("features");
        let r = f
            .command("check-features.sh")
            .args(&arguments)
            .output()
            .unwrap();
        code(&r, 2);
        contains(
            &r,
            "usage: dev/scripts/check-features.sh [all|list|profiles|",
        );
        assert!(f.calls().is_empty(), "{arguments:?}");
    }
}

#[test]
fn a_failed_tree_proof_is_listed_and_the_later_combinations_still_run() {
    let f = Fixture::new("features");
    let r = f
        .command("check-features.sh")
        .env("FAKE_DEFAULT_BIGQUERY", "1")
        .output()
        .unwrap();
    code(&r, 1);
    let stderr = String::from_utf8_lossy(&r.stderr);
    let summary = stderr.split_once("feature matrix failed: ").unwrap().1;
    assert!(
        summary.contains("  runnel default build (GCS only) unexpectedly lists runnel-bigquery"),
        "{stderr}"
    );
    let calls = f.calls();
    assert!(
        calls.iter().any(|c| c["args"]
            .as_array()
            .unwrap()
            .iter()
            .any(|a| a == "runnel-core")),
        "the proofs after the failed one ran, and so did the last group"
    );
}

#[test]
fn every_shipped_binary_is_checked_for_the_post_quantum_preference_before_any_build() {
    let f = Fixture::new("features");
    let r = f.command("check-features.sh").output().unwrap();
    code(&r, 0);
    let calls = f.calls();
    let inverted: Vec<_> = calls
        .iter()
        .filter(|c| {
            let args = c["args"].as_array().unwrap();
            args[0] == "tree"
                && args
                    .windows(2)
                    .any(|pair| pair[0] == "-i" && pair[1] == "rustls")
        })
        .collect();
    for package in [
        "runnel",
        "runnel-ops",
        "runnel-transform-cli",
        "runnel-enrich-cli",
    ] {
        assert!(
            inverted.iter().any(|c| c["args"]
                .as_array()
                .unwrap()
                .windows(2)
                .any(|pair| pair[0] == "-p" && pair[1] == package)),
            "no rustls query for {package}"
        );
    }
    // Every such query precedes the first build, test or lint.
    let first_work = calls
        .iter()
        .position(|c| matches!(c["args"][0].as_str(), Some("build" | "test" | "clippy")))
        .unwrap();
    let last_inverted = calls
        .iter()
        .rposition(|c| inverted.iter().any(|i| std::ptr::eq(*i, c)))
        .unwrap();
    assert!(last_inverted < first_work);
}

#[test]
fn a_build_that_links_rustls_without_the_post_quantum_preference_fails_the_matrix() {
    let f = Fixture::new("features");
    let r = f
        .command("check-features.sh")
        .env("FAKE_NO_PREFER_POST_QUANTUM", "1")
        .output()
        .unwrap();
    code(&r, 1);
    contains(
        &r,
        "runnel default links rustls without the prefer-post-quantum feature",
    );
    assert!(
        !f.calls()
            .iter()
            .any(|c| matches!(c["args"][0].as_str(), Some("build" | "test" | "clippy")))
    );
}

#[test]
fn a_failed_rustls_tree_query_does_not_count_as_a_proof() {
    let f = Fixture::new("features");
    let r = f
        .command("check-features.sh")
        .env("FAKE_RUSTLS_TREE_FAILS", "1")
        .output()
        .unwrap();
    code(&r, 1);
    contains(
        &r,
        "cargo tree failed, so the post-quantum preference is not proved",
    );
}

#[test]
fn later_postgres_test_cannot_be_missing_without_failing_the_gate() {
    let f = Fixture::new("postgres");
    let r = f
        .hosted("test-postgres-local.sh")
        .env(
            "FAKE_ZERO_TEST",
            "tests::publication::local_postgres_json_committed_reads_and_retry",
        )
        .output()
        .unwrap();
    code(&r, 1);
    contains(&r, "exactly one passing integration test");
    // The script goes on after the test that did not run as one passing test, so one run shows
    // every failure, and it ends by naming that test in the list of failures.
    contains(&r, "PostgreSQL gate: 1 of ");
    contains(
        &r,
        "integration: tests::publication::local_postgres_json_committed_reads_and_retry (did not run as exactly one passing test)",
    );
    let calls = f.calls();
    assert_eq!(
        calls.iter().filter(|c| c["name"] == "cargo").count(),
        POSTGRES_CARGO_RUNS
    );
    pg_cleanup(&calls);
}

#[test]
fn local_container_gates_refuse_before_docker_or_cargo() {
    for script in [
        "test-postgres-local.sh",
        "memory-cgroup-gate.sh",
        "measure-postgres-hosted.sh",
    ] {
        let f = Fixture::new("postgres");
        let mut c = f.command(script);
        if script == "memory-cgroup-gate.sh" {
            c.arg("build");
        }
        let r = c.output().unwrap();
        code(&r, 64);
        contains(&r, "hosted-only");
        assert!(
            !f.calls()
                .iter()
                .any(|c| c["name"] == "docker" || c["name"] == "cargo")
        );
    }
    for (key, value) in [
        ("GITHUB_ACTIONS", "false"),
        ("RUNNER_OS", "macOS"),
        ("RUNNEL_RUNNER_ENVIRONMENT", "self-hosted"),
        ("FAKE_SYSTEM", "Darwin"),
    ] {
        let f = Fixture::new("postgres");
        let r = f
            .hosted("test-postgres-local.sh")
            .env(key, value)
            .output()
            .unwrap();
        code(&r, 64);
        contains(&r, "hosted-only");
        assert!(
            !f.calls()
                .iter()
                .any(|c| c["name"] == "docker" || c["name"] == "cargo")
        );
    }
}

#[test]
fn the_memory_gate_pulls_only_the_pinned_images_by_digest() {
    let f = Fixture::new("postgres");
    let r = f
        .hosted("memory-cgroup-gate.sh")
        .arg("pull")
        .output()
        .unwrap();
    code(&r, 0);
    let calls = f.calls();
    let pulled: Vec<String> = calls
        .iter()
        .filter(|c| c["name"] == "docker" && c["args"][0] == "pull")
        .map(|c| c["args"].as_array().unwrap().last().unwrap().to_string())
        .collect();
    assert_eq!(pulled.len(), 2, "{calls:?}");
    for image in &pulled {
        assert!(
            image.contains("@sha256:"),
            "{image} is not pinned by digest"
        );
    }
    assert!(pulled[0].contains("rust:"), "{pulled:?}");
    assert!(
        pulled[1].contains("debian:bookworm-slim@sha256:"),
        "{pulled:?}"
    );
    assert!(
        !calls
            .iter()
            .any(|c| c["name"] == "docker" && c["args"][0] == "run"),
        "pull starts no container"
    );
    // The reference a workflow step starts its container from is the one `pull` fetched.
    let r = f
        .hosted("memory-cgroup-gate.sh")
        .arg("runtime-image")
        .output()
        .unwrap();
    code(&r, 0);
    assert_eq!(
        format!("\"{}\"", String::from_utf8_lossy(&r.stdout).trim()),
        pulled[1]
    );
}

#[test]
fn the_memory_gate_workflow_pulls_the_pinned_image_before_it_starts_a_container() {
    let workflow =
        fs::read_to_string(Path::new(ROOT).join(".github/workflows/memory-gate.yml")).unwrap();
    let pull = workflow
        .find("memory-cgroup-gate.sh pull")
        .expect("the workflow pulls the pinned images");
    let first_container = workflow.find("docker run").unwrap();
    assert!(
        pull < first_container,
        "pull comes after the first docker run"
    );
    assert!(
        !workflow.contains("debian:bookworm-slim"),
        "the workflow names the runtime image only through the gate script"
    );
}

#[test]
fn memory_workload_selection_rejects_missing_and_ambiguous_without_running_a_test() {
    let f = Fixture::new("postgres");
    let source =
        fs::read_to_string(Path::new(ROOT).join("dev/scripts/memory-cgroup-gate.sh")).unwrap();
    let inner = source
        .split_once("inner='\n")
        .unwrap()
        .1
        .split_once("\n  exit $status'")
        .unwrap()
        .0;
    let fake = f.temp.0.join("workloads");
    fs::write(&fake, "#!/bin/sh\nif [ \"$2\" = --list ]; then printf '%s\\n' \"$LIST\"; else printf '%s\\n' \"$*\" > \"$MARKER\"; fi\n").unwrap();
    fs::set_permissions(&fake, fs::Permissions::from_mode(0o755)).unwrap();
    let inner = format!(
        "{}\nexit $status",
        inner.replace("/gate/workloads", fake.to_str().unwrap())
    );
    let marker = f.temp.0.join("selected");
    for (list, expected_status, expected_selection) in [
        ("module::gate_x: test", 0, Some("module::gate_x")),
        ("module::gate_other: test", 64, None),
        ("gate_x: test\nmodule::gate_x: test", 64, None),
    ] {
        let _ = fs::remove_file(&marker);
        let out = Command::new("bash")
            .args(["-c", &inner, "_", "gate_x"])
            .env("LIST", list)
            .env("MARKER", &marker)
            .output()
            .unwrap();
        code(&out, expected_status);
        if let Some(name) = expected_selection {
            assert!(fs::read_to_string(&marker).unwrap().contains(name));
        } else {
            assert!(
                !marker.exists(),
                "ambiguous or missing selection must not execute"
            );
            contains(&out, "matches");
        }
        contains(&out, "gate-cgroup workload_exit=");
    }
}
#[test]
fn external_postgres_requires_explicit_disposable_target_without_effects() {
    for (ack, port) in [
        (None, Some("54321")),
        (Some("0"), Some("54321")),
        (Some("1"), None),
        (Some("1"), Some("0")),
        (Some("1"), Some("65536")),
        (Some("1"), Some("-1")),
        (Some("1"), Some("5432x")),
        (Some("1"), Some("001")),
    ] {
        let f = Fixture::new("postgres");
        let mut c = f.command("test-postgres-local.sh");
        c.arg("--external");
        if let Some(ack) = ack {
            c.env("RUNNEL_TEST_POSTGRES_DISPOSABLE", ack);
        }
        if let Some(port) = port {
            c.env("RUNNEL_TEST_POSTGRES_PORT", port);
        }
        code(&c.output().unwrap(), 64);
        assert!(f.calls().is_empty());
    }
}
#[test]
fn external_postgres_runs_exact_checks_without_docker_and_preserves_failures() {
    for (key, value, status) in [
        ("FAKE_CARGO_STATUS", "0", 0),
        ("FAKE_CARGO_STATUS", "101", 101),
        ("FAKE_PASSED", "0", 1),
        ("FAKE_READY", "0", 1),
    ] {
        let f = Fixture::new("postgres");
        let r = f
            .command("test-postgres-local.sh")
            .arg("--external")
            .env("RUNNEL_TEST_POSTGRES_DISPOSABLE", "1")
            .env("RUNNEL_TEST_POSTGRES_PORT", "54321")
            .env(key, value)
            .output()
            .unwrap();
        code(&r, status);
        let calls = f.calls();
        assert!(!calls.iter().any(|c| c["name"] == "docker"));
        let cargo: Vec<_> = calls.iter().filter(|c| c["name"] == "cargo").collect();
        if status == 0 {
            assert_eq!(cargo.len(), POSTGRES_CARGO_RUNS);
        }
        if key == "FAKE_READY" {
            assert!(cargo.is_empty());
        }
        for call in cargo {
            assert_eq!(call["port"], "54321");
            assert_eq!(call["disposable"], "1");
            let args = call["args"].as_array().unwrap();
            assert!(args.iter().any(|v| v == "--locked"));
            assert!(args.iter().any(|v| v == "--ignored"));
            assert!(args.iter().any(|v| v == "--exact"));
        }
    }
}
#[test]
fn host_tooling_entrypoint_never_provisions_docker_and_keeps_nonzero_exit() {
    let f = Fixture::new("features");
    code(&f.command("check-host.sh").output().unwrap(), 0);
    let calls = f.calls();
    assert_eq!(calls.len(), 2);
    assert!(calls.iter().all(|c| c["name"] == "cargo"));
    assert_eq!(calls[0]["args"][0], "test");
    assert_eq!(calls[1]["args"][0], "clippy");
    let f = Fixture::new("postgres");
    code(
        &f.command("check-host.sh")
            .env("FAKE_CARGO_STATUS", "101")
            .output()
            .unwrap(),
        101,
    );
    assert_eq!(f.calls().len(), 1);
}

#[test]
fn local_cloud_free_tree_guard_fails_before_building_the_profile() {
    let f = Fixture::new("features");
    let r = f
        .command("check-features.sh")
        .env("FAKE_CLOUD_TREE_FEATURES", "local")
        .output()
        .unwrap();
    code(&r, 1);
    contains(&r, "local profile unexpectedly includes GCP dependencies");
    let calls = f.calls();
    assert_eq!(calls.last().unwrap()["args"][0], "tree");
    assert!(!calls.iter().any(|c| c["args"][0] == "build"));
}

fn mysql_cleanup(calls: &[Value]) {
    let started = calls
        .iter()
        .find(|c| c["name"] == "podman" && c["args"][0] == "run")
        .unwrap();
    let args = started["args"].as_array().unwrap();
    let name = &args[args.iter().position(|a| a == "--name").unwrap() + 1];
    assert_eq!(
        calls.last().unwrap()["args"],
        json!(["rm", "--force", name])
    );
    assert_eq!(calls.last().unwrap()["name"], "podman");
    assert!(args.iter().any(|a| a == "127.0.0.1::3306"));
}

#[test]
fn mysql_local_podman_starts_one_limited_loopback_container_with_a_generated_password() {
    let f = Fixture::new("mysql");
    let r = f
        .command("test-mysql-local.sh")
        .arg("--local-podman")
        .output()
        .unwrap();
    code(&r, 0);
    let calls = f.calls();
    assert!(!calls.iter().any(|c| c["name"] == "docker"));
    let runs: Vec<_> = calls
        .iter()
        .filter(|c| c["name"] == "podman" && c["args"][0] == "run")
        .collect();
    assert_eq!(runs.len(), 1, "exactly one container is started");
    let args: Vec<&str> = runs[0]["args"]
        .as_array()
        .unwrap()
        .iter()
        .map(|a| a.as_str().unwrap())
        .collect();
    // Published on loopback only, with a memory limit, and the password given by name: its value
    // is on no command line, the readiness probe included.
    assert!(args.contains(&"127.0.0.1::3306"));
    let memory = args.iter().position(|a| *a == "--memory").unwrap();
    assert_eq!(args[memory + 1], "768m");
    assert!(args.contains(&"MYSQL_ROOT_PASSWORD"));
    assert!(args.iter().all(|a| !a.contains("MYSQL_ROOT_PASSWORD=")));
    assert!(args.contains(&"docker.io/library/mysql:8.4"));
    for call in calls.iter().filter(|c| c["name"] == "podman") {
        let line = call["args"].to_string();
        assert!(!line.contains("password=") || line.contains("$MYSQL_ROOT_PASSWORD"));
    }
    let cargo: Vec<_> = calls.iter().filter(|c| c["name"] == "cargo").collect();
    assert_eq!(cargo.len(), MYSQL_CARGO_RUNS);
    for call in &cargo {
        assert_eq!(call["mysql_port"], "54321");
        assert_eq!(call["mysql_disposable"], "1");
        assert_eq!(call["mysql_password_length"], 24);
        let args = call["args"].as_array().unwrap();
        for flag in ["--locked", "--ignored", "--exact"] {
            assert!(args.iter().any(|v| v == flag), "{flag}");
        }
        assert!(!args.iter().any(|v| v == "--release" || v == "--workspace"));
    }
    mysql_cleanup(&calls);
}

#[test]
fn mysql_cargo_failure_or_zero_tests_propagate_and_cleanup() {
    for (key, value, status, message) in [
        ("FAKE_CARGO_STATUS", "101", 101, ""),
        ("FAKE_PASSED", "0", 1, "exactly one passing adapter test"),
    ] {
        let f = Fixture::new("mysql");
        let r = f
            .command("test-mysql-local.sh")
            .arg("--local-podman")
            .env(key, value)
            .output()
            .unwrap();
        code(&r, status);
        contains(&r, message);
        mysql_cleanup(&f.calls());
    }
}

#[test]
fn mysql_unready_never_runs_cargo_and_still_cleans_up() {
    let f = Fixture::new("mysql");
    let r = f
        .command("test-mysql-local.sh")
        .arg("--local-podman")
        .env("FAKE_READY", "0")
        .output()
        .unwrap();
    code(&r, 1);
    contains(&r, "did not become ready");
    let calls = f.calls();
    assert!(!calls.iter().any(|c| c["name"] == "cargo"));
    mysql_cleanup(&calls);
}

#[test]
fn mysql_external_requires_explicit_disposable_target_without_effects() {
    for (ack, port, password) in [
        (None, Some("54321"), Some("x")),
        (Some("0"), Some("54321"), Some("x")),
        (Some("1"), None, Some("x")),
        (Some("1"), Some("0"), Some("x")),
        (Some("1"), Some("65536"), Some("x")),
        (Some("1"), Some("5432x"), Some("x")),
        (Some("1"), Some("54321"), None),
    ] {
        let f = Fixture::new("mysql");
        let mut c = f.command("test-mysql-local.sh");
        c.arg("--external");
        if let Some(ack) = ack {
            c.env("RUNNEL_TEST_MYSQL_DISPOSABLE", ack);
        }
        if let Some(port) = port {
            c.env("RUNNEL_TEST_MYSQL_PORT", port);
        }
        if let Some(password) = password {
            c.env("RUNNEL_TEST_MYSQL_PASSWORD", password);
        }
        code(&c.output().unwrap(), 64);
        assert!(f.calls().is_empty());
    }
    let f = Fixture::new("mysql");
    code(
        &f.command("test-mysql-local.sh")
            .arg("--unknown")
            .output()
            .unwrap(),
        64,
    );
    assert!(f.calls().is_empty());
}

#[test]
fn mysql_external_runs_exact_checks_without_podman_and_preserves_failures() {
    for (key, value, status) in [
        ("FAKE_CARGO_STATUS", "0", 0),
        ("FAKE_CARGO_STATUS", "101", 101),
        ("FAKE_PASSED", "0", 1),
        ("FAKE_READY", "0", 1),
    ] {
        let f = Fixture::new("mysql");
        let r = f
            .command("test-mysql-local.sh")
            .arg("--external")
            .env("RUNNEL_TEST_MYSQL_DISPOSABLE", "1")
            .env("RUNNEL_TEST_MYSQL_PORT", "54321")
            .env("RUNNEL_TEST_MYSQL_PASSWORD", "fixture-password")
            .env(key, value)
            .output()
            .unwrap();
        code(&r, status);
        let calls = f.calls();
        assert!(
            !calls
                .iter()
                .any(|c| c["name"] == "docker" || c["name"] == "podman")
        );
        let cargo: Vec<_> = calls.iter().filter(|c| c["name"] == "cargo").collect();
        if status == 0 {
            assert_eq!(cargo.len(), MYSQL_CARGO_RUNS);
        }
        if key == "FAKE_READY" {
            assert!(cargo.is_empty());
        }
        for call in cargo {
            assert_eq!(call["mysql_port"], "54321");
        }
    }
}
