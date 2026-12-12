mod common;
use common::*;
use serde_json::Value;
use std::fs;

fn configure(c: &mut std::process::Command, provider: &str) {
    c.env_clear();
    for (k, v) in [
        ("RUNNEL_CONFORMANCE_SCOPE", "scope-sentinel"),
        ("RUNNEL_CONFORMANCE_IDENTITY", "identity-sentinel"),
        ("RUNNEL_CONFORMANCE_REGION", "region-sentinel"),
        ("RUNNEL_CONFORMANCE_RUN_ID", "0123456789abcdef"),
        ("RUNNEL_CONFORMANCE_MAX_SECONDS", "60"),
        ("RUNNEL_CONFORMANCE_MAX_BYTES", "1000"),
        ("RUNNEL_CONFORMANCE_MAX_ROWS", "10"),
        ("RUNNEL_CONFORMANCE_MAX_COST", "1.00 USD"),
        ("RUNNEL_CONFORMANCE_RETENTION", "86400"),
        (
            "RUNNEL_CONFORMANCE_EFFECTS",
            "disposable-writes-and-owned-cleanup",
        ),
        ("RUNNEL_CONFORMANCE_BUCKET", "bucket-sentinel"),
    ] {
        c.env(k, v);
    }
    match provider {
        "gcs" => {
            c.env("RUNNEL_CONFORMANCE_PROJECT_NUMBER", "12345")
                .env(
                    "RUNNEL_CONFORMANCE_CREDENTIAL_FILE",
                    "/unreadable/not-created",
                )
                .env("RUNNEL_CONFORMANCE_BUDGET_ENFORCED", "operator-controlled");
        }
        "bigquery" => {
            c.env("RUNNEL_CONFORMANCE_DATASET", "dataset-sentinel");
        }
        _ => unreachable!(),
    }
}
#[test]
fn native_dry_run_and_execution_refusal_use_no_provider_or_evidence() {
    let t = Temp::new();
    for provider in ["gcs", "bigquery"] {
        let evidence = t.0.join(format!("{provider}.json"));
        let mut dry = cli();
        configure(&mut dry, provider);
        let output = dry
            .args([
                "provider-conformance",
                "native",
                "--provider",
                provider,
                "--scenario",
                "mode-matrix",
                "--dry-run",
            ])
            .output()
            .unwrap();
        code(&output, 0);
        let plan: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(plan["provider_requests"], 0);
        assert_eq!(plan["scenarios"][0]["status"], "unrun");
        assert!(!text(&output).contains("sentinel"));
        let mut live = cli();
        configure(&mut live, provider);
        let output = live
            .args([
                "provider-conformance",
                "native",
                "--provider",
                provider,
                "--scenario",
                "mode-matrix",
                "--evidence",
            ])
            .arg(&evidence)
            .output()
            .unwrap();
        code(&output, 64);
        contains(&output, "native execution disabled");
        assert!(!evidence.exists());
    }
    assert_eq!(fs::read_dir(t.0.as_path()).unwrap().count(), 0);
}
#[test]
fn host_dry_run_and_invalid_selectors_require_no_home_or_cargo() {
    let mut dry = cli();
    dry.env_clear();
    let out = dry
        .args([
            "provider-conformance",
            "host",
            "--scenario",
            "gcs-matrix",
            "--dry-run",
        ])
        .output()
        .unwrap();
    code(&out, 0);
    let plan: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(plan["scenarios"][0]["expected_tests"], 1);
    for scenario in ["unknown", "gcs-matri"] {
        let mut c = cli();
        c.env_clear();
        code(
            &c.args([
                "provider-conformance",
                "host",
                "--scenario",
                scenario,
                "--dry-run",
            ])
            .output()
            .unwrap(),
            64,
        );
    }
}
