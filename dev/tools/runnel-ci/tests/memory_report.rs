use runnel_ci::memory_report::render;
use serde_json::{Value, json};

const RELEASE: &str = "0.1.0";
const RUN_URL: &str = "https://example.invalid/runs/1";

const EXPECTED: &str = r#"## 0.1.0

Run: https://example.invalid/runs/1

### Summary

| Limit | Margin | Passed | Extractions | Refusals |
| --- | --- | --- | ---: | ---: |
| 512 MiB | 350 MiB | yes | 1 | 1 |

### 512 MiB

#### Production binary

| Workload | Pages | cgroup peak (MiB) | child RSS (MiB) | Records |
| --- | ---: | ---: | ---: | ---: |
| gate_cli_run_gcs | 40 | 300.5 | 23.0 | 40000 |

#### Worst cgroup peak share

| Workload | Worst cgroup peak (% of limit) |
| --- | ---: |
| gate_cli_run_gcs | 58.7% |
| gate_dedup_overwrite_refused | 17.3% |

NFR-9 (prd.md) requires the production-binary row `gate_cli_run_gcs` at 512 MiB to stay below 409 MiB (80%). The gate margin is 350 MiB (68%).

#### Failures

None.

### Binary size

| Arch | Bytes |
| --- | ---: |
| aarch64 | 12345678 |
| x86_64 | 13000000 |
"#;

type Mutation = fn(&mut Value);

fn binaries() -> Vec<(String, u64)> {
    vec![
        ("x86_64".into(), 13_000_000),
        ("aarch64".into(), 12_345_678),
    ]
}

fn passing_summary() -> Value {
    json!({
        "limit_mib": 512,
        "margin_mib": 350,
        "pages": 40,
        "passed": true,
        "refusals_not_counted_as_extractions": ["gate_dedup_overwrite_refused"],
        "scaling_failures": [],
        "runs": [
            {
                "workload": "gate_cli_run_gcs",
                "pages": 40,
                "limit_mib": 512,
                "margin_mib": 350,
                "cgroup_peak_mib": 300.5,
                "records": 40000,
                "heap_peak_bytes": 9000000,
                "process_peak_rss_kib": 23552,
                "cgroup_events_max": 0,
                "process": "production-binary",
                "expected_outcome": "extracted",
                "outcome": "extracted",
                "estimate": {"peak_bytes": 4194304},
                "passed": true,
                "failures": []
            },
            {
                "workload": "gate_dedup_overwrite_refused",
                "pages": 40,
                "limit_mib": 512,
                "margin_mib": 350,
                "cgroup_peak_mib": 88.6,
                "records": 0,
                "heap_peak_bytes": 9000000,
                "process_peak_rss_kib": 86016,
                "cgroup_events_max": 0,
                "process": "test-binary",
                "expected_outcome": "refused",
                "outcome": "refused",
                "estimate": {},
                "passed": true,
                "failures": []
            }
        ]
    })
}

fn failing_summary() -> Value {
    json!({
        "limit_mib": 1024,
        "margin_mib": 700,
        "pages": 40,
        "passed": false,
        "refusals_not_counted_as_extractions": [],
        "scaling_failures": ["gate_stream_avro_append: cgroup peak grew from 27.9 MiB to 90.0 MiB while its input grew 4x"],
        "runs": [
            {
                "workload": "gate_cli_run_gcs",
                "pages": 40,
                "limit_mib": 1024,
                "margin_mib": 700,
                "cgroup_peak_mib": 360.2,
                "records": 40000,
                "heap_peak_bytes": 9000000,
                "process_peak_rss_kib": 23552,
                "cgroup_events_max": 0,
                "process": "production-binary",
                "expected_outcome": "extracted",
                "outcome": "extracted",
                "estimate": {},
                "passed": false,
                "failures": ["cgroup peak 360 MiB is over the 700 MiB margin"]
            },
            {
                "workload": "gate_gzip_jsonl",
                "pages": 40,
                "limit_mib": 1024,
                "margin_mib": 700,
                "passed": false,
                "failures": ["no evidence: the workload was not run"]
            }
        ]
    })
}

#[test]
fn renders_the_exact_markdown_for_a_passing_fixture() {
    let out = render(&[passing_summary()], &binaries(), RELEASE, RUN_URL).unwrap();
    assert_eq!(out, EXPECTED);
}

#[test]
fn a_second_call_returns_identical_text() {
    let first = render(&[passing_summary()], &binaries(), RELEASE, RUN_URL).unwrap();
    let second = render(&[passing_summary()], &binaries(), RELEASE, RUN_URL).unwrap();
    assert_eq!(first, second);
}

#[test]
fn output_does_not_depend_on_input_order() {
    let forward = render(
        &[passing_summary(), failing_summary()],
        &binaries(),
        RELEASE,
        RUN_URL,
    )
    .unwrap();
    let reversed = render(
        &[failing_summary(), passing_summary()],
        &[
            ("aarch64".into(), 12_345_678),
            ("x86_64".into(), 13_000_000),
        ],
        RELEASE,
        RUN_URL,
    )
    .unwrap();
    assert_eq!(forward, reversed);
}

#[test]
fn a_failed_summary_says_failed_and_lists_each_failure() {
    let out = render(&[failing_summary()], &binaries(), RELEASE, RUN_URL).unwrap();
    assert!(out.starts_with("## 0.1.0 (FAILED)\n"), "{out}");
    for expected in [
        "- gate_cli_run_gcs, 40 pages: cgroup peak 360 MiB is over the 700 MiB margin",
        "- gate_gzip_jsonl, 40 pages: no evidence: the workload was not run",
        "- gate_stream_avro_append: cgroup peak grew from 27.9 MiB to 90.0 MiB",
        "| gate_gzip_jsonl | n/a |",
    ] {
        assert!(out.contains(expected), "missing {expected}: {out}");
    }
}

#[test]
fn a_missing_field_is_an_error_not_a_panic() {
    let cases: [(Mutation, &str); 4] = [
        (
            |v| {
                v.as_object_mut().unwrap().remove("limit_mib");
            },
            "limit_mib",
        ),
        (
            |v| {
                v["runs"][0].as_object_mut().unwrap().remove("workload");
            },
            "workload",
        ),
        (
            |v| {
                v["runs"][0].as_object_mut().unwrap().remove("passed");
            },
            "passed",
        ),
        (
            |v| {
                v["runs"][0].as_object_mut().unwrap().remove("records");
            },
            "records",
        ),
    ];
    for (mutate, field) in cases {
        let mut summary = passing_summary();
        mutate(&mut summary);
        let error = render(&[summary], &binaries(), RELEASE, RUN_URL)
            .expect_err("a missing field must fail");
        assert!(error.contains(field), "{error}");
    }
}

#[test]
fn an_empty_release_or_no_summary_is_refused() {
    assert!(render(&[passing_summary()], &binaries(), " ", RUN_URL).is_err());
    assert!(render(&[], &binaries(), RELEASE, RUN_URL).is_err());
}
