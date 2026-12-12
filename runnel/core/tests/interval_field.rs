//! Tests for Connection `interval_seconds`: validation, schedule period compatibility,
//! schema & document forms, digests, and deadline-warning metadata.
#![cfg_attr(not(feature = "airbyte-import"), allow(dead_code, unused_imports))]
#[path = "../../../dev/test-fixtures/src/connection.rs"]
mod fixture_connection;

mod common;

use std::path::PathBuf;

use runnel_core::documents::CONNECTION_DOCUMENT_FIELDS;
use runnel_core::{ValidatedConfiguration, ValidationFailure, load_source_execution};
use serde_json::{Value, json};

fn fixture_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "runnel-interval-field-{name}-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn minimal_source() -> Value {
    json!({
        "api_version": "runnel/v1",
        "kind": "manifest",
        "id": "interval-example",
        "version": "0.1.0",
        "base_url": "https://api.example.com/",
        "check": {"stream_names": ["items"]},
        "streams": [{
            "name": "items",
            "path": "items",
            "primary_key": "id",
            "records_path": ["items"],
            "schema": {
                "type": "object",
                "properties": {
                    "id": { "type": "integer" }
                }
            }
        }]
    })
}

fn minimal_destination() -> Value {
    json!({
        "type": "gcs",
        "bucket": "gs://example-bucket",
        "format": "parquet",
        "write_mode": "append",
        "schema": {
            "type": "object",
            "properties": {
                "id": { "type": "integer" }
            }
        }
    })
}

fn legacy_connection(schedule: Option<&str>, interval_seconds: Option<Value>) -> Value {
    let mut conn = json!({
        "id": "interval-test",
        "streams": [{
            "name": "items",
            "sync_mode": "full_refresh"
        }]
    });
    if let Some(schedule) = schedule {
        conn["schedule"] = json!(schedule);
    }
    if let Some(interval) = interval_seconds {
        conn["interval_seconds"] = interval;
    }
    conn
}

fn try_load_legacy(
    name: &str,
    connection: Value,
) -> Result<ValidatedConfiguration, ValidationFailure> {
    common::register_objects();
    let dir = fixture_dir(name);
    let source_path = dir.join("source.json");
    let connection_path = dir.join("connection.json");
    let destination_path = dir.join("destination.json");
    std::fs::write(&source_path, serde_json::to_vec(&minimal_source()).unwrap()).unwrap();
    std::fs::write(&connection_path, serde_json::to_vec(&connection).unwrap()).unwrap();
    std::fs::write(
        &destination_path,
        serde_json::to_vec(&minimal_destination()).unwrap(),
    )
    .unwrap();
    let result = fixture_connection::load(&source_path, &connection_path, &destination_path);
    let _ = std::fs::remove_dir_all(&dir);
    result
}

#[test]
fn connection_document_fields_and_schema_accept_interval_seconds() {
    assert!(
        CONNECTION_DOCUMENT_FIELDS.contains(&"interval_seconds"),
        "CONNECTION_DOCUMENT_FIELDS must list interval_seconds"
    );

    let schema_path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../schemas/runnel-connection.schema.json");
    let schema: Value =
        serde_json::from_str(&std::fs::read_to_string(schema_path).unwrap()).unwrap();
    let validator = common::compile_schema(&schema);

    let mut base = json!({
        "api_version": "runnel/v1",
        "kind": "connection",
        "source": {"manifest": "items"},
        "destination": {"manifest": "gcs"},
        "id": "interval-test",
        "schedule": "* * * * *",
        "streams": [{"name": "items", "sync_mode": "full_refresh"}]
    });

    for valid in [1, 10, 30, 60, 86400] {
        base["interval_seconds"] = json!(valid);
        assert!(
            validator.is_valid(&base),
            "connection schema should accept interval_seconds={valid}"
        );
    }

    for invalid in [
        json!(0),
        json!(-1),
        json!("30"),
        json!(30.5),
        json!(true),
        json!(86401),
    ] {
        base["interval_seconds"] = invalid.clone();
        assert!(
            !validator.is_valid(&base),
            "connection schema must reject interval_seconds={invalid}"
        );
    }
}

#[cfg(feature = "airbyte-import")]
#[test]
fn accepted_intervals_for_every_minute_schedule() {
    for interval in [1, 2, 3, 4, 5, 6, 10, 12, 15, 20, 30, 60] {
        let loaded = try_load_legacy(
            &format!("every-min-{interval}"),
            legacy_connection(Some("* * * * *"), Some(json!(interval))),
        )
        .unwrap_or_else(|err| panic!("interval={interval} with `* * * * *` failed: {err}"));
        assert_eq!(loaded.connection_id, "interval-test");
    }
    // `*/1 * * * *` is also a 60-second schedule.
    try_load_legacy(
        "slash-1",
        legacy_connection(Some("*/1 * * * *"), Some(json!(30))),
    )
    .expect("*/1 * * * * with interval 30 must succeed");
}

#[cfg(feature = "airbyte-import")]
#[test]
fn accepted_intervals_for_general_uniform_schedules_and_omitted_default() {
    // Omitted schedule defaults to `*/15 * * * *` (900 s).
    for interval in [15, 20, 30, 60, 900] {
        try_load_legacy(
            &format!("default-sched-{interval}"),
            legacy_connection(None, Some(json!(interval))),
        )
        .unwrap_or_else(|err| panic!("omitted schedule with interval={interval} failed: {err}"));
    }
    // `10` divides 900 cleanly, but 900 / 10 = 90 > 60 starts per request, so refused.
    let too_many = try_load_legacy("default-sched-10", legacy_connection(None, Some(json!(10))))
        .err()
        .expect("omitted schedule (900s) must refuse interval=10 (>60 starts)");
    assert!(
        too_many
            .0
            .iter()
            .any(|d| d.code == "RNL-INTERVAL-SECONDS-INVALID" && d.path == "/interval_seconds"),
        "expected RNL-INTERVAL-SECONDS-INVALID, got {too_many:?}"
    );

    // `*/5 * * * *` (300 s): 10 gives 30 runs <= 60.
    for (idx, (sched, interval)) in [
        ("*/5 * * * *", 10),
        ("*/5 * * * *", 15),
        ("*/5 * * * *", 60),
        ("*/5 * * * *", 300),
        ("0 * * * *", 60),
        ("0 * * * *", 120),
        ("0 */2 * * *", 120),
        ("0 0 * * *", 1440),
        ("0 0 * * *", 3600),
        ("0,30 * * * *", 30),
    ]
    .into_iter()
    .enumerate()
    {
        try_load_legacy(
            &format!("general-{idx}"),
            legacy_connection(Some(sched), Some(json!(interval))),
        )
        .unwrap_or_else(|err| panic!("schedule={sched:?} interval={interval} failed: {err}"));
    }
}

#[test]
fn refused_interval_values_report_registered_diagnostic() {
    let cases = [
        (Some("* * * * *"), json!(0)),
        (Some("*/2 * * * *"), json!(1)),
        (Some("*/5 * * * *"), json!(1)),
        (Some("* * * * *"), json!(9)),
        (Some("* * * * *"), json!(-30)),
        (Some("* * * * *"), json!(30.5)),
        (Some("* * * * *"), json!("30")),
        (Some("* * * * *"), json!(true)),
        (Some("* * * * *"), json!(null)),
        (Some("* * * * *"), json!(25)),
        (Some("* * * * *"), json!(45)),
        (Some("* * * * *"), json!(120)),
        (None, json!(40)),
        (Some("0 * * * *"), json!(30)),
        (Some("0 */2 * * *"), json!(60)),
        (Some("0 0 * * *"), json!(720)),
        (Some("*/7 * * * *"), json!(30)),
        (Some("0,15 * * * *"), json!(30)),
        (Some("0 9-17 * * *"), json!(30)),
        (Some("0 0 * * 1-5"), json!(30)),
    ];
    for (idx, (sched, interval)) in cases.into_iter().enumerate() {
        let err = try_load_legacy(
            &format!("refused-{idx}"),
            legacy_connection(sched, Some(interval.clone())),
        )
        .err()
        .unwrap_or_else(|| panic!("expected refusal for schedule={sched:?} interval={interval}"));
        assert!(
            err.0.iter().any(|d| {
                d.code == "RNL-INTERVAL-SECONDS-INVALID"
                    && d.document == "connection"
                    && d.path == "/interval_seconds"
            }),
            "unexpected diagnostics for schedule={sched:?} interval={interval}: {err:?}"
        );
    }

    // Source-execution path also validates interval_seconds.
    let dir = fixture_dir("source-exec-invalid");
    let source_path = dir.join("source.json");
    std::fs::write(&source_path, serde_json::to_vec(&minimal_source()).unwrap()).unwrap();
    let err = load_source_execution(
        &source_path,
        legacy_connection(Some("* * * * *"), Some(json!(25))),
    )
    .err()
    .expect("load_source_execution must refuse invalid interval_seconds");
    let _ = std::fs::remove_dir_all(&dir);
    assert!(
        err.0
            .iter()
            .any(|d| d.code == "RNL-INTERVAL-SECONDS-INVALID" && d.path == "/interval_seconds"),
        "expected RNL-INTERVAL-SECONDS-INVALID from load_source_execution, got {err:?}"
    );
}

#[cfg(feature = "airbyte-import")]
#[test]
fn interval_seconds_participates_in_connection_digests_only() {
    let base = try_load_legacy("digest-none", legacy_connection(Some("* * * * *"), None)).unwrap();
    let thirty = try_load_legacy(
        "digest-30",
        legacy_connection(Some("* * * * *"), Some(json!(30))),
    )
    .unwrap();
    let fifteen = try_load_legacy(
        "digest-15",
        legacy_connection(Some("* * * * *"), Some(json!(15))),
    )
    .unwrap();

    assert_ne!(
        base.report.connection_sha256,
        thirty.report.connection_sha256
    );
    assert_ne!(
        base.report.connection_semantic_sha256,
        thirty.report.connection_semantic_sha256
    );
    assert_ne!(
        thirty.report.connection_sha256,
        fifteen.report.connection_sha256
    );
    assert_ne!(
        thirty.report.connection_semantic_sha256,
        fifteen.report.connection_semantic_sha256
    );
    assert_eq!(
        base.report.cursor_definition_sha256,
        thirty.report.cursor_definition_sha256
    );
    assert_eq!(
        thirty.report.cursor_definition_sha256,
        fifteen.report.cursor_definition_sha256
    );
}

#[cfg(feature = "airbyte-import")]
#[test]
fn interval_shorter_than_deadline_loads_without_error() {
    let mut conn = legacy_connection(Some("* * * * *"), Some(json!(30)));
    conn["limits"] = json!({ "deadline_seconds": 60 });
    let loaded = try_load_legacy("shorter-than-deadline", conn)
        .expect("interval shorter than deadline must be allowed");
    assert_eq!(loaded.connection_id, "interval-test");
    assert_eq!(
        loaded.plan.interval_config(),
        Some(runnel_core::interval::IntervalConfig {
            interval_seconds: 30,
            period_seconds: 60,
        })
    );
    assert_eq!(loaded.plan.interval_shorter_than_deadline(), Some((30, 60)));

    let mut equal_conn = legacy_connection(Some("* * * * *"), Some(json!(30)));
    equal_conn["limits"] = json!({ "deadline_seconds": 30 });
    let equal_loaded = try_load_legacy("equal-to-deadline", equal_conn).unwrap();
    assert_eq!(equal_loaded.plan.interval_shorter_than_deadline(), None);
}

#[test]
fn a_uniform_schedule_names_its_period_and_the_offset_of_its_first_firing() {
    use runnel_core::interval::{schedule_period_seconds, uniform_schedule};
    assert_eq!(uniform_schedule(None), Some((900, 0)));
    assert_eq!(uniform_schedule(Some("* * * * *")), Some((60, 0)));
    assert_eq!(
        uniform_schedule(Some("17 */6 * * *")),
        Some((21_600, 1_020))
    );
    assert_eq!(uniform_schedule(Some("5,35 * * * *")), Some((1_800, 300)));
    assert_eq!(uniform_schedule(Some("30 2 * * *")), Some((86_400, 9_000)));
    assert_eq!(uniform_schedule(Some("0 9 * * 1-5")), None);
    assert_eq!(uniform_schedule(Some("0,10 * * * *")), None);
    assert_eq!(schedule_period_seconds(Some("17 */6 * * *")), Some(21_600));
}
