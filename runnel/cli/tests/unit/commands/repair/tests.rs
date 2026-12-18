//! The text and the JSON of the repair commands, proved on plain data: no destination, no source.
use super::report::{CountReport, Outcome, PlanDisposition, PlanReport, RunSummary};
use super::shared::{RunArguments, manifest_allows_repair, quote, rfc};
use chrono::{DateTime, TimeZone, Utc};
use runnel_core::commit::{
    CursorIdentity, DayCount, REPAIR_ENTRY_SCHEMA_VERSION, RepairCounts, RepairDedup, RepairEntry,
    RepairStatus, ViewCounts, analyze_days, range_days,
};
use runnel_core::execution::RepairStop;
use runnel_core::mapping::OutputIdentity;
use serde_json::{Value, json};

fn day(number: u32) -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 1, number, 0, 0, 0).unwrap()
}

fn arguments() -> RunArguments {
    RunArguments {
        pipeline: "pipelines/example items/pipeline.yaml".into(),
        stream: "items".into(),
        from: day(1),
        to: day(31),
        dedup: RepairDedup::Replace,
        step: "P10D".into(),
        allow_before_start_date: false,
        client_side_range: false,
    }
}

fn entry(
    status: RepairStatus,
    windows: u64,
    done_through: DateTime<Utc>,
    written: u64,
) -> RepairEntry {
    RepairEntry {
        schema_version: REPAIR_ENTRY_SCHEMA_VERSION,
        id: "r1".into(),
        key: "k".repeat(64),
        stream: serde_json::to_string(&(None::<&str>, "items")).unwrap(),
        from: day(1),
        to: day(31),
        dedup: RepairDedup::Replace,
        cursor_identity: CursorIdentity {
            manifest_version: "1".into(),
            manifest_sha256: "a".repeat(64),
            cursor_definition_sha256: "b".repeat(64),
            cursor_meaning: None,
        },
        output_identity: OutputIdentity {
            schema: "s".into(),
            format: "parquet".into(),
        },
        live_cursor_at_creation: "2026-03-05".into(),
        status,
        done_through,
        windows_committed: windows,
        last_step: "P10D".into(),
        counts: RepairCounts {
            rows_written: written,
            rows_outside_range: 1,
            ..RepairCounts::default()
        },
        runs: 1,
        created_at: day(2),
        updated_at: day(2),
        completed_at: None,
    }
}

fn outcome<'a>(
    arguments: &'a RunArguments,
    before: Option<&'a RepairEntry>,
    after: Option<&'a RepairEntry>,
    run: Option<RunSummary<'a>>,
    remaining: u64,
) -> Outcome<'a> {
    Outcome {
        stream: "items".into(),
        from: day(1),
        to: day(31),
        dedup: "replace",
        step: "P10D".into(),
        known_repair_id: before.map(|entry| entry.id.clone()),
        run_id: Some("repair-r1-2".into()),
        before,
        after,
        run,
        runs: 1,
        windows_remaining: remaining,
        arguments,
    }
}

fn succeeded(stop: Option<RepairStop>) -> RunSummary<'static> {
    RunSummary {
        state: "succeeded",
        error_code: None,
        stop,
        manifest: None,
    }
}

fn keys(value: &Value) -> Vec<&str> {
    let mut keys = value
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect::<Vec<_>>();
    keys.sort_unstable();
    keys
}

#[test]
fn a_word_is_quoted_only_when_the_shell_needs_it() {
    assert_eq!(quote("pipelines/a-b_c.yaml"), "pipelines/a-b_c.yaml");
    assert_eq!(quote("my pipeline.yaml"), "'my pipeline.yaml'");
    assert_eq!(quote("it's"), "'it'\\''s'");
    assert_eq!(quote(""), "''");
}

#[test]
fn the_command_repeats_the_arguments_exactly() {
    let mut arguments = arguments();
    assert_eq!(
        arguments.command(),
        "runnel repair run --pipeline 'pipelines/example items/pipeline.yaml' --stream items \\\n    --from 2026-01-01T00:00:00Z --to 2026-01-31T00:00:00Z --dedup replace --step P10D"
    );
    arguments.allow_before_start_date = true;
    assert!(
        arguments
            .command()
            .ends_with(" --step P10D --allow-before-start-date")
    );
    assert_eq!(
        arguments.value(),
        json!({
            "pipeline": "pipelines/example items/pipeline.yaml",
            "stream": "items",
            "from": "2026-01-01T00:00:00Z",
            "to": "2026-01-31T00:00:00Z",
            "dedup": "replace",
            "step": "P10D",
            "allow_before_start_date": true,
        })
    );
}

#[test]
fn the_run_json_has_the_fields_of_the_reference_and_no_other() {
    let arguments = arguments();
    let before = entry(RepairStatus::Open, 1, day(11), 5);
    let after = entry(RepairStatus::Open, 3, day(31), 12);
    let report = outcome(
        &arguments,
        Some(&before),
        Some(&after),
        Some(succeeded(Some(RepairStop::WindowLimit))),
        1,
    );
    let value = report.value();
    assert_eq!(
        keys(&value),
        [
            "checkpoint_outputs",
            "dedup",
            "done_through",
            "error_code",
            "publication_warnings",
            "ran",
            "range",
            "repair_id",
            "repair_status",
            "rows",
            "run_arguments",
            "run_id",
            "run_record",
            "run_state",
            "runs",
            "step",
            "stopped_by",
            "windows",
        ]
    );
    assert_eq!(value["repair_id"], "r1");
    assert_eq!(value["repair_status"], "open");
    assert_eq!(value["ran"], true);
    assert_eq!(value["run_id"], "repair-r1-2");
    assert_eq!(value["run_state"], "succeeded");
    assert_eq!(value["error_code"], Value::Null);
    assert_eq!(value["stopped_by"], "window_limit");
    assert_eq!(value["done_through"], "2026-01-31T00:00:00Z");
    assert_eq!(
        value["windows"],
        json!({"committed_this_run": 2, "committed_total": 3, "total": 4, "remaining": 1})
    );
    assert_eq!(
        value["rows"],
        json!({
            "written": 7,
            "skipped_existing": 0,
            "skipped_unchanged": 0,
            "outside_range": 0,
            "existing_without_key": 0,
            "removed": 0,
        })
    );
    assert_eq!(value["checkpoint_outputs"], json!([]));
    assert_eq!(value["run_record"], Value::Null);
    assert_eq!(value["publication_warnings"], json!([]));
    assert_eq!(value["run_arguments"], arguments.value());
    assert_eq!(
        value["range"],
        json!({"from": rfc(day(1)), "to": rfc(day(31))})
    );
}

#[test]
fn a_run_that_reaches_the_end_is_complete_and_has_no_arguments_left() {
    let arguments = arguments();
    let before = entry(RepairStatus::Open, 2, day(21), 9);
    let mut after = entry(RepairStatus::Complete, 3, day(31), 12);
    after.completed_at = Some(day(3));
    let report = outcome(
        &arguments,
        Some(&before),
        Some(&after),
        Some(succeeded(None)),
        0,
    );
    let value = report.value();
    assert_eq!(value["repair_status"], "complete");
    assert_eq!(value["stopped_by"], "range_end");
    assert_eq!(value["run_arguments"], Value::Null);
    let lines = report.lines();
    assert_eq!(lines[0], "Repair r1 (items): complete");
    assert!(lines.iter().all(|line| !line.starts_with("Continue with")));
}

#[test]
fn a_repair_already_complete_ran_nothing() {
    let arguments = arguments();
    let done = entry(RepairStatus::Complete, 3, day(31), 12);
    let mut report = outcome(&arguments, Some(&done), Some(&done), None, 0);
    report.runs = 0;
    let value = report.value();
    assert_eq!(value["ran"], false);
    assert_eq!(value["run_id"], Value::Null);
    assert_eq!(value["run_state"], Value::Null);
    assert_eq!(value["stopped_by"], Value::Null);
    assert_eq!(value["runs"], 0);
    assert_eq!(value["windows"]["committed_this_run"], 0);
    assert_eq!(value["repair_status"], "complete");
    let lines = report.lines();
    assert!(lines[0].contains("is complete"), "{lines:?}");
    assert!(lines[0].ends_with("Nothing ran."), "{lines:?}");
}

#[test]
fn a_failed_run_reports_its_code_and_stops_by_failure() {
    let arguments = arguments();
    let after = entry(RepairStatus::Open, 1, day(11), 5);
    let failed = RunSummary {
        state: "failed",
        error_code: Some("RNL-REPAIR-CURSOR-MISSING".into()),
        stop: None,
        manifest: None,
    };
    let report = outcome(&arguments, None, Some(&after), Some(failed), 2);
    let value = report.value();
    assert_eq!(value["run_state"], "failed");
    assert_eq!(value["error_code"], "RNL-REPAIR-CURSOR-MISSING");
    assert_eq!(value["stopped_by"], "failure");
    assert_eq!(value["windows"]["committed_this_run"], 1);
    assert_eq!(value["rows"]["written"], 5);
    let lines = report.lines();
    assert!(lines.contains(&"Outcome code: RNL-REPAIR-CURSOR-MISSING".to_owned()));
    assert!(lines.contains(&"Stopped by: failure".to_owned()));
    assert!(lines.contains(&"Continue with:".to_owned()));
}

#[test]
fn a_cancelled_run_stops_by_cancellation_and_a_stop_names_its_reason() {
    let arguments = arguments();
    let after = entry(RepairStatus::Open, 1, day(11), 5);
    let cancelled = RunSummary {
        state: "cancelled",
        error_code: Some("cancelled".into()),
        stop: None,
        manifest: None,
    };
    let report = outcome(&arguments, None, Some(&after), Some(cancelled), 2);
    assert_eq!(report.value()["stopped_by"], "cancelled");
    for (stop, name) in [
        (RepairStop::WindowLimit, "window_limit"),
        (RepairStop::Deadline, "deadline"),
        (RepairStop::Yield, "yield"),
    ] {
        let report = outcome(
            &arguments,
            None,
            Some(&after),
            Some(succeeded(Some(stop))),
            2,
        );
        assert_eq!(report.value()["stopped_by"], name);
    }
    // A run that ended with windows left and no reason has none to report.
    let report = outcome(&arguments, None, Some(&after), Some(succeeded(None)), 2);
    assert_eq!(report.value()["stopped_by"], Value::Null);
}

/// The counts of a stream that is not date-partitioned: one folder, 40 rows in all.
fn whole_stream_count() -> CountReport {
    CountReport {
        basis: "metadata",
        partition_column: None,
        partition_is_cursor: false,
        analysis: None,
        days: range_days(day(1), day(4)),
        whole_view: DayCount {
            objects: 5,
            rows: 40,
        },
        partial: false,
        counted_through: None,
        source_days: None,
        table: false,
        daily_unavailable: false,
    }
}

/// The counts of a stream partitioned on its cursor: January 1 to 6 with rows on 1, 2, 4 and 6.
fn daily_count(partition_column: &str, is_cursor: bool) -> CountReport {
    let mut counts = ViewCounts::default();
    for (n, rows) in [(1, 100), (2, 10), (4, 90), (6, 110), (30, 7)] {
        counts.days.insert(
            chrono::NaiveDate::from_ymd_opt(2026, 1, n).unwrap(),
            DayCount { objects: 1, rows },
        );
    }
    CountReport {
        basis: "metadata",
        partition_column: Some(partition_column.into()),
        partition_is_cursor: is_cursor,
        analysis: Some(analyze_days(&counts, day(1), day(7), Some(day(1)), 0.5)),
        days: range_days(day(1), day(7)),
        whole_view: counts.total(),
        partial: false,
        counted_through: None,
        source_days: None,
        table: false,
        daily_unavailable: false,
    }
}

fn plan<'a>(arguments: &'a RunArguments, disposition: PlanDisposition) -> PlanReport<'a> {
    plan_with(arguments, disposition, whole_stream_count())
}

fn plan_with<'a>(
    arguments: &'a RunArguments,
    disposition: PlanDisposition,
    count: CountReport,
) -> PlanReport<'a> {
    PlanReport {
        pipeline_id: "example-items".into(),
        stream: "items".into(),
        from: day(1),
        to: day(31),
        from_argument: false,
        to_argument: true,
        start_date: day(1),
        live_cursor: "2026-03-05".into(),
        cursor_field: "updated_at".into(),
        step: "P10D".into(),
        step_basis: "manifest",
        windows: 3,
        whole_range: false,
        partitions: None,
        dedup: "replace",
        dedup_basis: "no_primary_key",
        primary_key: None,
        count,
        overlapping: vec![entry(RepairStatus::Open, 1, day(11), 5)],
        disposition,
        arguments,
    }
}

#[test]
fn the_plan_json_has_the_resolved_fields_and_run_arguments_that_run_unchanged() {
    let arguments = arguments();
    let report = plan(&arguments, PlanDisposition::New);
    let value = report.value();
    assert_eq!(
        keys(&value),
        [
            "count",
            "cursor_field",
            "days",
            "days_missing_before_first",
            "dedup",
            "first_day_with_rows",
            "gaps",
            "live_cursor",
            "median_rows",
            "overlapping_repairs",
            "pipeline_id",
            "range",
            "repair_id",
            "rows_before_start_date",
            "run_arguments",
            "start_date",
            "step",
            "stream",
            "totals",
            "warnings",
            "windows",
        ]
    );
    assert_eq!(
        value["range"],
        json!({
            "from": "2026-01-01T00:00:00Z",
            "to": "2026-01-31T00:00:00Z",
            "from_basis": "start_date",
            "to_basis": "argument",
        })
    );
    assert_eq!(value["step"], json!({"value": "P10D", "basis": "manifest"}));
    assert_eq!(
        value["dedup"],
        json!({"value": "replace", "basis": "no_primary_key", "primary_key": null})
    );
    assert_eq!(value["windows"], 3);
    assert_eq!(value["repair_id"], Value::Null);
    assert_eq!(
        value["overlapping_repairs"],
        json!([{"id": "r1", "status": "open", "from": "2026-01-01T00:00:00Z", "to": "2026-01-31T00:00:00Z"}])
    );
    assert_eq!(value["warnings"][0]["code"], "period_replaced");
    assert_eq!(value["run_arguments"], arguments.value());
}

#[test]
fn the_plan_says_which_repair_its_arguments_continue() {
    let arguments = arguments();
    let open = plan(
        &arguments,
        PlanDisposition::Continue {
            id: "r4".into(),
            done_through: day(11),
        },
    );
    assert_eq!(open.value()["repair_id"], "r4");
    assert!(
        open.lines().contains(
            &"Repair r4 is open: the run continues after 2026-01-11T00:00:00Z.".to_owned()
        )
    );
    let complete = plan(&arguments, PlanDisposition::Complete { id: "r4".into() });
    assert_eq!(complete.value()["repair_id"], "r4");
    let text = plan(&arguments, PlanDisposition::New).lines().join("\n");
    assert!(text.starts_with("Repair plan: example-items, stream items\nRange: 2026-01-01T00:00:00Z to 2026-01-31T00:00:00Z\n"));
    assert!(text.contains("  to: the --to argument"));
    assert!(
        text.contains(
            "Windows: 3 windows of P10D (the manifest's step), on cursor field updated_at"
        )
    );
    assert!(text.contains("Run this repair with:\n  runnel repair run --pipeline"));
}

#[test]
fn a_date_partitioned_plan_counts_each_day_and_lists_the_gaps_as_ranges() {
    let arguments = arguments();
    let report = plan_with(
        &arguments,
        PlanDisposition::New,
        daily_count("updated_at", true),
    );
    let value = report.value();
    assert_eq!(
        value["count"],
        json!({
            "basis": "metadata",
            "partition_column": "updated_at",
            "partition_is_cursor": true,
            "partial": false,
            "counted_through": null,
        })
    );
    // Six days of the range, oldest first; the 30th lies outside it and is not listed.
    let days = value["days"].as_array().unwrap();
    assert_eq!(days.len(), 6);
    assert_eq!(
        days[0],
        json!({"day": "2026-01-01", "objects": 1, "rows": 100, "source_rows": null,
               "would_write": null, "would_skip": null, "flag": null})
    );
    let flags: Vec<_> = days.iter().map(|day| day["flag"].clone()).collect();
    assert_eq!(
        flags,
        [
            json!(null),
            json!("low"),
            json!("empty"),
            json!(null),
            json!("empty"),
            json!(null)
        ]
    );
    assert_eq!(value["median_rows"], 95);
    assert_eq!(value["first_day_with_rows"], "2026-01-01");
    assert_eq!(value["days_missing_before_first"], 0);
    assert_eq!(value["rows_before_start_date"], 0);
    assert_eq!(value["totals"], json!({"objects": 4, "rows": 310}));
    assert_eq!(
        value["gaps"],
        json!([
            {"from": "2026-01-02T00:00:00Z", "to": "2026-01-04T00:00:00Z", "days": 2},
            {"from": "2026-01-05T00:00:00Z", "to": "2026-01-06T00:00:00Z", "days": 1},
        ])
    );
    let codes: Vec<_> = value["warnings"]
        .as_array()
        .unwrap()
        .iter()
        .map(|warning| warning["code"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(codes, ["period_replaced"]);
    let text = report.lines().join("\n");
    assert!(text.contains("Counts: 4 objects, 310 rows committed in the range"));
    assert!(text.contains("  Gap: 2026-01-02T00:00:00Z to 2026-01-04T00:00:00Z (2 days)."));
}

#[test]
fn a_plan_says_when_the_days_are_not_the_cursor_days() {
    let arguments = arguments();
    let value = plan_with(
        &arguments,
        PlanDisposition::New,
        daily_count("created_at", false),
    )
    .value();
    assert_eq!(value["count"]["partition_column"], "created_at");
    assert_eq!(value["count"]["partition_is_cursor"], false);
    let codes: Vec<_> = value["warnings"]
        .as_array()
        .unwrap()
        .iter()
        .map(|warning| warning["code"].clone())
        .collect();
    assert!(codes.contains(&json!("partition_day_is_not_cursor_day")));
}

#[test]
fn a_stream_that_is_not_date_partitioned_gets_totals_and_says_so() {
    let arguments = arguments();
    let report = plan(&arguments, PlanDisposition::New);
    let value = report.value();
    assert_eq!(value["count"]["partition_column"], Value::Null);
    assert_eq!(value["totals"], json!({"objects": 5, "rows": 40}));
    assert_eq!(value["gaps"], json!([]));
    assert_eq!(value["median_rows"], Value::Null);
    assert_eq!(value["first_day_with_rows"], Value::Null);
    assert_eq!(value["days_missing_before_first"], Value::Null);
    assert_eq!(value["rows_before_start_date"], Value::Null);
    // The days of the range are listed, with no count to give them.
    let days = value["days"].as_array().unwrap();
    assert_eq!(days.len(), 3);
    assert_eq!(
        days[0],
        json!({"day": "2026-01-01", "objects": null, "rows": null, "source_rows": null,
               "would_write": null, "would_skip": null, "flag": null})
    );
    assert_eq!(value["warnings"][1]["code"], "not_date_partitioned");
    assert!(report.lines().contains(
        &"Counts: the stream is not date-partitioned: 5 objects, 40 rows in all.".to_owned()
    ));
}

#[test]
fn a_destination_that_declares_no_repair_is_refused_with_its_own_reason() {
    use crate::commands::open::repair_refusal_detail;
    for supported in [
        "gcs",
        "s3",
        "azure_blob",
        "local",
        "postgres",
        "mysql",
        "mssql",
        "duckdb",
        "snowflake",
        "redshift",
    ] {
        assert_eq!(
            manifest_allows_repair(supported, None),
            Ok(()),
            "{supported}"
        );
        for dedup in [
            RepairDedup::Replace,
            RepairDedup::SkipExisting,
            RepairDedup::WhenChanged,
        ] {
            assert_eq!(
                manifest_allows_repair(supported, Some(dedup)),
                Ok(()),
                "{supported} {dedup:?}"
            );
        }
    }
    let code = runnel_core::destinations::REPAIR_DESTINATION_UNSUPPORTED;
    let reasons = [
        ("bigquery", "load jobs"),
        ("databricks", "staged files"),
        ("clickhouse", "no commit pointer"),
        ("pubsub", "no table of rows"),
        ("kafka", "no table of rows"),
        ("sheets", "no table of rows"),
        ("devnull", "no table of rows"),
    ];
    for (destination, reason) in reasons {
        assert_eq!(
            manifest_allows_repair(destination, None),
            Err(code),
            "{destination}"
        );
        let detail = repair_refusal_detail(code, destination);
        assert!(detail.contains(destination), "{detail}");
        assert!(detail.contains(reason), "{destination}: {detail}");
        assert!(detail.contains("docs/reference/repair.md"), "{detail}");
    }
    let mode = repair_refusal_detail("RNL-REPAIR-WRITE-MODE-UNSUPPORTED", "postgres");
    assert!(
        mode.contains("write_mode must be append or append_deduped"),
        "{mode}"
    );
}
