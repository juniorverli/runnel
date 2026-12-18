use super::*;
use crate::execution::{ExecutionError, RecordSink, SchemaValidation};

type SinkResult<T> = Result<T, ExecutionError>;
use chrono::{DateTime, Utc};
use serde_json::json;

fn parse(block: Value) -> QualityConfig {
    QualityConfig::parse(&block, "/streams/0/quality").expect("a valid block")
}

fn rejected(block: Value) -> Vec<(&'static str, String)> {
    QualityConfig::parse(&block, "/streams/0/quality")
        .expect_err("an invalid block")
        .into_iter()
        .map(|found| (found.code, found.path))
        .collect()
}

fn now() -> DateTime<Utc> {
    "2026-12-10T12:00:00Z".parse().unwrap()
}

/// One checked stream at index 0 under `config`, read by one run that starts at [`now`].
fn run_of(config: Value) -> QualityRun {
    let mut plan = QualityPlan::default();
    plan.insert(0, "items".to_owned(), parse(config));
    plan.begin(now())
}

fn statuses(report: &QualityReport) -> Vec<(String, CheckStatus)> {
    report
        .results
        .iter()
        .map(|result| (result.check.clone(), result.status))
        .collect()
}

fn records(count: usize) -> Vec<Value> {
    (0..count)
        .map(|id| json!({"id": id, "name": "n"}))
        .collect()
}

#[test]
fn a_block_is_read_with_the_defaults_and_the_limits() {
    let config = parse(json!({
        "min_records": {"count": 10},
        "not_null": {"fields": ["id", "/customer/id"], "on_fail": "warn"},
        "freshness": {"field": "updated_at", "max_age": "PT6H"},
    }));
    assert_eq!(config.min_records.unwrap().on_fail, OnFail::Fail);
    assert_eq!(config.not_null.as_ref().unwrap().on_fail, OnFail::Warn);
    assert_eq!(
        config.freshness.as_ref().unwrap().max_age,
        TimeDelta::hours(6)
    );
    for block in [
        json!({}),
        json!({"unknown": {}}),
        json!({"min_records": {"count": 0}}),
        json!({"min_records": {"count": 1, "on_fail": "ignore"}}),
        json!({"min_records": {"count": 1, "extra": true}}),
        json!({"not_null": {"fields": []}}),
        json!({"not_null": {"fields": ["id", "id"]}}),
        json!({"not_null": {"fields": ["a/b"]}}),
        json!({"freshness": {"field": "t", "max_age": "P1M"}}),
        json!({"freshness": {"field": "t", "max_age": "PT0S"}}),
        json!({"freshness": {"field": "t"}}),
        json!({"valid_records": {"max_invalid_ratio": -0.1}}),
        json!({"valid_records": {"max_invalid_ratio": 1.01}}),
        json!({"valid_records": {"max_invalid_ratio": "0.1"}}),
        json!({"valid_records": {"on_fail": "ignore"}}),
        json!({"valid_records": {"ratio": 0.1}}),
        json!({"valid_records": true}),
    ] {
        assert!(!rejected(block.clone()).is_empty(), "{block}");
    }
    let too_many: Vec<String> = (0..33).map(|index| format!("f{index}")).collect();
    assert!(!rejected(json!({"not_null": {"fields": too_many}})).is_empty());
    let codes = rejected(json!({"min_records": {"count": 0}}));
    assert_eq!(
        codes,
        [(
            CODE_CONFIG,
            "/streams/0/quality/min_records/count".to_owned()
        )]
    );
}

#[test]
fn valid_records_takes_the_short_form_with_no_invalid_record_allowed() {
    let short = parse(json!({"valid_records": {}})).valid_records.unwrap();
    assert_eq!(short.max_invalid_ratio, 0.0);
    assert_eq!(short.on_fail, OnFail::Fail);
    let extended = parse(json!({"valid_records": {"max_invalid_ratio": 0.25, "on_fail": "warn"}}))
        .valid_records
        .unwrap();
    assert_eq!(extended.max_invalid_ratio, 0.25);
    assert_eq!(extended.on_fail, OnFail::Warn);
    assert_eq!(
        parse(json!({"valid_records": {"max_invalid_ratio": 1}}))
            .valid_records
            .unwrap()
            .max_invalid_ratio,
        1.0
    );
    assert_eq!(
        parse(json!({"valid_records": {"max_invalid_ratio": 0.25}})).describe(),
        json!({"valid_records": {"max_invalid_ratio": 0.25, "on_fail": "fail"}})
    );
    assert_eq!(
        rejected(json!({"valid_records": {"max_invalid_ratio": 2}})),
        [(
            CODE_CONFIG,
            "/streams/0/quality/valid_records/max_invalid_ratio".to_owned()
        )]
    );
}

#[test]
fn a_pipeline_check_replaces_the_manifest_default_of_the_same_name() {
    let default = parse(json!({
        "min_records": {"count": 10},
        "not_null": {"fields": ["id"]},
    }));
    let declared = parse(json!({"min_records": {"count": 1, "on_fail": "warn"}}));
    let merged = default.overridden_by(declared);
    assert_eq!(merged.min_records.unwrap().count, 1);
    assert_eq!(merged.min_records.unwrap().on_fail, OnFail::Warn);
    assert!(merged.not_null.is_some());
}

#[test]
fn field_paths_read_columns_pointers_and_the_payload() {
    let record = json!({
        "id": 1,
        "customer": {"id": null, "name": "a"},
        "blob": "{\"inner\": {\"x\": 5}}",
        "_runnel_record_json": "{\"extra\": \"yes\", \"gone\": null}",
    });
    let find = |text: &str| FieldPath::parse(text).unwrap().find(&record);
    assert_eq!(find("id").value(), Some(&json!(1)));
    assert!(find("/customer/id").is_null());
    assert_eq!(find("/customer/name").value(), Some(&json!("a")));
    assert_eq!(find("/blob/inner/x").value(), Some(&json!(5)));
    assert_eq!(find("extra").value(), Some(&json!("yes")));
    assert!(find("gone").is_null());
    assert!(find("missing").is_null());
    assert_eq!(FieldPath::parse("/a~1b").unwrap().as_str(), "/a~1b");
    for bad in [
        "",
        "a/b",
        "/",
        "//a",
        "/a~2",
        &"x".repeat(257),
        "/1/2/3/4/5/6/7/8/9",
    ] {
        assert!(FieldPath::parse(bad).is_none(), "{bad}");
    }
}

#[test]
fn min_records_passes_fails_and_warns() {
    for (count, on_fail, status) in [
        (3, "fail", CheckStatus::Pass),
        (4, "fail", CheckStatus::Fail),
        (4, "warn", CheckStatus::Warn),
        (4, "fail", CheckStatus::Fail),
    ] {
        let mut run = run_of(json!({"min_records": {"count": count, "on_fail": on_fail}}));
        run.observe(0, &records(2));
        run.observe(0, &records(1));
        let (report, failed) = run.finish();
        assert_eq!(statuses(&report), [("min_records".to_owned(), status)]);
        assert_eq!(failed, status == CheckStatus::Fail);
        assert_eq!(report.failed(), failed);
        if status != CheckStatus::Pass {
            assert_eq!(report.results[0].code.as_deref(), Some(CODE_MIN_RECORDS));
        }
    }
}

#[test]
fn not_null_passes_fails_and_warns() {
    let mut rows = records(3);
    rows[1]["name"] = Value::Null;
    rows[2].as_object_mut().unwrap().remove("name");
    for (fields, on_fail, status) in [
        (json!(["id"]), "fail", CheckStatus::Pass),
        (json!(["id", "name"]), "fail", CheckStatus::Fail),
        (json!(["id", "name"]), "warn", CheckStatus::Warn),
    ] {
        let mut run = run_of(json!({"not_null": {"fields": fields, "on_fail": on_fail}}));
        run.observe(0, &rows);
        let (report, failed) = run.finish();
        assert_eq!(statuses(&report), [("not_null".to_owned(), status)]);
        assert_eq!(failed, status == CheckStatus::Fail);
        if status != CheckStatus::Pass {
            assert_eq!(report.results[0].observed["null_counts"]["name"], 2);
            assert_eq!(report.results[0].code.as_deref(), Some(CODE_NOT_NULL));
        }
    }
}

#[test]
fn freshness_passes_fails_and_warns() {
    let rows = vec![
        json!({"t": "2026-12-10T05:00:00Z"}),
        json!({"t": "2026-12-10T09:30:00+00:00"}),
        json!({"t": "2026-12-09 01:00:00"}),
        json!({"t": "not a time"}),
    ];
    for (max_age, on_fail, status) in [
        ("PT3H", "fail", CheckStatus::Pass),
        ("PT2H", "fail", CheckStatus::Fail),
        ("PT2H", "warn", CheckStatus::Warn),
    ] {
        let mut run =
            run_of(json!({"freshness": {"field": "t", "max_age": max_age, "on_fail": on_fail}}));
        run.observe(0, &rows);
        let (report, failed) = run.finish();
        assert_eq!(statuses(&report), [("freshness".to_owned(), status)]);
        assert_eq!(failed, status == CheckStatus::Fail);
        assert_eq!(report.results[0].observed["unreadable_values"], 1);
        assert_eq!(report.results[0].observed["age_seconds"], 9000);
    }
    // A date alone is the start of that day in UTC.
    let mut run = run_of(json!({"freshness": {"field": "t", "max_age": "P2D"}}));
    run.observe(0, &[json!({"t": "2026-12-09"})]);
    let (report, failed) = run.finish();
    assert!(!failed, "{report:?}");
    assert_eq!(report.results[0].observed["age_seconds"], 36 * 3600);
    // No record, no newest value: nothing proves freshness.
    let (report, failed) = run_of(json!({"freshness": {"field": "t", "max_age": "PT3H"}})).finish();
    assert!(failed);
    assert_eq!(report.results[0].observed["newest"], Value::Null);
}

#[test]
fn r14_freshness_ignores_timestamps_beyond_the_clock_skew_allowance() {
    let future = json!({"t": "2026-12-10T12:05:01Z"});
    let stale = json!({"t": "2026-12-10T10:59:59Z"});
    let within_skew = json!({"t": "2026-12-10T14:05:00+02:00"});
    for (records, newest, should_fail) in [
        (vec![future.clone()], Value::Null, true),
        (
            vec![stale, future.clone()],
            json!("2026-12-10T10:59:59.000000Z"),
            true,
        ),
        (
            vec![within_skew, future],
            json!("2026-12-10T12:05:00.000000Z"),
            false,
        ),
    ] {
        let mut run = run_of(json!({"freshness": {"field": "t", "max_age": "PT1H"}}));
        run.observe(0, &records);
        let (report, failed) = run.finish();
        assert_eq!(failed, should_fail, "{report:?}");
        assert_eq!(report.results[0].observed["newest"], newest);
        assert_eq!(report.results[0].observed["future_values"], 1);
        assert_eq!(report.results[0].observed["unreadable_values"], 0);
    }
}

#[test]
fn a_checkpoint_ends_a_commit_unit_and_the_tail_is_its_own_unit() {
    let mut run = run_of(json!({"min_records": {"count": 2}}));
    run.observe(0, &records(2));
    assert!(!run.end_unit(0), "the first unit holds two records");
    run.observe(0, &records(1));
    assert!(run.end_unit(0), "the second unit holds one");
    let report = run.into_report();
    assert_eq!(
        report
            .results
            .iter()
            .map(|r| (r.unit, r.status))
            .collect::<Vec<_>>(),
        [(1, CheckStatus::Pass), (2, CheckStatus::Fail)]
    );
    // A stream that checkpointed and read nothing since has no tail unit to judge.
    let mut run = run_of(json!({"min_records": {"count": 2}}));
    run.observe(0, &records(2));
    run.end_unit(0);
    let (report, failed) = run.finish();
    assert!(!failed);
    assert_eq!(report.results.len(), 1);
}

/// The run's validation of stream 0 so far, as the runner hands it to the sink: cumulative.
fn validated(
    examined: usize,
    mismatching: usize,
    nulled_rows: usize,
) -> BTreeMap<usize, SchemaValidation> {
    let mut nulled = crate::execution::NulledValues::default();
    for _ in 0..nulled_rows {
        nulled.note_row(&["amount".to_owned()]);
    }
    BTreeMap::from([(
        0,
        SchemaValidation::of(
            Some(crate::execution::SourceSchemaObservation {
                examined,
                matching: examined - mismatching,
                mismatching,
            }),
            Some(&nulled),
        ),
    )])
}

#[test]
fn valid_records_passes_fails_and_warns_on_the_ratio_of_invalid_records() {
    // (config, examined, mismatching, rows with a nulled value, status)
    for (config, examined, mismatching, nulled, status) in [
        (json!({}), 10, 0, 0, CheckStatus::Pass),
        (json!({}), 10, 1, 0, CheckStatus::Fail),
        (json!({}), 10, 0, 1, CheckStatus::Fail),
        (
            json!({"max_invalid_ratio": 0.1}),
            10,
            1,
            0,
            CheckStatus::Pass,
        ),
        (
            json!({"max_invalid_ratio": 0.1}),
            10,
            2,
            0,
            CheckStatus::Fail,
        ),
        (
            json!({"max_invalid_ratio": 0.1, "on_fail": "warn"}),
            10,
            2,
            0,
            CheckStatus::Warn,
        ),
        // The same two records counted by both numbers are two invalid records, not four.
        (
            json!({"max_invalid_ratio": 0.2}),
            10,
            2,
            2,
            CheckStatus::Pass,
        ),
    ] {
        let mut run = run_of(json!({"valid_records": config.clone()}));
        run.observe(0, &records(examined));
        run.schema_validations(&validated(examined, mismatching, nulled));
        let (report, failed) = run.finish();
        assert_eq!(
            statuses(&report),
            [("valid_records".to_owned(), status)],
            "{config} {examined} {mismatching} {nulled}"
        );
        assert_eq!(failed, status == CheckStatus::Fail);
        let result = &report.results[0];
        assert_eq!(result.observed["examined"], examined);
        assert_eq!(result.observed["mismatching"], mismatching);
        assert_eq!(result.observed["rows_with_nulled_values"], nulled);
        if status == CheckStatus::Pass {
            assert!(result.code.is_none());
        } else {
            assert_eq!(result.code.as_deref(), Some(CODE_VALID_RECORDS));
        }
        assert_eq!(
            report.failed_codes(),
            if status == CheckStatus::Fail {
                vec![CODE_VALID_RECORDS]
            } else {
                Vec::new()
            }
        );
    }
}

#[test]
fn valid_records_judges_each_commit_unit_by_what_it_added_to_the_run() {
    let mut run = run_of(json!({"valid_records": {"max_invalid_ratio": 0.1}}));
    run.observe(0, &records(10));
    run.schema_validations(&validated(10, 1, 0));
    assert!(
        !run.end_unit(0),
        "one invalid record in ten is at the limit"
    );
    // The second unit reads 10 more records, 5 of them invalid: the run's totals are 20 and 6,
    // but the unit's own are 10 and 5.
    run.observe(0, &records(10));
    run.schema_validations(&validated(20, 6, 0));
    assert!(run.end_unit(0));
    let report = run.into_report();
    assert_eq!(report.results[1].unit, 2);
    assert_eq!(report.results[1].observed["examined"], 10);
    assert_eq!(report.results[1].observed["invalid_records"], 5);
    assert_eq!(report.results[1].observed["invalid_ratio"], 0.5);
}

#[test]
fn valid_records_with_nothing_judged_passes_and_a_stream_without_validation_counts_only_nulled_values()
 {
    let run = run_of(json!({"valid_records": {}}));
    let (report, failed) = run.finish();
    assert!(!failed);
    assert_eq!(report.results[0].observed["invalid_ratio"], 0.0);
    // No validator: nothing examined and nothing mismatching, but a value written as null counts.
    let mut run = run_of(json!({"valid_records": {"max_invalid_ratio": 0.75}}));
    run.observe(0, &records(4));
    run.schema_validations(&validated(0, 0, 3));
    let (report, failed) = run.finish();
    assert!(!failed, "3 of the 4 records received is the limit");
    assert_eq!(report.results[0].observed["records"], 4);
    assert_eq!(report.results[0].observed["invalid_records"], 3);
}

#[test]
fn the_sink_wrapper_gives_the_checks_the_validation_the_runner_hands_it() {
    use crate::execution::quality_sink::QualitySink;
    let mut destination = Counting::default();
    let mut sink = QualitySink::new(&mut destination, run_of(json!({"valid_records": {}})));
    sink.owned_page(0, records(3)).unwrap();
    sink.schema_validations(&validated(3, 1, 0));
    assert_eq!(
        sink.take_checkpoint_objects(0).err(),
        Some(ExecutionError::QualityCheckFailed)
    );
}

#[test]
fn a_stream_with_no_checks_is_not_counted() {
    let mut run = run_of(json!({"min_records": {"count": 1}}));
    run.observe(7, &records(5));
    assert!(!run.checks(7));
    assert!(!run.end_unit(7));
    assert_eq!(run.finish().0.results.len(), 1);
}

#[test]
fn the_state_does_not_grow_with_the_records() {
    let mut run = run_of(json!({
        "min_records": {"count": 1},
        "not_null": {"fields": ["id", "name"]},
        "freshness": {"field": "t", "max_age": "P3660D"},
    }));
    let before = run.retained_bytes();
    let page: Vec<Value> = (0..1_000)
        .map(|id| json!({"id": id, "name": "x".repeat(1_000), "t": "2026-12-10T11:00:00Z"}))
        .collect();
    for _ in 0..200 {
        run.observe(0, &page);
    }
    assert_eq!(
        run.retained_bytes(),
        before,
        "200,000 records of about 1 KB each"
    );
    let (report, failed) = run.finish();
    assert!(!failed);
    assert_eq!(report.results[0].observed["records"], 200_000);
    assert!(report.results.len() <= 3);
}

#[test]
fn results_past_the_cap_drop_passes_and_keep_problems() {
    let mut run = run_of(json!({"min_records": {"count": 2}}));
    for _ in 0..(MAX_RESULTS + 10) {
        run.observe(0, &records(2));
        run.end_unit(0);
    }
    run.observe(0, &records(1));
    assert!(run.end_unit(0));
    let report = run.into_report();
    assert_eq!(report.results.len(), MAX_RESULTS + 1);
    assert_eq!(report.truncated, 10);
    assert!(report.failed());
    assert_eq!(report.failed_codes(), [CODE_MIN_RECORDS]);
}

/// A sink that keeps only what it was told: a count of records and of checkpoints.
#[derive(Default)]
struct Counting {
    records: usize,
    checkpoint_requests: usize,
}

impl RecordSink for Counting {
    fn page(&mut self, _stream_index: usize, records: &[Value]) -> SinkResult<()> {
        self.records += records.len();
        Ok(())
    }

    fn take_checkpoint_objects(
        &mut self,
        _stream_index: usize,
    ) -> SinkResult<Option<Vec<crate::commit::ObjectRef>>> {
        self.checkpoint_requests += 1;
        Ok(None)
    }
}

#[test]
fn the_sink_wrapper_passes_pages_on_and_stops_a_failed_checkpoint() {
    use crate::execution::quality_sink::QualitySink;
    let mut destination = Counting::default();
    {
        let mut sink = QualitySink::new(
            &mut destination,
            run_of(json!({"min_records": {"count": 3}})),
        );
        sink.owned_page(0, records(2)).unwrap();
        sink.page(0, &records(1)).unwrap();
        sink.page(9, &records(4)).unwrap();
        // A columnar page of a checked stream is declined so its rows arrive as counted records;
        // a stream with no checks keeps the destination's answer.
        assert!(!sink.typed_page(0, &()).unwrap());
        assert!(!sink.typed_page(9, &()).unwrap());
        assert!(sink.take_checkpoint_objects(0).unwrap().is_none());
        sink.page(0, &records(1)).unwrap();
        assert_eq!(
            sink.take_checkpoint_objects(0).err(),
            Some(ExecutionError::QualityCheckFailed)
        );
    }
    assert_eq!(destination.records, 8, "every page reached the destination");
    assert_eq!(
        destination.checkpoint_requests, 1,
        "the unit that failed was never offered to the destination"
    );
}

#[test]
fn a_source_family_with_its_own_document_refuses_a_quality_block() {
    let mut errors = Vec::new();
    super::refuse_for_family(
        &json!({"streams": [{"name": "a"}, {"name": "b", "quality": {"min_records": {"count": 1}}}]}),
        &mut errors,
    );
    assert_eq!(errors.len(), 1);
    assert_eq!(errors[0].code, super::CODE_SOURCE_UNSUPPORTED);
    assert_eq!(errors[0].path, "/streams/1/quality");
    let mut none = Vec::new();
    super::refuse_for_family(&json!({"streams": [{"name": "a"}]}), &mut none);
    assert!(none.is_empty());
}
