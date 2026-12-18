use super::*;
use serde_json::json;

#[test]
fn every_pipeline_limit_bound_is_one_a_run_accepts() {
    let set = |field: &str, value: u64| {
        let pipeline = PipelineLimits::from_pipeline(&json!({"limits": {field: value}}));
        let mut limits = Limits::run_default();
        let size = |v: Option<usize>| v.unwrap_or(usize::MAX);
        match field {
            "max_requests" => limits.requests = size(pipeline.requests),
            "max_pages" => limits.pages = size(pipeline.pages),
            "max_records" => limits.records = size(pipeline.records),
            "max_response_bytes" => limits.response_bytes = size(pipeline.response_bytes),
            "max_total_bytes" => limits.total_bytes = size(pipeline.total_bytes),
            "max_partitions" => limits.partitions = size(pipeline.partitions),
            "max_retries" => limits.retries = size(pipeline.retries),
            "max_retry_delay_seconds" => {
                limits.retry_delay = Duration::from_secs(pipeline.retry_delay_seconds.unwrap())
            }
            "deadline_seconds" => {
                limits.elapsed = Duration::from_secs(pipeline.deadline_seconds.unwrap())
            }
            other => panic!("{other} has no mapping"),
        }
        limits
    };
    assert!(Limits::run_default().validate(Mode::Extract).is_ok());
    for (field, low, high) in PIPELINE_LIMIT_FIELDS {
        for value in [*low, *high] {
            assert!(
                set(field, value).validate(Mode::Extract).is_ok(),
                "{field} = {value}"
            );
        }
        // One past the top is refused by the pipeline, and would be by the run.
        assert_eq!(
            PipelineLimits::from_pipeline(&json!({"limits": {*field: high + 1}})),
            PipelineLimits::default(),
            "{field}"
        );
    }
}

#[test]
fn each_pipeline_limit_lands_in_its_own_field() {
    let pipeline = PipelineLimits::from_pipeline(&json!({"limits": {
        "max_requests": 11, "max_pages": 12, "max_records": 13, "max_response_bytes": 14,
        "max_total_bytes": 15, "max_partitions": 16, "max_retries": 7,
        "max_retry_delay_seconds": 18, "deadline_seconds": 1900
    }}));
    assert_eq!(
        pipeline,
        PipelineLimits {
            requests: Some(11),
            pages: Some(12),
            records: Some(13),
            response_bytes: Some(14),
            total_bytes: Some(15),
            partitions: Some(16),
            retries: Some(7),
            retry_delay_seconds: Some(18),
            deadline_seconds: Some(1900),
        }
    );
}

#[test]
fn the_soft_stop_is_eighty_percent_unless_the_pipeline_sets_it_in_range() {
    assert_eq!(pipeline_soft_stop(&json!({})), DEFAULT_SOFT_STOP);
    assert_eq!(
        pipeline_soft_stop(&json!({"limits": {}})),
        DEFAULT_SOFT_STOP
    );
    assert_eq!(
        pipeline_soft_stop(&json!({"limits": {"soft_stop": 0.5}})),
        0.5
    );
    assert_eq!(
        pipeline_soft_stop(&json!({"limits": {"soft_stop": 1}})),
        1.0
    );
    for refused in [
        json!(0.05),
        json!(1.5),
        json!("0.5"),
        json!(null),
        json!(-1),
    ] {
        assert_eq!(
            pipeline_soft_stop(&json!({"limits": {"soft_stop": refused}})),
            DEFAULT_SOFT_STOP,
            "{refused}"
        );
    }
}

#[test]
fn the_soft_stop_is_a_known_limit_that_takes_a_fraction_and_nothing_else() {
    let validate = |value: serde_json::Value| {
        let mut diagnostics = Vec::new();
        validate_pipeline_limits(&json!({"limits": {"soft_stop": value}}), &mut diagnostics);
        diagnostics
    };
    for accepted in [json!(0.1), json!(0.8), json!(1), json!(1.0)] {
        assert!(validate(accepted.clone()).is_empty(), "{accepted}");
    }
    for refused in [
        json!(0),
        json!(0.09),
        json!(1.01),
        json!("0.8"),
        json!(true),
    ] {
        let diagnostics = validate(refused.clone());
        assert_eq!(diagnostics.len(), 1, "{refused}");
        assert_eq!(diagnostics[0].code, "RNL-PIPELINE-LIMITS-INVALID");
        assert_eq!(diagnostics[0].path, "/limits/soft_stop");
    }
}
