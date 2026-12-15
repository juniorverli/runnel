use super::*;

fn scope() -> Scope {
    Scope {
        pipeline_id: Some("orders".to_owned()),
        run_id: Some("run-1".to_owned()),
        stop: None,
    }
}

/// The line the shared emitter prints for `event`, as a reader of the log sees it.
fn line(event: &Value) -> Value {
    log::format_event(event)
}

#[test]
fn a_stop_is_one_line_whose_closed_fields_are_top_level_keys() {
    let printed = line(&stopped_event(
        Stop::of(&StopReason::CircuitOpen),
        Some("ENR-CIRCUIT-OPEN"),
        Some("model"),
        &scope(),
    ));
    assert_eq!(printed["event"], "runnel_enrich_stopped");
    assert_eq!(printed["severity"], "ERROR");
    assert_eq!(printed["level"], "ERROR");
    assert_eq!(printed["component"], "enrich");
    assert_eq!(printed["reason"], "circuit_open");
    assert_eq!(printed["code"], "ENR-CIRCUIT-OPEN");
    assert_eq!(printed["step"], "model");
    assert_eq!(printed["pipeline_id"], "orders");
    assert_eq!(printed["run_id"], "run-1");
    let summary = printed["message"].as_str().unwrap();
    assert!(
        summary.starts_with("[ERROR] runnel_enrich_stopped conn=orders"),
        "{summary}"
    );
}

#[test]
fn a_token_limit_and_a_cancellation_are_warnings_and_every_other_stop_is_an_error() {
    for stop in [Stop::TOKEN_LIMIT, Stop::of(&StopReason::Cancelled)] {
        assert_eq!(
            stopped_event(stop, None, None, &scope())["severity"],
            "WARNING"
        );
    }
    for stop in [
        Stop::WORKER_PANIC,
        Stop::REFUSED,
        Stop::INPUT_FAILED,
        Stop::BATCH_FAILED,
        Stop::NOT_STARTED,
        Stop::CACHE_FAILED,
        Stop::of(&StopReason::Auth),
        Stop::of(&StopReason::CircuitOpen),
    ] {
        assert_eq!(
            stopped_event(stop, None, None, &scope())["severity"],
            "ERROR"
        );
    }
}

#[test]
fn the_stop_names_are_the_closed_set() {
    let names = [
        Stop::WORKER_PANIC,
        Stop::REFUSED,
        Stop::INPUT_FAILED,
        Stop::BATCH_FAILED,
        Stop::NOT_STARTED,
        Stop::CACHE_FAILED,
        Stop::TOKEN_LIMIT,
    ]
    .map(Stop::name);
    assert_eq!(
        names,
        [
            "worker_panic",
            "refused",
            "input_failed",
            "batch_failed",
            "not_started",
            "cache_failed",
            "token_limit",
        ]
    );
}

#[test]
fn only_a_registered_code_reaches_the_line() {
    for text in [
        "canary text",
        "ENR-lower",
        "RNL-lower",
        "RNL-ok but with spaces",
        "/tmp/secret/path.json",
        "ENR-ok but with spaces",
        "",
    ] {
        let event = stopped_event(Stop::REFUSED, Some(text), None, &scope());
        assert!(event.get("code").is_none(), "{text:?} passed as a code");
    }
    let event = stopped_event(Stop::REFUSED, Some("ENR-ITEM-LIMIT"), None, &scope());
    assert_eq!(event["code"], "ENR-ITEM-LIMIT");
    let event = stopped_event(
        Stop::REFUSED,
        Some("RNL-ENRICH-SKIP-INVALID"),
        None,
        &scope(),
    );
    assert_eq!(event["code"], "RNL-ENRICH-SKIP-INVALID");
}

#[test]
fn a_line_without_a_scope_has_no_pipeline_and_no_run() {
    let empty = Scope {
        pipeline_id: None,
        run_id: None,
        stop: None,
    };
    let event = stopped_event(Stop::NOT_STARTED, None, None, &empty);
    assert!(event.get("pipeline_id").is_none());
    assert!(event.get("run_id").is_none());
    assert!(event.get("code").is_none());
    assert!(event.get("step").is_none());
}

#[test]
fn a_warning_names_its_closed_reason_and_carries_no_text() {
    let reasons = [
        Warning::StatsNotRecorded,
        Warning::BatchCallRetried,
        Warning::BatchJobResubmitted,
        Warning::HoldNotReleased,
        Warning::DriftCheckFailed,
        Warning::TaxonomyDrifted,
        Warning::ProposedEventNotSent,
    ]
    .map(Warning::name);
    assert_eq!(
        reasons,
        [
            "stats_not_recorded",
            "batch_call_retried",
            "batch_job_resubmitted",
            "hold_not_released",
            "drift_check_failed",
            "taxonomy_drifted",
            "proposed_event_not_sent",
        ]
    );
    let printed = line(&warning_event(
        Warning::HoldNotReleased,
        Some("batch_job"),
        &scope(),
    ));
    assert_eq!(printed["event"], "runnel_enrich_warning");
    assert_eq!(printed["severity"], "WARNING");
    assert_eq!(printed["reason"], "hold_not_released");
    assert_eq!(printed["step"], "batch_job");
    assert_eq!(printed["pipeline_id"], "orders");
    let mut keys: Vec<&str> = printed
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect();
    keys.sort_unstable();
    assert_eq!(
        keys,
        [
            "component",
            "event",
            "level",
            "message",
            "pipeline_id",
            "reason",
            "run_id",
            "severity",
            "step",
        ]
    );
}

#[test]
fn the_ledger_entry_is_an_info_line_with_the_entry_as_a_field() {
    let printed = line(&ledger_entry_event("0123456789abcdef", &scope()));
    assert_eq!(printed["event"], "runnel_enrich_ledger_entry");
    assert_eq!(printed["severity"], "INFO");
    assert_eq!(printed["ledger_entry"], "0123456789abcdef");
}

#[test]
fn the_first_stop_of_a_run_is_the_one_that_is_counted_and_a_new_run_forgets_it() {
    // The process-wide scope is shared by every test of the crate, so the rule is tested on a scope
    // of its own.
    let mut run = Scope::of("orders", Some("run-1"));
    assert_eq!(run.stop, None);
    run.note(Stop::CACHE_FAILED);
    run.note(Stop::REFUSED);
    assert_eq!(run.stop, Some(Stop::CACHE_FAILED));
    let next = Scope::of("orders", Some("run-2"));
    assert_eq!(next.stop, None);
    assert_eq!(next.run_id.as_deref(), Some("run-2"));
}
