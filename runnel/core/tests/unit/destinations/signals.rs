use super::*;
use crate::sources::failure::{is_safe_token, take_failure};

#[test]
fn every_class_is_a_distinct_safe_token() {
    let labels: std::collections::BTreeSet<_> =
        Reason::ALL.iter().map(|reason| reason.as_str()).collect();
    assert_eq!(labels.len(), Reason::ALL.len());
    assert!(labels.iter().all(|label| is_safe_token(label)));
}

#[test]
fn a_status_has_the_class_of_its_range() {
    for (status, reason) in [
        (401, Reason::Unauthenticated),
        (403, Reason::Forbidden),
        (404, Reason::NotFound),
        (408, Reason::Timeout),
        (429, Reason::RateLimited),
        (500, Reason::Server),
        (503, Reason::Server),
        (400, Reason::Other),
        (409, Reason::Precondition),
        (412, Reason::Precondition),
        (302, Reason::Other),
        (0, Reason::Other),
    ] {
        assert_eq!(Reason::of_status(status), reason, "{status}");
    }
}

#[test]
fn a_commit_error_has_a_class_and_the_rest_is_other() {
    for (error, reason) in [
        (CommitError::Cancelled, Reason::Cancelled),
        (CommitError::LeaseExpired, Reason::Timeout),
        (CommitError::FencedOwner, Reason::Precondition),
        (CommitError::ConcurrentModification, Reason::Precondition),
        (CommitError::StoreFailure, Reason::Storage),
        (CommitError::OutcomeUnknown, Reason::Transport),
        (CommitError::InvalidPointer, Reason::Other),
    ] {
        assert_eq!(Reason::of_commit_error(&error), reason, "{error:?}");
    }
}

#[test]
fn a_retry_and_a_swallowed_error_are_events_with_closed_fields_only() {
    let ((), events) = capture(|| {
        retry("warehouse", "read", Reason::RateLimited, (1, 3));
        swallowed("warehouse", "finish_failed", Reason::Storage);
    });
    assert_eq!(
        events,
        vec![
            json!({
                "severity": "WARNING",
                "message": "runnel_destination_retry",
                "component": "warehouse",
                "step": "read",
                "reason": "rate_limited",
                "attempt": 1,
                "max_attempts": 3,
            }),
            json!({
                "severity": "WARNING",
                "message": "runnel_destination_cleanup_failed",
                "component": "warehouse",
                "step": "finish_failed",
                "reason": "storage",
            }),
        ]
    );
}

#[test]
fn capture_ends_with_its_body_and_nests() {
    let (inner, outer) = capture(|| {
        swallowed("warehouse", "outer", Reason::Other);
        let (_, inner) = capture(|| swallowed("warehouse", "inner", Reason::Other));
        inner
    });
    assert_eq!(inner.len(), 1);
    assert_eq!(inner[0]["step"], "inner");
    assert_eq!(outer.len(), 1);
    assert_eq!(outer[0]["step"], "outer");
}

#[test]
fn a_failed_run_notes_the_step_it_stopped_at_and_its_closed_code() {
    let _ = take_failure();
    let result: Result<(), RunFailure> = with_run_step("warehouse", "session_open", || {
        set_step("control_open");
        Err(RunFailure::Execution("destination_invalid"))
    });
    assert!(result.is_err());
    let noted = take_failure().expect("the failure is noted");
    assert_eq!(noted.component, "warehouse");
    assert_eq!(noted.step, "control_open");
    assert_eq!(noted.code, "destination_invalid");
}

#[test]
fn a_run_that_succeeds_notes_nothing_and_the_first_note_wins() {
    let _ = take_failure();
    let ok: Result<u8, RunFailure> = with_run_step("warehouse", "session_open", || Ok(1));
    assert_eq!(ok.unwrap(), 1);
    assert!(take_failure().is_none());

    note_committed_failure(
        "warehouse",
        "publication",
        &CommittedExecutionError::Commit(CommitError::StoreFailure),
    );
    let _: Result<(), RunFailure> = with_run_step("warehouse", "later", || {
        Err(RunFailure::Execution("destination_invalid"))
    });
    let noted = take_failure().expect("noted");
    assert_eq!(noted.step, "publication");
    assert_eq!(noted.code, "storage_failed");
}

#[cfg(feature = "otel")]
#[test]
fn the_counters_carry_component_step_and_class_and_nothing_else() {
    use crate::telemetry::{FeatureMetrics, with_feature_metrics};
    use opentelemetry::metrics::MeterProvider;
    use opentelemetry_sdk::metrics::{
        InMemoryMetricExporter, SdkMeterProvider,
        data::{AggregatedMetrics, MetricData},
    };
    let exporter = InMemoryMetricExporter::default();
    let provider = SdkMeterProvider::builder()
        .with_periodic_exporter(exporter.clone())
        .build();
    let metrics = FeatureMetrics::new(&provider.meter("runnel"));
    let _guard =
        with_feature_metrics(opentelemetry::Context::new(), std::sync::Arc::new(metrics)).attach();
    let ((), _) = capture(|| {
        retry("warehouse", "read", Reason::Server, (1, 3));
        retry("warehouse", "read", Reason::Server, (2, 3));
        swallowed("warehouse", "drop_stage", Reason::Forbidden);
        // A label that is not a safe token counts nothing.
        swallowed("warehouse", "DROP TABLE secret_table", Reason::Other);
    });
    provider.force_flush().unwrap();
    let batches = exporter.get_finished_metrics().unwrap();
    let find = |name: &str| {
        batches[0]
            .scope_metrics()
            .flat_map(|scope| scope.metrics())
            .find(|metric| metric.name() == name)
            .unwrap_or_else(|| panic!("{name} is exported"))
    };
    for (name, total) in [
        ("runnel.destination.retries", 2),
        ("runnel.destination.swallowed", 1),
    ] {
        let AggregatedMetrics::U64(MetricData::Sum(data)) = find(name).data() else {
            panic!("{name}")
        };
        assert_eq!(data.data_points().count(), 1, "{name}");
        assert_eq!(
            data.data_points().map(|point| point.value()).sum::<u64>(),
            total,
            "{name}"
        );
        let point = data.data_points().next().unwrap();
        let mut keys: Vec<_> = point
            .attributes()
            .map(|attribute| attribute.key.as_str().to_owned())
            .collect();
        keys.sort();
        assert_eq!(keys, ["component", "reason", "step"], "{name}");
    }
    assert!(!format!("{batches:?}").contains("secret_table"));
}

#[test]
fn an_ignored_commit_call_is_said_only_when_it_failed() {
    let ((), events) = capture(|| {
        swallowed_commit("warehouse", "finish_failed", Ok::<u64, CommitError>(7));
        swallowed_commit(
            "warehouse",
            "finish_failed",
            Err::<u64, _>(CommitError::Cancelled),
        );
    });
    assert_eq!(events.len(), 1);
    assert_eq!(events[0]["step"], "finish_failed");
    assert_eq!(events[0]["reason"], "cancelled");
}

#[test]
fn the_step_of_a_run_does_not_outlive_it_and_the_first_label_holds_until_one_is_set() {
    let _ = take_failure();
    let _: Result<(), RunFailure> = with_run_step("warehouse", "first", || {
        set_step("second");
        Ok(())
    });
    let _: Result<(), RunFailure> = with_run_step("warehouse", "first", || {
        Err(RunFailure::Execution("destination_invalid"))
    });
    let noted = take_failure().expect("noted");
    assert_eq!(noted.step, "first");
}
