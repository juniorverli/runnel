use super::*;
use opentelemetry_sdk::{
    metrics::{
        InMemoryMetricExporter,
        data::{AggregatedMetrics, MetricData},
    },
    trace::InMemorySpanExporter,
};

/// The points of the counter `name` in the newest export: each one's labels and its value.
fn counter_points(exporter: &InMemoryMetricExporter, name: &str) -> Vec<(Vec<KeyValue>, u64)> {
    let batches = exporter.get_finished_metrics().unwrap();
    let batch = batches.last().expect("an export happened");
    batch
        .scope_metrics()
        .flat_map(|scope| scope.metrics())
        .filter(|metric| metric.name() == name)
        .flat_map(|metric| match metric.data() {
            AggregatedMetrics::U64(MetricData::Sum(sum)) => sum
                .data_points()
                .map(|point| {
                    (
                        point.attributes().cloned().collect::<Vec<KeyValue>>(),
                        point.value(),
                    )
                })
                .collect::<Vec<_>>(),
            _ => Vec::new(),
        })
        .collect()
}

/// The value of the series of `points` that carries every label of `labels`, and no other.
fn series(points: &[(Vec<KeyValue>, u64)], labels: &[(&'static str, &'static str)]) -> Option<u64> {
    points
        .iter()
        .find(|(have, _)| {
            have.len() == labels.len()
                && labels
                    .iter()
                    .all(|&(key, value)| have.contains(&KeyValue::new(key, value)))
        })
        .map(|(_, value)| *value)
}

#[test]
fn command_count_and_trace_use_bounded_operation_labels() {
    let metric_exporter = InMemoryMetricExporter::default();
    let span_exporter = InMemorySpanExporter::default();
    let traces = SdkTracerProvider::builder()
        .with_simple_exporter(span_exporter.clone())
        .build();
    let metrics = SdkMeterProvider::builder()
        .with_periodic_exporter(metric_exporter.clone())
        .build();
    // The providers belong to this test's thread, not to the process: the tests of the binary run
    // in parallel, and a test that counts a start failure (a refused resource option) or starts a
    // command would otherwise write into this test's counters. That was the `resources` class the
    // start failure counter once held here. The providers live for the rest of the process.
    let own: &'static Providers = Box::leak(Box::new(Providers::new(
        "runnel-mcp",
        traces,
        metrics.clone(),
    )));
    TEST_PROVIDERS.with(|slot| slot.set(Some(own)));
    assert!(
        PROVIDERS.get().is_none(),
        "no test installs the process-wide providers"
    );

    let operation = Operation::start(
        "runnel-mcp.tool.call",
        &[("tool.name", "run"), ("tool.effect", "writes_destination")],
    );
    operation.finish("cancelled");
    metrics.force_flush().unwrap();

    let batches = metric_exporter.get_finished_metrics().unwrap();
    let metric = batches[0]
        .scope_metrics()
        .flat_map(|scope| scope.metrics())
        .next()
        .unwrap();
    assert_eq!(metric.name(), "runnel-mcp.commands");
    let AggregatedMetrics::U64(MetricData::Sum(sum)) = metric.data() else {
        panic!("command counter")
    };
    let point = sum.data_points().next().unwrap();
    assert_eq!(point.value(), 1);
    assert_eq!(point.attributes().count(), 2);
    assert!(
        point
            .attributes()
            .any(|label| *label == KeyValue::new("outcome", "cancelled"))
    );
    let spans = span_exporter.get_finished_spans().unwrap();
    assert_eq!(spans.len(), 1);
    assert_eq!(spans[0].name, "runnel-mcp.tool.call");
    assert!(
        spans[0]
            .attributes
            .contains(&KeyValue::new("tool.name", "run"))
    );
    assert!(
        spans[0]
            .attributes
            .contains(&KeyValue::new("tool.effect", "writes_destination"))
    );
    assert!(
        spans[0]
            .attributes
            .contains(&KeyValue::new("outcome", "cancelled"))
    );

    // A call that finishes with closed details: they are span attributes and counter labels, and
    // the series without details keeps its two labels.
    let refused = Operation::start("runnel-mcp.tool.call", &[("tool.effect", "none")]);
    refused.finish_with(
        "failed",
        &[
            ("tool.name", "run"),
            ("refusal.code", "RNL-MCP-NOT-ALLOWED"),
        ],
    );
    metrics.force_flush().unwrap();
    let batches = metric_exporter.get_finished_metrics().unwrap();
    let metric = batches
        .last()
        .unwrap()
        .scope_metrics()
        .flat_map(|scope| scope.metrics())
        .next()
        .unwrap();
    let AggregatedMetrics::U64(MetricData::Sum(sum)) = metric.data() else {
        panic!("command counter")
    };
    let points: Vec<_> = sum.data_points().collect();
    assert_eq!(points.len(), 2);
    let detailed = points
        .iter()
        .find(|point| {
            point
                .attributes()
                .any(|label| *label == KeyValue::new("refusal.code", "RNL-MCP-NOT-ALLOWED"))
        })
        .expect("the series with details");
    assert_eq!(detailed.value(), 1);
    assert_eq!(detailed.attributes().count(), 4);
    assert!(
        detailed
            .attributes()
            .any(|label| *label == KeyValue::new("tool.name", "run"))
    );
    assert!(
        detailed
            .attributes()
            .any(|label| *label == KeyValue::new("outcome", "failed"))
    );
    assert!(points.iter().any(|point| point.attributes().count() == 2));
    let spans = span_exporter.get_finished_spans().unwrap();
    assert_eq!(spans.len(), 2);
    assert!(
        spans[1]
            .attributes
            .contains(&KeyValue::new("refusal.code", "RNL-MCP-NOT-ALLOWED"))
    );
    assert!(
        spans[1]
            .attributes
            .contains(&KeyValue::new("tool.name", "run"))
    );
    assert_eq!(spans[1].status, Status::error("failed"));

    // A start failure counts by its closed class and carries no other label.
    super::record_start_failure("validation");
    metrics.force_flush().unwrap();
    // The newest export holds the counter's running total: one series with its one closed label.
    // The labels and the series count are in the message when this fails.
    let exported = counter_points(&metric_exporter, "runnel-mcp.start_failures");
    assert_eq!(
        exported,
        vec![(vec![KeyValue::new("class", "validation")], 1)],
        "the start failure counter"
    );

    // A command the CLI wraps: `validate` refused with exit code 2 and `state show` that succeeds.
    // Each is one span, one count of `operation` and `outcome` (and the `code` of a failure), and
    // the refusal is one start failure of the class the caller named.
    let refused = super::observed_command("runnel.validate", "validation", || {
        ExitCode::from(crate::exit::EXIT_NOT_STARTED)
    });
    assert_eq!(refused, ExitCode::from(crate::exit::EXIT_NOT_STARTED));
    let shown = super::observed_command("runnel.state.show", "other", || ExitCode::SUCCESS);
    assert_eq!(shown, ExitCode::SUCCESS);
    // A command that has counted its own start failure is not counted a second time, and a
    // command that fails after it started (exit code 1) is no start failure at all.
    let own = super::observed_command("runnel.repair.run", "other", || {
        super::record_start_failure("configuration");
        ExitCode::from(crate::exit::EXIT_NOT_STARTED)
    });
    assert_eq!(own, ExitCode::from(crate::exit::EXIT_NOT_STARTED));
    let negative = super::observed_command("runnel.status", "other", || {
        ExitCode::from(crate::exit::EXIT_FAILURE)
    });
    assert_eq!(negative, ExitCode::from(crate::exit::EXIT_FAILURE));
    metrics.force_flush().unwrap();

    let commands = counter_points(&metric_exporter, "runnel-mcp.commands");
    assert_eq!(
        series(
            &commands,
            &[
                ("operation", "runnel.validate"),
                ("outcome", "failed"),
                ("code", "not_started")
            ]
        ),
        Some(1)
    );
    assert_eq!(
        series(
            &commands,
            &[("operation", "runnel.state.show"), ("outcome", "succeeded")]
        ),
        Some(1),
        "a success carries no code"
    );
    assert_eq!(
        series(
            &commands,
            &[
                ("operation", "runnel.repair.run"),
                ("outcome", "failed"),
                ("code", "not_started")
            ]
        ),
        Some(1),
        "a command is counted once"
    );
    assert_eq!(
        series(
            &commands,
            &[
                ("operation", "runnel.status"),
                ("outcome", "failed"),
                ("code", "exit_failure")
            ]
        ),
        Some(1)
    );
    let started = counter_points(&metric_exporter, "runnel-mcp.start_failures");
    // The `validation` class was counted once above, by the direct call of the first section.
    assert_eq!(series(&started, &[("class", "validation")]), Some(2));
    assert_eq!(
        series(&started, &[("class", "configuration")]),
        Some(1),
        "the command's own count stands"
    );
    assert_eq!(
        series(&started, &[("class", "other")]),
        None,
        "the wrapper does not count a second time, nor an exit code 1"
    );

    let spans = span_exporter.get_finished_spans().unwrap();
    let validate = spans
        .iter()
        .find(|span| span.name == "runnel.validate")
        .expect("the validate span");
    assert_eq!(validate.status, Status::error("failed"));
    assert!(
        validate
            .attributes
            .contains(&KeyValue::new("outcome", "failed"))
    );
    assert!(
        validate
            .attributes
            .contains(&KeyValue::new("code", "not_started"))
    );
    let state_show = spans
        .iter()
        .find(|span| span.name == "runnel.state.show")
        .expect("the state show span");
    assert_ne!(state_show.status, Status::error("failed"));
    assert!(
        state_show
            .attributes
            .contains(&KeyValue::new("outcome", "succeeded"))
    );
    assert!(
        !state_show
            .attributes
            .iter()
            .any(|attribute| attribute.key.as_str() == "code")
    );
    assert_eq!(
        spans
            .iter()
            .filter(|span| span.name == "runnel.repair.run")
            .count(),
        1
    );

    // A span nested in a command that is counted once elsewhere (`runnel-ops migrate`): it keeps
    // its outcome and detail as attributes and its Error status, and adds no count and no series.
    let migrated = super::observed_command("runnel-ops.migrate", "other", || {
        let nested = Operation::start("runnel.migrate", &[]);
        nested.finish_span("failed", &[("mode", "tables")]);
        ExitCode::from(crate::exit::EXIT_FAILURE)
    });
    assert_eq!(migrated, ExitCode::from(crate::exit::EXIT_FAILURE));
    metrics.force_flush().unwrap();
    let commands = counter_points(&metric_exporter, "runnel-mcp.commands");
    assert_eq!(
        series(
            &commands,
            &[
                ("operation", "runnel-ops.migrate"),
                ("outcome", "failed"),
                ("code", "exit_failure")
            ]
        ),
        Some(1),
        "the command is counted once"
    );
    assert!(
        commands
            .iter()
            .all(|(labels, _)| !labels.contains(&KeyValue::new("operation", "runnel.migrate"))),
        "the nested span is not a series: {commands:?}"
    );
    let spans = span_exporter.get_finished_spans().unwrap();
    let nested = spans
        .iter()
        .find(|span| span.name == "runnel.migrate")
        .expect("the nested span");
    assert_eq!(nested.status, Status::error("failed"));
    assert!(nested.attributes.contains(&KeyValue::new("mode", "tables")));
    assert!(
        nested
            .attributes
            .contains(&KeyValue::new("outcome", "failed"))
    );
    let outer = spans
        .iter()
        .find(|span| span.name == "runnel-ops.migrate")
        .expect("the command span");
    assert_eq!(nested.parent_span_id, outer.span_context.span_id());
    // A harness that runs tests one after another on one thread must not hand the next test a
    // provider that is shut down.
    TEST_PROVIDERS.with(|slot| slot.set(None));
    metrics.shutdown().unwrap();
}

#[test]
fn finish_event_names_the_operation_outcome_and_code() {
    let failed = finished_event("runnel.validate", "failed", &[("code", "not_started")]);
    assert_eq!(
        failed,
        serde_json::json!({
            "event": "runnel_command_finished",
            "severity": "INFO",
            "operation": "runnel.validate",
            "outcome": "failed",
            "code": "not_started",
        })
    );
    let succeeded = finished_event("runnel.state.show", "succeeded", &[]);
    assert_eq!(succeeded["operation"], "runnel.state.show");
    assert_eq!(succeeded["outcome"], "succeeded");
    assert!(succeeded.get("code").is_none());
}

#[test]
fn a_failure_code_is_a_documented_exit_code_by_name() {
    use crate::exit::{
        EXIT_FAILURE, EXIT_NOT_STARTED, EXIT_RETRY_LATER, EXIT_RUN_CANCELLED, EXIT_RUN_FAILED,
        EXIT_USAGE,
    };
    assert_eq!(failure_code(ExitCode::SUCCESS), None);
    assert_eq!(failure_code(ExitCode::from(EXIT_RUN_CANCELLED)), None);
    assert_eq!(
        failure_code(ExitCode::from(EXIT_FAILURE)),
        Some("exit_failure")
    );
    assert_eq!(
        failure_code(ExitCode::from(EXIT_NOT_STARTED)),
        Some("not_started")
    );
    assert_eq!(
        failure_code(ExitCode::from(EXIT_RUN_FAILED)),
        Some("run_failed")
    );
    assert_eq!(failure_code(ExitCode::from(EXIT_USAGE)), Some("usage"));
    assert_eq!(
        failure_code(ExitCode::from(EXIT_RETRY_LATER)),
        Some("retry_later")
    );
    assert_eq!(failure_code(ExitCode::from(9)), Some("exit_other"));
    assert_eq!(outcome_of(ExitCode::from(EXIT_RUN_CANCELLED)), "cancelled");
    assert_eq!(outcome_of(ExitCode::from(EXIT_NOT_STARTED)), "failed");
}

#[test]
fn no_endpoint_starts_no_provider_exporter_or_worker() {
    let none = Signals {
        traces: None,
        metrics: None,
        logs: None,
    };
    assert!(
        ProcessTelemetry::start(&none, "runnel-test", "0")
            .logs
            .is_none()
    );
    // The log exporter is the one that holds a process-wide provider and a batch worker.
    let _ = LogExport::start(None, "runnel-test", "0");
    assert!(!super::super::logs::started());
}
