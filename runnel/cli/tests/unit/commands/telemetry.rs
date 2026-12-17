#![cfg_attr(
    not(all(feature = "http", feature = "gcs")),
    allow(dead_code, unused_imports)
)]
use super::*;
use std::time::Duration;

fn summary<'a>(outcome: &'static str, error_code: Option<&'a str>) -> RunSummary<'a> {
    let started = SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_000);
    RunSummary {
        run_id: "run-1",
        pipeline_id: "orders-daily",
        destination_type: "gcs",
        outcome,
        error_code,
        started,
        loaded: started + Duration::from_secs(2),
        finished: started + Duration::from_secs(10),
        records: 1200,
        output_objects: 3,
        destination_buffer_peak_bytes: Some(4096),
        memory_estimate_peak_bytes: Some(8192),
        process_peak_rss_kib: Some(51_200),
    }
}

#[test]
fn a_disabled_telemetry_records_nothing_and_compiles_without_the_feature() {
    let telemetry = Telemetry::disabled();
    assert!(telemetry.request_observer_for("example-pipeline").is_none());
    assert!(telemetry.freshness_observer().is_none());
    telemetry.record_run(&summary("succeeded", None));
    telemetry.shutdown();
}

// Capture the real stderr emitter in a child test process. This needs neither a collector nor
// a socket, so it also exercises the disabled-SDK path in sandboxes that refuse local listeners.
#[cfg(all(feature = "http", feature = "gcs"))]
#[test]
fn partition_retry_logs_survive_a_disabled_sdk() {
    const MODE: &str = "RUNNEL_TEST_PARTITION_RETRY_LOG_MODE";
    if let Ok(mode) = std::env::var(MODE) {
        crate::register_destinations().unwrap();
        // A native manifest of one stream with a parent, and a pipeline that asks for partition
        // retries on it.
        let dir = crate::tests::FixtureDir::new();
        let retry = serde_json::json!({"max_attempts": 1, "rules": [{"action": "ignore", "http_codes": [404]}]});
        let manifest = serde_json::json!({
            "api_version": "runnel/v1", "kind": "manifest", "id": "memo-api", "version": "0.1.0",
            "base_url": "https://api.example.invalid/",
            "config_schema": {"type": "object", "additionalProperties": false,
                "required": ["start_date"], "properties": {"start_date": {"type": "string"}}},
            "check": {"stream_names": ["memos"]},
            "parent_streams": [{
                "name": "ended_surveys", "path": "surveys", "records_path": ["surveys"],
                "primary_key": ["surveyId"],
                "incremental": {"cursor_field": "surveyEnd", "format": "%Y-%m-%dT%H:%M:%SZ",
                    "start": "{{ config['start_date'] }}", "start_param": "ended_after",
                    "inject_into": "request_parameter"},
                "retry": retry.clone(), "schema": {"type": "object"}
            }],
            "streams": [{
                "name": "memos", "path": "surveys/{{ stream_partition.survey_id }}/memos",
                "primary_key": [["surveyId"], ["id"]], "records_path": [],
                "incremental": {"cursor_field": "startTime", "format": "%Y-%m-%dT%H:%M:%SZ",
                    "start": "{{ config['start_date'] }}"},
                "partitions": {"resolve": {"parent_stream": "ended_surveys", "parent_key": "surveyId",
                    "param": "survey_id", "inject_into": "path", "incremental_dependency": true}},
                "retry": retry,
                "schema": {"type": "object", "additionalProperties": true,
                    "required": ["id", "surveyId"],
                    "properties": {"id": {"type": "string"}, "surveyId": {"type": "string"}}}
            }]
        });
        let source = dir.write("source.json", &manifest.to_string());
        let pipeline = dir.write(
            "pipeline.yaml",
            "id: survey-memos-retry-example\nstreams:\n- name: memos\n  sync_mode: incremental\n  partition_retry: {retention: PT24H, max_retries_per_run: 50}\nconfig:\n  start_date: '2026-11-21T00:00:00Z'\n",
        );
        let destination = dir.write(
            "destination.yaml",
            "type: gcs\nbucket: example-bucket\nformat: parquet\nwrite_mode: append\nschema: {type: object, additionalProperties: true}\n",
        );
        let loaded = crate::tests::load_files(&source, &pipeline, &destination).unwrap();
        let mut manifest: RunManifest = serde_json::from_value(serde_json::json!({
            "schema_version": 1, "pipeline_id": "survey-memos-retry-example",
            "run_id": "run-1", "attempt_id": "attempt-1", "status": "succeeded",
            "created_at": "2026-11-21T12:00:00Z", "finished_at": "2026-11-21T12:00:01Z",
            "configuration": runnel_core::commit::ManifestInputs::default(),
            "counts": {"records": 1, "output_objects": 1},
            "outputs": [], "cursor_boundaries": {}, "safe_error_code": null
        }))
        .unwrap();
        if mode != "empty" {
            manifest.partition_retries.insert(
                r#"[null,"memos"]"#.into(),
                runnel_core::partition_retry::PartitionRetryReport {
                    retried: 2,
                    landed_late: 1,
                    pending: 1,
                    ..Default::default()
                },
            );
        }
        let result = if mode == "failed" {
            Err(RunFailure::Adapter)
        } else {
            Ok((manifest, mode == "reused"))
        };
        let telemetry = Telemetry::disabled();
        let started = SystemTime::now();
        let trace = telemetry.begin_run(&loaded.pipeline_id, "key", started);
        telemetry.record_result(
            &loaded,
            "run-1",
            &result,
            RunTimes {
                started,
                loaded: started,
            },
            trace,
        );
        return;
    }
    for mode in ["fresh", "reused", "empty", "failed"] {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["partition_retry_logs_survive_a_disabled_sdk", "--nocapture"])
            .env(MODE, mode)
            .env("OTEL_SDK_DISABLED", "true")
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let events = String::from_utf8_lossy(&output.stderr)
            .lines()
            .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
            .filter(|event| event["event"] == "runnel_partition_retries")
            .collect::<Vec<_>>();
        if mode == "fresh" {
            assert_eq!(
                events.len(),
                1,
                "a disabled SDK must still log retry counts"
            );
            let event = &events[0];
            assert_eq!(event["severity"], "INFO");
            assert_eq!(event["run_id"], "run-1");
            assert_eq!(event["pipeline_id"], "survey-memos-retry-example");
            assert_eq!(
                event["stream_sha256"],
                runnel_core::digest::sha256_hex(br#"[null,"memos"]"#)
            );
            assert_eq!(event["partition_retries"]["retried"], 2);
            assert_eq!(event["partition_retries"]["landed_late"], 1);
            assert_eq!(event["partition_retries"]["pending"], 1);
        } else {
            assert!(events.is_empty(), "{mode} must not log new retry activity");
        }
    }
}

#[test]
fn only_the_value_true_disables_the_sdk() {
    assert!(sdk_disabled(Some("true")));
    assert!(sdk_disabled(Some(" TRUE ")));
    assert!(!sdk_disabled(Some("false")));
    assert!(!sdk_disabled(Some("")));
    assert!(!sdk_disabled(None));
}

#[test]
fn the_sdk_disabled_variable_silences_the_unavailable_warning() {
    let endpoint = Some("collector.internal:4317");
    assert!(unavailable_warning(Some("true"), endpoint).is_none());
    assert!(unavailable_warning(None, None).is_none());
    assert!(unavailable_warning(None, Some("  ")).is_none());
}

// Without the exporter feature no variable builds one: telemetry stays disabled.
#[cfg(not(feature = "otel-otlp"))]
#[test]
fn a_build_without_the_exporter_stays_disabled_whatever_the_variables_say() {
    let endpoint = Some("collector.internal:4317");
    for (disabled, endpoint) in [(Some("true"), endpoint), (None, endpoint), (None, None)] {
        Telemetry::from_values(disabled, endpoint).record_run(&summary("succeeded", None));
    }
}

#[cfg(all(feature = "otel", not(feature = "otel-otlp")))]
#[test]
fn the_endpoint_without_an_exporter_warns_once_with_a_fixed_event() {
    let warning = unavailable_warning(None, Some("collector.internal:4317"))
        .expect("an endpoint with no exporter warns");
    assert_eq!(
        warning,
        serde_json::json!({
            "severity": "WARNING",
            "message": "runnel_telemetry_unavailable",
        })
    );
}

#[cfg(not(feature = "otel"))]
#[test]
fn a_build_without_the_feature_never_warns() {
    assert!(unavailable_warning(None, Some("collector.internal:4317")).is_none());
}

#[cfg(feature = "otel-otlp")]
#[test]
fn a_build_with_the_exporter_never_warns_that_it_is_unavailable() {
    assert!(unavailable_warning(None, Some("http://127.0.0.1:4318")).is_none());
}

// No span or metric is recorded in these tests, so nothing is exported: building the
// exporters opens no connection, and the shutdown of an empty exporter list sends nothing.
#[cfg(feature = "otel-otlp")]
mod exporter {
    use super::*;

    #[test]
    fn an_endpoint_builds_an_enabled_telemetry_without_contacting_it() {
        let telemetry = Telemetry::from_values(None, Some("http://127.0.0.1:1"));
        assert!(telemetry.active.is_some());
        telemetry.shutdown();
    }

    #[test]
    fn a_trailing_slash_and_blanks_around_the_endpoint_are_accepted() {
        let telemetry = Telemetry::from_values(None, Some(" http://127.0.0.1:1/ "));
        assert!(telemetry.active.is_some());
    }

    #[test]
    fn signal_endpoints_enable_export_and_override_the_general_endpoint() {
        for base in [None, Some("not a uri")] {
            let telemetry = Telemetry::from_endpoints(
                None,
                base,
                Some("http://127.0.0.1:1/v1/traces"),
                Some("http://127.0.0.1:1/v1/metrics"),
                None,
            );
            assert!(telemetry.active.is_some());
        }
    }

    #[test]
    fn no_endpoint_is_disabled() {
        assert!(Telemetry::from_values(None, None).active.is_none());
        assert!(Telemetry::from_values(None, Some("  ")).active.is_none());
    }

    #[test]
    fn blank_signal_endpoints_and_a_disabled_sdk_start_no_provider() {
        let blank = Telemetry::from_endpoints(None, None, Some(" "), Some(""), Some("  "));
        assert!(blank.active.is_none());
        let disabled = Telemetry::from_endpoints(
            Some("TRUE"),
            Some("http://127.0.0.1:1"),
            Some("http://127.0.0.1:1/v1/traces"),
            Some("http://127.0.0.1:1/v1/metrics"),
            Some("http://127.0.0.1:1/v1/logs"),
        );
        assert!(disabled.active.is_none());
    }

    #[test]
    fn the_sdk_disabled_variable_wins_over_the_endpoint() {
        let telemetry = Telemetry::from_values(Some("true"), Some("http://127.0.0.1:1"));
        assert!(telemetry.active.is_none());
    }

    #[test]
    fn an_endpoint_that_is_not_a_uri_is_disabled() {
        assert!(
            Telemetry::from_values(None, Some("not a uri"))
                .active
                .is_none()
        );
    }
}

#[test]
fn the_timeline_gives_later_runs_an_empty_load() {
    let mut timeline = Timeline::start();
    timeline.mark_loaded();
    let first = timeline.for_run(1);
    assert!(first.started <= first.loaded);
    let second = timeline.for_run(2);
    assert_eq!(second.started, second.loaded);
}

#[cfg(feature = "otel")]
mod signals {
    use super::*;
    use opentelemetry::trace::{SpanId, Status};
    use opentelemetry::{KeyValue, Value};
    use opentelemetry_sdk::metrics::data::{AggregatedMetrics, MetricData, ResourceMetrics};
    use opentelemetry_sdk::metrics::{InMemoryMetricExporter, SdkMeterProvider};
    use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider, SpanData};

    struct Harness {
        spans: InMemorySpanExporter,
        metrics: InMemoryMetricExporter,
        meter_provider: SdkMeterProvider,
        telemetry: Telemetry,
    }

    fn harness() -> Harness {
        let spans = InMemorySpanExporter::default();
        let metrics = InMemoryMetricExporter::default();
        let tracer_provider = SdkTracerProvider::builder()
            .with_simple_exporter(spans.clone())
            .build();
        let meter_provider = SdkMeterProvider::builder()
            .with_periodic_exporter(metrics.clone())
            .build();
        let telemetry = Telemetry::with_providers(tracer_provider, meter_provider.clone());
        Harness {
            spans,
            metrics,
            meter_provider,
            telemetry,
        }
    }

    #[test]
    fn shutdown_exports_maintenance_from_shared_telemetry_once() {
        let Harness {
            telemetry, metrics, ..
        } = harness();
        let telemetry = std::sync::Arc::new(telemetry);
        let worker = std::sync::Arc::clone(&telemetry);
        for pipeline_id in ["first", "second"] {
            worker.record_maintenance(&MaintenanceSummary {
                pipeline_id,
                outcome: "stopped",
                listed: 1,
                deleted: 0,
                deleted_bytes: 0,
                errors: 0,
                duration: std::time::Duration::ZERO,
            });
        }
        telemetry.shutdown();
        let exported = metrics.get_finished_metrics().unwrap();
        let points = metric_points(&exported, "runnel.maintenance.passes");
        for pipeline_id in ["first", "second"] {
            assert!(points.iter().any(|(attributes, _, _)| {
                text(attributes, "pipeline_id").as_deref() == Some(pipeline_id)
                    && text(attributes, "outcome").as_deref() == Some("stopped")
            }));
        }
        telemetry.shutdown();
        drop((worker, telemetry));
        assert_eq!(
            metrics.get_finished_metrics().unwrap().len(),
            exported.len()
        );
    }

    fn text(attributes: &[KeyValue], key: &str) -> Option<String> {
        attributes
            .iter()
            .find(|attribute| attribute.key.as_str() == key)
            .map(|attribute| attribute.value.as_str().into_owned())
    }

    fn spans_of_run(spans: &[SpanData], run_id: &str) -> Vec<SpanData> {
        let root = spans
            .iter()
            .find(|span| {
                span.name == "runnel.run"
                    && text(&span.attributes, "runnel.run_id").as_deref() == Some(run_id)
            })
            .expect("the run has a root span");
        spans
            .iter()
            .filter(|span| span.span_context.trace_id() == root.span_context.trace_id())
            .cloned()
            .collect()
    }

    fn metric_points(exported: &[ResourceMetrics], name: &str) -> Vec<(Vec<KeyValue>, f64, u64)> {
        // Cumulative temporality: the last export holds every measurement so far.
        let last = exported.last().expect("one export");
        let metric = last
            .scope_metrics()
            .flat_map(|scope| scope.metrics())
            .find(|metric| metric.name() == name)
            .unwrap_or_else(|| panic!("metric {name} was exported"));
        match metric.data() {
            AggregatedMetrics::U64(MetricData::Sum(sum)) => sum
                .data_points()
                .map(|point| {
                    (
                        point.attributes().cloned().collect(),
                        point.value() as f64,
                        0,
                    )
                })
                .collect(),
            AggregatedMetrics::U64(MetricData::Histogram(histogram)) => histogram
                .data_points()
                .map(|point| {
                    (
                        point.attributes().cloned().collect(),
                        point.sum() as f64,
                        point.count(),
                    )
                })
                .collect(),
            AggregatedMetrics::F64(MetricData::Histogram(histogram)) => histogram
                .data_points()
                .map(|point| {
                    (
                        point.attributes().cloned().collect(),
                        point.sum(),
                        point.count(),
                    )
                })
                .collect(),
            other => panic!("unexpected aggregation for {name}: {other:?}"),
        }
    }

    fn unit_of(exported: &[ResourceMetrics], name: &str) -> String {
        exported
            .last()
            .expect("one export")
            .scope_metrics()
            .flat_map(|scope| scope.metrics())
            .find(|metric| metric.name() == name)
            .expect("the metric was exported")
            .unit()
            .to_owned()
    }

    #[test]
    fn an_unknown_outcome_ends_the_run_span_with_error_status() {
        let harness = harness();
        harness
            .telemetry
            .record_run(&summary("unknown", Some("commit_outcome_unknown")));
        let finished = harness.spans.get_finished_spans().expect("spans");
        let root = finished
            .iter()
            .find(|span| span.name == "runnel.run")
            .expect("the run has a root span");
        assert!(matches!(root.status, Status::Error { .. }));
        assert_eq!(
            text(&root.attributes, "runnel.outcome").as_deref(),
            Some("unknown")
        );
    }

    #[test]
    fn a_succeeded_and_a_failed_run_record_three_spans_and_the_fixed_metrics() {
        let harness = harness();
        let ok = summary("succeeded", None);
        let mut failed = summary("failed", Some("RNL-DESTINATION-WRITE-CATALOG-INVALID"));
        failed.run_id = "run-2";
        failed.records = 0;
        failed.output_objects = 0;
        failed.destination_buffer_peak_bytes = None;
        failed.memory_estimate_peak_bytes = None;
        harness.telemetry.record_run(&ok);
        harness.telemetry.record_run(&failed);

        let finished = harness.spans.get_finished_spans().expect("spans");
        assert_eq!(finished.len(), 6);
        for (run_id, summary, error) in [("run-1", &ok, false), ("run-2", &failed, true)] {
            let spans = spans_of_run(&finished, run_id);
            assert_eq!(spans.len(), 3, "{run_id}");
            let find = |name: &str| {
                spans
                    .iter()
                    .find(|span| span.name == name)
                    .unwrap_or_else(|| panic!("{run_id} has {name}"))
            };
            let (root, load, execute) = (
                find("runnel.run"),
                find("runnel.load"),
                find("runnel.execute"),
            );
            assert_eq!(root.parent_span_id, SpanId::INVALID);
            for child in [load, execute] {
                assert_eq!(child.parent_span_id, root.span_context.span_id());
                assert!(child.start_time >= root.start_time);
                assert!(child.end_time <= root.end_time);
            }
            assert_eq!(root.start_time, summary.started);
            assert_eq!(root.end_time, summary.finished);
            assert_eq!(
                (load.start_time, load.end_time),
                (summary.started, summary.loaded)
            );
            assert_eq!(
                (execute.start_time, execute.end_time),
                (summary.loaded, summary.finished)
            );
            assert_eq!(
                text(&root.attributes, "runnel.run_id").as_deref(),
                Some(run_id)
            );
            assert_eq!(
                text(&root.attributes, "runnel.pipeline_id").as_deref(),
                Some("orders-daily")
            );
            assert_eq!(
                text(&root.attributes, "runnel.destination").as_deref(),
                Some("gcs")
            );
            assert_eq!(
                text(&root.attributes, "runnel.outcome").as_deref(),
                Some(summary.outcome)
            );
            assert_eq!(
                text(&root.attributes, "runnel.error_code").as_deref(),
                summary.error_code
            );
            assert_eq!(root.attributes.len(), if error { 5 } else { 4 });
            assert_eq!(
                matches!(root.status, Status::Error { .. }),
                error,
                "{run_id}"
            );
            for child in [load, execute] {
                assert!(
                    !matches!(child.status, Status::Error { .. }),
                    "only the root carries the error status"
                );
            }
        }

        harness.meter_provider.force_flush().expect("flush");
        let exported = harness.metrics.get_finished_metrics().expect("metrics");

        let runs = metric_points(&exported, "runnel.runs");
        assert_eq!(runs.iter().map(|point| point.1 as u64).sum::<u64>(), 2);
        for outcome in ["succeeded", "failed"] {
            let point = runs
                .iter()
                .find(|point| text(&point.0, "outcome").as_deref() == Some(outcome))
                .unwrap_or_else(|| panic!("a runs point for {outcome}"));
            assert_eq!(point.1 as u64, 1);
            assert_eq!(text(&point.0, "destination").as_deref(), Some("gcs"));
        }
        let records = metric_points(&exported, "runnel.records");
        assert_eq!(
            records.iter().map(|point| point.1 as u64).sum::<u64>(),
            ok.records
        );
        let objects = metric_points(&exported, "runnel.output.objects");
        assert_eq!(
            objects.iter().map(|point| point.1 as u64).sum::<u64>(),
            ok.output_objects
        );

        // One measurement per run that has the figure: the failed run has no memory figures.
        let duration = metric_points(&exported, "runnel.run.duration");
        assert_eq!(duration.len(), 2, "one data point per outcome");
        assert_eq!(duration.iter().map(|point| point.2).sum::<u64>(), 2);
        assert!((duration.iter().map(|point| point.1).sum::<f64>() - 20.0).abs() < 1e-9);
        // The process peak is known for both runs; the other two only for the succeeded one.
        for (name, count, value) in [
            ("runnel.memory.estimate.peak", 1, 8192.0),
            ("runnel.process.rss.peak", 2, 2.0 * 51_200.0 * 1024.0),
            ("runnel.destination.buffer.peak", 1, 4096.0),
        ] {
            let points = metric_points(&exported, name);
            assert_eq!(
                points.iter().map(|point| point.2).sum::<u64>(),
                count,
                "{name}"
            );
            assert_eq!(
                points.iter().map(|point| point.1).sum::<f64>(),
                value,
                "{name}"
            );
        }
        assert_eq!(unit_of(&exported, "runnel.run.duration"), "s");
        for name in [
            "runnel.memory.estimate.peak",
            "runnel.process.rss.peak",
            "runnel.destination.buffer.peak",
        ] {
            assert_eq!(unit_of(&exported, name), "By", "{name}");
        }

        // Nothing that could carry a secret, a URL or a path leaves the process.
        let mut values: Vec<String> = Vec::new();
        for span in &finished {
            values.extend(
                span.attributes
                    .iter()
                    .map(|attribute| attribute.value.to_string()),
            );
            values.push(span.name.to_string());
            if let Status::Error { description } = &span.status {
                values.push(description.to_string());
            }
        }
        for name in [
            "runnel.runs",
            "runnel.records",
            "runnel.output.objects",
            "runnel.run.duration",
        ] {
            for point in metric_points(&exported, name) {
                values.extend(point.0.iter().map(|attribute| attribute.value.to_string()));
            }
        }
        assert!(!values.is_empty());
        for value in values {
            let lowered = value.to_ascii_lowercase();
            assert!(
                !lowered.contains("secret")
                    && !lowered.contains("http")
                    && !value.contains('/')
                    && !value.contains('\\'),
                "attribute value {value:?} must not carry a secret, a URL or a path"
            );
        }
    }

    #[test]
    fn runs_carry_a_closed_error_class() {
        let harness = harness();
        let codes: [(&'static str, Option<&str>, &str); 6] = [
            ("succeeded", None, "none"),
            (
                "failed",
                Some("commit_concurrent_modification"),
                "commit_concurrent_modification",
            ),
            (
                "failed",
                Some("commit_cursor_state_too_large"),
                "commit_cursor_state_too_large",
            ),
            (
                "failed",
                Some("commit_pointer_too_large"),
                "commit_pointer_too_large",
            ),
            ("failed", Some("commit_failed"), "commit_failed"),
            // A code outside the closed list never reaches a label as it is.
            (
                "failed",
                Some("RNL-DESTINATION-WRITE-CATALOG-INVALID"),
                "other",
            ),
        ];
        for (outcome, code, _) in codes {
            harness.telemetry.record_run(&summary(outcome, code));
        }
        harness.meter_provider.force_flush().expect("flush");
        let exported = harness.metrics.get_finished_metrics().expect("metrics");
        let runs = metric_points(&exported, "runnel.runs");
        assert_eq!(runs.len(), codes.len());
        for (_, _, class) in codes {
            let points: Vec<_> = runs
                .iter()
                .filter(|point| text(&point.0, "error_class").as_deref() == Some(class))
                .collect();
            assert_eq!(points.len(), 1, "{class}");
            assert_eq!(points[0].1 as u64, 1, "{class}");
        }
        for point in &runs {
            let class = text(&point.0, "error_class").expect("every run has a class");
            assert!(
                class == "none"
                    || class == "other"
                    || runnel_core::commit::RUN_ERROR_CLASSES.contains(&class.as_str()),
                "{class}"
            );
            assert_eq!(
                point.0.len(),
                4,
                "outcome, destination, pipeline_id, error_class"
            );
        }
        // The duration histogram keeps its three labels.
        for point in metric_points(&exported, "runnel.run.duration") {
            assert!(text(&point.0, "error_class").is_none());
        }
    }

    #[test]
    fn a_reused_run_counts_as_a_run_and_adds_no_records() {
        let harness = harness();
        let mut reused = summary("reused", None);
        reused.records = 0;
        reused.output_objects = 0;
        reused.destination_buffer_peak_bytes = None;
        reused.memory_estimate_peak_bytes = None;
        harness.telemetry.record_run(&reused);
        harness.meter_provider.force_flush().expect("flush");
        let exported = harness.metrics.get_finished_metrics().expect("metrics");
        let runs = metric_points(&exported, "runnel.runs");
        assert_eq!(runs.len(), 1);
        assert_eq!(text(&runs[0].0, "outcome").as_deref(), Some("reused"));
        let spans = harness.spans.get_finished_spans().expect("spans");
        assert!(
            spans
                .iter()
                .all(|span| !matches!(span.status, Status::Error { .. }))
        );
    }

    #[test]
    fn a_finished_live_run_keeps_the_incoming_parent_and_hashes_the_idempotency_key() {
        use opentelemetry::trace::TraceContextExt;
        let harness = harness();
        let parent = trace_context::remote_context(
            Some("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"),
            Some("vendor=value"),
        );
        let mut summary = summary("succeeded", None);
        summary.started = SystemTime::now();
        summary.loaded = summary.started;
        let trace = harness.telemetry.begin_run_with_parent(
            summary.pipeline_id,
            "example-secret-invocation",
            summary.started,
            &parent,
        );
        let running = opentelemetry::Context::current();
        assert!(running.span().span_context().is_valid());
        let run_span_id = running.span().span_context().span_id();
        {
            let _claim = runnel_core::telemetry::Phase::start("runnel.claim");
        }
        summary.finished = SystemTime::now();
        harness.telemetry.finish_run(&summary, trace);
        let finished = harness.spans.get_finished_spans().unwrap();
        let roots: Vec<_> = finished
            .iter()
            .filter(|span| span.name == "runnel.run")
            .collect();
        assert_eq!(roots.len(), 1);
        let root = roots[0];
        assert_eq!(
            root.span_context.trace_id().to_string(),
            "4bf92f3577b34da6a3ce929d0e0e4736"
        );
        assert_eq!(root.parent_span_id.to_string(), "00f067aa0ba902b7");
        assert_eq!(root.span_context.span_id(), run_span_id);
        let claim = finished
            .iter()
            .find(|span| span.name == "runnel.claim")
            .unwrap();
        assert_eq!(claim.parent_span_id, run_span_id);
        assert!(claim.start_time >= root.start_time);
        assert!(claim.end_time <= root.end_time);
        assert_eq!(
            text(&root.attributes, "runnel.idempotency_key").unwrap(),
            &runnel_core::digest::sha256_hex(b"example-secret-invocation")[..16]
        );
        assert!(!format!("{finished:?}").contains("example-secret-invocation"));
        assert!(
            !opentelemetry::Context::current()
                .span()
                .span_context()
                .is_valid()
        );
    }

    #[test]
    fn attribute_values_are_strings_built_from_the_summary_only() {
        // The Value type is a string for every attribute: no numbers, arrays or bytes.
        let harness = harness();
        harness.telemetry.record_run(&summary("succeeded", None));
        for span in harness.spans.get_finished_spans().expect("spans") {
            for attribute in &span.attributes {
                assert!(
                    matches!(attribute.value, Value::String(_)),
                    "{} is not a string",
                    attribute.key
                );
            }
        }
    }
}
#[cfg(feature = "otel-otlp")]
mod configuration {
    use super::*;
    use opentelemetry::{Key, Value};
    use opentelemetry_sdk::metrics::Temporality;

    fn resource(values: &[(&str, &str)]) -> opentelemetry_sdk::Resource {
        resource_from_environment(|key| {
            values
                .iter()
                .find(|(name, _)| *name == key)
                .map(|(_, value)| (*value).to_owned())
        })
    }
    fn value(resource: &opentelemetry_sdk::Resource, key: &str) -> Option<Value> {
        resource.get(&Key::new(key.to_owned()))
    }
    #[test]
    fn resource_defaults_identify_the_process_without_inventing_an_environment() {
        let first = resource(&[]);
        assert_eq!(value(&first, "service.name"), Some("runnel".into()));
        assert_eq!(
            value(&first, "service.version"),
            Some(env!("CARGO_PKG_VERSION").into())
        );
        let id = value(&first, "service.instance.id")
            .expect("process id")
            .to_string();
        assert!(uuid::Uuid::parse_str(&id).is_ok());
        assert_eq!(
            value(&resource(&[]), "service.instance.id"),
            Some(id.into())
        );
        for key in [
            "deployment.environment.name",
            "cloud.provider",
            "cloud.platform",
            "faas.name",
            "faas.version",
        ] {
            assert_eq!(value(&first, key), None, "{key}");
        }
    }
    #[test]
    fn cloud_run_and_deployment_defaults_are_overridden_by_standard_resource_variables() {
        let detected = resource(&[
            ("DEPLOYMENT_ENVIRONMENT", "staging"),
            ("K_SERVICE", "example-service"),
            ("K_REVISION", "example-revision"),
            ("K_CONFIGURATION", "example-configuration"),
        ]);
        for (key, expected) in [
            ("deployment.environment.name", "staging"),
            ("cloud.provider", "gcp"),
            ("cloud.platform", "gcp_cloud_run"),
            ("faas.name", "example-service"),
            ("faas.version", "example-revision"),
        ] {
            assert_eq!(value(&detected, key), Some(expected.into()));
        }
        let overridden = resource(&[
            ("DEPLOYMENT_ENVIRONMENT", "staging"),
            ("K_SERVICE", "example-service"),
            (
                "OTEL_RESOURCE_ATTRIBUTES",
                "deployment.environment.name=test,service.name=resource-name,service.version=custom,service.instance.id=custom-id,cloud.provider=custom,custom.key=value",
            ),
            ("OTEL_SERVICE_NAME", "explicit-name"),
        ]);
        for (key, expected) in [
            ("deployment.environment.name", "test"),
            ("service.name", "explicit-name"),
            ("service.version", "custom"),
            ("service.instance.id", "custom-id"),
            ("cloud.provider", "custom"),
            ("custom.key", "value"),
        ] {
            assert_eq!(value(&overridden, key), Some(expected.into()));
        }
        assert_eq!(
            value(
                &resource(&[("OTEL_RESOURCE_ATTRIBUTES", "service.name=resource-name")]),
                "service.name"
            ),
            Some("resource-name".into())
        );
    }
    #[test]
    fn delta_is_the_default_and_standard_temporality_overrides_are_honored() {
        for input in [None, Some(""), Some("invalid")] {
            assert_eq!(metrics_temporality(input), Temporality::Delta);
        }
        for (input, expected) in [
            ("delta", Temporality::Delta),
            ("cumulative", Temporality::Cumulative),
            ("lowmemory", Temporality::LowMemory),
            ("DELTA", Temporality::Delta),
        ] {
            assert_eq!(metrics_temporality(Some(input)), expected);
        }
    }
}

#[cfg(feature = "otel-otlp")]
#[test]
fn exporter_errors_and_warnings_discard_credentials() {
    let credentials = "dd-api-key=example-secret";
    assert!(matches!(
        Active::exporting(Some(credentials), None, None),
        Err(())
    ));
    let warning = exporter_failed_warning().to_string();
    assert_eq!(
        exporter_failed_warning(),
        serde_json::json!({"severity":"WARNING", "message":"runnel_telemetry_exporter_failed"})
    );
    for forbidden in ["example-secret", "dd-api-key", "headers", "endpoint"] {
        assert!(!warning.contains(forbidden));
    }
}

#[cfg(feature = "otel-otlp")]
#[test]
fn delta_preference_uses_sdk_instrument_rules() {
    use opentelemetry::metrics::MeterProvider;
    use opentelemetry_sdk::metrics::data::{AggregatedMetrics, MetricData};
    use opentelemetry_sdk::metrics::{
        InMemoryMetricExporterBuilder, SdkMeterProvider, Temporality,
    };
    let exporter = InMemoryMetricExporterBuilder::new()
        .with_temporality(metrics_temporality(None))
        .build();
    let provider = SdkMeterProvider::builder()
        .with_periodic_exporter(exporter.clone())
        .build();
    let meter = provider.meter("test");
    meter.u64_counter("counter").build().add(1, &[]);
    meter.u64_histogram("histogram").build().record(2, &[]);
    meter.i64_up_down_counter("updown").build().add(3, &[]);
    meter.u64_gauge("gauge").build().record(4, &[]);
    provider.force_flush().unwrap();
    let metrics = exporter.get_finished_metrics().unwrap();
    let metrics: Vec<_> = metrics
        .last()
        .unwrap()
        .scope_metrics()
        .flat_map(|scope| scope.metrics())
        .collect();
    for metric in metrics {
        match (metric.name(), metric.data()) {
            ("counter", AggregatedMetrics::U64(MetricData::Sum(data))) => {
                assert_eq!(data.temporality(), Temporality::Delta)
            }
            ("histogram", AggregatedMetrics::U64(MetricData::Histogram(data))) => {
                assert_eq!(data.temporality(), Temporality::Delta)
            }
            ("updown", AggregatedMetrics::I64(MetricData::Sum(data))) => {
                assert_eq!(data.temporality(), Temporality::Cumulative)
            }
            ("gauge", AggregatedMetrics::U64(MetricData::Gauge(data))) => {
                assert_eq!(data.data_points().next().unwrap().value(), 4)
            }
            _ => panic!("unexpected metric"),
        }
    }
    provider.shutdown().unwrap();
}

#[cfg(feature = "otel")]
#[path = "telemetry/maintenance_metrics.rs"]
mod maintenance_metrics;
#[cfg(feature = "otel")]
#[path = "telemetry/request_metrics.rs"]
mod request_metrics;
#[cfg(feature = "otel")]
#[path = "telemetry/start_failures.rs"]
mod start_failures;
