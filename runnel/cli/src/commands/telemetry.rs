//! OpenTelemetry metrics and traces for one run (feature `otel`, off by default).
//!
//! The CLI owns the providers and live run root. Core phases use its tracer and the Pub/Sub
//! publisher serializes its context. The feature `otel` alone ships no exporter. `otel-otlp` adds
//! OTLP/HTTP protobuf export when a standard endpoint variable is set. Without `otel` the
//! OpenTelemetry hooks are no-ops. Retry summaries also use structured logs, independently of these
//! features and providers. See `docs/operations/observability.md` for signals and configuration.

use std::time::SystemTime;

#[cfg(feature = "otel")]
#[path = "telemetry/maintenance_metrics.rs"]
mod maintenance_metrics;
#[cfg(feature = "otel")]
#[path = "telemetry/request_metrics.rs"]
mod request_metrics;
#[cfg(feature = "otel")]
#[path = "telemetry/serve_metrics.rs"]
mod serve_metrics;

use runnel_core::ValidatedConfiguration;
use runnel_core::commit::{RunFailure, RunManifest};
use runnel_core::partition_retry::PartitionRetryReport;

use super::log;
use super::resources;

/// A stream's retry summary. The stream digest joins lifecycle logs; partition values and media
/// URLs never enter the event. The caller emits it once for fresh work, not a replayed outcome.
/// It lives in the `runnel` binary because the Runnel Transform chain links `common/runtime` and may not
/// name `runnel_core::partition_retry`.
pub(crate) fn partition_retry_event(
    run_id: &str,
    pipeline_id: &str,
    stream_key: &str,
    report: &PartitionRetryReport,
) -> serde_json::Value {
    serde_json::json!({
        "severity": "INFO",
        "message": "runnel_partition_retries",
        "run_id": run_id,
        "pipeline_id": pipeline_id,
        "stream_sha256": runnel_core::digest::sha256_hex(stream_key.as_bytes()),
        "partition_retries": report,
    })
}

/// The structured event of fields a stream's records carried that its schema does not declare
/// (`schema_drift.undeclared`), one per stream and commit unit. It holds field names and counts,
/// never a value. `reported` is a warning the run went on from; `refused` ended the run.
pub(crate) fn schema_undeclared_event(
    run_id: &str,
    pipeline_id: &str,
    diagnostic: &runnel_core::schema_drift::DriftDiagnostic,
) -> serde_json::Value {
    serde_json::json!({
        "severity": if diagnostic.outcome == "refused" { "ERROR" } else { "WARNING" },
        "message": "runnel_schema_undeclared",
        "run_id": run_id,
        "pipeline_id": pipeline_id,
        "schema_undeclared": diagnostic,
    })
}

/// Write the event of each stream whose values the normalization converted in a run.
pub(crate) fn emit_schema_coerced(run_id: &str, pipeline_id: &str, coerced: &[(String, u64)]) {
    for (stream, count) in coerced {
        log::emit(&schema_coerced_event(run_id, pipeline_id, stream, *count));
    }
}

/// Write the event of each stream that went on from state written under another definition of it.
pub(crate) fn emit_stream_definition_changes(
    run_id: &str,
    pipeline_id: &str,
    changes: &[runnel_core::commit::identity_change::DefinitionChange],
) {
    for change in changes {
        log::emit(&stream_definition_changed_event(
            run_id,
            pipeline_id,
            change,
        ));
    }
}

/// Write the event of each stream a run that succeeded left where it was: no cursor moved and no
/// record was written, though the stream could have moved. Streams that were merely caught up are
/// not reported.
pub(crate) fn emit_no_progress(
    run_id: &str,
    pipeline_id: &str,
    progress: &runnel_core::run_progress::RunProgress,
) {
    for event in no_progress_events(run_id, pipeline_id, progress) {
        log::emit(&event);
    }
}

/// The WARNING events of a run without progress, one for each stream that is not caught up. Each
/// holds the stream's name and the closed reason (`stepped_window` or `parent_window`), never a
/// cursor value.
pub(crate) fn no_progress_events(
    run_id: &str,
    pipeline_id: &str,
    progress: &runnel_core::run_progress::RunProgress,
) -> Vec<serde_json::Value> {
    if !progress.warns() {
        return Vec::new();
    }
    progress
        .stalled()
        .into_iter()
        .map(|stream| {
            serde_json::json!({
                "severity": "WARNING",
                "message": "runnel_run_no_progress",
                "run_id": run_id,
                "pipeline_id": pipeline_id,
                "stream": stream.stream,
                "reason": stream.reason.as_str(),
                "code": runnel_core::run_progress::CODE,
            })
        })
        .collect()
}

/// The structured event of a stream whose definition (authentication, headers, pagination,
/// retries, windows, schema, version) differs from the one its state was written under, and which
/// went on from that state. Digest prefixes only: never a definition. `cursor` is `unchanged`
/// when the stored cursor means what it did, `compatible` when its format changed and the new
/// format still reads the stored value, `changed_continued` when its meaning changed and the
/// stored value still reads (the stream continued from it), and `changed_restarted` when its
/// meaning changed and the stored value does not read (the stream started again from its start).
/// `changed_parts` names what of the meaning changed (`cursor field`, `cursor kind`,
/// `cursor value format`, `cursor scope`, `start_offset`, `partitions`, `stream`), joined with
/// `, `; it is empty unless the meaning changed. Never a value.
pub(crate) fn stream_definition_changed_event(
    run_id: &str,
    pipeline_id: &str,
    change: &runnel_core::commit::identity_change::DefinitionChange,
) -> serde_json::Value {
    serde_json::json!({
        "severity": "INFO",
        "message": "runnel_stream_definition_changed",
        "run_id": run_id,
        "pipeline_id": pipeline_id,
        "stream": change.stream,
        "previous_manifest_version": change.previous_version,
        "current_manifest_version": change.current_version,
        "previous_manifest_sha256": change.previous_digest,
        "current_manifest_sha256": change.current_digest,
        "cursor": change.cursor,
        "changed_parts": change.changed_parts.join(", "),
    })
}

/// Write the event of each undeclared-field report a run noted.
pub(crate) fn emit_schema_undeclared(
    run_id: &str,
    pipeline_id: &str,
    reports: &[runnel_core::schema_drift::DriftDiagnostic],
) {
    for report in reports {
        log::emit(&schema_undeclared_event(run_id, pipeline_id, report));
    }
}

/// The structured event of the values a stream's normalization (`schema_normalization: default`)
/// converted to their declared type in a run: the stream and a count, never a value. The raw
/// payload column keeps the record as the source sent it.
pub(crate) fn schema_coerced_event(
    run_id: &str,
    pipeline_id: &str,
    stream: &str,
    coerced_values: u64,
) -> serde_json::Value {
    serde_json::json!({
        "severity": "INFO",
        "message": "runnel_schema_coerced",
        "run_id": run_id,
        "pipeline_id": pipeline_id,
        "stream": stream,
        "coerced_values": coerced_values,
    })
}

/// What the end of a run reports, as the signals read it. Holds identifiers and numbers only:
/// never a secret, a URL, a record value or a pipeline document.
#[cfg_attr(not(feature = "otel"), allow(dead_code))]
pub(crate) struct RunSummary<'a> {
    pub run_id: &'a str,
    pub pipeline_id: &'a str,
    pub destination_type: &'a str,
    /// `succeeded`, `failed`, `cancelled` or `reused`.
    pub outcome: &'static str,
    pub error_code: Option<&'a str>,
    pub started: SystemTime,
    pub loaded: SystemTime,
    pub finished: SystemTime,
    pub records: u64,
    pub output_objects: u64,
    pub destination_buffer_peak_bytes: Option<u64>,
    pub memory_estimate_peak_bytes: Option<u64>,
    pub process_peak_rss_kib: Option<u64>,
}

/// What one maintenance tick of `runnel serve` reports. Holds the pipeline and numbers only:
/// never an object name, a path or a URL.
#[cfg_attr(not(feature = "otel"), allow(dead_code))]
pub(crate) struct MaintenanceSummary<'a> {
    pub pipeline_id: &'a str,
    /// `completed`, `stopped` (the budget or a shutdown ended the pass early) or `skipped`
    /// (a run was active).
    pub outcome: &'static str,
    pub listed: u64,
    pub deleted: u64,
    pub deleted_bytes: u64,
    pub errors: u64,
    pub duration: std::time::Duration,
}

/// What one maintenance collector did in a pass. Every value is from a closed set: the collector
/// (`staging`, `run_index`, `flat_parts`, `files`), the outcome (`completed`, `failed`,
/// `not_attempted`) and the reason (`history_deadline_exceeded`, `storage_failed`,
/// `gc_object_limit_exceeded`, `budget_exhausted`, `cancelled`, `other`). Never an object name,
/// a path or an error text.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(not(feature = "otel"), allow(dead_code))]
pub(crate) struct CollectorSummary {
    pub collector: &'static str,
    pub outcome: &'static str,
    pub reason: Option<&'static str>,
    pub listed: u64,
    pub deleted: u64,
    /// How long after the pass started the collector began, or would have begun.
    pub began_after: std::time::Duration,
    /// How long it ran; zero for a collector that never started.
    pub elapsed: std::time::Duration,
}

/// The collectors of one pass. `succeeded` is true when the pass ran to its end and no collector
/// failed.
#[cfg_attr(not(feature = "otel"), allow(dead_code))]
pub(crate) struct MaintenanceCollectors<'a> {
    pub pipeline_id: &'a str,
    pub collectors: &'a [CollectorSummary],
    pub succeeded: bool,
}

/// What the spans of one maintenance pass need: the pass and, nested in it, one span per
/// collector. Every value is from a closed set or a number; never an object name or a path.
#[cfg_attr(not(feature = "otel"), allow(dead_code))]
pub(crate) struct MaintenanceSpans<'a> {
    pub pipeline_id: &'a str,
    /// `completed` or `stopped`, as the pass counter names it.
    pub outcome: &'static str,
    /// What ended the pass: `none`, `time_budget`, `object_limit`, `cancelled` or `error`.
    pub stopped_by: &'static str,
    /// Whether any collector failed; the pass span then ends with Error status.
    pub failed: bool,
    /// When the pass ended; its start is this minus `duration`.
    pub finished: SystemTime,
    pub duration: std::time::Duration,
    pub collectors: &'a [CollectorSummary],
}

/// When a run started and when its configuration and plan were ready.
#[derive(Clone, Copy)]
pub(crate) struct RunTimes {
    pub started: SystemTime,
    pub loaded: SystemTime,
}

/// The clock of a `--max-runs` chain. The first run started with the process and is ready when
/// the configuration is loaded; a later run reuses the loaded configuration, so its load is empty.
pub(crate) struct Timeline {
    started: SystemTime,
    loaded: SystemTime,
}

impl Timeline {
    pub(crate) fn start() -> Self {
        let now = SystemTime::now();
        Self {
            started: now,
            loaded: now,
        }
    }

    pub(crate) fn mark_loaded(&mut self) {
        self.loaded = SystemTime::now();
    }

    /// The times of the `run`th run (from 1) of the chain.
    pub(crate) fn for_run(&self, run: u32) -> RunTimes {
        if run == 1 {
            RunTimes {
                started: self.started,
                loaded: self.loaded,
            }
        } else {
            let now = SystemTime::now();
            RunTimes {
                started: now,
                loaded: now,
            }
        }
    }
}

/// The request observer of a command that only the process telemetry covers (`read`, `dry-run`,
/// `check` and `discover`; [`runnel_runtime::telemetry::observed_command`] started it): the same
/// `runnel.http.*` series as a run reports, on the meter of that telemetry, scoped to `pipeline_id`
/// (an empty id reports none). `None` without an exporter, so a command that no endpoint observes
/// changes nothing. `run` does not use it: it starts its own [`Telemetry`].
pub(crate) fn process_request_observer(
    pipeline_id: &str,
) -> Option<std::sync::Arc<dyn runnel_core::execution::RequestObserver>> {
    #[cfg(feature = "otel-otlp")]
    {
        // One set of instruments for the process, built on the first command that asks.
        static REQUESTS: std::sync::OnceLock<std::sync::Arc<request_metrics::RequestMetrics>> =
            std::sync::OnceLock::new();
        let meter = runnel_runtime::telemetry::meter()?;
        let requests = REQUESTS
            .get_or_init(|| std::sync::Arc::new(request_metrics::RequestMetrics::new(&meter)));
        Some(std::sync::Arc::new(requests.scoped(pipeline_id))
            as std::sync::Arc<
                dyn runnel_core::execution::RequestObserver,
            >)
    }
    #[cfg(not(feature = "otel-otlp"))]
    {
        let _ = pipeline_id;
        None
    }
}

pub(crate) struct Telemetry {
    #[cfg(feature = "otel")]
    active: Option<Active>,
}

impl Telemetry {
    /// Disables OpenTelemetry providers. Structured retry summaries still use stderr.
    pub(crate) fn disabled() -> Self {
        Self {
            #[cfg(feature = "otel")]
            active: None,
        }
    }

    /// Reads `OTEL_SDK_DISABLED` and `OTEL_EXPORTER_OTLP_ENDPOINT`. Disabled unless the feature
    /// `otel-otlp` is on, the SDK is not switched off and the endpoint is set.
    pub(crate) fn from_environment() -> Self {
        let disabled = std::env::var("OTEL_SDK_DISABLED").ok();
        let endpoint = std::env::var("OTEL_EXPORTER_OTLP_ENDPOINT").ok();
        let traces = std::env::var("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT").ok();
        let metrics = std::env::var("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT").ok();
        let logs = std::env::var("OTEL_EXPORTER_OTLP_LOGS_ENDPOINT").ok();
        Self::from_endpoints(
            disabled.as_deref(),
            endpoint.as_deref(),
            traces.as_deref(),
            metrics.as_deref(),
            logs.as_deref(),
        )
    }

    #[cfg(test)]
    fn from_values(disabled: Option<&str>, endpoint: Option<&str>) -> Self {
        Self::from_endpoints(disabled, endpoint, None, None, None)
    }

    fn from_endpoints(
        disabled: Option<&str>,
        endpoint: Option<&str>,
        traces: Option<&str>,
        metrics: Option<&str>,
        logs: Option<&str>,
    ) -> Self {
        let configured = [endpoint, traces, metrics, logs]
            .into_iter()
            .flatten()
            .find(|value| !value.trim().is_empty());
        if let Some(warning) = unavailable_warning(disabled, configured) {
            log::emit(&warning);
        }
        #[cfg(feature = "otel-otlp")]
        if !sdk_disabled(disabled) && configured.is_some() {
            match Active::exporting(endpoint, traces, metrics) {
                Ok(active) => {
                    return Self {
                        active: Some(active),
                    };
                }
                // The endpoint may carry credentials: the event never repeats it.
                Err(()) => log::emit(&runnel_runtime::telemetry::exporter_failed_warning()),
            }
        }
        Self::disabled()
    }

    /// Telemetry over caller-built providers: the in-memory exporters of the tests.
    #[cfg(feature = "otel")]
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn with_providers(
        traces: opentelemetry_sdk::trace::SdkTracerProvider,
        metrics: opentelemetry_sdk::metrics::SdkMeterProvider,
    ) -> Self {
        Self {
            active: Some(Active::new(traces, metrics)),
        }
    }

    /// Records a summary supplied without a live run (test fixtures).
    #[cfg(test)]
    pub(crate) fn record_run(&self, summary: &RunSummary<'_>) {
        #[cfg(feature = "otel")]
        if let Some(active) = &self.active {
            active.record(summary);
        }
        #[cfg(not(feature = "otel"))]
        let _ = summary;
    }

    /// Records one maintenance tick. Nothing without the feature or an exporter.
    pub(crate) fn record_maintenance(&self, summary: &MaintenanceSummary<'_>) {
        #[cfg(feature = "otel")]
        if let Some(active) = &self.active {
            active.maintenance.record(summary);
        }
        #[cfg(not(feature = "otel"))]
        let _ = summary;
    }

    /// Records the collectors of one maintenance pass: failures, collectors that did not start
    /// and the time of the last pass that succeeded. Nothing without the feature or an exporter.
    pub(crate) fn record_maintenance_collectors(&self, summary: &MaintenanceCollectors<'_>) {
        #[cfg(feature = "otel")]
        if let Some(active) = &self.active {
            active.maintenance.record_collectors(summary);
        }
        #[cfg(not(feature = "otel"))]
        let _ = summary;
    }

    /// Records the spans of one maintenance pass: the pass and one span per collector, built from
    /// the times the pass measured. Nothing without the feature or an exporter.
    pub(crate) fn record_maintenance_spans(&self, spans: &MaintenanceSpans<'_>) {
        #[cfg(feature = "otel")]
        if let Some(active) = &self.active {
            active.record_maintenance_spans(spans);
        }
        #[cfg(not(feature = "otel"))]
        let _ = spans;
    }

    /// Records the end of the maintenance tick thread: `shutdown` or `panic`. Nothing without the
    /// feature or an exporter.
    pub(crate) fn record_maintenance_ended(&self, pipeline_id: &str, reason: &'static str) {
        #[cfg(feature = "otel")]
        if let Some(active) = &self.active {
            active.maintenance.record_ended(pipeline_id, reason);
        }
        #[cfg(not(feature = "otel"))]
        let _ = (pipeline_id, reason);
    }

    /// Counts one command that could not start (exit code `2`) by its closed class. Nothing
    /// without the feature or an exporter.
    pub(crate) fn record_start_failure(&self, class: &'static str) {
        #[cfg(feature = "otel")]
        if let Some(active) = &self.active {
            active
                .start_failures
                .add(1, &[opentelemetry::KeyValue::new("class", class)]);
        }
        #[cfg(not(feature = "otel"))]
        let _ = class;
    }

    /// Records one start, skip or outcome of a pipeline a serve project hosts. Nothing without
    /// the feature or an exporter.
    pub(crate) fn record_serve(&self, pipeline_id: &str, class: &str, event: &'static str) {
        #[cfg(feature = "otel")]
        if let Some(active) = &self.active {
            active.serve.record(pipeline_id, class, event);
        }
        #[cfg(not(feature = "otel"))]
        let _ = (pipeline_id, class, event);
    }

    /// Counts one answered request of `runnel serve` by its closed outcome. Nothing without the
    /// feature or an exporter.
    pub(crate) fn record_request(&self, outcome: &'static str) {
        #[cfg(feature = "otel")]
        if let Some(active) = &self.active {
            active.serve.record_request(outcome);
        }
        #[cfg(not(feature = "otel"))]
        let _ = outcome;
    }

    /// The observer of the runs of `pipeline_id`: the stream series it reports carry the
    /// pipeline and count their streams against its own cap. An empty id reports no pipeline.
    pub(crate) fn request_observer_for(
        &self,
        pipeline_id: &str,
    ) -> Option<std::sync::Arc<dyn runnel_core::execution::RequestObserver>> {
        #[cfg(feature = "otel")]
        {
            self.active.as_ref().map(|active| {
                std::sync::Arc::new(active.requests.scoped(pipeline_id))
                    as std::sync::Arc<dyn runnel_core::execution::RequestObserver>
            })
        }
        #[cfg(not(feature = "otel"))]
        {
            let _ = pipeline_id;
            None
        }
    }

    pub(crate) fn freshness_observer(
        &self,
    ) -> Option<std::sync::Arc<dyn runnel_core::execution::FreshnessObserver>> {
        #[cfg(feature = "otel")]
        {
            self.active.as_ref().map(|active| {
                active.requests.clone()
                    as std::sync::Arc<dyn runnel_core::execution::FreshnessObserver>
            })
        }
        #[cfg(not(feature = "otel"))]
        {
            None
        }
    }

    /// Start the root before execution so the publisher can propagate this exact span.
    pub(crate) fn begin_run(
        &self,
        pipeline_id: &str,
        idempotency_key: &str,
        started: SystemTime,
    ) -> RunTrace {
        #[cfg(feature = "otel")]
        {
            self.begin_run_with_parent(
                pipeline_id,
                idempotency_key,
                started,
                &trace_context::child_parent(),
            )
        }
        #[cfg(not(feature = "otel"))]
        {
            let _ = (pipeline_id, idempotency_key, started);
            RunTrace {}
        }
    }

    #[cfg(feature = "otel")]
    pub(crate) fn begin_run_with_parent(
        &self,
        pipeline_id: &str,
        idempotency_key: &str,
        started: SystemTime,
        parent: &opentelemetry::Context,
    ) -> RunTrace {
        use opentelemetry::trace::{TraceContextExt, Tracer};
        let context = self.active.as_ref().map(|active| {
            let root = active.tracer.build_with_context(
                active
                    .tracer
                    .span_builder("runnel.run")
                    .with_start_time(started)
                    .with_attributes([
                        opentelemetry::KeyValue::new("runnel.pipeline_id", pipeline_id.to_owned()),
                        opentelemetry::KeyValue::new(
                            "runnel.idempotency_key",
                            runnel_core::digest::sha256_hex(idempotency_key.as_bytes())[..16]
                                .to_owned(),
                        ),
                    ]),
                parent,
            );
            let context = runnel_core::telemetry::with_phase_tracer(
                opentelemetry::Context::new().with_span(root),
                opentelemetry::global::BoxedTracer::new(Box::new(active.tracer.clone())),
            );
            let context =
                runnel_core::telemetry::with_feature_metrics(context, active.features.clone());
            runnel_core::telemetry::with_feature_pipeline(context, pipeline_id)
        });
        let guard = context.as_ref().map(|context| context.clone().attach());
        RunTrace {
            context,
            _guard: guard,
        }
    }

    /// Marks the run's span `runnel.run.progress=false`, with the number of streams that are not
    /// caught up (`runnel.run.no_progress_streams`), and counts them under `runnel.run.no_progress`,
    /// by reason. Does nothing for a run that does not warn.
    pub(crate) fn record_no_progress(
        &self,
        trace: &RunTrace,
        pipeline_id: &str,
        progress: &runnel_core::run_progress::RunProgress,
    ) {
        #[cfg(feature = "otel")]
        if progress.warns()
            && let (Some(_), Some(context)) = (&self.active, &trace.context)
        {
            use opentelemetry::KeyValue;
            use opentelemetry::trace::TraceContextExt;
            let stalled = progress.stalled();
            let root = context.span();
            root.set_attribute(KeyValue::new("runnel.run.progress", false));
            root.set_attribute(KeyValue::new(
                "runnel.run.no_progress_streams",
                i64::try_from(stalled.len()).unwrap_or(i64::MAX),
            ));
            for reason in [
                runnel_core::run_progress::Reason::SteppedWindow,
                runnel_core::run_progress::Reason::ParentWindow,
            ] {
                let count = stalled
                    .iter()
                    .filter(|stream| stream.reason == reason)
                    .count();
                if count > 0 {
                    runnel_core::telemetry::no_progress(
                        pipeline_id,
                        reason.as_str(),
                        u64::try_from(count).unwrap_or(u64::MAX),
                    );
                }
            }
        }
        #[cfg(not(feature = "otel"))]
        let _ = (self, trace, pipeline_id, progress);
    }

    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn finish_run(&self, summary: &RunSummary<'_>, trace: RunTrace) {
        #[cfg(feature = "otel")]
        if let (Some(active), Some(context)) = (&self.active, &trace.context) {
            active.finish_spans(summary, context);
            active.record_metrics(summary);
        }
        #[cfg(not(feature = "otel"))]
        let _ = (summary, trace);
    }

    /// Records the run `result` ended with, finished now.
    pub(crate) fn record_result(
        &self,
        loaded: &ValidatedConfiguration,
        run_id: &str,
        result: &Result<(RunManifest, bool), RunFailure>,
        times: RunTimes,
        trace: RunTrace,
    ) {
        // A service may have no exporter (or even no `otel` feature). Keep the retry outcomes
        // observable there too. A reused terminal outcome did no new work in this invocation.
        if let Ok((manifest, false)) = result {
            for (stream, report) in &manifest.partition_retries {
                log::emit(&partition_retry_event(
                    run_id,
                    &loaded.pipeline_id,
                    stream,
                    report,
                ));
            }
        }
        // What the checks found is observable whatever the run ended as, a stopped run included.
        if let Some(report) = super::quality::last_report(loaded, matches!(result, Ok((_, true)))) {
            log::emit(&super::quality::event(run_id, &loaded.pipeline_id, &report));
        }
        // So is what the run validated of each stream's records against its declared schema.
        let validations = super::schema_validation::last(loaded, matches!(result, Ok((_, true))));
        for event in super::schema_validation::events(run_id, &loaded.pipeline_id, &validations) {
            log::emit(&event);
        }
        let finished = SystemTime::now();
        if let Some(summary) = Self::summary_from_result(
            loaded,
            run_id,
            result,
            times.started,
            times.loaded,
            finished,
        ) {
            self.finish_run(&summary, trace);
        }
    }

    /// The summary of a run's result. `None` when the clock went backwards across the run, which
    /// would make the spans invalid.
    pub(crate) fn summary_from_result<'a>(
        loaded: &'a ValidatedConfiguration,
        run_id: &'a str,
        result: &'a Result<(RunManifest, bool), RunFailure>,
        started: SystemTime,
        loaded_at: SystemTime,
        finished: SystemTime,
    ) -> Option<RunSummary<'a>> {
        if loaded_at < started || finished < loaded_at {
            return None;
        }
        let (outcome, error_code) = runnel_core::commit::run_outcome_state(result);
        // A reused outcome did no work in this process: it counts as a run, not as records.
        let manifest = match result {
            Ok((manifest, false)) => Some(manifest),
            _ => None,
        };
        Some(RunSummary {
            run_id,
            pipeline_id: &loaded.pipeline_id,
            destination_type: &loaded.destination_type,
            outcome,
            error_code,
            started,
            loaded: loaded_at,
            finished,
            records: manifest.map_or(0, |manifest| manifest.counts.records),
            output_objects: manifest.map_or(0, |manifest| {
                u64::try_from(manifest.counts.output_objects).unwrap_or(u64::MAX)
            }),
            destination_buffer_peak_bytes: manifest
                .and_then(|manifest| manifest.destination_buffer_peak_bytes),
            memory_estimate_peak_bytes: manifest
                .and_then(|manifest| manifest.memory_estimate)
                .map(|estimate| u64::try_from(estimate.peak_bytes).unwrap_or(u64::MAX)),
            process_peak_rss_kib: resources::peak_rss_kib(),
        })
    }

    pub(crate) fn is_active(&self) -> bool {
        #[cfg(feature = "otel")]
        {
            self.active.is_some()
        }
        #[cfg(not(feature = "otel"))]
        {
            false
        }
    }

    /// Flushes and shuts the providers down, each within five seconds. Dropping does the same.
    pub(crate) fn shutdown(&self) {
        self.shutdown_with_timeout(std::time::Duration::from_secs(5));
    }

    pub(crate) fn shutdown_with_timeout(&self, timeout: std::time::Duration) {
        #[cfg(feature = "otel")]
        if let Some(active) = &self.active {
            active.shutdown(timeout.min(std::time::Duration::from_secs(5)));
        }
        #[cfg(not(feature = "otel"))]
        let _ = timeout;
    }
}

/// Whether `OTEL_SDK_DISABLED` turns the SDK off: the value `true`, in any case.
fn sdk_disabled(value: Option<&str>) -> bool {
    value.is_some_and(|value| value.trim().eq_ignore_ascii_case("true"))
}

/// The one warning event for a build that has `otel` on but no exporter (`otel-otlp` off), when
/// `OTEL_EXPORTER_OTLP_ENDPOINT` asks for one.
fn unavailable_warning(
    disabled: Option<&str>,
    endpoint: Option<&str>,
) -> Option<serde_json::Value> {
    (cfg!(feature = "otel")
        && !cfg!(feature = "otel-otlp")
        && !sdk_disabled(disabled)
        && endpoint.is_some_and(|endpoint| !endpoint.trim().is_empty()))
    .then(|| {
        serde_json::json!({
            "severity": "WARNING",
            "message": "runnel_telemetry_unavailable",
        })
    })
}

/// The providers and the instruments built from them, with the feature on.
#[cfg(feature = "otel")]
struct Active {
    shutdown: std::sync::Once,
    requests: std::sync::Arc<request_metrics::RequestMetrics>,
    features: std::sync::Arc<runnel_core::telemetry::FeatureMetrics>,
    maintenance: maintenance_metrics::MaintenanceMetrics,
    serve: serve_metrics::ServeMetrics,
    traces: opentelemetry_sdk::trace::SdkTracerProvider,
    metrics: opentelemetry_sdk::metrics::SdkMeterProvider,
    tracer: opentelemetry_sdk::trace::SdkTracer,
    runs: opentelemetry::metrics::Counter<u64>,
    start_failures: opentelemetry::metrics::Counter<u64>,
    records: opentelemetry::metrics::Counter<u64>,
    output_objects: opentelemetry::metrics::Counter<u64>,
    duration: opentelemetry::metrics::Histogram<f64>,
    memory_estimate_peak: opentelemetry::metrics::Histogram<u64>,
    process_rss_peak: opentelemetry::metrics::Histogram<u64>,
    destination_buffer_peak: opentelemetry::metrics::Histogram<u64>,
}

#[cfg(feature = "otel")]
impl Active {
    /// Providers that export to the collector at `endpoint`, the base URL of the standard
    /// variable: the signal paths `/v1/traces` and `/v1/metrics` follow it. Builds the exporters
    /// without contacting the collector.
    #[cfg(feature = "otel-otlp")]
    fn exporting(
        endpoint: Option<&str>,
        traces: Option<&str>,
        metrics: Option<&str>,
    ) -> Result<Self, ()> {
        let (traces, metrics) = runnel_runtime::telemetry::trace_metric_providers(
            runnel_core::product::binary::CLI,
            env!("CARGO_PKG_VERSION"),
            endpoint,
            traces,
            metrics,
        )
        .map_err(|_| ())?;
        Ok(Self::new(traces, metrics))
    }

    fn new(
        traces: opentelemetry_sdk::trace::SdkTracerProvider,
        metrics: opentelemetry_sdk::metrics::SdkMeterProvider,
    ) -> Self {
        use opentelemetry::metrics::MeterProvider;
        use opentelemetry::trace::TracerProvider;
        let meter = metrics.meter(runnel_core::product::binary::CLI);
        let bytes = |name: &'static str, description: &'static str| {
            meter
                .u64_histogram(name)
                .with_unit("By")
                .with_description(description)
                .build()
        };
        Self {
            shutdown: std::sync::Once::new(),
            requests: std::sync::Arc::new(request_metrics::RequestMetrics::new(&meter)),
            features: std::sync::Arc::new(runnel_core::telemetry::FeatureMetrics::new(&meter)),
            maintenance: maintenance_metrics::MaintenanceMetrics::new(&meter),
            serve: serve_metrics::ServeMetrics::new(&meter),
            tracer: traces.tracer(runnel_core::product::binary::CLI),
            runs: meter
                .u64_counter("runnel.runs")
                .with_description("Runs that ended, by outcome and, for a failure, its error class")
                .build(),
            start_failures: meter
                .u64_counter("runnel.start_failures")
                .with_unit("{failure}")
                .with_description(
                    "Commands that could not start (exit code 2), by closed class (validation, configuration, arguments, secrets, webhook, resources, environment, other) ({failure})",
                )
                .build(),
            records: meter
                .u64_counter("runnel.records")
                .with_description("Records a run committed")
                .build(),
            output_objects: meter
                .u64_counter("runnel.output.objects")
                .with_description("Output objects a run committed")
                .build(),
            duration: meter
                .f64_histogram("runnel.run.duration")
                .with_unit("s")
                .with_description("Wall time of a run, from the process start to its end")
                .build(),
            memory_estimate_peak: bytes(
                "runnel.memory.estimate.peak",
                "Peak of the run's retained-memory estimate, never RSS",
            ),
            process_rss_peak: bytes(
                "runnel.process.rss.peak",
                "Peak resident set of the process, as the kernel counted it",
            ),
            destination_buffer_peak: bytes(
                "runnel.destination.buffer.peak",
                "Peak of the destination's retained format buffers",
            ),
            traces,
            metrics,
        }
    }

    #[cfg(test)]
    fn record(&self, summary: &RunSummary<'_>) {
        self.record_spans(summary);
        self.record_metrics(summary);
    }

    #[cfg(test)]
    fn record_spans(&self, summary: &RunSummary<'_>) {
        use opentelemetry::trace::{TraceContextExt, Tracer};
        let root = self.tracer.build_with_context(
            self.tracer
                .span_builder("runnel.run")
                .with_start_time(summary.started)
                .with_attributes([opentelemetry::KeyValue::new(
                    "runnel.pipeline_id",
                    summary.pipeline_id.to_owned(),
                )]),
            &opentelemetry::Context::new(),
        );
        self.finish_spans(summary, &opentelemetry::Context::new().with_span(root));
    }

    /// The spans of one pass, built after it ended from the times it measured: `runnel.maintenance.pass`
    /// with one `runnel.maintenance.collector` child per collector. A failed collector, and a pass
    /// with a failed collector, end with Error status; the closed `reason` is an attribute.
    fn record_maintenance_spans(&self, pass: &MaintenanceSpans<'_>) {
        use opentelemetry::KeyValue;
        use opentelemetry::trace::{Span, Status, TraceContextExt, Tracer};
        let started = pass
            .finished
            .checked_sub(pass.duration)
            .unwrap_or(pass.finished);
        let root = self.tracer.build_with_context(
            self.tracer
                .span_builder("runnel.maintenance.pass")
                .with_start_time(started)
                .with_attributes([
                    KeyValue::new("pipeline_id", pass.pipeline_id.to_owned()),
                    KeyValue::new("outcome", pass.outcome),
                    KeyValue::new("stopped_by", pass.stopped_by),
                ]),
            &opentelemetry::Context::new(),
        );
        let context = opentelemetry::Context::new().with_span(root);
        let count = |value: u64| i64::try_from(value).unwrap_or(i64::MAX);
        for collector in pass.collectors {
            let began = started + collector.began_after;
            let mut attributes = vec![
                KeyValue::new("pipeline_id", pass.pipeline_id.to_owned()),
                KeyValue::new("collector", collector.collector),
                KeyValue::new("outcome", collector.outcome),
                KeyValue::new("listed", count(collector.listed)),
                KeyValue::new("deleted", count(collector.deleted)),
            ];
            if let Some(reason) = collector.reason {
                attributes.push(KeyValue::new("reason", reason));
            }
            let mut span = self.tracer.build_with_context(
                self.tracer
                    .span_builder("runnel.maintenance.collector")
                    .with_start_time(began)
                    .with_attributes(attributes),
                &context,
            );
            if collector.outcome == "failed" {
                span.set_status(Status::error(""));
            }
            span.end_with_timestamp(began + collector.elapsed);
        }
        let root = context.span();
        if pass.failed {
            root.set_status(Status::error(""));
        }
        root.end_with_timestamp(pass.finished);
    }

    fn finish_spans(&self, summary: &RunSummary<'_>, context: &opentelemetry::Context) {
        use opentelemetry::KeyValue;
        use opentelemetry::trace::{Span, Status, TraceContextExt, Tracer};
        let root = context.span();
        root.set_attributes([
            KeyValue::new("runnel.run_id", summary.run_id.to_owned()),
            KeyValue::new("runnel.destination", summary.destination_type.to_owned()),
            KeyValue::new("runnel.outcome", summary.outcome),
        ]);
        if let Some(code) = summary.error_code {
            root.set_attribute(KeyValue::new("runnel.error_code", code.to_owned()));
        }
        for (name, start, end) in [
            ("runnel.load", summary.started, summary.loaded),
            ("runnel.execute", summary.loaded, summary.finished),
        ] {
            let mut span = self.tracer.build_with_context(
                self.tracer.span_builder(name).with_start_time(start),
                context,
            );
            span.end_with_timestamp(end);
        }
        // `unknown` is a terminal ERROR event too: the commit may or may not have applied.
        if matches!(summary.outcome, "failed" | "cancelled" | "unknown") {
            root.set_status(Status::error(
                summary.error_code.unwrap_or(summary.outcome).to_owned(),
            ));
        }
        root.end_with_timestamp(summary.finished);
    }

    /// Metrics carry the destination, the outcome where it matters and the pipeline, whose
    /// number is bounded. They never carry the run ID, which would grow without bound.
    fn record_metrics(&self, summary: &RunSummary<'_>) {
        use opentelemetry::KeyValue;
        let destination = || KeyValue::new("destination", summary.destination_type.to_owned());
        let pipeline = || KeyValue::new("pipeline_id", summary.pipeline_id.to_owned());
        let by_destination = [destination(), pipeline()];
        let by_outcome = [
            KeyValue::new("outcome", summary.outcome),
            destination(),
            pipeline(),
        ];
        // The class of a failure is one of a closed list (`other` for any code outside it), so
        // the label stays bounded whatever a destination reports.
        let by_class = [
            KeyValue::new("outcome", summary.outcome),
            destination(),
            pipeline(),
            KeyValue::new(
                "error_class",
                runnel_core::commit::run_error_class(summary.error_code),
            ),
        ];
        self.runs.add(1, &by_class);
        self.records.add(summary.records, &by_destination);
        self.output_objects
            .add(summary.output_objects, &by_destination);
        let seconds = summary
            .finished
            .duration_since(summary.started)
            .unwrap_or_default()
            .as_secs_f64();
        self.duration.record(seconds, &by_outcome);
        for (histogram, value) in [
            (
                &self.memory_estimate_peak,
                summary.memory_estimate_peak_bytes,
            ),
            (
                &self.process_rss_peak,
                summary
                    .process_peak_rss_kib
                    .map(|kib| kib.saturating_mul(1024)),
            ),
            (
                &self.destination_buffer_peak,
                summary.destination_buffer_peak_bytes,
            ),
        ] {
            if let Some(value) = value {
                histogram.record(value, &by_destination);
            }
        }
    }
}

#[cfg(feature = "otel")]
impl Active {
    /// Flush the configured signals in parallel, even if a worker still holds the telemetry.
    fn shutdown(&self, timeout: std::time::Duration) {
        self.shutdown.call_once(|| {
            let deadline = std::time::Instant::now() + timeout;
            // The SDK's periodic metric reader uses its own shutdown timeout. Bound the
            // process's wait independently so a slow export cannot outrun the service grace.
            let (done, finished) = std::sync::mpsc::channel::<()>();
            #[cfg(feature = "otel-otlp")]
            {
                let logs_done = done.clone();
                std::thread::spawn(move || {
                    runnel_runtime::telemetry::shutdown_logs(timeout);
                    drop(logs_done);
                });
            }
            let metric_done = done.clone();
            let metrics = self.metrics.clone();
            std::thread::spawn(move || {
                let _ = metrics.shutdown_with_timeout(timeout);
                drop(metric_done);
            });
            let traces = self.traces.clone();
            std::thread::spawn(move || {
                let _ = traces.shutdown_with_timeout(timeout);
                drop(done);
            });
            let _ = finished
                .recv_timeout(deadline.saturating_duration_since(std::time::Instant::now()));
        });
    }
}

#[cfg(feature = "otel")]
impl Drop for Active {
    fn drop(&mut self) {
        self.shutdown(std::time::Duration::from_secs(5));
    }
}

#[cfg(test)]
#[path = "../../tests/unit/commands/telemetry.rs"]
mod tests;

#[cfg(all(test, feature = "otel-otlp"))]
use runnel_runtime::telemetry::{exporter_failed_warning, metrics_temporality};

#[cfg(all(test, feature = "otel-otlp"))]
fn resource_from_environment(read: impl Fn(&str) -> Option<String>) -> opentelemetry_sdk::Resource {
    runnel_runtime::telemetry::resource_from_environment(
        runnel_core::product::binary::CLI,
        env!("CARGO_PKG_VERSION"),
        read,
    )
}

#[cfg(feature = "otel")]
#[path = "telemetry/trace_context.rs"]
pub(crate) mod trace_context;

/// Owns the live span and restores the thread's previous context before another run starts.
pub(crate) struct RunTrace {
    #[cfg(feature = "otel")]
    context: Option<opentelemetry::Context>,
    #[cfg(feature = "otel")]
    _guard: Option<opentelemetry::ContextGuard>,
}

#[cfg(feature = "otel")]
impl Drop for RunTrace {
    fn drop(&mut self) {
        use opentelemetry::trace::TraceContextExt;
        if let Some(context) = &self.context {
            context.span().end();
        }
    }
}
