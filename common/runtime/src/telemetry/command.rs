use std::process::ExitCode;

#[cfg(feature = "otel-otlp")]
use {
    super::{
        LogExport,
        config::{EXPORT_TIMEOUT, EndpointConfig, Signals},
        logs::export_event,
    },
    opentelemetry::{
        Context, ContextGuard, KeyValue,
        metrics::{Counter, Meter, MeterProvider},
        trace::{Span, Status, TraceContextExt, Tracer, TracerProvider},
    },
    opentelemetry_sdk::{
        metrics::SdkMeterProvider,
        trace::{SdkTracer, SdkTracerProvider},
    },
    std::sync::{Arc, OnceLock},
};

#[cfg(feature = "otel-otlp")]
struct Providers {
    traces: SdkTracerProvider,
    metrics: SdkMeterProvider,
    tracer: SdkTracer,
    meter: Meter,
    commands: Counter<u64>,
    start_failures: Counter<u64>,
    features: Option<Arc<runnel_core::telemetry::FeatureMetrics>>,
}

#[cfg(feature = "otel-otlp")]
impl Providers {
    fn new(service: &'static str, traces: SdkTracerProvider, metrics: SdkMeterProvider) -> Self {
        let tracer = traces.tracer(service);
        let meter = metrics.meter(service);
        let commands = meter
            .u64_counter(format!("{service}.commands"))
            .with_unit("{command}")
            .build();
        let start_failures = meter
            .u64_counter(format!("{service}.start_failures"))
            .with_unit("{failure}")
            .with_description(
                "Commands that could not start (exit code 2), by closed class (validation, configuration, arguments, secrets, webhook, resources, environment, other) ({failure})",
            )
            .build();
        let features = (service == runnel_core::product::binary::CLI)
            .then(|| Arc::new(runnel_core::telemetry::FeatureMetrics::new(&meter)));
        Self {
            traces,
            metrics,
            tracer,
            meter,
            commands,
            start_failures,
            features,
        }
    }
}

#[cfg(feature = "otel-otlp")]
static PROVIDERS: OnceLock<Providers> = OnceLock::new();

#[cfg(all(test, feature = "otel-otlp"))]
thread_local! {
    /// The providers one test installed for its own thread. The global is process-wide, and the
    /// tests of a binary run in parallel: a test that installed it there would also receive the
    /// counts and spans of every other test that records a start failure or starts an operation.
    static TEST_PROVIDERS: std::cell::Cell<Option<&'static Providers>> =
        const { std::cell::Cell::new(None) };
}

/// The providers the current command records to: the process-wide ones, and in a test the ones
/// that test installed on its own thread.
#[cfg(feature = "otel-otlp")]
fn providers() -> Option<&'static Providers> {
    #[cfg(test)]
    if let Some(own) = TEST_PROVIDERS.with(std::cell::Cell::get) {
        return Some(own);
    }
    PROVIDERS.get()
}

pub struct ProcessTelemetry {
    #[cfg(feature = "otel-otlp")]
    logs: Option<LogExport>,
}

impl ProcessTelemetry {
    pub fn from_environment(service: &'static str, version: &'static str) -> Self {
        #[cfg(not(feature = "otel-otlp"))]
        {
            let _ = (service, version);
            Self {}
        }
        #[cfg(feature = "otel-otlp")]
        {
            Self::start(
                &Signals::from_config(&EndpointConfig::from_environment()),
                service,
                version,
            )
        }
    }

    /// Start the exporters `signals` name. With no endpoint at all, none starts: no provider, no
    /// exporter and no worker thread.
    #[cfg(feature = "otel-otlp")]
    fn start(signals: &Signals, service: &'static str, version: &'static str) -> Self {
        if signals.is_empty() {
            return Self { logs: None };
        }
        let logs = LogExport::start(signals.logs.clone(), service, version);
        match super::trace_metric_providers(
            service,
            version,
            None,
            signals.traces.as_deref(),
            signals.metrics.as_deref(),
        ) {
            Ok((traces, metrics)) => {
                let _ = PROVIDERS.set(Providers::new(service, traces, metrics));
            }
            Err(_) => crate::log::emit(&super::exporter_failed_warning()),
        }
        Self { logs: Some(logs) }
    }
}

#[cfg(all(test, feature = "otel-otlp"))]
#[path = "../../tests/unit/telemetry/command.rs"]
mod tests;

#[cfg(feature = "otel-otlp")]
impl Drop for ProcessTelemetry {
    fn drop(&mut self) {
        // Held until `shutdown` returns, so the log exporter's own stop finds it done.
        let Some(_logs) = self.logs.take() else {
            return;
        };
        shutdown();
    }
}

#[cfg(feature = "otel-otlp")]
static SHUTDOWN: std::sync::Mutex<bool> = std::sync::Mutex::new(false);

/// Flush and stop every exporter of the process, waiting at most the export timeout. A process
/// that a signal ends calls it before it exits, so telemetry produced so far is not lost. It runs
/// once: a second caller, such as the guard dropping on the main stack, waits for the first.
pub fn shutdown() {
    #[cfg(feature = "otel-otlp")]
    {
        let mut done = SHUTDOWN
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if std::mem::replace(&mut *done, true) {
            return;
        }
        let (finished_send, finished) = std::sync::mpsc::channel::<()>();
        let logs_done = finished_send.clone();
        std::thread::spawn(move || {
            super::shutdown_logs(EXPORT_TIMEOUT);
            drop(logs_done);
        });
        if let Some(providers) = providers() {
            let metrics_done = finished_send.clone();
            std::thread::spawn(move || {
                let _ = providers.metrics.shutdown_with_timeout(EXPORT_TIMEOUT);
                drop(metrics_done);
            });
            std::thread::spawn(move || {
                let _ = providers.traces.shutdown_with_timeout(EXPORT_TIMEOUT);
                drop(finished_send);
            });
        } else {
            drop(finished_send);
        }
        let _ = finished.recv_timeout(EXPORT_TIMEOUT);
    }
}

#[cfg(feature = "otel-otlp")]
pub fn meter() -> Option<Meter> {
    providers().map(|providers| providers.meter.clone())
}

thread_local! {
    /// Whether the command running on this thread already counted its start failure, so the
    /// wrapper [`observed_command`] does not count it a second time.
    static START_FAILURE_COUNTED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Counts one command that could not start (exit code `2`) by its closed class. Nothing without
/// the feature or an exporter.
pub fn record_start_failure(class: &'static str) {
    START_FAILURE_COUNTED.with(|counted| counted.set(true));
    #[cfg(feature = "otel-otlp")]
    if let Some(providers) = providers() {
        providers
            .start_failures
            .add(1, &[KeyValue::new("class", class)]);
    }
    #[cfg(not(feature = "otel-otlp"))]
    let _ = class;
}

/// The span covers the command and correlates structured events emitted on its thread.
pub fn command(name: &'static str, run: impl FnOnce() -> ExitCode) -> ExitCode {
    let operation = Operation::start(name, &[]);
    let status = run();
    operation.finish_exit(status);
    status
}

/// The closed `code` of a command that ended with `status`, for the label of the command counter,
/// the span attribute and the finish event: the documented exit code by name. `None` for a command
/// that succeeded or was cancelled (a cancellation is an outcome, not a failure). A command that
/// reports a more specific diagnostic code through [`Operation::finish_with`] keeps doing so.
pub fn failure_code(status: ExitCode) -> Option<&'static str> {
    if status == ExitCode::SUCCESS || status == ExitCode::from(crate::exit::EXIT_RUN_CANCELLED) {
        return None;
    }
    let codes: [(u8, &'static str); 5] = [
        (crate::exit::EXIT_FAILURE, "exit_failure"),
        (crate::exit::EXIT_NOT_STARTED, "not_started"),
        (crate::exit::EXIT_RUN_FAILED, "run_failed"),
        (crate::exit::EXIT_USAGE, "usage"),
        (crate::exit::EXIT_RETRY_LATER, "retry_later"),
    ];
    Some(
        codes
            .into_iter()
            .find(|&(exit, _)| status == ExitCode::from(exit))
            .map_or("exit_other", |(_, name)| name),
    )
}

/// The outcome label of a command that ended with `status`.
fn outcome_of(status: ExitCode) -> &'static str {
    if status == ExitCode::SUCCESS {
        "succeeded"
    } else if status == ExitCode::from(crate::exit::EXIT_RUN_CANCELLED) {
        "cancelled"
    } else {
        "failed"
    }
}

/// One command of a process that already started [`ProcessTelemetry`]: the span `name`, one count
/// of `{service}.commands` with `operation`, `outcome` and, when it failed, the closed `code` of
/// [`failure_code`], and the `runnel_command_finished` event. A command that ends with exit code
/// `2` is also counted once as a start failure of `start_failure_class` (one of
/// `result::START_FAILURE_CLASSES`), unless it already counted one itself through
/// [`record_start_failure`] or `result::start_failed`. Nothing is exported without an endpoint.
///
/// Wrap a command that has no span or counter of its own; a command that does (`run`, `serve`,
/// `source pull`) is not wrapped, or it would be counted twice.
pub fn observed_command(
    name: &'static str,
    start_failure_class: &'static str,
    run: impl FnOnce() -> ExitCode,
) -> ExitCode {
    debug_assert!(crate::result::START_FAILURE_CLASSES.contains(&start_failure_class));
    START_FAILURE_COUNTED.with(|counted| counted.set(false));
    let operation = Operation::start(name, &[]);
    let status = run();
    if status == ExitCode::from(crate::exit::EXIT_NOT_STARTED)
        && !START_FAILURE_COUNTED.with(std::cell::Cell::get)
    {
        record_start_failure(start_failure_class);
    }
    operation.finish_exit_coded(status);
    status
}

pub struct Operation {
    #[cfg(feature = "otel-otlp")]
    name: &'static str,
    #[cfg(feature = "otel-otlp")]
    context: Option<Context>,
    #[cfg(feature = "otel-otlp")]
    _guard: Option<ContextGuard>,
}

impl Operation {
    /// Names, attribute keys and values come from the compiled command and tool catalogs.
    pub fn start(name: &'static str, attributes: &[(&'static str, &'static str)]) -> Self {
        #[cfg(not(feature = "otel-otlp"))]
        {
            let _ = (name, attributes);
            Self {}
        }
        #[cfg(feature = "otel-otlp")]
        {
            let context = providers().map(|providers| {
                let context = Context::current();
                let parent = if context.span().span_context().is_valid() {
                    context
                } else {
                    super::child_parent()
                };
                let mut span = providers.tracer.start_with_context(name, &parent);
                for &(key, value) in attributes {
                    span.set_attribute(KeyValue::new(key, value));
                }
                let context = parent.with_span(span);
                providers.features.as_ref().map_or_else(
                    || context.clone(),
                    |metrics| {
                        let context = runnel_core::telemetry::with_phase_tracer(
                            context.clone(),
                            opentelemetry::global::BoxedTracer::new(Box::new(
                                providers.tracer.clone(),
                            )),
                        );
                        runnel_core::telemetry::with_feature_metrics(context, metrics.clone())
                    },
                )
            });
            let guard = context.clone().map(Context::attach);
            Self {
                name,
                context,
                _guard: guard,
            }
        }
    }

    pub fn finish_exit(self, status: ExitCode) {
        self.finish(outcome_of(status));
    }

    /// Like [`Self::finish_exit`], and a failure also carries its [`failure_code`] as the `code`
    /// detail.
    pub fn finish_exit_coded(self, status: ExitCode) {
        match failure_code(status) {
            Some(code) => self.finish_with(outcome_of(status), &[("code", code)]),
            None => self.finish(outcome_of(status)),
        }
    }

    pub fn finish(self, outcome: &'static str) {
        self.finish_with(outcome, &[]);
    }

    /// End the span of an operation nested in a command that is counted and reported once
    /// elsewhere (`runnel-ops migrate` inside `runnel-ops.migrate`): the `outcome` and each closed
    /// detail are attributes of the span, and an outcome other than `succeeded` is its Error status,
    /// but nothing is counted and no finish event is written, or the one command would be counted
    /// twice.
    pub fn finish_span(self, outcome: &'static str, details: &[(&'static str, &'static str)]) {
        #[cfg(not(feature = "otel-otlp"))]
        let _ = (outcome, details);
        #[cfg(feature = "otel-otlp")]
        if let Some(context) = &self.context {
            let span = context.span();
            span.set_attribute(KeyValue::new("outcome", outcome));
            for &(key, value) in details {
                span.set_attribute(KeyValue::new(key, value));
            }
            if outcome != "succeeded" {
                span.set_status(Status::error(outcome));
            }
            span.end();
        }
    }

    /// Finish with closed `details` beside the outcome: each pair is a span attribute, a label of
    /// the command counter and a top-level key of the completion event. Keys and values come from
    /// compiled catalogs, never from a request, a path or an error text.
    pub fn finish_with(self, outcome: &'static str, details: &[(&'static str, &'static str)]) {
        #[cfg(not(feature = "otel-otlp"))]
        let _ = (outcome, details);
        #[cfg(feature = "otel-otlp")]
        if let Some(context) = &self.context
            && let Some(providers) = providers()
        {
            let mut labels = vec![
                KeyValue::new("operation", self.name),
                KeyValue::new("outcome", outcome),
            ];
            labels.extend(
                details
                    .iter()
                    .map(|&(key, value)| KeyValue::new(key, value)),
            );
            providers.commands.add(1, &labels);
            let span = context.span();
            span.set_attribute(KeyValue::new("outcome", outcome));
            for &(key, value) in details {
                span.set_attribute(KeyValue::new(key, value));
            }
            if outcome != "succeeded" {
                span.set_status(Status::error(outcome));
            }
            if crate::log::enabled("INFO") {
                export_event(&crate::log::format_event(&finished_event(
                    self.name, outcome, details,
                )));
            }
            span.end();
        }
    }
}

/// The `runnel_command_finished` event: the operation, the outcome and each closed detail as a
/// top-level key.
#[cfg(feature = "otel-otlp")]
fn finished_event(
    operation: &str,
    outcome: &str,
    details: &[(&'static str, &'static str)],
) -> serde_json::Value {
    let mut event = serde_json::json!({
        "event": "runnel_command_finished",
        "severity": "INFO",
        "operation": operation,
        "outcome": outcome,
    });
    for &(key, value) in details {
        event[key] = serde_json::json!(value);
    }
    event
}

/// Pass trace context to one child process without changing the parent environment.
pub fn configure_child(command: &mut std::process::Command) {
    #[cfg(not(feature = "otel"))]
    let _ = command;
    #[cfg(feature = "otel")]
    {
        use opentelemetry::trace::TraceContextExt;
        command
            .env_remove(runnel_core::product::env::TRACEPARENT)
            .env_remove(runnel_core::product::env::TRACESTATE);
        let context = opentelemetry::Context::current();
        let span = context.span();
        let ids = span.span_context();
        if ids.is_valid() {
            command.env(
                runnel_core::product::env::TRACEPARENT,
                format!(
                    "00-{}-{}-{:02x}",
                    ids.trace_id(),
                    ids.span_id(),
                    ids.trace_flags().to_u8() & 1
                ),
            );
            let state = ids.trace_state().header();
            if !state.is_empty() {
                command.env(runnel_core::product::env::TRACESTATE, state);
            }
        }
    }
}
