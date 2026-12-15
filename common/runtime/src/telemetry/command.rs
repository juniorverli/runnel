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
        let features = (service == "runnel")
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
        if let Some(providers) = PROVIDERS.get() {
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
    PROVIDERS.get().map(|providers| providers.meter.clone())
}

/// Counts one command that could not start (exit code `2`) by its closed class. Nothing without
/// the feature or an exporter.
pub fn record_start_failure(class: &'static str) {
    #[cfg(feature = "otel-otlp")]
    if let Some(providers) = PROVIDERS.get() {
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
            let context = PROVIDERS.get().map(|providers| {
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
        self.finish(if status == ExitCode::SUCCESS {
            "succeeded"
        } else if status == ExitCode::from(crate::exit::EXIT_RUN_CANCELLED) {
            "cancelled"
        } else {
            "failed"
        });
    }

    pub fn finish(self, outcome: &'static str) {
        self.finish_with(outcome, &[]);
    }

    /// Finish with closed `details` beside the outcome: each pair is a span attribute, a label of
    /// the command counter and a top-level key of the completion event. Keys and values come from
    /// compiled catalogs, never from a request, a path or an error text.
    pub fn finish_with(self, outcome: &'static str, details: &[(&'static str, &'static str)]) {
        #[cfg(not(feature = "otel-otlp"))]
        let _ = (outcome, details);
        #[cfg(feature = "otel-otlp")]
        if let Some(context) = &self.context
            && let Some(providers) = PROVIDERS.get()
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
                let mut event = serde_json::json!({
                    "event": "runnel_command_finished",
                    "severity": "INFO",
                    "operation": self.name,
                    "outcome": outcome,
                });
                for &(key, value) in details {
                    event[key] = serde_json::json!(value);
                }
                export_event(&crate::log::format_event(&event));
            }
            span.end();
        }
    }
}

/// Pass trace context to one child process without changing the parent environment.
pub fn configure_child(command: &mut std::process::Command) {
    #[cfg(not(feature = "otel"))]
    let _ = command;
    #[cfg(feature = "otel")]
    {
        use opentelemetry::trace::TraceContextExt;
        command
            .env_remove("RUNNEL_TRACEPARENT")
            .env_remove("RUNNEL_TRACESTATE");
        let context = opentelemetry::Context::current();
        let span = context.span();
        let ids = span.span_context();
        if ids.is_valid() {
            command.env(
                "RUNNEL_TRACEPARENT",
                format!(
                    "00-{}-{}-{:02x}",
                    ids.trace_id(),
                    ids.span_id(),
                    ids.trace_flags().to_u8() & 1
                ),
            );
            let state = ids.trace_state().header();
            if !state.is_empty() {
                command.env("RUNNEL_TRACESTATE", state);
            }
        }
    }
}
