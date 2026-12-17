pub fn resource_from_environment(
    service: &'static str,
    version: &'static str,
    read: impl Fn(&str) -> Option<String>,
) -> opentelemetry_sdk::Resource {
    use opentelemetry::KeyValue;
    use std::sync::OnceLock;
    static INSTANCE_ID: OnceLock<String> = OnceLock::new();
    let mut attributes = vec![
        KeyValue::new("service.name", service),
        KeyValue::new("service.version", version),
        KeyValue::new(
            "service.instance.id",
            INSTANCE_ID
                .get_or_init(|| uuid::Uuid::new_v4().to_string())
                .clone(),
        ),
    ];
    let nonblank = |key| read(key).filter(|value| !value.trim().is_empty());
    if let Some(environment) = nonblank("DEPLOYMENT_ENVIRONMENT") {
        attributes.push(KeyValue::new("deployment.environment.name", environment));
    }
    if ["K_SERVICE", "K_REVISION", "K_CONFIGURATION"]
        .iter()
        .any(|key| nonblank(key).is_some())
    {
        attributes.extend([
            KeyValue::new("cloud.provider", "gcp"),
            KeyValue::new("cloud.platform", "gcp_cloud_run"),
        ]);
        for (variable, key) in [("K_SERVICE", "faas.name"), ("K_REVISION", "faas.version")] {
            if let Some(value) = nonblank(variable) {
                attributes.push(KeyValue::new(key, value));
            }
        }
    }
    // Match the SDK environment detector's key=value parsing, applied after our defaults.
    if let Some(resource) = read("OTEL_RESOURCE_ATTRIBUTES") {
        attributes.extend(resource.split_terminator(',').filter_map(|entry| {
            let (key, value) = entry.split_once('=')?;
            Some(KeyValue::new(
                key.trim().to_owned(),
                value.trim().to_owned(),
            ))
        }));
    }
    if let Some(name) = read("OTEL_SERVICE_NAME").filter(|name| !name.is_empty()) {
        attributes.push(KeyValue::new("service.name", name));
    }
    opentelemetry_sdk::Resource::builder_empty()
        .with_attributes(attributes)
        .build()
}

pub fn metrics_temporality(value: Option<&str>) -> opentelemetry_sdk::metrics::Temporality {
    value
        .and_then(|value| value.parse().ok())
        .unwrap_or(opentelemetry_sdk::metrics::Temporality::Delta)
}

pub fn exporter_failed_warning() -> serde_json::Value {
    serde_json::json!({"severity": "WARNING", "message": "runnel_telemetry_exporter_failed"})
}

pub(super) const EXPORT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

pub(super) struct EndpointConfig {
    base: Option<String>,
    disabled: bool,
    /// The signal-specific endpoints, by the signal's variable name (`TRACES`).
    specific: Vec<(&'static str, String)>,
}

impl EndpointConfig {
    pub(super) fn from_environment() -> Self {
        Self::from_reader(|key| std::env::var(key).ok())
    }

    /// The configuration `read` gives for the standard variable names.
    pub(super) fn from_reader(read: impl Fn(&str) -> Option<String>) -> Self {
        Self {
            base: read("OTEL_EXPORTER_OTLP_ENDPOINT"),
            disabled: read("OTEL_SDK_DISABLED")
                .is_some_and(|value| value.trim().eq_ignore_ascii_case("true")),
            specific: ["TRACES", "METRICS", "LOGS"]
                .into_iter()
                .filter_map(|signal| {
                    read(&format!("OTEL_EXPORTER_OTLP_{signal}_ENDPOINT"))
                        .map(|endpoint| (signal, endpoint))
                })
                .collect(),
        }
    }

    pub(super) fn endpoint(&self, variable_signal: &str, path: &str) -> Option<String> {
        if self.disabled {
            return None;
        }
        let specific = self
            .specific
            .iter()
            .find(|(signal, _)| *signal == variable_signal)
            .map(|(_, endpoint)| endpoint.as_str());
        signal_endpoint(self.base.as_deref(), specific, path)
    }
}

/// The endpoint each signal exports to; a signal with none exports nothing, and a process with
/// none starts no provider, exporter or worker.
pub(super) struct Signals {
    pub(super) traces: Option<String>,
    pub(super) metrics: Option<String>,
    pub(super) logs: Option<String>,
}

impl Signals {
    pub(super) fn from_config(config: &EndpointConfig) -> Self {
        Self {
            traces: config.endpoint("TRACES", "traces"),
            metrics: config.endpoint("METRICS", "metrics"),
            logs: config.endpoint("LOGS", "logs"),
        }
    }

    pub(super) fn is_empty(&self) -> bool {
        self.traces.is_none() && self.metrics.is_none() && self.logs.is_none()
    }
}

fn signal_endpoint(base: Option<&str>, specific: Option<&str>, signal: &str) -> Option<String> {
    specific
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_owned)
        .or_else(|| {
            base.map(str::trim)
                .filter(|value| !value.is_empty())
                .map(|base| format!("{}/v1/{signal}", base.trim_end_matches('/')))
        })
}

/// A fixed export configuration error. SDK diagnostics can contain credentials.
#[derive(Debug)]
pub struct ExportConfigurationError;

/// Create trace and metric providers with dedicated exporters for the configured signals.
pub fn trace_metric_providers(
    service: &'static str,
    version: &'static str,
    base: Option<&str>,
    traces: Option<&str>,
    metrics: Option<&str>,
) -> Result<
    (
        opentelemetry_sdk::trace::SdkTracerProvider,
        opentelemetry_sdk::metrics::SdkMeterProvider,
    ),
    ExportConfigurationError,
> {
    use super::exporter::{CountedSpans, RedactedExporter};
    use opentelemetry::metrics::MeterProvider;
    use opentelemetry_otlp::{MetricExporter, Protocol, SpanExporter, WithExportConfig};
    use opentelemetry_sdk::metrics::SdkMeterProvider;
    use opentelemetry_sdk::trace::{BatchSpanProcessor, SdkTracerProvider};

    let (spans, metrics) =
        tracing::subscriber::with_default(tracing::subscriber::NoSubscriber::default(), || {
            let spans = signal_endpoint(base, traces, "traces")
                .map(|endpoint| {
                    SpanExporter::builder()
                        .with_http()
                        .with_protocol(Protocol::HttpBinary)
                        .with_timeout(EXPORT_TIMEOUT)
                        .with_endpoint(endpoint)
                        .build()
                })
                .transpose()
                .map_err(|_| ExportConfigurationError)?;
            let metrics = signal_endpoint(base, metrics, "metrics")
                .map(|endpoint| {
                    MetricExporter::builder()
                        .with_http()
                        .with_protocol(Protocol::HttpBinary)
                        .with_timeout(EXPORT_TIMEOUT)
                        .with_endpoint(endpoint)
                        .with_temporality(metrics_temporality(
                            std::env::var("OTEL_EXPORTER_OTLP_METRICS_TEMPORALITY_PREFERENCE")
                                .ok()
                                .as_deref(),
                        ))
                        .build()
                })
                .transpose()
                .map_err(|_| ExportConfigurationError)?;
            Ok((spans, metrics))
        })?;
    let resource = resource_from_environment(service, version, |key| std::env::var(key).ok());
    let mut tracer = SdkTracerProvider::builder().with_resource(resource.clone());
    if let Some(spans) = spans {
        // The batch processor is the SDK's own, wrapped only to count the spans it is handed.
        tracer = tracer.with_span_processor(CountedSpans::new(
            BatchSpanProcessor::builder(RedactedExporter::new(spans)).build(),
        ));
    }
    let mut meter = SdkMeterProvider::builder().with_resource(resource);
    if let Some(metrics) = metrics {
        meter = meter.with_periodic_exporter(RedactedExporter::new(metrics));
    }
    let meter = meter.build();
    super::health::register(&meter.meter(service), super::health::global());
    Ok((tracer.build(), meter))
}

#[cfg(test)]
#[path = "../../tests/unit/telemetry/config.rs"]
mod tests;
