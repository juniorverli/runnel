//! Keep credentials and collector response text out of SDK diagnostics, including debug logs.
use super::health::{self, Health, Signal};
use opentelemetry_sdk::error::{OTelSdkError, OTelSdkResult};
use std::sync::Arc;
use std::time::Duration;
use tracing::instrument::WithSubscriber;

/// An exporter whose errors and diagnostics are redacted, and whose failed exports are counted in
/// the [`Health`] it carries. The count keeps the signal, a closed reason and the size of the
/// batch; the error's text is read by nothing.
pub(super) struct RedactedExporter<E>(pub E, pub Arc<Health>);

impl<E> RedactedExporter<E> {
    /// Wraps `exporter`, counting in the process's health.
    pub(super) fn new(exporter: E) -> Self {
        Self(exporter, Arc::clone(health::global()))
    }

    /// Wraps `exporter`, counting in `health` (the tests' own).
    #[cfg(test)]
    pub(super) fn with_health(exporter: E, health: Arc<Health>) -> Self {
        Self(exporter, health)
    }

    /// Counts a failed export of `lost` items, then redacts the result.
    fn settle(&self, signal: Signal, result: OTelSdkResult, lost: u64) -> OTelSdkResult {
        if let Err(error) = &result {
            self.1.report_failure(signal, error, lost);
        }
        redacted(result)
    }
}

/// A span processor that counts each span handed to the one it wraps, so the spans its queue
/// dropped can be told from the ones the exporter received (see [`Health`]). It changes nothing
/// else: every call goes to the wrapped processor as it is.
pub(super) struct CountedSpans<P>(P, Arc<Health>);

impl<P> CountedSpans<P> {
    /// Wraps `processor`, counting in the process's health.
    pub(super) fn new(processor: P) -> Self {
        Self(processor, Arc::clone(health::global()))
    }

    /// Wraps `processor`, counting in `health` (the tests' own).
    #[cfg(test)]
    pub(super) fn with_health(processor: P, health: Arc<Health>) -> Self {
        Self(processor, health)
    }
}

impl<P> std::fmt::Debug for CountedSpans<P> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CountedSpans").finish_non_exhaustive()
    }
}

impl<P: opentelemetry_sdk::trace::SpanProcessor> opentelemetry_sdk::trace::SpanProcessor
    for CountedSpans<P>
{
    fn on_start(&self, span: &mut opentelemetry_sdk::trace::Span, cx: &opentelemetry::Context) {
        self.0.on_start(span, cx);
    }

    fn on_end(&self, span: opentelemetry_sdk::trace::SpanData) {
        self.1.offered_span();
        self.0.on_end(span);
    }

    fn force_flush(&self) -> OTelSdkResult {
        self.0.force_flush()
    }

    fn shutdown_with_timeout(&self, timeout: Duration) -> OTelSdkResult {
        let result = self.0.shutdown_with_timeout(timeout);
        // Only a shutdown that succeeded has emptied the queue, so only then is what ended and
        // was never delivered a count of dropped spans.
        if result.is_ok() {
            self.1.report_drained_spans();
        }
        result
    }

    fn set_resource(&mut self, resource: &opentelemetry_sdk::Resource) {
        self.0.set_resource(resource);
    }
}

impl<E> std::fmt::Debug for RedactedExporter<E> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RedactedExporter").finish_non_exhaustive()
    }
}

fn quiet<T>(operation: impl FnOnce() -> T) -> T {
    tracing::subscriber::with_default(tracing::subscriber::NoSubscriber::default(), operation)
}

fn redacted(result: OTelSdkResult) -> OTelSdkResult {
    result.map_err(|_| OTelSdkError::InternalFailure("telemetry export failed".to_owned()))
}

impl<E: opentelemetry_sdk::trace::SpanExporter> opentelemetry_sdk::trace::SpanExporter
    for RedactedExporter<E>
{
    async fn export(&self, batch: Vec<opentelemetry_sdk::trace::SpanData>) -> OTelSdkResult {
        let lost = health::count(batch.len());
        // The spans reached the exporter, so the queue did not drop them.
        self.1.delivered_spans(lost);
        let result = quiet(|| self.0.export(batch))
            .with_subscriber(tracing::subscriber::NoSubscriber::default())
            .await;
        self.settle(Signal::Traces, result, lost)
    }

    fn force_flush(&self) -> OTelSdkResult {
        redacted(quiet(|| self.0.force_flush()))
    }

    fn shutdown_with_timeout(&self, timeout: Duration) -> OTelSdkResult {
        redacted(quiet(|| self.0.shutdown_with_timeout(timeout)))
    }

    fn set_resource(&mut self, resource: &opentelemetry_sdk::Resource) {
        quiet(|| self.0.set_resource(resource));
    }
}

impl<E: opentelemetry_sdk::metrics::exporter::PushMetricExporter>
    opentelemetry_sdk::metrics::exporter::PushMetricExporter for RedactedExporter<E>
{
    async fn export(
        &self,
        metrics: &opentelemetry_sdk::metrics::data::ResourceMetrics,
    ) -> OTelSdkResult {
        let result = quiet(|| self.0.export(metrics))
            .with_subscriber(tracing::subscriber::NoSubscriber::default())
            .await;
        // A metrics export has no item count the exporter can read.
        self.settle(Signal::Metrics, result, 0)
    }

    fn force_flush(&self) -> OTelSdkResult {
        redacted(quiet(|| self.0.force_flush()))
    }

    fn shutdown_with_timeout(&self, timeout: Duration) -> OTelSdkResult {
        redacted(quiet(|| self.0.shutdown_with_timeout(timeout)))
    }

    fn temporality(&self) -> opentelemetry_sdk::metrics::Temporality {
        self.0.temporality()
    }
}

#[cfg(test)]
#[path = "../../tests/unit/telemetry/exporter.rs"]
mod tests;

impl<E: opentelemetry_sdk::logs::LogExporter> opentelemetry_sdk::logs::LogExporter
    for RedactedExporter<E>
{
    async fn export(&self, batch: opentelemetry_sdk::logs::LogBatch<'_>) -> OTelSdkResult {
        let lost = health::count(batch.iter().count());
        // The records reached the exporter, so the queue did not drop them.
        self.1.delivered_logs(lost);
        let result = quiet(|| self.0.export(batch))
            .with_subscriber(tracing::subscriber::NoSubscriber::default())
            .await;
        self.settle(Signal::Logs, result, lost)
    }

    fn shutdown_with_timeout(&self, timeout: Duration) -> OTelSdkResult {
        redacted(quiet(|| self.0.shutdown_with_timeout(timeout)))
    }

    fn set_resource(&mut self, resource: &opentelemetry_sdk::Resource) {
        quiet(|| self.0.set_resource(resource));
    }
}
