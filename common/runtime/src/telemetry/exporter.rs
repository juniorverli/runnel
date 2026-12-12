//! Keep credentials and collector response text out of SDK diagnostics, including debug logs.
use opentelemetry_sdk::error::{OTelSdkError, OTelSdkResult};
use std::time::Duration;
use tracing::instrument::WithSubscriber;

pub(super) struct RedactedExporter<E>(pub E);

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
        redacted(
            quiet(|| self.0.export(batch))
                .with_subscriber(tracing::subscriber::NoSubscriber::default())
                .await,
        )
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
        redacted(
            quiet(|| self.0.export(metrics))
                .with_subscriber(tracing::subscriber::NoSubscriber::default())
                .await,
        )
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
        redacted(
            quiet(|| self.0.export(batch))
                .with_subscriber(tracing::subscriber::NoSubscriber::default())
                .await,
        )
    }

    fn shutdown_with_timeout(&self, timeout: Duration) -> OTelSdkResult {
        redacted(quiet(|| self.0.shutdown_with_timeout(timeout)))
    }

    fn set_resource(&mut self, resource: &opentelemetry_sdk::Resource) {
        quiet(|| self.0.set_resource(resource));
    }
}
