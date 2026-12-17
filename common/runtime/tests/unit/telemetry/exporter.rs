use super::*;
use opentelemetry_sdk::metrics::exporter::PushMetricExporter;
use opentelemetry_sdk::trace::{SpanData, SpanExporter};
use std::sync::{Arc, Mutex};

const CREDENTIAL: &str = "dd-api-key=example-secret";

#[derive(Debug)]
struct EchoingExporter;

fn echo() -> OTelSdkResult {
    tracing::error!(headers = CREDENTIAL, "collector echoed credentials");
    Err(OTelSdkError::InternalFailure(CREDENTIAL.to_owned()))
}

impl SpanExporter for EchoingExporter {
    fn export(&self, _: Vec<SpanData>) -> impl std::future::Future<Output = OTelSdkResult> + Send {
        let _ = echo();
        async { echo() }
    }
    fn force_flush(&self) -> OTelSdkResult {
        echo()
    }
    fn shutdown_with_timeout(&self, _: Duration) -> OTelSdkResult {
        echo()
    }
}

impl PushMetricExporter for EchoingExporter {
    async fn export(&self, _: &opentelemetry_sdk::metrics::data::ResourceMetrics) -> OTelSdkResult {
        echo()
    }
    fn force_flush(&self) -> OTelSdkResult {
        echo()
    }
    fn shutdown_with_timeout(&self, _: Duration) -> OTelSdkResult {
        echo()
    }
    fn temporality(&self) -> opentelemetry_sdk::metrics::Temporality {
        opentelemetry_sdk::metrics::Temporality::Delta
    }
}

#[derive(Clone)]
struct Log(Arc<Mutex<Vec<u8>>>);
impl std::io::Write for Log {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[test]
fn collector_credentials_are_redacted_from_errors_debug_and_log_lines() {
    let log = Log(Arc::default());
    let output = log.clone();
    let subscriber = tracing_subscriber::fmt()
        .without_time()
        .with_writer(move || output.clone())
        .finish();
    let _subscriber = tracing::subscriber::set_default(subscriber);
    let exporter = RedactedExporter::new(EchoingExporter);
    let span_result = futures_executor::block_on(SpanExporter::export(&exporter, vec![]));
    let metric_exporter = opentelemetry_sdk::metrics::InMemoryMetricExporter::default();
    // Produce ResourceMetrics through the SDK, without a listener or network client.
    use opentelemetry::metrics::MeterProvider;
    let provider = opentelemetry_sdk::metrics::SdkMeterProvider::builder()
        .with_periodic_exporter(metric_exporter.clone())
        .build();
    provider
        .meter("test")
        .u64_counter("test")
        .build()
        .add(1, &[]);
    provider.force_flush().unwrap();
    let metrics = metric_exporter.get_finished_metrics().unwrap();
    let metric_result = futures_executor::block_on(PushMetricExporter::export(
        &exporter,
        metrics.last().unwrap(),
    ));
    for result in [
        span_result,
        metric_result,
        SpanExporter::force_flush(&exporter),
        SpanExporter::shutdown_with_timeout(&exporter, Duration::ZERO),
        PushMetricExporter::force_flush(&exporter),
        PushMetricExporter::shutdown_with_timeout(&exporter, Duration::ZERO),
    ] {
        let error = result.unwrap_err();
        assert_eq!(
            error.to_string(),
            "Operation failed: telemetry export failed"
        );
        assert!(!format!("{error:?}").contains(CREDENTIAL));
    }
    assert!(!format!("{exporter:?}").contains(CREDENTIAL));
    let lines = String::from_utf8(log.0.lock().unwrap().clone()).unwrap();
    assert!(!lines.contains(CREDENTIAL));
    // Verify the capture is active, so the redaction check cannot pass because no logger exists.
    tracing::error!("capture works");
    assert!(
        String::from_utf8(log.0.lock().unwrap().clone())
            .unwrap()
            .contains("capture works")
    );
    provider.shutdown().unwrap();
    assert_eq!(
        PushMetricExporter::temporality(&exporter),
        opentelemetry_sdk::metrics::Temporality::Delta
    );
}

#[test]
fn a_span_that_ends_is_offered_and_a_span_that_reaches_the_exporter_is_delivered() {
    use opentelemetry::trace::{Span, Tracer, TracerProvider};
    use std::sync::atomic::Ordering;
    let health = Arc::new(Health::new(10));
    let spans = opentelemetry_sdk::trace::InMemorySpanExporter::default();
    let provider = opentelemetry_sdk::trace::SdkTracerProvider::builder()
        .with_span_processor(CountedSpans::with_health(
            opentelemetry_sdk::trace::SimpleSpanProcessor::new(RedactedExporter::with_health(
                spans.clone(),
                Arc::clone(&health),
            )),
            Arc::clone(&health),
        ))
        .build();
    let tracer = provider.tracer("test");
    for _ in 0..3 {
        tracer.start("example").end();
    }
    assert_eq!(health.offered_spans.load(Ordering::Relaxed), 3);
    assert_eq!(health.delivered_spans.load(Ordering::Relaxed), 3);
    assert_eq!(spans.get_finished_spans().unwrap().len(), 3);
    assert_eq!(health.dropped(Signal::Traces), 0);
}
